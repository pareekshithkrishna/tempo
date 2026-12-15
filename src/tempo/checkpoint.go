package tempo

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
)

// requestCheckpoint counts only new durable outcomes, never duplicate retries.
// It queues work without taking room locks or waiting for disk writes.
func (s *sequencer) requestCheckpoint() {
	if s.checkpointEvery == 0 {
		return
	}
	s.checkpointMux.Lock()
	defer s.checkpointMux.Unlock()
	s.checkpointCount++
	if s.checkpointCount < s.checkpointEvery {
		return
	}
	s.checkpointCount = 0
	select {
	case s.checkpointRequests <- struct{}{}:
	default: // An upcoming save can cover several threshold crossings.
	}
}

// checkpointLoop performs one save at a time outside request-processing goroutines.
func (s *sequencer) checkpointLoop() {
	defer close(s.checkpointDone)
	for {
		select {
		case <-s.checkpointStop:
			return
		case <-s.checkpointRequests:
			if err := s.saveCheckpoint(); err != nil {
				select {
				case <-s.checkpointStop:
					return
				default:
					// The WAL remains intact; a later threshold requests another attempt.
					log.Printf("tempo: checkpoint save failed: %v", err)
				}
			}
		}
	}
}

// serverCheckpoint stores every session at a consistent WAL boundary
type serverCheckpoint struct {
	WALOffset     int64               // Byte offset where recovery resumes replay
	NextSessionID SessionID           // Next session ID to allocate
	Sessions      []sessionCheckpoint // Saved sessions
}

// sessionCheckpoint stores a session's committed state and request history.
type sessionCheckpoint struct {
	ID           SessionID
	Snapshot     []byte              // Application-defined committed state
	NextPos      uint64              // Next committed position
	LogicalTime  uint64              // Last committed logical time
	NextSequence map[ClientID]uint64 // Next expected submission per client
	Verdicts     []verdictCheckpoint // Outcomes needed for safe retries
}

// verdictCheckpoint is the serializable form of a saved command outcome.
type verdictCheckpoint struct {
	ID       CommandID
	Command  Command
	Meta     Meta
	Result   Result
	Accepted bool
	Error    string
}

// saveCheckpoint durably saves all rooms without removing any WAL records.
func (s *sequencer) saveCheckpoint() error {
	// Prevent shutdown or another checkpoint from overlapping this save.
	s.closeMux.Lock()
	defer s.closeMux.Unlock()
	if s.closed {
		return errors.New("sequencer is closed")
	}

	checkpoint, err := s.captureCheckpoint()
	if err != nil {
		return err
	}
	if s.checkpointTestBarrier != nil {
		s.checkpointTestBarrier("after_capture")
	}

	// Write a separate file so a failed write leaves the previous checkpoint intact.
	file, err := os.CreateTemp(s.walDir, "checkpoint-*.tmp")
	if err != nil {
		return err
	}

	defer os.Remove(file.Name())
	defer file.Close()
	if err := json.NewEncoder(file).Encode(checkpoint); err != nil {
		return err
	}
	if s.checkpointTestBarrier != nil {
		s.checkpointTestBarrier("after_temp_write")
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if s.checkpointTestBarrier != nil {
		s.checkpointTestBarrier("after_temp_sync")
	}
	if err := file.Close(); err != nil {
		return err
	}

	// Atomically replace the checkpoint only after its contents are durable.
	if err := os.Rename(file.Name(), filepath.Join(s.walDir, "checkpoint.dat")); err != nil {
		return err
	}
	if s.checkpointTestBarrier != nil {
		s.checkpointTestBarrier("after_rename")
	}

	// Persist the directory change so the new filename survives a crash.
	dir, err := os.Open(s.walDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	if s.checkpointTestBarrier != nil {
		s.checkpointTestBarrier("after_directory_sync")
	}
	return nil
}

// captureCheckpoint copies every session and its matching WAL offset under locks.
func (s *sequencer) captureCheckpoint() (serverCheckpoint, error) {
	// Stop session creation and then wait for any commands already being processed.
	s.mux.Lock()
	defer s.mux.Unlock()
	for _, session := range s.sessions {
		session.mux.Lock()
		defer session.mux.Unlock()
	}

	s.wal.mux.Lock()
	defer s.wal.mux.Unlock()
	if s.wal.failure != nil {
		return serverCheckpoint{}, s.wal.failure
	}
	offset, err := s.wal.file.Seek(0, io.SeekEnd)
	if err != nil {
		return serverCheckpoint{}, err
	}

	checkpoint := serverCheckpoint{WALOffset: offset, NextSessionID: s.nextSessionID}
	for _, session := range s.sessions {
		saved := sessionCheckpoint{
			ID:           session.id,
			Snapshot:     append([]byte(nil), session.state.Snapshot()...),
			NextPos:      session.nextPos,
			LogicalTime:  session.logicalTime,
			NextSequence: make(map[ClientID]uint64),
		}
		for client, next := range session.nextSequence {
			saved.NextSequence[client] = next
		}
		for id, verdict := range session.verdicts {
			outcome := verdictCheckpoint{
				ID: id, Command: append(Command(nil), verdict.command...),
				Meta: verdict.meta, Result: append(Result(nil), verdict.result...),
				Accepted: verdict.err == nil,
			}
			if verdict.err != nil {
				outcome.Error = verdict.err.Error()
			}
			saved.Verdicts = append(saved.Verdicts, outcome)
		}
		checkpoint.Sessions = append(checkpoint.Sessions, saved)
	}

	// Copies stay unchanged while the server processes new commands,
	// so we can release the locks before writing the checkpoint to disk.
	return checkpoint, nil
}

// loadCheckpoint restores saved sessions before client workers start.
// If no checkpoint exists, recovery starts at the beginning of the WAL.
func (s *sequencer) loadCheckpoint() (int64, error) {
	data, err := os.ReadFile(filepath.Join(s.walDir, "checkpoint.dat"))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	var checkpoint serverCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		return 0, err
	}
	if checkpoint.WALOffset < 0 || checkpoint.NextSessionID == 0 {
		return 0, errors.New("invalid checkpoint counters")
	}

	// Build a separate map so a failed restore never installs partial state.
	sessions := make(map[SessionID]*serverSession)
	for _, saved := range checkpoint.Sessions {
		if saved.ID == 0 || saved.ID >= checkpoint.NextSessionID || sessions[saved.ID] != nil || saved.NextPos == 0 || saved.LogicalTime != saved.NextPos-1 {
			return 0, errors.New("invalid checkpoint session")
		}
		state := s.factory()
		if state == nil {
			return 0, errors.New("nil factory during checkpoint recovery")
		}
		if err := state.Restore(saved.Snapshot); err != nil {
			return 0, err
		}
		session := &serverSession{
			id: saved.ID, state: state, nextPos: saved.NextPos,
			logicalTime:  saved.LogicalTime,
			clients:      make(map[ClientID]*serverConnection),
			nextSequence: make(map[ClientID]uint64),
			verdicts:     make(map[CommandID]commandVerdict),
		}
		for client, next := range saved.NextSequence {
			if client == "" || next == 0 {
				return 0, errors.New("invalid checkpoint client sequence")
			}
			session.nextSequence[client] = next
		}
		// Restore cached results and rejections without executing commands again.
		for _, outcome := range saved.Verdicts {
			_, duplicate := session.verdicts[outcome.ID]
			if duplicate || outcome.ID.ClientID == "" || outcome.ID.Sequence == 0 || outcome.ID.Sequence >= session.nextSequence[outcome.ID.ClientID] || outcome.Meta.ClientID != outcome.ID.ClientID {
				return 0, errors.New("invalid checkpoint command outcome")
			}
			verdict := commandVerdict{
				command: append(Command(nil), outcome.Command...),
				meta:    outcome.Meta, result: append(Result(nil), outcome.Result...),
			}
			if !outcome.Accepted {
				verdict.err = errors.New(outcome.Error)
			}
			session.verdicts[outcome.ID] = verdict
		}
		sessions[saved.ID] = session
	}
	s.sessions = sessions
	s.nextSessionID = checkpoint.NextSessionID
	return checkpoint.WALOffset, nil
}
