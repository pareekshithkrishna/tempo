package tempo

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// failingFile delegates reads and cleanup but can fail a selected durability step.
type failingFile struct {
	walFile
	mode   string
	writes int
}

func (f *failingFile) Write(data []byte) (int, error) {
	f.writes++
	switch f.mode {
	// Handles an explicity reported incomplete write
	case "partial":
		n, err := f.walFile.Write(data[:len(data)/2])
		if err != nil {
			return n, err
		}
		return n, io.ErrShortWrite
	// Detects missing bytes when no error is reported
	case "short":
		n, err := f.walFile.Write(data[:len(data)/2])
		return n, err
	// Handles a complete write failure
	case "write":
		return 0, errors.New("injected write failure")
	}
	return f.walFile.Write(data)
}
func (f *failingFile) Sync() error {
	// Write can succeed while syncing fails
	if f.mode == "sync" {
		return errors.New("injected sync failure")
	}
	return f.walFile.Sync()
}

// TestWALFailurePreventsCommitAndFurtherMutations checks that storage failures
// prevent commits and block future writes across sessions
func TestWALFailurePreventsCommitAndFurtherMutations(t *testing.T) {
	// Try the cases of write failure, partial writes, and sync failure
	for _, mode := range []string{"write", "partial", "short", "sync"} {
		t.Run(mode, func(t *testing.T) {
			s := startTestServer(t, t.TempDir()).(*sequencer)

			// Clients create separate sessions before enabling the storage fault
			a := dialTestClient(t, s.Addr(), "alice")
			a.enter(t, ReqCreate, 0)
			b := dialTestClient(t, s.Addr(), "bob")
			b.enter(t, ReqCreate, 0)

			s.wal.mux.Lock()
			injected := &failingFile{walFile: s.wal.file, mode: mode}
			s.wal.file = injected
			s.wal.mux.Unlock()

			// Alice's write should fail because of the WAL error, and Bob's
			// attempt should not get through since both sessions share the
			// same failed WAL
			for _, c := range []*wireClient{a, b} {
				if err := c.submit(1, 1); err != nil {
					t.Fatal(err)
				}
				c.conn.SetReadDeadline(time.Now().Add(testTimeout))
				var response serverResponse
				if err := c.decoder.Decode(&response); err == nil {
					t.Fatalf("storage failure announced outcome: %+v", response)
				}
			}

			// Verify that the WAL remembers its first failure and
			// refuses to accept future writes
			s.wal.mux.Lock()
			writes := injected.writes
			failed := s.wal.failure != nil
			s.wal.mux.Unlock()
			if writes != 1 || !failed {
				t.Fatalf("writes=%d failure=%v", writes, failed)
			}

			// Verify no authoritative state was installed in either independent room.
			for _, room := range []SessionID{a.room, b.room} {
				observer := dialTestClient(t, s.Addr(), ClientID(string(rune('x'+room))))
				sync := observer.enter(t, ReqJoin, room)
				assertCounter(t, sync.Snapshot, 0)

				// Neither of the failed requests can advance their history or
				// save a terminal outcome
				if sync.Position != 0 || len(sync.Outcomes) != 0 {
					t.Fatalf("failed commit leaked state: %+v", sync)
				}
			}
		})
	}
}

// TestRecoveryRejectsCorruptHistory checks that startup rejects invalid WAL
// lengths and any malformed JSON
func TestRecoveryRejectsCorruptHistory(t *testing.T) {
	// Make the WAL 1 byte over its limit with the oversized payload
	var oversized [4]byte
	binary.BigEndian.PutUint32(oversized[:], 1<<20+1)

	// Test an empty record, oversized length, and an invalid JSON payload
	for name, data := range map[string][]byte{
		"zero_length": {0, 0, 0, 0}, "oversized": oversized[:], "invalid_json": {0, 0, 0, 1, '!'},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "commands.wal"), data, 0600); err != nil {
				t.Fatal(err)
			}

			// Startup replays the corrupt WAL and should return an error
			s, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir}, func() StateMachine { return &counterMachine{} })
			if err == nil {
				s.Close()
				t.Fatal("corrupt WAL accepted")
			}
		})
	}
}

// TestCrashAtPersistenceBoundaries checks recovery when the server crashes before writing,
// after writing, or after syncing a command. Retrying must produce just 1 committed effect,
func TestCrashAtPersistenceBoundaries(t *testing.T) {
	// Test the 3 cases of crashing before writing, after writing, and after syncing
	for _, stage := range []string{"before_write", "after_write", "after_sync"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()

			// Start a separate server process that will pause at the given case's stage
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashServerHelper$")
			cmd.Env = append(os.Environ(), "TEMPO_CRASH_HELPER=1", "TEMPO_TEST_WAL="+dir, "TEMPO_CRASH_STAGE="+stage)

			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			exited := false
			t.Cleanup(func() {
				if !exited {
					cmd.Process.Kill()
					cmd.Wait()
				}
			})
			lines := make(chan string, 4)
			go func() {
				defer close(lines)
				scanner := bufio.NewScanner(out)
				for scanner.Scan() {
					lines <- scanner.Text()
				}
			}()
			next := func() string {
				select {
				case line, ok := <-lines:
					if !ok {
						t.Fatal("helper exited")
					}
					return line
				case <-time.After(testTimeout):
					t.Fatal("crash barrier timeout")
				}
				return ""
			}

			// Create Alice's room by obtaining the child's listening address
			addr := strings.TrimPrefix(next(), "TEMPO_READY ")
			c := dialTestClient(t, addr, "alice")
			c.enter(t, ReqCreate, 0)

			// Alice submits command 1: +6
			if err := c.submit(1, 6); err != nil {
				t.Fatal(err)
			}

			// Wait until appendRecord reaches the case's required stage
			if line := next(); line != "TEMPO_BARRIER" {
				t.Fatalf("unexpected barrier: %s", line)
			}

			// Kill the server without gracefully shutting down
			cmd.Process.Kill()
			cmd.Wait()
			exited = true

			// Recover from the same WAL and rejoin with Alice's identity
			replacement := startTestServer(t, dir)
			retry := dialTestClient(t, replacement.Addr(), "alice")
			sync := retry.enter(t, ReqJoin, c.room)

			switch stage {
			case "before_write":
				// Command never entered the WAL, so it shouldn't be recovered
				assertCounter(t, sync.Snapshot, 0)
				if sync.NextSequence != 1 {
					t.Fatal("unwritten outcome recovered")
				}
			case "after_sync":
				// The command was durable even if it the response wasn't sent
				assertCounter(t, sync.Snapshot, 6)
				if sync.NextSequence != 2 {
					t.Fatal("durable outcome lost")
				}
			}
			// Even though Write() was called, if the machine crashed before Sync(),
			// we can't guarantee that the command survived

			// Retry with the original ID --> if the command didn't survive it should
			// execute, otherwise it should return the saved outcome
			if err := retry.submit(1, 6); err != nil {
				t.Fatal(err)
			}
			reply := retry.receive(t)
			if reply.Type != ResCommit || reply.Meta.Pos != 1 {
				t.Fatalf("bad retry: %+v", reply)
			}

			// A new client should observe the +6 effect
			observer := dialTestClient(t, replacement.Addr(), "observer")
			assertCounter(t, observer.enter(t, ReqJoin, c.room).Snapshot, 6)
		})
	}
}

// TestOldConnectionCannotRemoveReplacement checks that an old connection
// can't remove its replacement or submit new commands
func TestOldConnectionCannotRemoveReplacement(t *testing.T) {
	s := startTestServer(t, t.TempDir()).(*sequencer)

	// Alice connects and creates a new room
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	s.mux.Lock()
	room := s.sessions[a.room]
	s.mux.Unlock()

	// Save the server-side connection registered for Alice
	room.mux.Lock()
	old := room.clients[a.id]
	room.mux.Unlock()

	// Alice rejoins over a new TCP connection, and synchronization
	// should replace the old connection in the session's client map
	b := dialTestClient(t, s.Addr(), "alice")
	b.enter(t, ReqJoin, a.room)

	// Simulate cleanup arriving after replacement.
	s.removeClient(old)

	// If an old worker tries to submit, the server should refuse it
	if err := s.handleSubmit(old, submitRequest{SessionID: a.room, CommandID: CommandID{"alice", 1}, Command: Command("1")}); err == nil {
		t.Fatal("obsolete connection submitted")
	}

	// The replacement should still be active and commit commands correctly
	if err := b.submit(1, 1); err != nil {
		t.Fatal(err)
	}
	if got := b.receive(t); got.Type != ResCommit {
		t.Fatalf("replacement failed: %+v", got)
	}
}

// TestSlowClientQueueDoesNotBlockRoom checks that a client that is unable
// to receive responses is disconnected without preventing healthy clients
// in the session from committing
func TestSlowClientQueueDoesNotBlockRoom(t *testing.T) {
	s := startTestServer(t, t.TempDir()).(*sequencer)
	healthy := dialTestClient(t, s.Addr(), "alice")
	healthy.enter(t, ReqCreate, 0)

	// Create an in-memory connection pair, where no one reads
	// from right (simulates a client that's stopped receiving
	// data) and left (where the server writes responses to) gets
	// stuck and the outgoing queue fills up
	left, right := net.Pipe()
	defer right.Close()

	// Give the simulated slow client a queue holding only 1 response
	slow := &serverConnection{conn: left, clientID: "slow", sessionID: healthy.room, responseChan: make(chan serverResponse, 1), done: make(chan struct{}), finished: make(chan struct{})}

	// Start the writer
	workerDone := make(chan struct{}, 1)
	go slow.writeResponses(workerDone)
	t.Cleanup(func() { slow.close(); awaitSignal(t, workerDone) })

	s.mux.Lock()
	room := s.sessions[healthy.room]
	s.mux.Unlock()
	room.mux.Lock()
	room.clients[slow.clientID] = slow
	room.mux.Unlock()

	// Broadcast enough commits to fill the slow client's queue, such that
	// the writer can't drain responses since the other end never reads.
	for seq := uint64(1); seq <= 4; seq++ {
		if err := healthy.submit(seq, 1); err != nil {
			t.Fatal(err)
		}
		healthy.receive(t)
	}

	// A full response queue causes the slow connection to shut down
	awaitSignal(t, slow.done)

	// Verify that the 4 healthy submissions can be seen to have changed
	// the authoritative state using a new proper client
	observer := dialTestClient(t, s.Addr(), "observer")
	assertCounter(t, observer.enter(t, ReqJoin, healthy.room).Snapshot, 4)
}

// TestRecoveryRejectsInvalidCommandHistory checks that recovery rejects well-formed
// WAL records if there is inconsistent history
func TestRecoveryRejectsInvalidCommandHistory(t *testing.T) {
	// Case 1: A command references a nonexistent room
	// Case 2: The same command outcome is recorded twice
	// Case 3: The client's history has the wrong sequence order
	// Case 4: The session's committed position has the wrong sequence order
	// Case 5: Incorrect type of record
	for _, mode := range []string{"unknown_room", "duplicate", "gap", "metadata", "unknown_kind"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			w, err := openWAL(dir)
			if err != nil {
				t.Fatal(err)
			}

			// Begin with a valid room-creation record for session 1
			if err := w.appendRecord(walRecord{Kind: "create_session", SessionID: 1}); err != nil {
				t.Fatal(err)
			}

			// Prepare a valid first commit
			record := walRecord{Kind: "commit", SessionID: 1, CommandID: CommandID{"alice", 1}, Command: Command("1"), Meta: Meta{Pos: 1, LogicalTime: 1, ClientID: "alice"}}

			// Change 1 field to make the history invalid
			switch mode {
			case "unknown_room":
				// Reference session 2, which was never created
				record.SessionID = 2
			case "gap":
				// Skip Alice's first submission and start at sequence 2
				record.CommandID.Sequence = 2
			case "metadata":
				// Skip committed position 1 and claim this is position 2
				record.Meta.Pos = 2
			case "unknown_kind":
				// Use a record type that recovery doesn't recognize
				record.Kind = "unexpected"
			}

			// Append directly without getting validated by the server
			if err := w.appendRecord(record); err != nil {
				t.Fatal(err)
			}

			// Re-record the same command outcome
			if mode == "duplicate" {
				if err := w.appendRecord(record); err != nil {
					t.Fatal(err)
				}
			}

			// Startup must reject the inconsistent history rather than serve it
			w.close()
			s, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir}, func() StateMachine { return &counterMachine{} })
			if err == nil {
				s.Close()
				t.Fatal("invalid history accepted")
			}
		})
	}
}
