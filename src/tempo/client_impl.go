package tempo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

// clientSession holds one client's local state for a room.
type clientSession struct {
	mux     sync.Mutex
	cfg     ClientConfig  // Defined in client_api. Contains server address and client id
	id      SessionID     // Identifies which session the client is part of
	conn    net.Conn      // TCP connection with the server
	decoder *json.Decoder // Reusable to read JSON messages from the server and decode messages intro structs
	state   StateMachine  // Statemachine for the client that matches the one the server has

	committedSnapshot   []byte
	speculativeSnapshot []byte

	// committedMeta records the position, logical time, and submitting client
	// of the latest applied commit. Used to detect duplicate or missing commits.
	committedMeta Meta
	nextSequence  uint64           // Number for the next command message to the server.
	pending       []pendingCommand // Commands the client has sent but haven't recieved a decision from the server yet.

	requestChan      chan clientRequest // Outbound requests waiting to be sent to the server from the Submit function
	events           chan Event         // Channel to the application to notify application about state updates
	eventBacklog     []Event            // Queue of events waiting to be delivered to the application.
	done             chan struct{}      // Closed when the session shuts down. All goroutines exit
	connected        bool               // Whether the client has a usable connection to the server
	closed           bool               // When the session has fully shutdown
	workers          sync.WaitGroup     // Register goroutine here so they can be tracked on shutdown
	connectionDone   chan struct{}      // Stops the workers for the current connection.
	reconnectMux     sync.Mutex         // Serializes reconnect attempts and final worker cleanup.
	reconnectCancel  context.CancelFunc // Lets Leave interrupt a reconnecting dial.
	reconnectingConn net.Conn           // Lets Leave interrupt the synchronization handshake.
	leaveDone        chan struct{}      // Closed after Leave finishes releasing workers.
	leaveErr         error
	reconnectWake    chan struct{} // Requests background recovery after a detected disconnection.
	reconnectDone    chan struct{} // Closed when the background recovery worker exits.
}

const reconnectTimeout = 10 * time.Second
const defaultSubmissionTimeout = 500 * time.Millisecond

type pendingCommand struct {
	id              CommandID
	command         Command
	provisionalMeta Meta
	predictedResult Result
	predictionErr   error
	retryAt         time.Time     // Set after an actual send, not when Submit queues the command.
	retryDelay      time.Duration // Backoff for this pending command.
}

// Join connects to the sequencer, creates a room, and returns a session.
// The server assigns the room ID returned by Session.ID.

func Join(cfg ClientConfig, sm StateMachine) (Session, error) {
	return connectSession(cfg, sm, 0, true)
}

// JoinExisting connects to an existing room and restores its committed state.
// It never creates a room. Locally lost speculative commands are not recovered.

func JoinExisting(cfg ClientConfig, sm StateMachine, sessID SessionID) (Session, error) {
	if sessID == 0 {
		return nil, fmt.Errorf("tempo: session ID is required")
	}
	return connectSession(cfg, sm, sessID, false)
}

// connectSession performs the create/join handshake before publishing a session.
func connectSession(cfg ClientConfig, sm StateMachine, sessID SessionID, create bool) (Session, error) {
	// Checks if inputs are well formed
	if cfg.ClientID == "" {
		return nil, fmt.Errorf("tempo: client ID is required")
	}
	if sm == nil {
		return nil, fmt.Errorf("tempo: state machine is required")
	}

	if cfg.SubmissionDelay < 0 {
		return nil, fmt.Errorf("tempo: submission delay must not be negative")
	}
	if cfg.SubmissionTimeout < 0 {
		return nil, fmt.Errorf("tempo: submission timeout must not be negative")
	}
	if cfg.SubmissionTimeout == 0 {
		cfg.SubmissionTimeout = defaultSubmissionTimeout
	}
	// Establish connection with server
	conn, err := net.Dial("tcp", cfg.ServerAddr)
	if err != nil {
		return nil, fmt.Errorf("tempo: connect: %w", err)
	}
	joined := false
	defer func() {
		if !joined {
			conn.Close()
		}
	}()

	// Form request to send to the server
	request := clientRequest{Type: ReqCreate, ClientID: cfg.ClientID, SessionID: sessID}
	if !create {
		request.Type = ReqJoin
	}
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return nil, fmt.Errorf("tempo: send room request: %w", err)
	}

	// Decode response
	decoder := json.NewDecoder(conn)
	var response serverResponse
	if err := decoder.Decode(&response); err != nil {
		return nil, fmt.Errorf("tempo: read initial state: %w", err)
	}
	if response.Type != ResSync || response.SessionID == 0 { // Every join request must be met with a sync message
		return nil, fmt.Errorf("tempo: invalid synchronization response (type %d, room %d)", response.Type, response.SessionID)
	}
	if !create && response.SessionID != sessID { // The session id we are using to rejoin doesn't match the response session id
		return nil, fmt.Errorf("tempo: expected room %d, received room %d", sessID, response.SessionID)
	}
	if err := sm.Restore(response.Snapshot); err != nil { // Use the server's snapshot response to restore our state machine
		return nil, fmt.Errorf("tempo: restore initial state: %w", err)
	}

	s := &clientSession{
		cfg:                 cfg,
		id:                  response.SessionID,
		conn:                conn,
		decoder:             decoder,
		state:               sm,
		committedSnapshot:   append([]byte(nil), response.Snapshot...),
		speculativeSnapshot: append([]byte(nil), response.Snapshot...),
		committedMeta: Meta{
			Pos:         response.Position,
			LogicalTime: response.LogicalTime,
		},
		nextSequence:   response.NextSequence,
		requestChan:    make(chan clientRequest, 64),
		events:         make(chan Event, 64),
		done:           make(chan struct{}),
		connected:      true,
		connectionDone: make(chan struct{}),
		leaveDone:      make(chan struct{}),
		reconnectWake:  make(chan struct{}, 1),
		reconnectDone:  make(chan struct{}),
	}
	s.workers.Add(2)
	go s.readLoop(conn, decoder, s.connectionDone)
	go s.writeLoop(conn, s.requestChan, s.connectionDone)
	if cfg.DisableAutoReconnect {
		close(s.reconnectDone)
	} else {
		go s.autoReconnectLoop()
	}
	joined = true
	return s, nil
}

// readLoop uses the handshake's decoder, including any responses it buffered.
// The read loop worker has the connection and decoder associated with it
// new readers must be provided a new connection. Shutdown must close conn to unblock Decode.
func (s *clientSession) readLoop(conn net.Conn, decoder *json.Decoder, connectionDone chan struct{}) {
	defer s.workers.Done()
	defer s.disconnect(conn, connectionDone)
	// Finish delivering events on the backlog on reconnection
	if !s.deliverEvents(conn, connectionDone) {
		return
	}

	for {
		// Recieve response
		var response serverResponse
		if err := decoder.Decode(&response); err != nil {
			return
		}

		// Check if the client session is in a closing state, not connected, has the wrong connection or wrong session id
		s.mux.Lock()
		if s.closed || !s.connected || s.conn != conn || response.SessionID != s.id {
			s.mux.Unlock()
			return
		}

		var events []Event
		var err error
		switch response.Type {
		case ResCommit: // Commit message
			events, err = s.handleCommit(response)
			// Different cases for commits
			// Successful commit: events list contains EventCommit.
			// Commit that corrects a prediction: events list contains EventCommit (for state machine) followed by EventRollback (for spec view).
			// Duplicate commit: returns no events and no error.
			// Invalid commit, missing position, or state-processing failure: returns no events and an error.
		case ResReject: // Reject message
			events, err = s.handleReject(response)
			// Different cases for rejection
			// Rejection resolved: events list contains EventReject.
			// Rejection that corrects a prediction: events list contains EventReject (for state machine) followed by EventRollback (for spec view).
			// No matching pending command: returns no events and no error.
			// Invalid rejection or state-rebuilding failure: returns no events and an error.
		default:
			// ResSync belongs to Join. ResError and unknown types end this connection.
			err = fmt.Errorf("tempo: unexpected response type %d", response.Type)
		}
		if err == nil {
			s.eventBacklog = append(s.eventBacklog, events...)
		}
		s.mux.Unlock()
		if err != nil {
			return
		}

		if !s.deliverEvents(conn, connectionDone) {
			return
		}
	}
}

// deliverEvents is only called by readLoop.
// deliverEvents sends events from eventBacklog to the application one by one.
// It returns true when the backlog is empty, or false if the session is closed,
// the connection is disconnected or replaced, or shutdown interrupts delivery.
// Undelivered events are kept across reconnections. Leave discards them.
func (s *clientSession) deliverEvents(conn net.Conn, connectionDone <-chan struct{}) bool {
	for {
		s.mux.Lock()
		if s.closed || !s.connected || s.conn != conn {
			s.mux.Unlock()
			return false
		}
		if len(s.eventBacklog) == 0 {
			s.eventBacklog = nil
			s.mux.Unlock()
			return true
		}
		event := s.eventBacklog[0]
		s.mux.Unlock()
		select {
		case <-s.done:
			return false
		case <-connectionDone:
			return false
		case s.events <- event: // Sends event to application through events channel
		}
		s.mux.Lock()
		s.eventBacklog[0] = Event{}
		s.eventBacklog = s.eventBacklog[1:]
		s.mux.Unlock()
	}
}

// writeLoop sends queued requests in order using one JSON encoder. Its connection
// and queue belong to this connection only. Reconnecting starts a new writer.
// Closing the connection through leave or conn.Close unblocks encoder in sendSubmission
func (s *clientSession) writeLoop(conn net.Conn, requests <-chan clientRequest, connectionDone chan struct{}) {
	defer s.workers.Done()
	defer s.disconnect(conn, connectionDone)
	encoder := json.NewEncoder(conn)

	for {
		// Commands sent to the server who are waiting for a verdict have a retry deadline.

		// Find the earliest deadline of all events to schedule the next retry.
		s.mux.Lock()
		var earliest time.Time
		for _, command := range s.pending {
			if !command.retryAt.IsZero() && (earliest.IsZero() || command.retryAt.Before(earliest)) {
				earliest = command.retryAt
			}
		}
		s.mux.Unlock()

		// Creating the timer that wakes writer when earliest retry deadline arrives for one select iteration
		var timer *time.Timer
		var timeout <-chan time.Time
		if !earliest.IsZero() {
			timer = time.NewTimer(time.Until(earliest))
			timeout = timer.C
		}

		select {
		case <-s.done:
			if timer != nil {
				timer.Stop()
			}
			return
		case <-connectionDone:
			if timer != nil {
				timer.Stop()
			}
			return
		// Receive a request from application when it calls Submit()
		case request, ok := <-requests:
			if timer != nil {
				timer.Stop()
			}
			if !ok {
				return
			}
			// Artifical delay if set in client config
			if s.cfg.SubmissionDelay > 0 {
				delay := time.NewTimer(s.cfg.SubmissionDelay)
				select {
				case <-s.done:
					delay.Stop()
					return
				case <-connectionDone:
					delay.Stop()
					return
				case <-delay.C:
				}
			}
			if !s.sendSubmission(conn, encoder, request, false) {
				return
			}
		case <-timeout:
			// Finds all pending commands that have their timer at 0 and resend them.
			// Make a copy of the request on retry.
			s.mux.Lock()
			var retries []clientRequest
			for _, command := range s.pending {
				if !command.retryAt.IsZero() {
					retries = append(retries, clientRequest{Type: ReqSubmit, ClientID: s.cfg.ClientID,
						SessionID: s.id, CommandID: command.id, Command: append(Command(nil), command.command...)})
				}
			}
			s.mux.Unlock()
			for _, request := range retries {
				if !s.sendSubmission(conn, encoder, request, true) {
					return
				}
			}
		}
	}
}

// sendSubmission is called by writeLoop to send new or retried commands to the
// server. It skips resolved commands and updates the retry deadline after sending.
func (s *clientSession) sendSubmission(conn net.Conn, encoder *json.Encoder, request clientRequest, retry bool) bool {
	s.mux.Lock()
	if s.closed || !s.connected || s.conn != conn {
		s.mux.Unlock()
		return false
	}
	// Checks if pending command is still pending
	found := false
	for _, command := range s.pending {
		if command.id == request.CommandID {
			found = true
			break
		}
	}

	timeout := s.cfg.SubmissionTimeout
	s.mux.Unlock()
	if !found { // Pending command is removed
		return true
	}
	// Set a timer for how long sending the request can block for
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return false
	}
	if err := encoder.Encode(request); err != nil {
		return false
	}
	// Clear timer after success
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return false
	}

	s.mux.Lock()
	defer s.mux.Unlock()
	for i := range s.pending {
		command := &s.pending[i]
		if command.id != request.CommandID {
			continue
		}
		if !retry || command.retryDelay == 0 {
			command.retryDelay = timeout
		} else {
			// Exponential backoff with a cap of 4 seconds.
			capDelay := 4 * time.Second
			if timeout > capDelay {
				capDelay = timeout
			}
			if command.retryDelay >= capDelay/2 {
				command.retryDelay = capDelay
			} else {
				command.retryDelay *= 2
			}
		}
		command.retryAt = time.Now().Add(command.retryDelay)
		break
	}
	return true
}

// disconnect stops both workers for conn without discarding pending commands in case of reconnection
func (s *clientSession) disconnect(conn net.Conn, connectionDone chan struct{}) {
	s.mux.Lock()
	if s.conn == conn {
		if s.connected && !s.closed {
			log.Printf("tempo: client=%s room=%d disconnected", s.cfg.ClientID, s.id)
			s.logPending("disconnected")
		}
		s.connected = false
		if !s.closed && !s.cfg.DisableAutoReconnect {
			select {
			case s.reconnectWake <- struct{}{}:
			default:
			}
		}
	}
	select {
	case <-connectionDone: // Connection already closed don't do anything.
	default:
		close(connectionDone)
	}
	s.mux.Unlock()
	conn.Close()
}

// Submit predicts and queues a new command. A nil error means queued, not committed.
// Local validation failures remain pending until the server gives its verdict.
// Failed submissions do not consume sequence numbers or change the saved views.

// Submit:
//   → Adds command to pending queue
//   → Queue request in requestChan

// writeLoop:
//   → Take request from requestChan
//   → Send over TCP

// Server commit/rejection arrives:
//   → Resolve command and remove it from pending

func (s *clientSession) Submit(cmd Command) (CommandID, error) {
	s.mux.Lock()
	defer s.mux.Unlock()
	if s.closed {
		return CommandID{}, fmt.Errorf("tempo: session is closed")
	}
	if !s.connected {
		return CommandID{}, fmt.Errorf("tempo: session is disconnected")
	}
	// There is no space left in the request channel.
	if len(s.requestChan) >= cap(s.requestChan) {
		return CommandID{}, fmt.Errorf("tempo: request queue is full")
	}
	if s.nextSequence == 0 {
		return CommandID{}, fmt.Errorf("tempo: invalid command sequence")
	}

	// Failed predictions do not advance position or logical time. Use the last
	// committed metadata.

	// Find most recent pending command who's apply succeeded but not necessarily committed yet
	base := s.committedMeta
	for i := len(s.pending) - 1; i >= 0; i-- {
		if s.pending[i].predictionErr == nil {
			base = s.pending[i].provisionalMeta
			break
		}
	}
	// id, command and meta for new command being submitted is being formed
	id := CommandID{ClientID: s.cfg.ClientID, Sequence: s.nextSequence}
	command := append(Command(nil), cmd...)
	meta := Meta{
		Pos: base.Pos + 1, LogicalTime: base.LogicalTime + 1,
		ClientID: s.cfg.ClientID, UnixMillis: time.Now().UnixMilli(),
	}

	// Restore speculative state before applying speculative move.
	if err := s.state.Restore(s.speculativeSnapshot); err != nil {
		return CommandID{}, fmt.Errorf("tempo: restore speculative state: %w", err)
	}
	result, predictionErr := s.state.Apply(append(Command(nil), command...), meta)
	view := s.state.Snapshot()

	// Create Request to send to the server
	request := clientRequest{
		Type: ReqSubmit, ClientID: s.cfg.ClientID, SessionID: s.id,
		CommandID: id, Command: command,
	}
	select {
	case s.requestChan <- request:
		// Put command into pending
		s.pending = append(s.pending, pendingCommand{
			id: id, command: command, provisionalMeta: meta,
			predictedResult: append(Result(nil), result...), predictionErr: predictionErr,
		})
		s.speculativeSnapshot = view
		s.nextSequence++
		s.logPending("submitted")
		return id, nil
	default:
		// If adding request to the channel fails, we revert back before applying the speculative move
		if err := s.state.Restore(s.speculativeSnapshot); err != nil {
			return CommandID{}, fmt.Errorf("tempo: queue full; restore prediction: %w", err)
		}
		return CommandID{}, fmt.Errorf("tempo: request queue is full")
	}
}

// logPending prints unresolved commands and their local prediction results.
// The caller holds mux so the list matches the state at this point in time.
func (s *clientSession) logPending(stage string) {
	log.Printf("tempo: client=%s room=%d %s pending=%d", s.cfg.ClientID, s.id, stage, len(s.pending))
	for _, command := range s.pending {
		log.Printf("tempo: client=%s room=%d pending sequence=%d command=%q prediction_error=%v",
			s.cfg.ClientID, s.id, command.id.Sequence, []byte(command.command), command.predictionErr)
	}
}

// Disconnect closes only the socket, letting the workers detect the failure
// and use the normal automatic reconnect path.
func (s *clientSession) Disconnect() error {
	s.mux.Lock()
	if s.closed || !s.connected {
		s.mux.Unlock()
		return fmt.Errorf("tempo: session is not connected")
	}
	conn := s.conn
	s.mux.Unlock()
	return conn.Close()
}

// ID returns the server-assigned room ID, which is fixed during Join.
func (s *clientSession) ID() SessionID {
	return s.id
}

// View returns an independent copy of the speculative snapshot.
func (s *clientSession) View() []byte {
	s.mux.Lock()
	defer s.mux.Unlock()
	return append([]byte(nil), s.speculativeSnapshot...)
}

// CommittedView returns an independent copy of the committed snapshot.
func (s *clientSession) CommittedView() []byte {
	s.mux.Lock()
	defer s.mux.Unlock()
	return append([]byte(nil), s.committedSnapshot...)
}

// Events returns channel of events for the application.
func (s *clientSession) Events() <-chan Event {
	return s.events
}

// handleCommit incorporates one authoritative commit. Caller holds mux.
// A gap or application inconsistency disconnects the reader; Reconnect must
// synchronize before it can process further commits.
func (s *clientSession) handleCommit(message serverResponse) ([]Event, error) {
	// Check if message is well formed.
	if message.Meta.Pos == 0 || message.CommandID.Sequence == 0 ||
		message.CommandID.ClientID == "" || message.Meta.ClientID != message.CommandID.ClientID {
		return nil, fmt.Errorf("tempo: invalid commit metadata")
	}
	// The snapshot may already contain this commit even though its original
	// reply was lost. Resolve a matching retry without applying it a second time.
	if message.Meta.Pos <= s.committedMeta.Pos {
		for i, command := range s.pending {
			if command.id != message.CommandID {
				continue
			}
			if !bytes.Equal(command.command, message.Command) || message.Meta.LogicalTime > s.committedMeta.LogicalTime {
				return nil, fmt.Errorf("tempo: inconsistent retried commit")
			}
			pending := append([]pendingCommand(nil), s.pending[:i]...)
			pending = append(pending, s.pending[i+1:]...)
			view, predictions, err := s.rebuildSpeculativeState(s.committedSnapshot, s.committedMeta, pending)
			if err != nil {
				return nil, err
			}
			rollback := !bytes.Equal(view, s.speculativeSnapshot)
			s.pending, s.speculativeSnapshot = predictions, view
			events := []Event{{Type: EventCommit, CommandID: message.CommandID, Meta: message.Meta,
				Command: append(Command(nil), message.Command...), Result: append(Result(nil), message.Result...)}}
			if rollback {
				events = append(events, Event{Type: EventRollback})
			}
			return events, nil
		}
		return nil, nil
	}
	// Makes sure the pos is 1 more than the previous comitted pos.
	if message.Meta.Pos != s.committedMeta.Pos+1 || message.Meta.LogicalTime <= s.committedMeta.LogicalTime {
		return nil, fmt.Errorf("tempo: commit out of order; synchronization required")
	}

	// Copy pending list
	pending := append([]pendingCommand(nil), s.pending...)
	// Records if the server commit message is found in the client pending list
	matched := false
	for i, command := range pending {
		if command.id == message.CommandID {
			if !bytes.Equal(command.command, message.Command) {
				return nil, fmt.Errorf("tempo: committed command differs from submission")
			}
			pending = append(pending[:i], pending[i+1:]...)
			matched = true
			break
		}
	}

	// We undo speculative commands to only committed commands
	if err := s.state.Restore(s.committedSnapshot); err != nil {
		return nil, fmt.Errorf("tempo: restore committed state: %w", err)
	}
	// Apply the command we have gotten approval for
	result, err := s.state.Apply(message.Command, message.Meta)
	if err != nil || !bytes.Equal(result, message.Result) {
		// On failure revert back to speculative state
		s.state.Restore(s.speculativeSnapshot)
		return nil, fmt.Errorf("tempo: cannot reproduce server commit at position %d", message.Meta.Pos)
	}
	// On success capture the state
	snapshot := s.state.Snapshot()
	view, predictions, err := s.rebuildSpeculativeState(snapshot, message.Meta, pending) // WARNING. THIS ASSUMES THAT THE PENDING MOVES ARE STILL VALID AFTER COMMIT. PENDING MOVES DONT GET REMOVED
	if err != nil {
		s.state.Restore(s.speculativeSnapshot)
		return nil, err
	}
	rollback := (matched || len(s.pending) > 0) && !bytes.Equal(view, s.speculativeSnapshot)
	s.committedSnapshot = snapshot
	s.committedMeta = message.Meta
	s.speculativeSnapshot = view
	s.pending = predictions

	events := []Event{{
		Type: EventCommit, CommandID: message.CommandID, Meta: message.Meta,
		Command: append(Command(nil), message.Command...),
		Result:  append(Result(nil), message.Result...),
	}}
	if rollback {
		events = append(events, Event{Type: EventRollback})
	}
	return events, nil
}

// handleReject removes only the matching local submission. Caller holds mux.
func (s *clientSession) handleReject(message serverResponse) ([]Event, error) {
	if message.CommandID.ClientID != s.cfg.ClientID || message.CommandID.Sequence == 0 || message.Error == "" {
		return nil, fmt.Errorf("tempo: invalid rejection")
	}
	for i, command := range s.pending {
		if command.id != message.CommandID {
			continue
		}
		pending := append([]pendingCommand(nil), s.pending[:i]...)
		pending = append(pending, s.pending[i+1:]...)
		view, predictions, err := s.rebuildSpeculativeState(s.committedSnapshot, s.committedMeta, pending)
		if err != nil {
			return nil, err
		}
		rollback := !bytes.Equal(view, s.speculativeSnapshot)
		s.pending = predictions
		s.speculativeSnapshot = view
		events := []Event{{
			Type: EventReject, CommandID: command.id,
			Command: append(Command(nil), command.command...),
			Err:     fmt.Errorf("%s", message.Error),
		}}
		if rollback {
			events = append(events, Event{Type: EventRollback})
		}
		return events, nil
	}
	return nil, nil // Duplicate or otherwise already resolved rejection.
}

// rebuildSpeculativeState predicts unresolved commands on top of confirmed state.
// Caller holds mux. It returns new values without publishing them. Failed local
// predictions remain pending, and only successful predictions advance metadata.
// EventRollback has only Type set and follows the commit/rejection that caused it.
func (s *clientSession) rebuildSpeculativeState(snapshot []byte, meta Meta, pending []pendingCommand) ([]byte, []pendingCommand, error) {
	if err := s.state.Restore(snapshot); err != nil {
		return nil, nil, fmt.Errorf("tempo: restore prediction base: %w", err)
	}
	predictions := append([]pendingCommand(nil), pending...)
	for i := range predictions {
		command := &predictions[i]
		// Recalculate ordering but keep the original prediction timestamp.
		command.provisionalMeta.Pos = meta.Pos + 1
		command.provisionalMeta.LogicalTime = meta.LogicalTime + 1
		result, err := s.state.Apply(command.command, command.provisionalMeta)
		command.predictedResult = append(Result(nil), result...)
		command.predictionErr = err
		if err == nil {
			meta = command.provisionalMeta
		}
	}
	return s.state.Snapshot(), predictions, nil
}

// Reconnect replaces the connection, synchronizes state, and queues unresolved
// submissions with their original identities. Leave permanently disables it.
func (s *clientSession) Reconnect() error {
	return s.reconnect(false)
}

// Background attempts skip a connection already restored by a manual Reconnect.
func (s *clientSession) reconnect(onlyIfDisconnected bool) error {
	s.reconnectMux.Lock()
	defer s.reconnectMux.Unlock()

	s.mux.Lock()
	if s.closed {
		s.mux.Unlock()
		return fmt.Errorf("tempo: session is closed")
	}

	// Skip the automatic recovery if the connection has been reforged
	if onlyIfDisconnected && s.connected {
		s.mux.Unlock()
		return nil
	}

	s.connected = false
	oldConn, oldDone := s.conn, s.connectionDone
	ctx, cancel := context.WithCancel(context.Background())
	s.reconnectCancel = cancel
	s.mux.Unlock()
	defer func() {
		cancel()
		s.mux.Lock()
		s.reconnectCancel = nil
		s.reconnectingConn = nil
		s.mux.Unlock()
	}()

	s.disconnect(oldConn, oldDone)
	// Old readers must finish before installing a snapshot or starting new workers.
	s.workers.Wait()
	dialer := net.Dialer{Timeout: reconnectTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", s.cfg.ServerAddr)
	if err != nil {
		return fmt.Errorf("tempo: reconnect: %w", err)
	}
	installed := false
	defer func() {
		if !installed {
			conn.Close()
		}
	}()
	s.mux.Lock()
	if s.closed {
		s.mux.Unlock()
		return fmt.Errorf("tempo: session is closed")
	}
	s.reconnectingConn = conn
	s.mux.Unlock()

	if err := conn.SetDeadline(time.Now().Add(reconnectTimeout)); err != nil {
		return err
	}
	request := clientRequest{Type: ReqJoin, ClientID: s.cfg.ClientID, SessionID: s.id}
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return fmt.Errorf("tempo: send reconnect request: %w", err)
	}
	decoder := json.NewDecoder(conn)
	var response serverResponse
	if err := decoder.Decode(&response); err != nil {
		return fmt.Errorf("tempo: read reconnect state: %w", err)
	}
	if response.Type == ResError {
		return fmt.Errorf("tempo: reconnect rejected: %s", response.Error)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return err
	}

	s.mux.Lock()
	defer s.mux.Unlock()
	if s.closed {
		return fmt.Errorf("tempo: session is closed")
	}
	events, err := s.restoreSynchronization(response)
	if err != nil {
		return err
	}
	// Reserve enough space for every retry before new submissions can be queued.
	capacity := 64
	if len(s.pending) > capacity {
		capacity = len(s.pending)
	}
	requests := make(chan clientRequest, capacity)
	for _, command := range s.pending {
		requests <- clientRequest{
			Type: ReqSubmit, ClientID: s.cfg.ClientID, SessionID: s.id,
			CommandID: command.id, Command: append(Command(nil), command.command...),
		}
	}
	connectionDone := make(chan struct{})
	s.conn, s.decoder = conn, decoder
	s.requestChan, s.connectionDone = requests, connectionDone
	s.connected = true
	s.reconnectingConn = nil
	s.eventBacklog = append(s.eventBacklog, events...)
	s.logPending("reconnected and synchronized")
	s.workers.Add(2)
	go s.readLoop(conn, decoder, connectionDone)
	go s.writeLoop(conn, requests, connectionDone)
	installed = true
	return nil
}

// restoreSynchronization reconciles pending commands against durable outcomes.
// Caller holds mux and has stopped the old workers. A failed sync preserves the
// saved views and pending list so another reconnect attempt can retry safely.
func (s *clientSession) restoreSynchronization(response serverResponse) ([]Event, error) {
	if response.Type != ResSync || response.SessionID != s.id ||
		response.Position < s.committedMeta.Pos || response.LogicalTime < s.committedMeta.LogicalTime ||
		(response.Position == 0) != (response.LogicalTime == 0) {
		return nil, fmt.Errorf("tempo: invalid reconnect synchronization")
	}
	// The current server omits sequence history and outcomes from ResSync. In
	// that case retain every pending command for retry; duplicate verdicts resolve
	// them without reapplying commits already included in the snapshot.
	outcomes := make(map[CommandID]commandOutcome, len(response.Outcomes))
	for _, outcome := range response.Outcomes {
		id := outcome.CommandID
		if id.ClientID != s.cfg.ClientID || id.Sequence == 0 || id.Sequence >= response.NextSequence {
			return nil, fmt.Errorf("tempo: invalid synchronized command identity")
		}
		if _, exists := outcomes[id]; exists {
			return nil, fmt.Errorf("tempo: duplicate synchronized outcome")
		}
		if outcome.Accepted {
			if outcome.Meta.Pos == 0 || outcome.Meta.Pos > response.Position ||
				outcome.Meta.LogicalTime == 0 || outcome.Meta.LogicalTime > response.LogicalTime ||
				outcome.Meta.ClientID != id.ClientID || outcome.Error != "" {
				return nil, fmt.Errorf("tempo: invalid synchronized commit")
			}
		} else if outcome.Error == "" {
			return nil, fmt.Errorf("tempo: missing synchronized rejection reason")
		}
		outcomes[id] = outcome
	}
	next := s.nextSequence
	if response.NextSequence > next {
		next = response.NextSequence
	}
	var pending []pendingCommand
	var events []Event
	for _, command := range s.pending {
		if command.id.Sequence >= next {
			next = command.id.Sequence + 1
		}
		outcome, resolved := outcomes[command.id]
		if !resolved {
			if command.id.Sequence < response.NextSequence {
				return nil, fmt.Errorf("tempo: missing outcome for processed command")
			}
			pending = append(pending, command)
			continue
		}
		event := Event{CommandID: command.id, Command: append(Command(nil), command.command...)}
		if outcome.Accepted {
			event.Type, event.Meta = EventCommit, outcome.Meta
			event.Result = append(Result(nil), outcome.Result...)
		} else {
			event.Type, event.Err = EventReject, errors.New(outcome.Error)
		}
		events = append(events, event)
	}
	meta := Meta{Pos: response.Position, LogicalTime: response.LogicalTime}
	view, predictions, err := s.rebuildSpeculativeState(response.Snapshot, meta, pending)
	if err != nil {
		return nil, err
	}
	if len(s.pending) > 0 && !bytes.Equal(view, s.speculativeSnapshot) {
		events = append(events, Event{Type: EventRollback})
	}
	s.committedSnapshot = append([]byte(nil), response.Snapshot...)
	s.committedMeta = meta
	s.speculativeSnapshot, s.pending = view, predictions
	for i := range s.pending {
		s.pending[i].retryAt = time.Time{}
		s.pending[i].retryDelay = 0
	}
	s.nextSequence = next
	return events, nil
}

// Leave permanently closes this client session, including any reconnect attempt.
// It preserves the server's room and never waits for application event consumption.
// Concurrent and repeated calls wait for the same cleanup and return the same error.
func (s *clientSession) Leave() error {
	s.mux.Lock()
	if s.closed {
		finished := s.leaveDone
		s.mux.Unlock()
		<-finished
		return s.leaveErr
	}
	s.closed, s.connected = true, false
	close(s.done)
	cancel := s.reconnectCancel
	conn, joining := s.conn, s.reconnectingConn
	s.mux.Unlock()
	if cancel != nil {
		cancel()
	}
	var closeErr error
	for _, connection := range []net.Conn{conn, joining} {
		if connection != nil {
			if err := connection.Close(); err != nil && !errors.Is(err, net.ErrClosed) && closeErr == nil {
				closeErr = err
			}
		}
	}
	// No reconnect can add workers after observing closed. Wait for an in-flight
	// handshake to unwind before waiting for workers and closing their event channel.
	s.reconnectMux.Lock()
	s.workers.Wait()

	// Release the mutex so that the recovery worker can exit and wait for it
	s.reconnectMux.Unlock()
	<-s.reconnectDone

	s.mux.Lock()
	s.eventBacklog = nil
	s.mux.Unlock()
	close(s.events)
	s.leaveErr = closeErr
	close(s.leaveDone)
	return closeErr
}
