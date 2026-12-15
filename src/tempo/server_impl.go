// This file contains the implementation of the Sequencer, with a sequencer
// managing many rooms. The application supplies the StateMachineFactory used
// to create the sessions states, but the server itself manages sessions, ordering
// and validation, WAL, and broadcasting of commits/rejects.

package tempo

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// The sequencer manages client connections, sessions, and the WAL
type sequencer struct {
	// Accepts client connections and creates application state
	listener net.Listener        // Accepts incoming TCP connections.
	factory  StateMachineFactory // Creates independent application state for each session.

	// Map of sessions and ID allocations that are safeguarded by the mux
	mux           sync.Mutex                   // Protects the session map and ID counter.
	sessions      map[SessionID]*serverSession // Maps session IDs to their server-side state.
	nextSessionID SessionID                    // Next session ID to allocate.

	// Durable storage with its own mutex that protects its access
	wal    *writeAheadLog // Persists session creation and command records.
	walDir string         // Directory containing the WAL and checkpoint.

	// Automatic checkpoint scheduling, independent of session locks.
	checkpointMux         sync.Mutex    // Protects the verdict counter.
	checkpointEvery       uint64        // Checkpoint after every checkpointEvery verdicts
	checkpointCount       uint64        // Number of new verdicts since last checkpoint
	checkpointRequests    chan struct{} // Channel that signals background worker to save checkpoint
	checkpointStop        chan struct{} // Stops the checkpoint worker at shutdown.
	checkpointDone        chan struct{} // Signals checkpoint worker completion.
	checkpointTestBarrier func(string)  // Optional crash-test hook; set before checkpoint saves start.

	// Set of active connections, protected by mux, and accept-loop completion
	connections map[*serverConnection]struct{} // Acts as a set to see which connections exist
	acceptDone  chan struct{}                  // Signals that the accept loop has exited and no new connections can arrive

	// Coordination of the sequencer shutdown that's protected by closeMux
	closeMux sync.Mutex // Serializes server Close calls.
	closed   bool       // Records whether shutdown has started.
}

// A serverSession stores one session's committed state, ordering, and client tracking
type serverSession struct {
	// Session identity and application state
	mux   sync.Mutex   // Protects session's state
	id    SessionID    // Session's ID
	state StateMachine // Holds committed application state

	// Authoritative command ordering
	nextPos     uint64 // Where the next committed command will be assigned
	logicalTime uint64 // Logical time of the last committed command

	// Mapping of connections and submissions
	clients      map[ClientID]*serverConnection // Session's active connections
	nextSequence map[ClientID]uint64            // Next expected sequence per client (if absent, we default to 1)
	verdicts     map[CommandID]commandVerdict   // Storage of what the sequencer has already approved.
}

// A serverConnection holds a client's TCP connection and response delivery
type serverConnection struct {
	// Client connection, identity, and session
	conn      net.Conn  // Server-client TCP connection
	clientID  ClientID  // Client identity (persists with reconnections)
	sessionID SessionID // Client's current session (0 if it hasn't joined a session)

	// Outgoing messages (server -> client) and worker signals
	responseChan chan serverResponse // Responses waiting to be sent
	done         chan struct{}       // If closed, signals connection shutdown
	finished     chan struct{}       // Closed when both reader and writer exit

	// Connection shutdown
	closeMux sync.Mutex // Protects the closed flag and prevents repeated cleanup
	closed   bool       // Records whether connection shutdown has started
}

// Signals shutdown and closes TCP connection
func (c *serverConnection) close() {
	c.closeMux.Lock()
	defer c.closeMux.Unlock()

	// Repeated calls to close() simply return
	if c.closed {
		return
	}

	c.closed = true
	close(c.done)
	c.conn.Close()
}

// Sequencer removes a disconnected client's session entry unless
// a newer connection has replaced it --> Only for cleanup
func (s *sequencer) removeClient(c *serverConnection) {
	// This TCP connection disconnected before joining a session
	if c.sessionID == 0 {
		return
	}

	// Find the session under the mux's protection
	s.mux.Lock()
	session := s.sessions[c.sessionID]
	s.mux.Unlock()

	// Nonexistent session
	if session == nil {
		return
	}

	session.mux.Lock()
	defer session.mux.Unlock()

	// Only remove the connection if the entry still points
	// to the same connection, since the client may have reconnected
	// and may point to a newer connection, which we don't want to remove
	if session.clients[c.clientID] == c {
		delete(session.clients, c.clientID)
	}
}

// A commandVerdict stores a command's outcome so retries can easily be dealt with
type commandVerdict struct {
	command Command // Original command's copy which is used for retry validation
	meta    Meta    // Metadata used to evaluate the command
	result  Result  // Application result for an accepted command
	err     error   // Rejection reason --> nil if accepted
}

// TCP address that the server is listening on
func (s *sequencer) Addr() string {
	return s.listener.Addr().String()
}

// Accepts connections and starts a reader and a writer for each client
// through readRequests & writeResponses goroutines
func (s *sequencer) acceptLoop() {
	// Closes acceptDone channel, indicating the accept loop has stopped
	// and that no more connections will be registered
	defer close(s.acceptDone)

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		// Creates a new serverConnection with the requesting client
		client := &serverConnection{
			conn:         conn,
			responseChan: make(chan serverResponse, 64),
			done:         make(chan struct{}),
			finished:     make(chan struct{}),
		}

		// Adds the client to the server's map of connections
		s.mux.Lock()
		s.connections[client] = struct{}{}
		s.mux.Unlock()

		go func(c *serverConnection) {
			// Receives a completion signal from the readRequests
			// and writeResponses goroutines
			workerDone := make(chan struct{}, 2)

			go c.readRequests(s, workerDone)
			go c.writeResponses(workerDone)

			// Wait for both workers to be complete
			<-workerDone
			<-workerDone

			// Stop tracking the client and mark it as finished
			// once the workers and supporting cleanup is complete
			s.mux.Lock()
			delete(s.connections, c)
			close(c.finished)
			s.mux.Unlock()
		}(client)
	}
}

// readRequests decodes client requests and dispatches server operations
func (c *serverConnection) readRequests(s *sequencer, workerDone chan<- struct{}) {
	// Close connection, remove the session's registration, and signal completion
	defer func() {
		c.close()
		s.removeClient(c)
		workerDone <- struct{}{}
	}()

	// Use a decoder to read JSON requests from TCP
	decoder := json.NewDecoder(c.conn)

	for {
		var req clientRequest
		if err := decoder.Decode(&req); err != nil {
			return
		}

		// Client not provided in request
		if req.ClientID == "" {
			return
		}

		// Record the initial identity but reject an identity change
		if c.clientID == "" {
			c.clientID = req.ClientID
		} else if req.ClientID != c.clientID {
			return
		}

		// Can't create/join session if connection is already in a session
		if c.sessionID != 0 && (req.Type == ReqCreate || req.Type == ReqJoin) {
			return
		}

		switch req.Type {
		case ReqCreate:
			// Create and persist a new session
			session, err := s.createSession(c)
			if err != nil {
				return
			}

			// Queue initial state and store the client in the session's client map
			session.mux.Lock()
			err = s.synchronizeClient(session, c)
			session.mux.Unlock()

			if err != nil {
				return
			}
		case ReqJoin:
			// Join an existing session and synchronize its committed state
			if err := s.joinSession(c, req.SessionID); err != nil {
				// Queues an error message for the client explaining why the
				// join failed, allowing the client to join another room unless
				// the queueing itself fails
				if queueErr := c.queueResponse(serverResponse{
					Type:      ResError,
					SessionID: req.SessionID,
					Error:     err.Error(),
				}); queueErr != nil {
					return
				}
				continue
			}
		case ReqSubmit:
			// Process the command, with handleSubmit queueing the commit/rejection
			err := s.handleSubmit(c, submitRequest{
				SessionID: req.SessionID,
				CommandID: req.CommandID,
				Command:   req.Command,
			})

			if err != nil {
				return
			}
		default:
			return
		}
	}
}

// queueResponse queues a response back to the client
func (c *serverConnection) queueResponse(response serverResponse) error {
	// If the connection has been shutdown, then there's no queueing
	select {
	case <-c.done:
		return errors.New("Connection closed")
	default:
	}

	select {
	case c.responseChan <- response:
		return nil
	default:
		// Disconnect a slow client rather than block session processing
		c.close()
		return errors.New("Full response queue")
	}
}

// writeResponses sends the queued JSON responses in responseChan to the client
// until a write failure or connection shutdown
func (c *serverConnection) writeResponses(workerDone chan<- struct{}) {
	// Close connection and signal worker completion
	defer func() {
		c.close()
		workerDone <- struct{}{}
	}()

	// Use an encoder to write JSON responses through TCP
	encoder := json.NewEncoder(c.conn)

	for {
		select {
		case <-c.done:
			return

		case response := <-c.responseChan:
			// Encode and write 1 response through TCP to client
			if err := encoder.Encode(response); err != nil {
				return
			}
		}
	}
}

// A submitRequest identifies a command submitted to a session
type submitRequest struct {
	SessionID SessionID // Session receiving the command
	CommandID CommandID // Client identity and sequence number
	Command   Command   // Serialized application action
}

// StartSequencer restores the durable state (WAL) and begins accepting client connections
func StartSequencer(cfg ServerConfig, newStateMachine StateMachineFactory) (Sequencer, error) {
	// The application didn't pass in a StateMachine factory
	if newStateMachine == nil {
		return nil, errors.New("Missing state machine factory")
	}

	// Create a new WAL or open the existing WAL history
	wal, err := openWAL(cfg.WALDir)
	if err != nil {
		return nil, err
	}

	// Bind the TCP listening address
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		wal.close()
		return nil, err
	}

	// Initialize the sequencer
	s := &sequencer{
		listener:           listener,
		wal:                wal,
		walDir:             cfg.WALDir,
		factory:            newStateMachine,
		sessions:           make(map[SessionID]*serverSession),
		nextSessionID:      1,
		connections:        make(map[*serverConnection]struct{}),
		acceptDone:         make(chan struct{}),
		checkpointEvery:    cfg.CheckpointEvery,
		checkpointRequests: make(chan struct{}, 1),
		checkpointStop:     make(chan struct{}),
		checkpointDone:     make(chan struct{}),
	}

	// Rebuild rooms, committed state, and request outcomes prior to
	// processing clients --> Only used for post-crash recovery
	if err := s.recoverSessions(); err != nil {
		wal.close()
		listener.Close()
		return nil, err
	}

	// Start accepting connections in the background
	if s.checkpointEvery > 0 {
		go s.checkpointLoop()
	} else {
		close(s.checkpointDone)
	}
	go s.acceptLoop()
	return s, nil
}

// createSession creates and durably records a room with independent application state.
// The caller must synchronize and register the creating client afterward.
func (s *sequencer) createSession(client *serverConnection) (*serverSession, error) {
	// Client needs to be valid to create a new session
	if client == nil || client.clientID == "" {
		return nil, errors.New("Missing client identity")
	}

	// Create a fresh application state unique to the session
	state := s.factory()
	if state == nil {
		return nil, errors.New("Factory returned nil")
	}

	// Safeguard the session ID allocation and session map changes
	s.mux.Lock()
	defer s.mux.Unlock()

	id := s.nextSessionID
	s.nextSessionID++

	// Create a new server session with client/request tracking
	session := &serverSession{
		id:           id,
		state:        state,
		nextPos:      1,
		logicalTime:  0,
		clients:      make(map[ClientID]*serverConnection),
		nextSequence: make(map[ClientID]uint64),
		verdicts:     make(map[CommandID]commandVerdict),
	}

	// Persist the session in stable storage before making the session
	// available to other requests
	if err := s.wal.appendRecord(walRecord{
		Kind:      "create_session",
		SessionID: id,
	}); err != nil {
		return nil, err
	}

	// Add the new session to the sequencer's map
	s.sessions[id] = session

	return session, nil
}

// joinSession finds an existing room and synchronizes the joining client
// while holding the room's mutex.
func (s *sequencer) joinSession(client *serverConnection, id SessionID) error {
	// Client needs to be valid to join a session
	if client == nil || client.clientID == "" {
		return errors.New("Missing client identity")
	}

	s.mux.Lock()
	session, exists := s.sessions[id]
	s.mux.Unlock()

	// Verify that the session actually exists
	if !exists {
		return errors.New("Session not found")
	}

	session.mux.Lock()
	defer session.mux.Unlock()

	// Synchronize the new client to the committed state of the session
	return s.synchronizeClient(session, client)
}

// synchronizeClient queues committed state and registers the connection for future updates,
// closing any previous connection with the same ClientID. Caller must hold session.mux.
func (s *sequencer) synchronizeClient(session *serverSession, client *serverConnection) error {
	// Find the client's next expected sequence, with new clients
	// starting at 1
	next := session.nextSequence[client.clientID]
	if next == 0 {
		next++
	}

	// Collect the client's saved outcomes to resolve any pending
	// commands during a reconnection
	var outcomes []commandOutcome
	for id, verdict := range session.verdicts {
		// Only want this client's commands
		if id.ClientID != client.clientID {
			continue
		}

		// Copy the saved outcome, which will be sent in the sync response
		outcome := commandOutcome{
			CommandID: id,
			Accepted:  verdict.err == nil,
			Meta:      verdict.meta,
			Result:    append(Result(nil), verdict.result...),
		}

		if verdict.err != nil {
			outcome.Error = verdict.err.Error()
		}

		outcomes = append(outcomes, outcome)
	}

	// Capture the committed state and request history, with the
	// snapshot and command outcomes reflecting the exact same time
	// in the session's history
	response := serverResponse{
		Type:         ResSync,
		SessionID:    session.id,
		Snapshot:     session.state.Snapshot(),
		Position:     session.nextPos - 1,
		LogicalTime:  session.logicalTime,
		NextSequence: next,
		Outcomes:     outcomes,
	}

	// Queue synchronization prior to registering for future commits
	// so that the client will start at the same point before later updates
	if err := client.queueResponse(response); err != nil {
		return err
	}

	// Register the new connection and then close any previous connection
	// associated to the same client (needed in case of reconnections)
	old := session.clients[client.clientID]
	client.sessionID = session.id
	session.clients[client.clientID] = client

	if old != nil && old != client {
		old.close()
	}

	return nil
}

// handleSubmit returns saved outcomes for retries through commandVerdict and resolves
// new commands durably
func (s *sequencer) handleSubmit(client *serverConnection, request submitRequest) error {
	// Verify that the session, client, and sequence are all valid
	if client.sessionID == 0 || request.SessionID != client.sessionID {
		return errors.New("Client hasn't joined room")
	} else if request.CommandID.ClientID != client.clientID {
		return errors.New("Command-Client mismatch")
	} else if request.CommandID.Sequence == 0 {
		return errors.New("Command sequence starts at 1")
	}

	s.mux.Lock()
	session, exists := s.sessions[request.SessionID]
	s.mux.Unlock()

	// Make sure the session exists
	if !exists {
		return errors.New("Session not found")
	}

	session.mux.Lock()
	defer session.mux.Unlock()

	// Reject requests from an old connection that got replaced
	// during reconnection
	if session.clients[client.clientID] != client {
		return errors.New("Connection no longer active")
	}

	// If the verdict already exists, simply return its outcome rather
	// than re-executing the command again
	if verdict, exists := session.verdicts[request.CommandID]; exists {
		if !bytes.Equal(verdict.command, request.Command) {
			return errors.New("command ID reused with different command")
		}

		response := serverResponse{
			Type:      ResCommit,
			SessionID: session.id,
			CommandID: request.CommandID,
			Command:   verdict.command,
			Meta:      verdict.meta,
			Result:    verdict.result,
		}

		// If the original command was rejected, use a rejection response
		if verdict.err != nil {
			response.Type = ResReject
			response.Error = verdict.err.Error()
		}

		return client.queueResponse(response)
	}

	// Find the client's next expected sequence, with new clients
	// starting at 1
	expected := session.nextSequence[client.clientID]
	if expected == 0 {
		expected++
	}

	// Need commands to appear in order
	if request.CommandID.Sequence != expected {
		return errors.New("Unexpected command sequence")
	}

	// Set the command's proposed position, logical time, and client ID
	meta := Meta{
		Pos:         session.nextPos,
		LogicalTime: session.logicalTime + 1,
		UnixMillis:  time.Now().UnixMilli(),
		ClientID:    client.clientID,
	}

	// Evaluate the proposed command on a separate state machine without modifying
	// the authoritative application state
	candidate, result, rejection, err := s.evaluateCommand(session, request.Command, meta)
	if err != nil {
		return err // Indicates an internal failure and not a rejection
	}

	if rejection != nil {
		// Persist the rejection to stable storage so that future retries
		// receive the same outcome after a restart
		if err := s.wal.appendRecord(walRecord{
			Kind:      "reject",
			SessionID: session.id,
			CommandID: request.CommandID,
			Command:   request.Command,
			Meta:      meta,
			Error:     rejection.Error(),
		}); err != nil {
			return err
		}

		// Store the rejection for quick access and update the next
		// expected sequence
		session.verdicts[request.CommandID] = commandVerdict{
			command: append(Command(nil), request.Command...),
			meta:    meta,
			err:     errors.New(rejection.Error()),
		}
		session.nextSequence[client.clientID] = expected + 1
		s.requestCheckpoint()

		// Send the client a rejection message so it can update its
		// speculative view
		return client.queueResponse(serverResponse{
			Type:      ResReject,
			SessionID: session.id,
			CommandID: request.CommandID,
			Error:     rejection.Error(),
		})
	}

	// Since the command was accepted, persist it in stable storage, install the
	// candidate state, and broadcast the commit to all clients in the session
	if err := s.commitCommand(session, request, meta, candidate, result); err != nil {
		return err
	}

	// Increment the client's next expected sequence number
	session.nextSequence[client.clientID] = expected + 1
	s.requestCheckpoint()
	return nil
}

// evaluateCommand tries a command on a separate, non-authoritative state machine, returning
// an application rejection separately from an internal error for ease of understanding for client
func (s *sequencer) evaluateCommand(session *serverSession, cmd Command, meta Meta) (candidate StateMachine, result Result, rejection error, err error) {
	// Create an independent application state machine
	candidate = s.factory()
	if candidate == nil {
		return nil, nil, nil, errors.New("Nil factory")
	}

	// Copy the room's committed state into the candidate state machine
	if err := candidate.Restore(session.state.Snapshot()); err != nil {
		return nil, nil, nil, err
	}

	// Validate and apply the command (authoritative state still unchanged)
	result, rejection = candidate.Apply(cmd, meta)
	if rejection != nil {
		return nil, nil, rejection, nil
	}

	return candidate, result, nil, nil
}

// commitCommand persists an accepted command to stable storage, setting the candidate state
// machine to be the authoritative state machine, and broadcasting the commit to the session's clients
func (s *sequencer) commitCommand(session *serverSession, request submitRequest, meta Meta, candidate StateMachine, result Result) error {
	// Append the command to the WAL and flush to stable storage prior
	// to changing the state or broadcasting commits
	if err := s.wal.appendRecord(walRecord{
		Kind:      "commit",
		SessionID: session.id,
		CommandID: request.CommandID,
		Command:   request.Command,
		Meta:      meta,
	}); err != nil {
		return err
	}

	// Set the candidate state to be the new authoritative state and
	// increment the room's committed counters
	session.state = candidate
	session.nextPos = meta.Pos + 1
	session.logicalTime = meta.LogicalTime

	// Prevent retries from reexecuting commmitted commands by caching
	// the commandVerdict
	session.verdicts[request.CommandID] = commandVerdict{
		command: append(Command(nil), request.Command...),
		meta:    meta,
		result:  append(Result(nil), result...),
	}

	// Broadcast the committed command to every connected client in the session
	s.broadcastCommit(session, request.Command, request.CommandID, meta, result)

	return nil
}

// broadcastCommit queues a committed command for all connected clients in the session.
func (s *sequencer) broadcastCommit(session *serverSession, cmd Command, id CommandID, meta Meta, result Result) {
	response := serverResponse{
		Type:      ResCommit,
		SessionID: session.id,
		CommandID: id,
		Command:   append(Command(nil), cmd...),
		Meta:      meta,
		Result:    append(Result(nil), result...),
	}

	// Queue the response for each client and let each client's
	// writer handle the TCP delivery
	for _, client := range session.clients {
		if err := client.queueResponse(response); err != nil {
			client.close()
		}
	}
}

// A walRecord stores either the creation of a room or the outcome of
// a command for post-crash recovery
type walRecord struct {
	// Type of record and specific session
	Kind      string    // "create_session", "commit", or "reject"
	SessionID SessionID // Session that the walRecord belongs to

	// Command details (not used for "create_session")
	CommandID CommandID // Command submission identity
	Command   Command   // Application action
	Meta      Meta      // Original metadata during evaluation
	Error     string    // Rejection reason (not used for "commit")
}

// walFile permits deterministic storage-error injection without changing public APIs.
type walFile interface {
	io.Reader
	io.Writer
	io.Seeker
	Sync() error
	Truncate(int64) error
	Close() error
}

// writeAheadLog persists records and replays them during recovery.
type writeAheadLog struct {
	mux         sync.Mutex              // Protects file operations and the failure field
	file        walFile                 // WAL file
	failure     error                   // First write/sync failure, blocks future appends
	testBarrier func(string, walRecord) // Optional internal fault barrier; set before serving requests.
}

// openWAL opens/creates the WAL without erasing any existing history
func openWAL(dir string) (*writeAheadLog, error) {
	// Creates the storage directory with any necessary parent directories
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	// Build the WAL file path
	path := filepath.Join(dir, "commands.wal")

	// Allow reads for recovery and append any new writes at the end
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)

	if err != nil {
		return nil, err
	}

	// Keep the file open for future appends, recovery, and future shutdown
	return &writeAheadLog{file: file}, nil
}

// appendRecord appends 1 record to the WAL and makes it durable before
// returning success and allowing commit broadcasts
func (w *writeAheadLog) appendRecord(record walRecord) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}

	// Limit record size to 1 MiB.
	if len(payload) > 1<<20 {
		return errors.New("WAL record too large")
	}

	data := make([]byte, 4+len(payload))

	// First four bytes hold the JSON length.
	// Remaining bytes hold the JSON itself.
	binary.BigEndian.PutUint32(data[:4], uint32(len(payload)))
	copy(data[4:], payload)

	w.mux.Lock()
	defer w.mux.Unlock()

	// Don't allow future writes if WAL has already faced an error
	if w.failure != nil {
		return w.failure
	}

	// Optional barriers make exact crash points observable to subprocess tests.
	if w.testBarrier != nil {
		w.testBarrier("before_write", record)
	}
	// Append the record to the WAL
	if n, writeErr := w.file.Write(data); writeErr != nil || n != len(data) {
		err = writeErr
		if err == nil {
			err = io.ErrShortWrite
		}
		w.failure = err
		return err
	}

	if w.testBarrier != nil {
		w.testBarrier("after_write", record)
	}
	// Make the write durable before callers announce outcome
	if err := w.file.Sync(); err != nil {
		w.failure = err
		return err
	}

	if w.testBarrier != nil {
		w.testBarrier("after_sync", record)
	}
	return nil
}

// replayFrom reads the WAL records in order after a checkpoint's saved
// WAL boundary and calls visit to process each one post-crash. If there
// are incomplete records, they should be removed, and other errors stop recovery
func (w *writeAheadLog) replayFrom(offset int64, visit func(walRecord) error) error {
	w.mux.Lock()
	defer w.mux.Unlock()

	end, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if offset < 0 || offset > end {
		return errors.New("Checkpoint offset outside WAL")
	}
	// Start at the checkpoint boundary, or zero when no checkpoint exists.
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}

	// offset tracks the end of the final successfully processed record.

	for {
		// Read the 4-byte payload length
		var header [4]byte
		_, err := io.ReadFull(w.file, header[:])

		if err == io.EOF {
			return nil // Reached the end without a partial record
		} else if err == io.ErrUnexpectedEOF {
			return w.truncateTail(offset) // Remove an incomplete header
		} else if err != nil {
			return err
		}

		// Decode and validate the length prior to allocating the payload
		size := binary.BigEndian.Uint32(header[:])
		if size == 0 || size > 1<<20 {
			return errors.New("Invalid WAL size")
		}

		// Read the exact number of bytes
		payload := make([]byte, int(size))
		if _, err := io.ReadFull(w.file, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return w.truncateTail(offset) // Remove an incomplete payload
			}
			return err
		}

		// Decode a full record if there is no unmarshaling issue
		var record walRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return errors.New("Error decoding WAL record")
		}

		// Recovery will rebuild the server state from this record
		if err := visit(record); err != nil {
			return err
		}

		// Get to the next record
		offset += 4 + int64(size)
	}
}

// truncateTail removes an incomplete final record and persists the
// shortened, cleaned-up file to stable storage
func (w *writeAheadLog) truncateTail(offset int64) error {
	// Delete bytes following the complete records
	if err := w.file.Truncate(offset); err != nil {
		return err
	}

	// Move the file position to the altered end, which isn't repositioned
	// by the truncation
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}

	// Make the truncation durable before recovery returns
	return w.file.Sync()
}

// close() closes the WAL
func (w *writeAheadLog) close() error {
	w.mux.Lock()
	defer w.mux.Unlock()

	return w.file.Close()
}

// recoverSessions rebuilds sessions, committed state, and saved outcomes
// from the WAL, and it's called during startup before client workers begin.
// The full WAL is retained; recovery skips the checkpoint's covered prefix.
func (s *sequencer) recoverSessions() error {
	offset, err := s.loadCheckpoint()
	if err != nil {
		return err
	}
	// replay calls this function for every decoded record in order
	return s.wal.replayFrom(offset, func(record walRecord) error {
		switch record.Kind {
		case "create_session":
			id := record.SessionID

			// Reject invalid session IDs and duplicate room creation records
			if id == 0 {
				return errors.New("Invalid room ID in WAL")
			} else if _, exists := s.sessions[id]; exists {
				return errors.New("Room already recovered")
			}

			// Create a fresh application state for the recovered session
			state := s.factory()
			if state == nil {
				return errors.New("Nil factory during recovery")
			}

			// Restore the original session ID with empty connection/request
			// tracking, and the WAL records will rebuild the command history
			s.sessions[id] = &serverSession{
				id:           id,
				state:        state,
				nextPos:      1,
				logicalTime:  0,
				clients:      make(map[ClientID]*serverConnection),
				nextSequence: make(map[ClientID]uint64),
				verdicts:     make(map[CommandID]commandVerdict),
			}

			// Prevent new sessions from reusing recovered session IDs
			if id >= s.nextSessionID {
				s.nextSessionID = id + 1
			}

			return nil
		case "commit", "reject":
			// The session must exist for the outcomes to be valid
			session, exists := s.sessions[record.SessionID]
			if !exists {
				return errors.New("Unknown session in WAL")
			} else if record.CommandID.ClientID == "" {
				return errors.New("Client identity missing in WAL")
			}

			// Reject a second saved outcome for the same submission
			if _, exists := session.verdicts[record.CommandID]; exists {
				return errors.New("Duplicate command outcome in WAL")
			}

			// The submissions must have been recorded in order
			expected := session.nextSequence[record.CommandID.ClientID]
			if expected == 0 {
				expected++
			}

			if record.CommandID.Sequence != expected {
				return errors.New("Invalid client sequence in WAL")
			}

			// Verify that the saved evaluation metadata matches the recovered history
			if record.Meta.Pos != session.nextPos || record.Meta.LogicalTime != session.logicalTime+1 || record.Meta.ClientID != record.CommandID.ClientID {
				return errors.New("Invalid command metadata in WAL")
			}

			// Reconstruct the cached outcome to prevent retries from re-executing
			verdict := commandVerdict{
				command: append(Command(nil), record.Command...),
				meta:    record.Meta,
			}

			if record.Kind == "commit" {
				// Replay accepted commands using the original metadata
				result, err := session.state.Apply(record.Command, record.Meta)
				if err != nil {
					return err
				}

				// Restore the result and advance the committed counters
				verdict.result = append(Result(nil), result...)
				session.nextPos = record.Meta.Pos + 1
				session.logicalTime = record.Meta.LogicalTime
			} else {
				// Return rejection error without changing application state
				verdict.err = errors.New(record.Error)
			}

			// Restore the outcome and increment the client's next expected sequence
			session.verdicts[record.CommandID] = verdict
			session.nextSequence[record.CommandID.ClientID] = expected + 1

			return nil
		default:
			return errors.New("Unknown WAL record kind")
		}
	})
}

// Close stops acceptance, shuts down client workers, and closes the WAL, with
// repeated calls returning nil after the initial shutdown is complete
func (s *sequencer) Close() error {
	s.closeMux.Lock()
	// A worker may be waiting for closeMux. Release it before waiting for exit.
	defer func() {
		s.closeMux.Unlock()
		<-s.checkpointDone
	}()

	if s.closed {
		return nil
	}
	s.closed = true
	close(s.checkpointStop)

	// Close the listener to stop accepting new connections,
	// unblocking Accept() in acceptLoop
	listenerErr := s.listener.Close()

	<-s.acceptDone

	// Copy the tracked connections to be closed so we can release s.mux
	// without waiting, since worker cleanup also needs s.mux
	s.mux.Lock()
	connections := make([]*serverConnection, 0, len(s.connections))
	for client := range s.connections {
		connections = append(connections, client)
	}
	s.mux.Unlock()

	// Signal shutdown and close every TCP connection
	for _, client := range connections {
		client.close()
	}

	// Wait for all the clients' readers/writers and cleanup to be completed
	// before moving on
	for _, client := range connections {
		<-client.finished
	}

	// Close the WAL after all request processing has been stopped
	walErr := s.wal.close()

	if listenerErr != nil && !errors.Is(listenerErr, net.ErrClosed) {
		return listenerErr
	}

	return walErr
}
