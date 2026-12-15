package tempo

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestAutomaticReconnectAfterServerRestart checks that pending work survives an
// outage and is resolved automatically when the same endpoint returns.
func TestAutomaticReconnectAfterServerRestart(t *testing.T) {
	dir := t.TempDir()
	server := startTestServer(t, dir)

	// Proxy drops the first commit reply
	proxy := startFaultProxy(t, server.Addr(), proxyFaults{DropCommit: true})

	// Automatic reconnection enabled
	a, err := Join(ClientConfig{ServerAddr: proxy.listener.Addr().String(), ClientID: "alice", SubmissionTimeout: time.Minute}, &counterMachine{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Leave() })

	// Submit +4, which is received by server, which doesn't reply back to client
	id := submitReal(t, a, Command("4"))
	awaitSignal(t, proxy.commitFaulted)

	// Break the client's connection
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	cs := a.(*clientSession)

	// Wait for the client to detect the disconnection and then do
	// a failed background attempt, rather than guessing disconnect timing.
	deadline := time.After(testTimeout)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		cs.mux.Lock()
		disconnected := !cs.connected
		cs.mux.Unlock()
		if disconnected {
			break
		}
		select {
		case <-deadline:
			t.Fatal("client did not detect the server outage")
		case <-ticker.C:
		}
	}

	// New commands can't be queued while the client is disconnected
	if _, err := a.Submit(Command("2")); err == nil {
		t.Fatal("submission was accepted while disconnected")
	}

	// Restart using the same WAL, restoring the committed +4
	replacement := startTestServer(t, dir)
	proxy.configure(replacement.Addr(), proxyFaults{})

	// The client's background worker reconnects and discovers that it's missing
	// the reply without having to call Reconnect() or Submit() again
	waitEvent(t, a, EventCommit, id)

	assertCounter(t, a.View(), 4)
	assertCounter(t, a.CommittedView(), 4)

	// New submissions should work after automatic recovery
	next := submitReal(t, a, Command("2"))
	if next.Sequence != 2 {
		t.Fatalf("outage changed the next sequence: %+v", next)
	}
	waitEvent(t, a, EventCommit, next)
	assertCounter(t, a.CommittedView(), 6)
}

// TestAutomaticReconnectPreservesPendingOrder verifies that automatic recovery
// resends a queued batch with original IDs and preserves dependent ordering.
func TestAutomaticReconnectPreservesPendingOrder(t *testing.T) {
	server := startTransitionServer(t, t.TempDir())

	// Hold the client's first submission so none of its commands reach the server yet
	gate := make(chan struct{})
	proxy := startFaultProxy(t, server.Addr(), proxyFaults{ReleaseSubmit: gate})

	a, err := Join(ClientConfig{ServerAddr: proxy.listener.Addr().String(), ClientID: "alice"}, &transitionMachine{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Leave() })

	// Connect a second client to verify the server's actual commit ordering
	observer := dialTestClient(t, server.Addr(), "observer")
	observer.enter(t, ReqJoin, a.ID())

	// The client submits 3 separate commands which are still held back
	var ids []CommandID
	for i := 0; i < 3; i++ {
		ids = append(ids, submitReal(t, a, transitionCommand(i, i+1)))
	}
	awaitSignal(t, proxy.submitHeld)

	// Client's speculative view predicts 3, but nothing's been committed
	assertCounter(t, a.View(), 3)
	assertCounter(t, a.CommittedView(), 0)

	// Break the existing connection and release old proxy worker
	proxy.configure(server.Addr(), proxyFaults{})
	proxy.disconnectAll()
	close(gate)

	// Client automatically reconnects and resends the pending commands
	for i, id := range ids {
		waitEvent(t, a, EventCommit, id)

		// Verify that the server committed each original ID at its correct
		// position.
		got := observer.receive(t)
		if got.Type != ResCommit || got.CommandID != id || got.Meta.Pos != uint64(i+1) {
			t.Fatalf("reconnect reordered or repeated a dependent command: %+v", got)
		}
	}

	// Recovery resolves the predictions to the same committed value
	assertCounter(t, a.View(), 3)
	assertCounter(t, a.CommittedView(), 3)
}

// TestLeaveInterruptsAutomaticReconnect checks that Leave() stops promptly while
// automatic reconnection is waiting for a reply
func TestLeaveInterruptsAutomaticReconnect(t *testing.T) {
	server := startTestServer(t, t.TempDir())
	proxy := startFaultProxy(t, server.Addr(), proxyFaults{})

	// Client joins a working server through the proxy
	a, err := Join(ClientConfig{ServerAddr: proxy.listener.Addr().String(), ClientID: "alice"}, &counterMachine{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Leave() })

	// Create a replacement endpiont that accepts TCP connections but never replies
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { silent.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := silent.Accept()
		if err != nil {
			return
		}
		// Read the join request, but deliberately send no synchronization response.
		var request clientRequest
		if err := json.NewDecoder(conn).Decode(&request); err != nil {
			conn.Close()
			return
		}
		accepted <- conn
	}()

	// Route future connections to the silent endpoint and break the client's connection
	proxy.configure(silent.Addr().String(), proxyFaults{})
	proxy.disconnectAll()

	// Wait until automatic recovery is stuck waiting for synchronization
	select {
	case conn := <-accepted:
		t.Cleanup(func() { conn.Close() })
	case <-time.After(testTimeout):
		t.Fatal("automatic reconnect did not reach the silent server")
	}

	// Run Leave() separately so the test can see if it hangs
	finished := make(chan error, 1)
	go func() { finished <- a.Leave() }()

	// Leave() should cancel the reconnect immediately rather than wait for timeout
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Leave waited for the reconnect handshake timeout")
	}

	// Leave() should also wait for the automatic recovery worker to exit
	select {
	case <-a.(*clientSession).reconnectDone:
	default:
		t.Fatal("automatic reconnect worker outlived Leave")
	}

	// Leave() permanently closes the session
	if _, err := a.Submit(Command("1")); err == nil {
		t.Fatal("Submit succeeded after Leave")
	}
	if err := a.Reconnect(); err == nil {
		t.Fatal("Reconnect succeeded after Leave")
	}
}

// transitionMachine changes a value only when it matches the command's expected start.
// Competing changes (0->1 and 0->9) cannot both succeed since they both expect a start of 0,
// while dependent changes (0→1 then 1→2) require the earlier change to succeed. This will be
// used for rollback and replay testing
type transitionMachine struct{ Value int }
type transition struct{ From, To int }

func transitionCommand(from, to int) Command {
	data, _ := json.Marshal(transition{from, to})
	return data
}
func (m *transitionMachine) Apply(cmd Command, _ Meta) (Result, error) {
	var change transition
	if err := json.Unmarshal(cmd, &change); err != nil {
		return nil, err
	}
	if change.From != m.Value {
		return nil, errors.New("stale transition")
	}
	m.Value = change.To
	return m.Snapshot(), nil
}
func (m *transitionMachine) Snapshot() []byte { data, _ := json.Marshal(m.Value); return data }
func (m *transitionMachine) Restore(data []byte) error {
	var value int
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	m.Value = value
	return nil
}

func startTransitionServer(t testing.TB, dir string) Sequencer {
	s, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir}, func() StateMachine { return &transitionMachine{} })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// joinReal either calls Join to create a room or JoinExisting to join a room, returning
// the session and registering Leave() for test cleanup
func joinReal(t testing.TB, addr string, id ClientID, room SessionID, sm StateMachine) Session {
	// These helpers exercise explicit reconnect scenarios. Dedicated recovery tests
	// below exercise the default automatic mode without racing these controlled faults.
	cfg := ClientConfig{ServerAddr: addr, ClientID: id, DisableAutoReconnect: true}
	var s Session
	var err error
	if room == 0 {
		s, err = Join(cfg, sm)
	} else {
		s, err = JoinExisting(cfg, sm, room)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Leave(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func submitReal(t testing.TB, s Session, cmd Command) CommandID {
	id, err := s.Submit(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// Await events, rather than polling views or sleeping. The API updates state first.
func waitEvent(t testing.TB, s Session, kind EventType, id CommandID) Event {
	timer := time.NewTimer(testTimeout)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-s.Events():
			if !ok {
				t.Fatal("event stream closed")
			}
			if event.Type == kind && (id == CommandID{} || event.CommandID == id) {
				return event
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for %s %v", kind, id)
		}
	}
}

// TestRealClientsConverge checks that both clients agree after commits
func TestRealClientsConverge(t *testing.T) {
	s := startTestServer(t, t.TempDir())
	a := joinReal(t, s.Addr(), "alice", 0, &counterMachine{})
	b := joinReal(t, s.Addr(), "bob", a.ID(), &counterMachine{})

	// Alice adds 2 and waits until both clients have processed commit
	id := submitReal(t, a, Command("2"))
	waitEvent(t, a, EventCommit, id)
	waitEvent(t, b, EventCommit, id)

	// Bob adds 3 and waits until both clients have processed commit
	id = submitReal(t, b, Command("3"))
	waitEvent(t, a, EventCommit, id)
	waitEvent(t, b, EventCommit, id)

	// Verify that both committed counters contain 2 + 3 = 5
	assertCounter(t, a.CommittedView(), 5)
	assertCounter(t, b.CommittedView(), 5)
	if !bytes.Equal(a.View(), b.View()) {
		t.Fatal("speculative views did not converge")
	}
	// Changing a returned snapshot shouldn't change the client's state
	snapshot := a.View()
	snapshot[0] = '9'
	assertCounter(t, a.View(), 5)
}

// TestDependentPredictionsRollback checks that a conflicting commit invalidates a
// dependent prediction, triggers rollback, and allows clients to process new commands
func TestDependentPredictionsRollback(t *testing.T) {
	server := startTransitionServer(t, t.TempDir())

	// Alice's submissions will be held before reaching the server
	release := make(chan struct{})
	proxy := startFaultProxy(t, server.Addr(), proxyFaults{ReleaseSubmit: release})

	a := joinReal(t, proxy.listener.Addr().String(), "alice", 0, &transitionMachine{})
	b := joinReal(t, server.Addr(), "bob", a.ID(), &transitionMachine{})

	// Alice predicts both 0->1 and 1->2, and her speculative state
	// will include these predictions but they haven't been committed
	first := submitReal(t, a, transitionCommand(0, 1))
	awaitSignal(t, proxy.submitHeld)
	second := submitReal(t, a, transitionCommand(1, 2))
	assertCounter(t, a.View(), 2)
	assertCounter(t, a.CommittedView(), 0)

	// Bob commits 0->9 before Alice's commands reach the server
	competing := submitReal(t, b, transitionCommand(0, 9))
	waitEvent(t, b, EventCommit, competing)
	waitEvent(t, a, EventRollback, CommandID{})
	assertCounter(t, a.View(), 9)

	// Allow Alice's requests to go through, but they'll be rejected
	close(release)
	waitEvent(t, a, EventReject, first)
	waitEvent(t, a, EventReject, second)
	assertCounter(t, a.CommittedView(), 9)
	assertCounter(t, b.CommittedView(), 9)

	// A new action still works after the two rejected submissions consume sequences.
	id := submitReal(t, a, transitionCommand(9, 10))
	if id.Sequence != 3 {
		t.Fatalf("sequence=%d, want 3", id.Sequence)
	}

	// Both clients should process the new commit and converge
	waitEvent(t, a, EventCommit, id)
	waitEvent(t, b, EventCommit, id)
	assertCounter(t, a.View(), 10)
	assertCounter(t, b.View(), 10)
}

// TestRealClientRetriesAfterRepeatedFaults checks that repeated networks faults and
// reconnections preserve every command's identity and produce 1 commit per submission
func TestRealClientRetriesAfterRepeatedFaults(t *testing.T) {
	// Case 1: Proxy discards Alice's request before server receives it
	// Case 2: Server commits but proxy discards reply (connection open)
	// Case 3: Server commits but proxy discards reply (disconnects)
	// Case 4: Duplicate command submission
	for _, mode := range []string{"drop_request", "drop_reply", "disconnect_reply", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			server := startTestServer(t, t.TempDir())
			faults := proxyFaults{DropSubmit: mode == "drop_request", DropCommit: mode == "drop_reply", DisconnectOnCommit: mode == "disconnect_reply", DuplicateSubmit: mode == "duplicate"}
			p := startFaultProxy(t, server.Addr(), faults)
			a := joinReal(t, p.listener.Addr().String(), "alice", 0, &counterMachine{})
			observer := joinReal(t, server.Addr(), "bob", a.ID(), &counterMachine{})
			for seq := uint64(1); seq <= 3; seq++ {
				id := submitReal(t, a, Command("1"))
				switch mode {
				case "drop_request":
					awaitSignal(t, p.requestFaulted)
				case "drop_reply", "disconnect_reply":
					awaitSignal(t, p.commitFaulted)
				case "duplicate":
					waitEvent(t, a, EventCommit, id)
				}

				// The proxy keeps its public address but restores a healthy network path.
				p.configure(server.Addr(), proxyFaults{})

				// Reconnect synchronizes the saved outcomes, retrying unresolved commands
				if err := a.Reconnect(); err != nil {
					t.Fatal(err)
				}

				// Duplicate case is covered by Alice's commit
				if mode != "duplicate" {
					waitEvent(t, a, EventCommit, id)
				}
				waitEvent(t, observer, EventCommit, id)
				assertCounter(t, a.CommittedView(), int(seq))

				// Re-enable the same fault for the next new connection and submission.
				p.configure(server.Addr(), faults)
				if err := a.Reconnect(); err != nil {
					t.Fatal(err)
				}
			}
			assertCounter(t, observer.CommittedView(), 3)
		})
	}
}

// TestClientRestartRecoversSequence checks that a client that left and
// rejoins with the same identity will have its state restored and continue
// with its next unused command sequence
func TestClientRestartRecoversSequence(t *testing.T) {
	s := startTestServer(t, t.TempDir())

	// Alice creates a room, commits a command, and then leaves
	a := joinReal(t, s.Addr(), "alice", 0, &counterMachine{})
	id := submitReal(t, a, Command("1"))
	waitEvent(t, a, EventCommit, id)
	if err := a.Leave(); err != nil {
		t.Fatal(err)
	}

	// Alice rejoins with the same identity
	fresh := joinReal(t, s.Addr(), "alice", a.ID(), &counterMachine{})

	// Initial synchronization must restore the previously committed value
	assertCounter(t, fresh.CommittedView(), 1)

	// Submit a new command with a new sequence number
	next := submitReal(t, fresh, Command("2"))
	if next.Sequence != 2 {
		t.Fatalf("sequence=%d", next.Sequence)
	}
	waitEvent(t, fresh, EventCommit, next)
	assertCounter(t, fresh.CommittedView(), 3)
}

// TestRealClientReconnectAfterServerRestart checks that a client can reconnect
// after a server restart and recover a committed command that the client didn't receive
func TestRealClientReconnectAfterServerRestart(t *testing.T) {
	dir := t.TempDir()
	server := startTestServer(t, dir)

	// Alice connects through a proxy that drops the first commit reply, so she
	// will submit a command of +4 but the response will not be returned
	p := startFaultProxy(t, server.Addr(), proxyFaults{DropCommit: true})
	a := joinReal(t, p.listener.Addr().String(), "alice", 0, &counterMachine{})
	id := submitReal(t, a, Command("4"))
	awaitSignal(t, p.commitFaulted)

	// Graceful shutdown of the server with the command response still pending
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	// Reconnection should fail while the server is unavailable
	if err := a.Reconnect(); err == nil {
		t.Fatal("reconnect succeeded during outage")
	}

	// Recover from the same WAL and route future proxy connections
	// to the new server
	replacement := startTestServer(t, dir)
	p.configure(replacement.Addr(), proxyFaults{})

	// Alice can now reconnect and resolve the command using the
	// recovered history
	if err := a.Reconnect(); err != nil {
		t.Fatal(err)
	}

	// Alice should receive the commit notification and have the
	// correct view of +4
	waitEvent(t, a, EventCommit, id)
	assertCounter(t, a.View(), 4)
	assertCounter(t, a.CommittedView(), 4)
}

// TestPendingQueueSurvivesOutage Check that pending commands survive a disconnect
// and are committed once after reconnecting
func TestPendingQueueSurvivesOutage(t *testing.T) {
	server := startTestServer(t, t.TempDir())

	// Hold Alice's first submission and prevent later commands from being
	// read and forwarded
	gate := make(chan struct{})
	p := startFaultProxy(t, server.Addr(), proxyFaults{ReleaseSubmit: gate})
	a := joinReal(t, p.listener.Addr().String(), "alice", 0, &counterMachine{})
	var ids []CommandID

	// Queue up 8 additions and keep track of the IDs for later commit checks
	for i := 0; i < 8; i++ {
		ids = append(ids, submitReal(t, a, Command("1")))
	}

	// All 3 are speculatively predicted but none are committed
	awaitSignal(t, p.submitHeld)
	assertCounter(t, a.View(), 8)
	assertCounter(t, a.CommittedView(), 0)

	// Break Alice's connection while keeping the server/proxy alive
	p.disconnectAll()

	// Bob connects to the server and commits his command while Alice is still down
	b := joinReal(t, server.Addr(), "bob", a.ID(), &counterMachine{})
	other := submitReal(t, b, Command("2"))
	waitEvent(t, b, EventCommit, other)

	// Alice can now reconnect and have her requests sent through
	close(gate)
	if err := a.Reconnect(); err != nil {
		t.Fatal(err)
	}

	// Every pending addition should receive a commit notification and the final
	// sum should be 10
	for _, id := range ids {
		waitEvent(t, a, EventCommit, id)
	}
	assertCounter(t, a.CommittedView(), 10)
	assertCounter(t, a.View(), 10)
}

// TestRoomIsolationAndInvalidRequests checks that sessions have independent state
// and that invalid submissions don't change it
func TestRoomIsolationAndInvalidRequests(t *testing.T) {
	server := startTestServer(t, t.TempDir())

	// 2 clients create 2 separate rooms
	a := dialTestClient(t, server.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	b := dialTestClient(t, server.Addr(), "bob")
	b.enter(t, ReqCreate, 0)

	// Alice submits 5 to her room and waits for a response
	if err := a.submit(1, 5); err != nil {
		t.Fatal(err)
	}
	a.receive(t)

	// Bob's room shouldn't be changed by Alice's request
	observer := dialTestClient(t, server.Addr(), "observer")
	assertCounter(t, observer.enter(t, ReqJoin, b.room).Snapshot, 0)

	// Case 1: Connection joins Alice's room but attempts to submit a command for Bob's room
	// Case 2: A client submits a command whose CommandID claims it belongs to Alice
	// Case 3: A new client sends a mixed-up command sequence
	// Case 4: A client reuses the same command ID for different commands
	for _, mode := range []string{"wrong_room", "wrong_identity", "gap", "changed_retry"} {
		t.Run(mode, func(t *testing.T) {
			c := dialTestClient(t, server.Addr(), ClientID(mode))
			c.enter(t, ReqJoin, a.room)
			req := clientRequest{Type: ReqSubmit, ClientID: c.id, SessionID: c.room, CommandID: CommandID{c.id, 1}, Command: Command("1")}
			switch mode {
			case "wrong_room":
				req.SessionID = b.room
			case "wrong_identity":
				req.CommandID.ClientID = "alice"
			case "gap":
				req.CommandID.Sequence = 2
			case "changed_retry":
				if err := c.submit(1, 1); err != nil {
					t.Fatal(err)
				}
				c.receive(t)
				req.Command = Command("2")
			}
			if err := c.send(req); err != nil {
				t.Fatal(err)
			}
			c.conn.SetReadDeadline(time.Now().Add(testTimeout))
			var response serverResponse
			if err := c.decoder.Decode(&response); err == nil {
				t.Fatalf("invalid request accepted: %+v", response)
			}
		})
	}
	check := dialTestClient(t, server.Addr(), "check")
	assertCounter(t, check.enter(t, ReqJoin, a.room).Snapshot, 6)
}

// TestLeaveInterruptsEventBackpressure checks that Leave() completes even when
// the application isn't reading any events from the client
func TestLeaveInterruptsEventBackpressure(t *testing.T) {
	s := startTestServer(t, t.TempDir())

	// Alice joins but the application never reads her Events channel
	a := joinReal(t, s.Addr(), "alice", 0, &counterMachine{})

	// New writer submits 80 commits (limit for Alice's channel is 64)
	writer := dialTestClient(t, s.Addr(), "writer")
	writer.enter(t, ReqJoin, a.ID())
	for i := uint64(1); i <= 80; i++ {
		if err := writer.submit(i, 1); err != nil {
			t.Fatal(err)
		}
		writer.receive(t)
	}

	// Run Leave() and check that the wait is interrupted
	finished := make(chan error, 1)
	go func() { finished <- a.Leave() }()

	// Leave() must stop the client even if a worker is stuck waiting
	// to put a notification into the full event channel
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Leave blocked on application events")
	}
}

// A real client process can die without calling Leave(), and a fresh process has
// no pending queue, but it must recover committed state and learn the sequence IDs.
func TestClientProcessHelper(t *testing.T) {
	if os.Getenv("TEMPO_CLIENT_HELPER") != "1" {
		return
	}
	room, err := strconv.ParseUint(os.Getenv("TEMPO_CLIENT_ROOM"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	session, err := JoinExisting(ClientConfig{ServerAddr: os.Getenv("TEMPO_CLIENT_ADDR"), ClientID: "crashed_client"}, &counterMachine{}, SessionID(room))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Submit(Command("5")); err != nil {
		t.Fatal(err)
	}
	fmt.Println("TEMPO_CLIENT_STARTED")
	select {}
}

// TestClientProcessCrashAndRejoin checks that a fresh client can recover the
// committed state and its next sequence after the original client process
// crashes without calling Leave()
func TestClientProcessCrashAndRejoin(t *testing.T) {
	// Start the server and create a new room through an observer
	server := startTestServer(t, t.TempDir())
	observer := dialTestClient(t, server.Addr(), "observer")
	observer.enter(t, ReqCreate, 0)

	// Launch a separate client process that joins the room and submits +5
	child := exec.Command(os.Args[0], "-test.run=^TestClientProcessHelper$")
	child.Env = append(os.Environ(), "TEMPO_CLIENT_HELPER=1", "TEMPO_CLIENT_ADDR="+server.Addr(), fmt.Sprintf("TEMPO_CLIENT_ROOM=%d", observer.room))
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := false
	t.Cleanup(func() {
		if !exited {
			child.Process.Kill()
			child.Wait()
		}
	})
	ready := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "TEMPO_CLIENT_STARTED") {
				close(ready)
				return
			}
		}
	}()
	awaitSignal(t, ready)

	// Confirm that the server committed the helper's command prior to crashing it
	if commit := observer.receive(t); commit.Type != ResCommit {
		t.Fatalf("not committed: %+v", commit)
	}

	// Kill the client abruptly while keeping the server running
	child.Process.Kill()
	child.Wait()
	exited = true

	// A new client joins the room and should be synchronized to restore the value of 5
	fresh := joinReal(t, server.Addr(), "crashed_client", observer.room, &counterMachine{})
	assertCounter(t, fresh.CommittedView(), 5)

	// Confirm that the next submission uses a sequence number of 2
	id := submitReal(t, fresh, Command("1"))
	if id.Sequence != 2 {
		t.Fatalf("reused sequence: %+v", id)
	}
	waitEvent(t, fresh, EventCommit, id)
	assertCounter(t, fresh.CommittedView(), 6)
}

// TestReorderedRequestsRetryInOriginalOrder checks that a reconnection retries pending
// commands in submission order after the network delivers them out of order
func TestReorderedRequestsRetryInOriginalOrder(t *testing.T) {
	server := startTestServer(t, t.TempDir())

	// Deliver Alice's second submission before her first
	p := startFaultProxy(t, server.Addr(), proxyFaults{ReorderSubmits: true})
	a := joinReal(t, p.listener.Addr().String(), "alice", 0, &counterMachine{})
	first := submitReal(t, a, Command("1"))
	second := submitReal(t, a, Command("2"))
	awaitSignal(t, p.requestFaulted)
	p.configure(server.Addr(), proxyFaults{})

	// Reconnect and resend unresolved commands using the original IDs
	if err := a.Reconnect(); err != nil {
		t.Fatal(err)
	}

	// Verify the original submissions commit in order, not just to the same sum.
	firstCommit := waitEvent(t, a, EventCommit, first)
	if firstCommit.Meta.Pos != 1 {
		t.Fatalf("first submission committed at position %d, want 1", firstCommit.Meta.Pos)
	}
	secondCommit := waitEvent(t, a, EventCommit, second)
	if secondCommit.Meta.Pos != 2 {
		t.Fatalf("second submission committed at position %d, want 2", secondCommit.Meta.Pos)
	}

	// Both additions must still have exactly one effect.
	assertCounter(t, a.CommittedView(), 3)
}

// TestLocallyInvalidPredictionCanCommit checks that a failed local prediction stays pending
// and can be accepted later if another client's commit manages to make the command valid
func TestLocallyInvalidPredictionCanCommit(t *testing.T) {
	server := startTransitionServer(t, t.TempDir())

	// Hold Alice's submission before it reaches the server
	gate := make(chan struct{})
	p := startFaultProxy(t, server.Addr(), proxyFaults{ReleaseSubmit: gate})
	a := joinReal(t, p.listener.Addr().String(), "alice", 0, &transitionMachine{})
	b := joinReal(t, server.Addr(), "bob", a.ID(), &transitionMachine{})

	// Alice tries submitting 9->10 which is invalid since the current value is 0,
	// but the command still gets queued for the server verdict
	id := submitReal(t, a, transitionCommand(9, 10))
	awaitSignal(t, p.submitHeld)

	// Speculative view should still not change since move isn't valid yet
	assertCounter(t, a.View(), 0)

	// Bob submits the command to go from 0->9, making Alice's queued command possible
	prerequisite := submitReal(t, b, transitionCommand(0, 9))
	waitEvent(t, a, EventCommit, prerequisite)
	waitEvent(t, b, EventCommit, prerequisite)

	// Alice's move is now valid, so the speculative move should show up
	assertCounter(t, a.View(), 10)

	// Allow Alice's command to go through to the server
	close(gate)
	waitEvent(t, a, EventCommit, id)
	waitEvent(t, b, EventCommit, id)

	// Both clients should finish with a committed value of 10
	assertCounter(t, a.CommittedView(), 10)
	assertCounter(t, b.CommittedView(), 10)
}

// TestDivergentClientDisconnectsAndResynchronizes checks that the inconsistent local
// state causes a disconnect and that reconnecting restores the authoritative state
func TestDivergentClientDisconnectsAndResynchronizes(t *testing.T) {
	server := startTestServer(t, t.TempDir())
	a := joinReal(t, server.Addr(), "alice", 0, &counterMachine{})
	cs := a.(*clientSession)

	// Inject corrupted local committed state without changing the server's state.
	cs.mux.Lock()
	cs.committedSnapshot = []byte("99")
	connectionDone := cs.connectionDone
	cs.mux.Unlock()

	// The server commits +1 and reports a result of 1, but Alice
	// reproduces it from a corrupted value of 99 and gets 100
	id := submitReal(t, a, Command("1"))

	// Alice detects a mismatch and reconnects to restore the server's
	// snapshot and resolve the pending command from its outcome
	awaitSignal(t, connectionDone)
	if err := a.Reconnect(); err != nil {
		t.Fatal(err)
	}

	// The recovered command produces a commit notification without
	// reapplying the + 1, and both local views match the server
	waitEvent(t, a, EventCommit, id)
	assertCounter(t, a.View(), 1)
	assertCounter(t, a.CommittedView(), 1)
}

// TestLostReplyAutomaticallyRetries checks that a lost reply triggers an automatic
// retransmission with the same command without causing any duplication of execution
func TestLostReplyAutomaticallyRetries(t *testing.T) {
	// Testing both default timeout of 500 ms and a custom timeout of 30 ms
	for _, timeout := range []time.Duration{0, 30 * time.Millisecond} {
		name := "default_500ms"
		if timeout != 0 {
			name = "configured_30ms"
		}
		t.Run(name, func(t *testing.T) {
			server := startTestServer(t, t.TempDir())

			// Keep the connection open while dropping the first commit reply
			proxy := startFaultProxy(t, server.Addr(), proxyFaults{DropCommit: true})
			session, err := Join(ClientConfig{ServerAddr: proxy.listener.Addr().String(), ClientID: "alice", SubmissionTimeout: timeout}, &counterMachine{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { session.Leave() })

			// Submit a +1 once and then confirm that the commit reply didn't arrive
			id := submitReal(t, session, Command("1"))
			awaitSignal(t, proxy.commitFaulted)

			// Without another Submit() or Reconnect(), the client should retry and
			// receive the server's saved outcome
			waitEvent(t, session, EventCommit, id)

			// Both views should show a single addition of 1
			assertCounter(t, session.View(), 1)
			assertCounter(t, session.CommittedView(), 1)

			// Verify that the proxy received 2 requests (original + retry)
			history := proxy.submissionHistory()
			if len(history) < 2 {
				t.Fatal("no automatic retry observed")
			}

			// Verify that the retry doesn't use a new sequence number and that the
			// acknowledged command is no longer pending
			for _, req := range history {
				if req.CommandID != id || !bytes.Equal(req.Command, Command("1")) {
					t.Fatalf("retry changed identity or bytes: %+v", req)
				}
			}
			cs := session.(*clientSession)
			cs.mux.Lock()
			next, pending := cs.nextSequence, len(cs.pending)
			cs.mux.Unlock()
			if next != 2 || pending != 0 {
				t.Fatalf("retry created new submission: next=%d pending=%d", next, pending)
			}

			// Verify that the server committed only 1 time with a new client
			observer := dialTestClient(t, server.Addr(), "observer")
			sync := observer.enter(t, ReqJoin, session.ID())
			assertCounter(t, sync.Snapshot, 1)
			if sync.Position != 1 {
				t.Fatalf("duplicate effect: position=%d", sync.Position)
			}
		})
	}
}

// TestSubmissionTimeoutValidation checks that Join doesn't allow a negative submission timeout
func TestSubmissionTimeoutValidation(t *testing.T) {
	if session, err := Join(ClientConfig{ClientID: "alice", SubmissionTimeout: -time.Millisecond}, &counterMachine{}); err == nil {
		session.Leave()
		t.Fatal("negative timeout accepted")
	}
}

// TestLostReplyBatchAutomaticallyRetriesInOrder checks that automatic batch retries
// preserve command order without duplicating predictions or committed effects
func TestLostReplyBatchAutomaticallyRetriesInOrder(t *testing.T) {
	server := startTestServer(t, t.TempDir())

	// Keep the connection open while dropping the first 3 commit replies
	proxy := startFaultProxy(t, server.Addr(), proxyFaults{DropCommitCount: 3})

	session, err := Join(ClientConfig{ServerAddr: proxy.listener.Addr().String(), ClientID: "alice", SubmissionTimeout: 100 * time.Millisecond}, &counterMachine{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Leave() })
	var ids []CommandID
	for i := 0; i < 3; i++ {
		ids = append(ids, submitReal(t, session, Command("1")))
	}

	// Submit 3 distinct +1 commands, and the speculative view
	// should include all 3 additions
	assertCounter(t, session.View(), 3)

	// Verify that the replies have been discarded and wait for
	// the automatic retries without calling Submit()/Reconnect()
	awaitSignal(t, proxy.commitFaulted)
	for _, id := range ids {
		waitEvent(t, session, EventCommit, id)
	}

	// The retries should leave both speculative and committed views
	// at 3, which is what we expected
	assertCounter(t, session.View(), 3)
	assertCounter(t, session.CommittedView(), 3)
	history := proxy.submissionHistory()

	// Expect at least 6 attempts (3 original requests + ~3 retries)
	if len(history) < 6 {
		t.Fatalf("missing batch retries: %d requests", len(history))
	}

	// Verify that the retry batch repeaats the same IDs in original order
	for i, id := range ids {
		if history[i].CommandID != id || history[i+3].CommandID != id {
			t.Fatalf("retry order changed: %+v", history)
		}
	}

	// A new observer should see that all 3 additions have been committed
	observer := dialTestClient(t, server.Addr(), "observer")
	sync := observer.enter(t, ReqJoin, session.ID())
	assertCounter(t, sync.Snapshot, 3)
	if sync.Position != 3 {
		t.Fatalf("duplicate effects: position=%d", sync.Position)
	}
}
