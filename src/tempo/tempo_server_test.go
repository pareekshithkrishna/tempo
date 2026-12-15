// Server property tests use real TCP and WAL storage, independent of the client library.
package tempo

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestRecoveryTruncatesIncompleteTail checks that recovery keeps complete WAL records
// written before a crash, removes an unfinished final record, and allows for the appending
// of new records afterwards
func TestRecoveryTruncatesIncompleteTail(t *testing.T) {
	// Inject either an incomplete header or an incomplete payload.
	// {0, 0} --> Less than 4 bytes
	// {0, 0, 0, 10, '{'} --> Expecting 10 byte payload, only get 1
	for _, tail := range [][]byte{{0, 0}, {0, 0, 0, 10, '{'}} {
		name := "partial_header"
		if len(tail) > 4 {
			name = "partial_payload"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := startTestServer(t, dir)
			a := dialTestClient(t, s.Addr(), "alice")

			// Create and enter new room
			a.enter(t, ReqCreate, 0)

			// For the 1st sequence number, submit an addition of 4
			if err := a.submit(1, 4); err != nil {
				t.Fatal(err)
			}

			// Expecting successful ResCommit
			if got := a.receive(t); got.Type != ResCommit {
				t.Fatalf("not committed: %+v", got)
			}
			if err := s.Close(); err != nil { // Stop the server
				t.Fatal(err)
			}
			// Modify only the stopped server's WAL, preserving the complete prefix.
			path := filepath.Join(dir, "commands.wal")
			before, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
			if err != nil {
				t.Fatal(err)
			}

			// Add the incomplete record to the end of the WAL
			_, writeErr := file.Write(tail)
			closeErr := file.Close()
			if writeErr != nil {
				t.Fatal(writeErr)
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			// Restart server and reuse the same WAL directory to test recovery robustness
			s = startTestServer(t, dir)
			// Startup should remove exactly the injected tail, without losing committed state.
			after, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if after.Size() != before.Size() {
				t.Fatalf("tail not removed: size %d, want %d", after.Size(), before.Size())
			}
			b := dialTestClient(t, s.Addr(), "alice")

			// Verify that the recovered session's snapshot contains value 4
			assertCounter(t, b.enter(t, ReqJoin, a.room).Snapshot, 4)
			if err := b.submit(2, 1); err != nil {
				t.Fatal(err)
			}

			// Submit another command and verify that sequence is incrementing correctly
			if got := b.receive(t); got.Type != ResCommit || got.Meta.Pos != 2 {
				t.Fatalf("cannot append after repair: %+v", got)
			}
		})
	}
}

// TestCloseIncludesUnjoinedConnections checks that server shutdown also
// stops connections with no room and that calling Close() again is safe
func TestCloseIncludesUnjoinedConnections(t *testing.T) {
	s := startTestServer(t, t.TempDir())
	c := dialTestClient(t, s.Addr(), "unjoined")

	// Make the client try to join a nonexistent session 999, leaving it sessionless
	if err := c.send(clientRequest{Type: ReqJoin, ClientID: c.id, SessionID: 999}); err != nil {
		t.Fatal(err)
	}
	if got := c.receive(t); got.Type != ResError {
		t.Fatalf("expected error: %+v", got)
	}
	// Confirm the server tracks this connection even though it has no room.
	server := s.(*sequencer)
	server.mux.Lock()
	trackedBefore := len(server.connections)
	server.mux.Unlock()
	if trackedBefore != 1 {
		t.Fatalf("tracked connections before shutdown = %d, want 1", trackedBefore)
	}
	completed := make(chan error, 1)

	// Call s.Close() in goroutine to run shutdown concurrently
	// so that the test can check completion against a timeout
	go func() { completed <- s.Close() }()
	select {
	case err := <-completed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Close did not finish with unjoined client")
	}

	// The server must close the actual socket, not merely return from Close.
	if err := c.conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	var response serverResponse
	if err := c.decoder.Decode(&response); err != io.EOF {
		t.Fatalf("read after shutdown = %v, want EOF from closed connection", err)
	}

	// Verify that the connections map is fully deleted after worker cleanup
	server.mux.Lock()
	trackedAfter := len(server.connections)
	server.mux.Unlock()
	if trackedAfter != 0 {
		t.Fatalf("tracked connections after shutdown = %d, want 0", trackedAfter)
	}

	// Repeated shutdown remains safe after cleanup has finished.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestDuplicateSubmissionHasOneEffect checks that repeated delivery
// returns the same outcome with exactly one committed effect (at-most-once semantics).
func TestDuplicateSubmissionHasOneEffect(t *testing.T) {
	s := startTestServer(t, t.TempDir())
	p := startFaultProxy(t, s.Addr(), proxyFaults{DuplicateSubmit: true})
	a := dialTestClient(t, p.listener.Addr().String(), "alice")
	a.enter(t, ReqCreate, 0)

	// Submit command the first time, expecting state transition here
	if err := a.submit(1, 1); err != nil {
		t.Fatal(err)
	}
	first := a.receive(t)

	// Retry the same command using the same sequence number, expecting
	// the server to identify the duplicate command and only reply, not
	// execute it
	if err := a.submit(1, 1); err != nil {
		t.Fatal(err)
	}
	retry := a.receive(t)

	// We may obtain duplicated replies but we'll only have 1 total change
	// in the authoritative state
	if first.Type != ResCommit || !reflect.DeepEqual(first, retry) {
		t.Fatalf("inconsistent retry: %+v / %+v", first, retry)
	}

	// Connect a fresh client to verify that the duplicated command
	// changed the state of the server only 1 time
	b := dialTestClient(t, s.Addr(), "observer")
	sync := b.enter(t, ReqJoin, a.room)
	assertCounter(t, sync.Snapshot, 1)
	if sync.Position != 1 {
		t.Fatalf("position = %d, want 1", sync.Position)
	}
}

// TestConcurrentClientsObserveSameOrder checks that both clients observe
// identical contiguous commit order under concurrent load.
func TestConcurrentClientsObserveSameOrder(t *testing.T) {
	s := startTestServer(t, t.TempDir())
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)

	b := dialTestClient(t, s.Addr(), "bob")
	b.enter(t, ReqJoin, a.room)

	// Concurrent sends have no assumed winner; only agreement and contiguous positions matter.
	sent := make(chan error, 2)
	go func() { sent <- a.submit(1, 1) }()
	go func() { sent <- b.submit(1, 2) }()
	for i := 0; i < 2; i++ {
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
	}

	// Verify that both clients got the same 2 commits in the same order
	for pos := uint64(1); pos <= 2; pos++ {
		left, right := a.receive(t), b.receive(t)
		if left.Type != ResCommit || left.Meta.Pos != pos || !reflect.DeepEqual(left, right) {
			t.Fatalf("clients disagree at %d: %+v / %+v", pos, left, right)
		}
	}

	// Bring a new client to verify that the counter is 1 + 2 = 3
	observer := dialTestClient(t, s.Addr(), "observer")
	assertCounter(t, observer.enter(t, ReqJoin, a.room).Snapshot, 3)
}

// TestLostCommitReplyAndReconnect checks that reconnecting after a commit gets lost still results in the reply
// being sent back to the client and that retrying the command will not apply it twice
func TestLostCommitReplyAndReconnect(t *testing.T) {
	// Test both a dropped reply and a disconnect before reply delivery
	for _, disconnect := range []bool{false, true} {
		name := "drop_reply"
		if disconnect {
			name = "disconnect_after_commit"
		}
		t.Run(name, func(t *testing.T) {
			s := startTestServer(t, t.TempDir())

			// Case 1: Suppress the first commit reply
			// Case 2: Disconnect before forwarding the commit reply
			p := startFaultProxy(t, s.Addr(), proxyFaults{DropCommit: !disconnect, DisconnectOnCommit: disconnect})
			a := dialTestClient(t, p.listener.Addr().String(), "alice")
			a.enter(t, ReqCreate, 0)
			if err := a.submit(1, 1); err != nil {
				t.Fatal(err)
			}

			// Confirm the server has received the commit before injecting the fault
			awaitSignal(t, p.commitFaulted)
			a.conn.Close()

			// Reconnect Alice to the server
			reconnected := dialTestClient(t, s.Addr(), "alice")
			sync := reconnected.enter(t, ReqJoin, a.room)

			// Verify that the snapshot includes the committed addition that Alice submitted
			assertCounter(t, sync.Snapshot, 1)
			if sync.NextSequence != 2 || len(sync.Outcomes) != 1 || !sync.Outcomes[0].Accepted {
				t.Fatalf("missing recovered outcome: %+v", sync)
			}

			// Retry the original command with the same sequence number, and
			// we expect a reply but no duplicate processing
			if err := reconnected.submit(1, 1); err != nil {
				t.Fatal(err)
			}
			if reply := reconnected.receive(t); reply.Type != ResCommit || reply.Meta.Pos != 1 {
				t.Fatalf("bad retry: %+v", reply)
			}

			// Verify with a new client that the retry didn't add 1 again
			observer := dialTestClient(t, s.Addr(), "observer")
			assertCounter(t, observer.enter(t, ReqJoin, a.room).Snapshot, 1)
		})
	}
}

// TestDelayedSubmissionDoesNotBlockOtherClient checks that clients aren't bottlenecked
// by a delayed client and that both clients will receive the same commit order eventually
func TestDelayedSubmissionDoesNotBlockOtherClient(t *testing.T) {
	s := startTestServer(t, t.TempDir())

	// Proxy holds Alice's first submission until the release channel is
	// closed, simulating a delay
	release := make(chan struct{})
	p := startFaultProxy(t, s.Addr(), proxyFaults{ReleaseSubmit: release})
	a := dialTestClient(t, p.listener.Addr().String(), "alice")
	a.enter(t, ReqCreate, 0)
	b := dialTestClient(t, s.Addr(), "bob")
	b.enter(t, ReqJoin, a.room)

	// Alice submits the command but it'll get delayed
	if err := a.submit(1, 1); err != nil {
		t.Fatal(err)
	}

	// Keep Alice's request upstream of the server while Bob commits first.
	awaitSignal(t, p.submitHeld)
	if err := b.submit(1, 2); err != nil {
		t.Fatal(err)
	}
	first := b.receive(t)
	if first.CommandID.ClientID != "bob" || first.Meta.Pos != 1 {
		t.Fatalf("bad first commit: %+v", first)
	}

	// Release Alice only after observing Bob's commit
	close(release)

	// Bob's order should be his response and then Alice's
	second := b.receive(t)
	if second.CommandID.ClientID != "alice" || second.Meta.Pos != 2 {
		t.Fatalf("bad delayed commit: %+v", second)
	}

	// Alice should get the same responses and order as Bob
	for _, want := range []serverResponse{first, second} {
		if got := a.receive(t); !reflect.DeepEqual(got, want) {
			t.Fatalf("delayed client disagrees: %+v / %+v", got, want)
		}
	}
}

// TestRestartRestoresCommitsAndRejections checks that the state,
// sequences, and both terminal outcomes survive a graceful restart.
func TestRestartRestoresCommitsAndRejections(t *testing.T) {
	dir := t.TempDir()
	s := startTestServer(t, dir)
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)

	// Command 1 should be accepted and response saved
	submittedAt := time.Now().UnixMilli()
	if err := a.submit(1, 3); err != nil {
		t.Fatal(err)
	}
	commit := a.receive(t)
	if commit.Type != ResCommit {
		t.Fatalf("not committed: %+v", commit)
	}
	if stamp := commit.Meta.UnixMillis; stamp < submittedAt || stamp > time.Now().UnixMilli() {
		t.Fatalf("commit timestamp %d outside submission interval", stamp)
	}

	// Command 2 should be rejected since value is negative
	if err := a.submit(2, -1); err != nil {
		t.Fatal(err)
	}
	reject := a.receive(t)
	if reject.Type != ResReject {
		t.Fatalf("not rejected: %+v", reject)
	}

	// Graceful shutdown --> Not testing crash
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reuse the same WAL directory and verify that the new server reconstructs history.
	s = startTestServer(t, dir)
	b := dialTestClient(t, s.Addr(), "alice")
	sync := b.enter(t, ReqJoin, a.room)

	// Only the accepted addition should affect the recovery
	assertCounter(t, sync.Snapshot, 3)

	// Next client sequence should be 3, but committed position should be 1
	if sync.NextSequence != 3 || sync.Position != 1 || len(sync.Outcomes) != 2 {
		t.Fatalf("bad recovered sync: %+v", sync)
	}

	// Retry both saved requests and compare their original terminal outcomes.
	for i, delta := range []int{3, -1} {
		if err := b.submit(uint64(i+1), delta); err != nil {
			t.Fatal(err)
		}
		want := commit
		if i == 1 {
			want = reject
		}
		got := b.receive(t)

		// Rejections must preserve type, command identity, and rejection reason
		// but other fields can be unset
		same := got.Type == want.Type && got.CommandID == want.CommandID && got.Error == want.Error

		// Accepted retries must reproduce the original response, including UnixMillis.
		if want.Type == ResCommit {
			same = reflect.DeepEqual(got, want)
		}
		if !same {
			t.Fatalf("outcome changed after restart: %+v / %+v", got, want)
		}
	}
}

// This helper runs in a separate process so killing it does not call Close.
func TestCrashServerHelper(t *testing.T) {
	if os.Getenv("TEMPO_CRASH_HELPER") != "1" {
		return
	}
	s, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: os.Getenv("TEMPO_TEST_WAL")}, func() StateMachine { return &counterMachine{} })
	if err != nil {
		t.Fatal(err)
	}
	if stage := os.Getenv("TEMPO_CRASH_STAGE"); stage != "" {
		s.(*sequencer).wal.testBarrier = func(at string, record walRecord) {
			if record.Kind == "commit" && at == stage {
				fmt.Println("TEMPO_BARRIER")
				select {}
			}
		}
	}
	fmt.Println("TEMPO_READY " + s.Addr())
	// Parent releases this helper by killing the process.
	select {}
}

// TestAcknowledgedCommitSurvivesProcessCrash checks that an acknowledged commit and its
// saved outcome survive a server crash (not a graceful shutdown)
func TestAcknowledgedCommitSurvivesProcessCrash(t *testing.T) {
	dir := t.TempDir()

	// Launch another copy of the test executable, running only the server helper.
	process := exec.Command(os.Args[0], "-test.run=^TestCrashServerHelper$")
	process.Env = append(os.Environ(), "TEMPO_CRASH_HELPER=1", "TEMPO_TEST_WAL="+dir)
	stdout, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	// Reap the child even if an earlier assertion fails.
	exited := false
	t.Cleanup(func() {
		if !exited {
			process.Process.Kill()
			process.Wait()
		}
	})
	// Wait for the child's actual listening address rather than assuming startup timing.
	ready := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if addr, ok := strings.CutPrefix(scanner.Text(), "TEMPO_READY "); ok {
				ready <- addr
				return
			}
		}
		ready <- ""
	}()
	var addr string
	select {
	case addr = <-ready:
	case <-time.After(testTimeout):
		t.Fatal("crash helper startup timed out")
	}
	if addr == "" {
		t.Fatal("crash helper exited before readiness")
	}

	// Alice creates a room on the child server and
	// submits a command to add 7
	a := dialTestClient(t, addr, "alice")
	a.enter(t, ReqCreate, 0)
	if err := a.submit(1, 7); err != nil {
		t.Fatal(err)
	}

	// The sequencer commits and responds back before crashing
	commit := a.receive(t)
	if commit.Type != ResCommit {
		t.Fatalf("expected commit: %+v", commit)
	}

	// Kill without Close so durability cannot depend on graceful shutdown.
	if err := process.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	process.Wait() // A nonzero exit is expected after a forced kill.
	exited = true

	// Recover in this process, then retry the acknowledged request with its original ID.
	server := startTestServer(t, dir)
	b := dialTestClient(t, server.Addr(), "alice")
	sync := b.enter(t, ReqJoin, a.room)

	// The acknowledged addition should have survived, and
	// Alice's next sequence should be 2
	assertCounter(t, sync.Snapshot, 7)
	if sync.NextSequence != 2 {
		t.Fatalf("next sequence = %d", sync.NextSequence)
	}

	// Retry the original command's submission and expect
	// the original outcome to be preserved but no repeated execution
	if err := b.submit(1, 7); err != nil {
		t.Fatal(err)
	}
	if retry := b.receive(t); !reflect.DeepEqual(retry, commit) {
		t.Fatalf("crash changed outcome: %+v / %+v", retry, commit)
	}
}
