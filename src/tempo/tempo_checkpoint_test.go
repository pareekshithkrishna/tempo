package tempo

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Pausing after capture proves commands and room creation can continue during publication.
// The checkpoint must keep the old state, and recovery must add the later WAL records once.
func TestCheckpointCaptureAllowsLaterCommands(t *testing.T) {
	dir := t.TempDir()
	s := startTestServer(t, dir).(*sequencer)
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	b := dialTestClient(t, s.Addr(), "bob")
	b.enter(t, ReqCreate, 0)
	for _, request := range []struct {
		client *wireClient
		delta  int
	}{{a, 4}, {b, -1}} {
		if err := request.client.submit(1, request.delta); err != nil {
			t.Fatal(err)
		}
		request.client.receive(t)
	}

	captured, release := make(chan struct{}), make(chan struct{})
	s.checkpointTestBarrier = func(stage string) {
		if stage == "after_capture" {
			close(captured)
			<-release
		}
	}
	// Release the paused saver on any assertion failure before server cleanup runs.
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	saved := make(chan error, 1)
	go func() { saved <- s.saveCheckpoint() }()
	awaitSignal(t, captured)

	// Both rooms make progress while the checkpoint's disk-writing phase is paused.
	completed := make(chan error, 2)
	for _, client := range []*wireClient{a, b} {
		go func(c *wireClient) {
			if err := c.submit(2, 3); err != nil {
				completed <- err
				return
			}
			c.conn.SetReadDeadline(time.Now().Add(testTimeout))
			var response serverResponse
			err := c.decoder.Decode(&response)
			if err == nil && (response.Type != ResCommit || response.CommandID.Sequence != 2) {
				err = fmt.Errorf("unexpected response: %+v", response)
			}
			completed <- err
		}(client)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-completed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(testTimeout):
			t.Fatal("checkpoint blocked command processing")
		}
	}
	c := dialTestClient(t, s.Addr(), "new-room")
	c.enter(t, ReqCreate, 0)
	close(release)
	select {
	case err := <-saved:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("checkpoint save did not finish")
	}

	data, err := os.ReadFile(filepath.Join(dir, "checkpoint.dat"))
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint serverCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		t.Fatal(err)
	}
	if checkpoint.NextSessionID != 3 || len(checkpoint.Sessions) != 2 {
		t.Fatalf("capture changed after locks were released: %+v", checkpoint)
	}
	for _, room := range checkpoint.Sessions {
		want := 0
		if room.ID == a.room {
			want = 4
		}
		assertCounter(t, room.Snapshot, want)
		if len(room.Verdicts) != 1 || len(room.NextSequence) != 1 {
			t.Fatalf("captured history changed: %+v", room)
		}
		for _, next := range room.NextSequence {
			if next != 2 {
				t.Fatalf("captured sequence changed: %d", next)
			}
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := startTestServer(t, dir)
	for i, room := range []SessionID{a.room, b.room, c.room} {
		observer := dialTestClient(t, restarted.Addr(), ClientID(fmt.Sprintf("observer-%d", i)))
		sync := observer.enter(t, ReqJoin, room)
		assertCounter(t, sync.Snapshot, []int{7, 3, 0}[i])
	}
}

// Real command streams race with repeated captures in different rooms.
// Restart must reproduce all effects and preserve the next sequence for each client.
func TestCheckpointConcurrentCommands(t *testing.T) {
	dir := t.TempDir()
	s := startTestServer(t, dir).(*sequencer)
	const count = 20
	clients := make([]*wireClient, 3)
	for i := range clients {
		clients[i] = dialTestClient(t, s.Addr(), ClientID(fmt.Sprintf("client-%d", i)))
		clients[i].enter(t, ReqCreate, 0)
	}
	start := make(chan struct{})
	done := make(chan error, len(clients)+1)
	for _, client := range clients {
		go func(c *wireClient) {
			<-start
			for seq := uint64(1); seq <= count; seq++ {
				if err := c.submit(seq, 1); err != nil {
					done <- err
					return
				}
				c.conn.SetReadDeadline(time.Now().Add(testTimeout))
				var response serverResponse
				if err := c.decoder.Decode(&response); err != nil {
					done <- err
					return
				}
				if response.Type != ResCommit || response.Meta.Pos != seq {
					done <- fmt.Errorf("incorrect concurrent outcome: %+v", response)
					return
				}
			}
			done <- nil
		}(client)
	}
	go func() {
		<-start
		for i := 0; i < count; i++ {
			if err := s.saveCheckpoint(); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	close(start)
	deadline := time.After(testTimeout)
	for i := 0; i < len(clients)+1; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-deadline:
			t.Fatal("concurrent checkpoint or command processing deadlocked")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := startTestServer(t, dir)
	for _, client := range clients {
		fresh := dialTestClient(t, restarted.Addr(), client.id)
		sync := fresh.enter(t, ReqJoin, client.room)
		assertCounter(t, sync.Snapshot, count)
		if sync.NextSequence != count+1 || sync.Position != count || len(sync.Outcomes) != count {
			t.Fatalf("concurrent capture lost history: %+v", sync)
		}
		if err := fresh.submit(1, 1); err != nil {
			t.Fatal(err)
		}
		if got := fresh.receive(t); got.Type != ResCommit || got.Meta.Pos != 1 {
			t.Fatalf("retry lost original outcome: %+v", got)
		}
	}
}

// A separate process lets the parent kill publication without running deferred cleanup.
func TestCheckpointCrashHelper(t *testing.T) {
	if os.Getenv("TEMPO_CHECKPOINT_HELPER") != "1" {
		return
	}
	s := startTestServer(t, os.Getenv("TEMPO_TEST_WAL")).(*sequencer)
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	if err := a.submit(1, 4); err != nil {
		t.Fatal(err)
	}
	if got := a.receive(t); got.Type != ResCommit {
		t.Fatalf("initial commit failed: %+v", got)
	}
	if err := s.saveCheckpoint(); err != nil {
		t.Fatal(err)
	}
	if err := a.submit(2, 3); err != nil {
		t.Fatal(err)
	}
	if got := a.receive(t); got.Type != ResCommit {
		t.Fatalf("later commit failed: %+v", got)
	}
	s.checkpointTestBarrier = func(stage string) {
		if stage == os.Getenv("TEMPO_CHECKPOINT_STAGE") {
			fmt.Println("TEMPO_CHECKPOINT_BARRIER")
			select {} // Stay here until the parent kills this process.
		}
	}
	if err := s.saveCheckpoint(); err != nil {
		t.Fatal(err)
	}
	t.Fatal("checkpoint did not reach crash barrier")
}

// Before rename, a crash must leave the old checkpoint intact. After publication,
// recovery must still restore every acknowledged command exactly once.
// These process kills test publication ordering, rather than simulating a power failure.
func TestCheckpointCrashDuringPublication(t *testing.T) {
	for _, stage := range []string{"after_capture", "after_temp_write", "after_temp_sync", "after_rename", "after_directory_sync"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			child := exec.Command(os.Args[0], "-test.run=^TestCheckpointCrashHelper$")
			child.Env = append(os.Environ(), "TEMPO_CHECKPOINT_HELPER=1", "TEMPO_TEST_WAL="+dir, "TEMPO_CHECKPOINT_STAGE="+stage)
			out, err := child.StdoutPipe()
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
			barrier := make(chan struct{})
			go func() {
				scanner := bufio.NewScanner(out)
				for scanner.Scan() {
					if strings.TrimSpace(scanner.Text()) == "TEMPO_CHECKPOINT_BARRIER" {
						close(barrier)
						return
					}
				}
			}()
			awaitSignal(t, barrier)
			if err := child.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			child.Wait() // A killed child is expected to return an error.
			exited = true

			data, err := os.ReadFile(filepath.Join(dir, "checkpoint.dat"))
			if err != nil {
				t.Fatal(err)
			}
			var checkpoint serverCheckpoint
			if err := json.Unmarshal(data, &checkpoint); err != nil {
				t.Fatal(err)
			}
			want := 4
			if stage == "after_rename" || stage == "after_directory_sync" {
				want = 7
			}
			if len(checkpoint.Sessions) != 1 {
				t.Fatalf("checkpoint missing room: %+v", checkpoint)
			}
			assertCounter(t, checkpoint.Sessions[0].Snapshot, want)
			if stage == "after_temp_write" || stage == "after_temp_sync" {
				temps, err := filepath.Glob(filepath.Join(dir, "checkpoint-*.tmp"))
				if err != nil || len(temps) != 1 {
					t.Fatalf("expected an abandoned temporary file, got %v: %v", temps, err)
				}
			}

			// Startup must ignore temporary files and combine the published snapshot with the WAL.
			restarted := startTestServer(t, dir)
			a := dialTestClient(t, restarted.Addr(), "alice")
			sync := a.enter(t, ReqJoin, checkpoint.Sessions[0].ID)
			assertCounter(t, sync.Snapshot, 7)
			if sync.Position != 2 || sync.NextSequence != 3 || len(sync.Outcomes) != 2 {
				t.Fatalf("crash lost command history: %+v", sync)
			}
			for i, delta := range []int{4, 3} {
				if err := a.submit(uint64(i+1), delta); err != nil {
					t.Fatal(err)
				}
				if got := a.receive(t); got.Type != ResCommit || got.Meta.Pos != uint64(i+1) {
					t.Fatalf("crash changed retry outcome: %+v", got)
				}
			}
			if err := a.submit(3, 1); err != nil {
				t.Fatal(err)
			}
			if got := a.receive(t); got.Type != ResCommit || got.Meta.Pos != 3 {
				t.Fatalf("could not continue after crash: %+v", got)
			}
			observer := dialTestClient(t, restarted.Addr(), "observer")
			assertCounter(t, observer.enter(t, ReqJoin, a.room).Snapshot, 8)
		})
	}
}

// Automatic saves count new outcomes across rooms, including rejections but not retries.
func TestAutomaticCheckpointThreshold(t *testing.T) {
	dir := t.TempDir()
	s, err := StartSequencer(ServerConfig{
		ListenAddr: "127.0.0.1:0", WALDir: dir, CheckpointEvery: 3,
	}, func() StateMachine { return &counterMachine{} })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	b := dialTestClient(t, s.Addr(), "bob")
	b.enter(t, ReqCreate, 0)
	for _, request := range []struct {
		client *wireClient
		seq    uint64
		delta  int
	}{
		{a, 1, 4}, {a, 1, 4}, {b, 1, -1},
	} {
		if err := request.client.submit(request.seq, request.delta); err != nil {
			t.Fatal(err)
		}
		request.client.receive(t)
	}
	path := filepath.Join(dir, "checkpoint.dat")
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("checkpoint before three new outcomes: %v", err)
	}
	if err := a.submit(2, 3); err != nil {
		t.Fatal(err)
	}
	a.receive(t)
	// Publication is asynchronous; wait for the complete checkpoint to appear.
	deadline := time.After(testTimeout)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if data, err := os.ReadFile(path); err == nil {
			var checkpoint serverCheckpoint
			if err := json.Unmarshal(data, &checkpoint); err != nil {
				t.Fatal(err)
			}
			if len(checkpoint.Sessions) != 2 {
				t.Fatalf("missing room: %+v", checkpoint)
			}
			for _, room := range checkpoint.Sessions {
				if room.ID == a.room {
					assertCounter(t, room.Snapshot, 7)
				} else if len(room.Verdicts) != 1 || room.Verdicts[0].Accepted {
					t.Fatalf("missing rejection: %+v", room)
				}
			}
			break
		}
		select {
		case <-deadline:
			t.Fatal("automatic checkpoint did not appear")
		case <-tick.C:
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := startTestServer(t, dir)
	c := dialTestClient(t, restarted.Addr(), "observer")
	assertCounter(t, c.enter(t, ReqJoin, a.room).Snapshot, 7)
}

// Restore the snapshot, replay only later records, and preserve retry outcomes.
func TestCheckpointRecoveryReplaysLaterRecords(t *testing.T) {
	dir := t.TempDir()
	s := startTestServer(t, dir).(*sequencer)
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	var original []serverResponse
	for i, delta := range []int{4, -1, 3} {
		if err := a.submit(uint64(i+1), delta); err != nil {
			t.Fatal(err)
		}
		original = append(original, a.receive(t))
		if i == 1 {
			if err := s.saveCheckpoint(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Leave an incomplete record after the checkpoint and later valid commit.
	file, err := os.OpenFile(filepath.Join(dir, "commands.wal"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	file.Close()
	restarted := startTestServer(t, dir).(*sequencer)
	b := dialTestClient(t, restarted.Addr(), "alice")
	sync := b.enter(t, ReqJoin, a.room)
	assertCounter(t, sync.Snapshot, 7)
	if sync.Position != 2 || sync.NextSequence != 4 || len(sync.Outcomes) != 3 {
		t.Fatalf("incorrect restored history: %+v", sync)
	}
	for i, delta := range []int{4, -1, 3} {
		if err := b.submit(uint64(i+1), delta); err != nil {
			t.Fatal(err)
		}
		got := b.receive(t)
		want := original[i]
		if got.Type != want.Type || got.CommandID != want.CommandID || got.Error != want.Error || (got.Type == ResCommit && !reflect.DeepEqual(got, want)) {
			t.Fatalf("retry outcome changed: %+v / %+v", got, want)
		}
	}
	if err := b.submit(4, 1); err != nil {
		t.Fatal(err)
	}
	if got := b.receive(t); got.Type != ResCommit || got.Meta.Pos != 3 {
		t.Fatalf("append after recovery failed: %+v", got)
	}
	c := dialTestClient(t, restarted.Addr(), "new-room")
	if got := c.enter(t, ReqCreate, 0); got.SessionID != 2 {
		t.Fatalf("room ID reused: %+v", got)
	}
}

// Check that a checkpoint preserves state, retry history, and a matching WAL boundary.
func TestSaveCheckpointCapturesStateAndOutcomes(t *testing.T) {
	dir := t.TempDir()
	s := startTestServer(t, dir).(*sequencer)
	a := dialTestClient(t, s.Addr(), "alice")
	a.enter(t, ReqCreate, 0)
	for i, delta := range []int{4, -1} {
		if err := a.submit(uint64(i+1), delta); err != nil {
			t.Fatal(err)
		}
		a.receive(t)
	}
	if err := s.saveCheckpoint(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "checkpoint.dat")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint serverCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, "commands.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.WALOffset != info.Size() || checkpoint.NextSessionID != 2 || len(checkpoint.Sessions) != 1 {
		t.Fatalf("incorrect checkpoint boundary: %+v", checkpoint)
	}
	room := checkpoint.Sessions[0]
	assertCounter(t, room.Snapshot, 4)
	if room.ID != a.room || room.NextPos != 2 || room.LogicalTime != 1 || room.NextSequence[a.id] != 3 || len(room.Verdicts) != 2 {
		t.Fatalf("incorrect saved room: %+v", room)
	}
	for _, verdict := range room.Verdicts {
		if verdict.ID.Sequence == 1 {
			if !verdict.Accepted || string(verdict.Command) != "4" || string(verdict.Result) != "4" {
				t.Fatalf("incorrect accepted outcome: %+v", verdict)
			}
		} else if verdict.ID.Sequence != 2 || verdict.Accepted || verdict.Error != "negative addition" {
			t.Fatalf("incorrect rejected outcome: %+v", verdict)
		}
	}

	// A known WAL failure must prevent publishing a replacement checkpoint.
	s.wal.mux.Lock()
	s.wal.failure = errors.New("injected storage failure")
	s.wal.mux.Unlock()
	if err := s.saveCheckpoint(); err == nil {
		t.Fatal("checkpoint accepted a failed WAL")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(data) {
		t.Fatalf("previous checkpoint changed: %v", err)
	}
}
