package tempo

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// reportLatency sorts the measured times and reports the median and 95th percentile.
func reportLatency(b *testing.B, name string, samples []time.Duration) {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	if len(samples) == 0 {
		return
	}
	b.ReportMetric(float64(samples[(len(samples)-1)*50/100].Nanoseconds())/1000, name+"-p50-us")
	b.ReportMetric(float64(samples[(len(samples)-1)*95/100].Nanoseconds())/1000, name+"-p95-us")
}

// BenchmarkFeedbackLatency compares how quickly a user sees a prediction
// versus a confirmed result, with different amounts of network delay.
func BenchmarkFeedbackLatency(b *testing.B) {
	for _, rtt := range []time.Duration{0, 10 * time.Millisecond, 50 * time.Millisecond} {
		for _, speculative := range []bool{false, true} {
			name := "wait_for_commit"
			if speculative {
				name = "speculative"
			}
			b.Run(fmt.Sprintf("%s/rtt_%dms", name, rtt.Milliseconds()), func(b *testing.B) {
				b.StopTimer()
				server := startTestServer(b, b.TempDir())
				p := startFaultProxy(b, server.Addr(), proxyFaults{RequestDelay: rtt / 2, ResponseDelay: rtt / 2})
				local := make([]time.Duration, 0, b.N)
				committed := make([]time.Duration, 0, b.N)
				var session Session
				var wire *wireClient
				if speculative {
					session = joinReal(b, p.listener.Addr().String(), "alice", 0, &counterMachine{})
				} else {
					wire = dialTestClient(b, p.listener.Addr().String(), "alice")
					wire.enter(b, ReqCreate, 0)
				}
				b.StartTimer()
				for i := 0; i < b.N; i++ {
					start := time.Now()
					if speculative {
						id := submitReal(b, session, Command("1"))
						local = append(local, time.Since(start))
						waitEvent(b, session, EventCommit, id)
					} else {
						if err := wire.submit(uint64(i+1), 1); err != nil {
							b.Fatal(err)
						}
						if got := wire.receive(b); got.Type != ResCommit {
							b.Fatalf("not committed: %+v", got)
						}
						local = append(local, time.Since(start))
					}
					committed = append(committed, time.Since(start))
				}
				b.StopTimer()
				reportLatency(b, "feedback", local)
				reportLatency(b, "commit", committed)
				if speculative {
					assertCounter(b, session.CommittedView(), b.N)
				}
			})
		}
	}
}

// BenchmarkCommitThroughput measures how many commands the server commits
// per second as the number of clients sharing a room increases.
func BenchmarkCommitThroughput(b *testing.B) {
	for _, count := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("clients_%d", count), func(b *testing.B) {
			b.StopTimer()
			server := startTestServer(b, b.TempDir())
			clients := make([]Session, count)
			clients[0] = joinReal(b, server.Addr(), "client0", 0, &counterMachine{})
			for i := 1; i < count; i++ {
				clients[i] = joinReal(b, server.Addr(), ClientID(fmt.Sprintf("client%d", i)), clients[0].ID(), &counterMachine{})
			}
			finished := make(chan error, count)
			b.StartTimer()
			start := time.Now()
			for i, session := range clients {
				go func(index int, s Session) {
					for j := index; j < b.N; j += count {
						id, err := s.Submit(Command("1"))
						if err != nil {
							finished <- err
							return
						}
						timer := time.NewTimer(testTimeout)
						found := false
						for !found {
							select {
							case event := <-s.Events():
								if event.Type == EventCommit && event.CommandID == id {
									found = true
								}
							case <-timer.C:
								finished <- fmt.Errorf("commit timeout")
								return
							}
						}
						timer.Stop()
					}
					finished <- nil
				}(i, session)
			}
			for range clients {
				if err := <-finished; err != nil {
					b.Fatal(err)
				}
			}
			elapsed := time.Since(start)
			b.StopTimer()
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "commits/s")
			observer := dialTestClient(b, server.Addr(), "observer")
			assertCounter(b, observer.enter(b, ReqJoin, clients[0].ID()).Snapshot, b.N)
		})
	}
}

// BenchmarkRollbackReplay measures the time and memory needed to rebuild
// predictions from committed state with different numbers of pending commands.
func BenchmarkRollbackReplay(b *testing.B) {
	for _, count := range []int{1, 16, 128} {
		for _, conflict := range []bool{false, true} {
			b.Run(fmt.Sprintf("pending_%d/conflict_%t", count, conflict), func(b *testing.B) {
				pending := make([]pendingCommand, count)
				for i := range pending {
					pending[i] = pendingCommand{id: CommandID{"alice", uint64(i + 1)}, command: transitionCommand(i, i+1)}
				}
				snapshot := []byte("0")
				if conflict {
					snapshot = []byte("999")
				}
				client := &clientSession{state: &transitionMachine{}}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					view, predictions, err := client.rebuildSpeculativeState(snapshot, Meta{}, pending)
					if err != nil {
						b.Fatal(err)
					}
					if conflict {
						if string(view) != "999" || predictions[0].predictionErr == nil {
							b.Fatal("conflict was not preserved")
						}
					} else if predictions[len(predictions)-1].predictionErr != nil {
						b.Fatal("valid replay rejected")
					}
				}
				if conflict {
					b.ReportMetric(1, "invalid-fraction")
				} else {
					b.ReportMetric(0, "invalid-fraction")
				}
			})
		}
	}
}

// BenchmarkWALRecovery measures how long server startup takes
// when recovering different amounts of committed WAL history.
func BenchmarkWALRecovery(b *testing.B) {
	for _, records := range []int{10, 1000} {
		b.Run(fmt.Sprintf("commits_%d", records), func(b *testing.B) {
			b.StopTimer()
			dir := b.TempDir()
			wal, err := openWAL(dir)
			if err != nil {
				b.Fatal(err)
			}
			if err := wal.appendRecord(walRecord{Kind: "create_session", SessionID: 1}); err != nil {
				b.Fatal(err)
			}
			for i := 1; i <= records; i++ {
				if err := wal.appendRecord(walRecord{Kind: "commit", SessionID: 1, CommandID: CommandID{"alice", uint64(i)}, Command: Command("1"), Meta: Meta{Pos: uint64(i), LogicalTime: uint64(i), ClientID: "alice"}}); err != nil {
					b.Fatal(err)
				}
			}
			wal.close()
			var total time.Duration
			for i := 0; i < b.N; i++ {
				b.StartTimer()
				start := time.Now()
				server, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir}, func() StateMachine { return &counterMachine{} })
				total += time.Since(start)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				s := server.(*sequencer)
				assertCounter(b, s.sessions[1].state.Snapshot(), records)
				if err := server.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/1e6, "recovery-ms")
		})
	}
}

// blobMachine stores an adjustable amount of data to measure state-copying costs.
type blobMachine struct{ Data []byte }

// Apply changes the first byte, if present, to simulate a small state update.
func (m *blobMachine) Apply(cmd Command, _ Meta) (Result, error) {
	if len(m.Data) > 0 {
		m.Data[0]++
	}
	return nil, nil
}
func (m *blobMachine) Snapshot() []byte          { return append([]byte(nil), m.Data...) }
func (m *blobMachine) Restore(data []byte) error { m.Data = append([]byte(nil), data...); return nil }

// BenchmarkCandidateStateSize measures how application state size affects
// the time and memory needed to create and evaluate a candidate state.
func BenchmarkCandidateStateSize(b *testing.B) {
	for _, size := range []int{1024, 65536, 1048576} {
		b.Run(fmt.Sprintf("bytes_%d", size), func(b *testing.B) {
			s := &sequencer{factory: func() StateMachine { return &blobMachine{} }}
			room := &serverSession{state: &blobMachine{Data: make([]byte, size)}}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _, rejection, err := s.evaluateCommand(room, nil, Meta{})
				if err != nil || rejection != nil {
					b.Fatal("evaluation failed")
				}
			}
		})
	}
}

// BenchmarkReconnectHistory measures how long a client takes to reconnect
// and synchronize when the server has different amounts of saved request history.
func BenchmarkReconnectHistory(b *testing.B) {
	for _, records := range []int{10, 1000} {
		b.Run(fmt.Sprintf("outcomes_%d", records), func(b *testing.B) {
			b.StopTimer()
			server := startTestServer(b, b.TempDir())
			writer := dialTestClient(b, server.Addr(), "alice")
			writer.enter(b, ReqCreate, 0)
			for i := 1; i <= records; i++ {
				if err := writer.submit(uint64(i), 1); err != nil {
					b.Fatal(err)
				}
				writer.receive(b)
			}
			client := joinReal(b, server.Addr(), "alice", writer.room, &counterMachine{})
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				if err := client.Reconnect(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			assertCounter(b, client.CommittedView(), records)
		})
	}
}

// BenchmarkConflictResolution measures how long pending commands take to resolve
// with different delays, queue sizes, and frequencies of conflicting commands.
// It counts client rollback/rejection events independently of injected conflicts.
func BenchmarkConflictResolution(b *testing.B) {
	for _, delay := range []time.Duration{0, 5 * time.Millisecond} {
		for _, pendingCount := range []int{1, 8} {
			for _, every := range []int{0, 2} {
				b.Run(fmt.Sprintf("oneway_%dms/pending_%d/conflict_every_%d", delay.Milliseconds(), pendingCount, every), func(b *testing.B) {
					b.StopTimer()
					server := startTransitionServer(b, b.TempDir())
					p := startFaultProxy(b, server.Addr(), proxyFaults{})
					a := joinReal(b, p.listener.Addr().String(), "alice", 0, &transitionMachine{})
					rival := dialTestClient(b, server.Addr(), "rival")
					rival.enter(b, ReqJoin, a.ID())
					base, rivalSequence, rollbacks, rejections, conflicts := 0, uint64(0), 0, 0, 0
					// Observe every event, including ones that waitEvent would otherwise discard.
					waitObserved := func(kind EventType, id CommandID) {
						timer := time.NewTimer(testTimeout)
						defer timer.Stop()
						for {
							select {
							case event, ok := <-a.Events():
								if !ok {
									b.Fatal("client event channel closed")
								}
								switch event.Type {
								case EventRollback:
									rollbacks++
								case EventReject:
									rejections++
								}
								if event.Type == kind && event.CommandID == id {
									return
								}
							case <-timer.C:
								b.Fatalf("timed out waiting for %s: %+v", kind, id)
							}
						}
					}
					for i := 0; i < b.N; i++ {
						gate := make(chan struct{})
						p.configure(server.Addr(), proxyFaults{ReleaseSubmit: gate, RequestDelay: delay, ResponseDelay: delay})
						if err := a.Reconnect(); err != nil {
							b.Fatal(err)
						}
						conflict := every != 0 && i%every == 0
						b.StartTimer()
						ids := make([]CommandID, pendingCount)
						for j := range ids {
							ids[j] = submitReal(b, a, transitionCommand(base+j, base+j+1))
						}
						awaitSignal(b, p.submitHeld)
						if conflict {
							conflicts++ // Workload input, separate from observed rollback events.
							rivalSequence++
							if err := rival.send(clientRequest{Type: ReqSubmit, ClientID: rival.id, SessionID: rival.room, CommandID: CommandID{rival.id, rivalSequence}, Command: transitionCommand(base, base+10000)}); err != nil {
								b.Fatal(err)
							}
							if reply := rival.receive(b); reply.Type != ResCommit {
								b.Fatalf("rival rejected: %+v", reply)
							}
						}
						close(gate)
						for _, id := range ids {
							kind := EventCommit
							if conflict {
								kind = EventReject
							}
							waitObserved(kind, id)
						}
						b.StopTimer()
						if conflict {
							base += 10000
						} else {
							base += pendingCount
							// Drain the rival's copies of Alice's commits outside the timed region.
							for range ids {
								if got := rival.receive(b); got.Type != ResCommit {
									b.Fatal("missing broadcast")
								}
							}
						}
						assertCounter(b, a.View(), base)
						assertCounter(b, a.CommittedView(), base)
						// A no-op commit marks the end of this batch's event stream. A terminal
						// event can be followed by a rollback, so waiting only for verdicts
						// would miss trailing events (especially in the final batch).
						// Keep this synchronization outside the measured resolution time.
						rivalSequence++
						marker := CommandID{rival.id, rivalSequence}
						if err := rival.send(clientRequest{Type: ReqSubmit, ClientID: rival.id, SessionID: rival.room, CommandID: marker, Command: transitionCommand(base, base)}); err != nil {
							b.Fatal(err)
						}
						if reply := rival.receive(b); reply.Type != ResCommit || reply.CommandID != marker {
							b.Fatalf("batch marker failed: %+v", reply)
						}
						waitObserved(EventCommit, marker)
					}
					b.ReportMetric(float64(conflicts)/float64(b.N), "conflicts/batch")
					b.ReportMetric(float64(rollbacks)/float64(b.N), "rollbacks/batch")
					b.ReportMetric(float64(rejections)/float64(b.N*pendingCount), "rejected-fraction")
				})
			}
		}
	}
}
