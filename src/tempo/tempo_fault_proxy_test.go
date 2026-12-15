// A test-only JSON proxy injects repeatable faults between clients and the server.
package tempo

import (
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"
)

// proxyFaults are applied once, to the first submission or commit on each connection.
// ReleaseSubmit gates the first submission until the test explicitly releases it.
type proxyFaults struct {
	DropCommitCount    int             // Suppress this many commit replies before forwarding others.
	ReorderSubmits     bool            // Send the second submission before the first.
	DropSubmit         bool            // Suppress the first submitted request on each connection.
	RequestDelay       time.Duration   // Delay every submission.
	ResponseDelay      time.Duration   // Delay every commit reply.
	DuplicateSubmit    bool            // Forward the first submission twice with the same ID.
	DropCommit         bool            // Suppress the first commit reply but keep the connection.
	DisconnectOnCommit bool            // Disconnect before forwarding the first commit reply.
	ReleaseSubmit      <-chan struct{} // Hold the first submission until released.
}

// faultProxy injects logical-message faults, not TCP packet loss/reordering.
type faultProxy struct {
	listener       net.Listener
	target         string
	faults         proxyFaults
	requestFaulted chan struct{}
	submitHeld     chan struct{}     // Notifies the test that a request is being held.
	commitFaulted  chan struct{}     // Confirms a committed reply was suppressed.
	done           chan struct{}     // Releases held requests during proxy shutdown.
	finished       chan struct{}     // Closes after acceptance and bridge workers stop.
	mu             sync.Mutex        // Protects the socket registry during cleanup.
	requests       []clientRequest   // Captured submissions for identity/order assertions.
	connections    map[net.Conn]bool // Tracks both client-facing and server-facing sockets.
}

// startFaultProxy starts a local listener and arranges teardown after the test.
func startFaultProxy(t testing.TB, target string, faults proxyFaults) *faultProxy {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &faultProxy{listener: listener, target: target, faults: faults,
		requestFaulted: make(chan struct{}, 1), submitHeld: make(chan struct{}, 1), commitFaulted: make(chan struct{}, 1),
		done: make(chan struct{}), finished: make(chan struct{}), connections: make(map[net.Conn]bool)}
	go p.run()
	t.Cleanup(p.close)
	return p
}

// run accepts clients and starts one bridge per connection.
func (p *faultProxy) run() {
	// Each bridge closes its channel when both forwarding directions finish.
	var workers []chan struct{}
	// Defers run in reverse order: wait for bridges before signaling completion.
	defer close(p.finished)
	defer func() {
		for _, done := range workers {
			<-done
		}
	}()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		select {
		case <-p.done:
			p.mu.Unlock()
			client.Close()
			return
		default:
		}
		p.connections[client] = true
		p.mu.Unlock()
		done := make(chan struct{})
		workers = append(workers, done)
		go func() { defer close(done); p.bridge(client) }()
	}
}

// bridge connects one client to the real server and forwards decoded JSON messages.
func (p *faultProxy) bridge(client net.Conn) {
	p.mu.Lock()
	target, faults := p.target, p.faults
	p.mu.Unlock()
	defer func() { client.Close(); p.mu.Lock(); delete(p.connections, client); p.mu.Unlock() }()
	// A separate upstream connection carries the same client identity and requests.
	server, err := net.DialTimeout("tcp", target, testTimeout)
	if err != nil {
		return
	}
	p.mu.Lock()
	select {
	case <-p.done:
		p.mu.Unlock()
		server.Close()
		return
	default:
	}
	p.connections[server] = true
	p.mu.Unlock()
	defer func() { server.Close(); p.mu.Lock(); delete(p.connections, server); p.mu.Unlock() }()

	// Forward requests concurrently with responses; failure closes both sockets.
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		defer server.Close()
		defer client.Close()
		decoder, encoder := json.NewDecoder(client), json.NewEncoder(server)
		first := true
		var held *clientRequest
		for {
			var req clientRequest
			if decoder.Decode(&req) != nil {
				return
			}
			if faults.ReorderSubmits && req.Type == ReqSubmit {
				if held == nil && first {
					copy := req
					held = &copy
					continue
				}
				if held != nil {
					if encoder.Encode(req) != nil || encoder.Encode(*held) != nil {
						return
					}
					held = nil
					first = false
					select {
					case p.requestFaulted <- struct{}{}:
					default:
					}
					continue
				}
			}
			// Record what the client actually sent, including timeout retries.
			if req.Type == ReqSubmit {
				recorded := req
				recorded.Command = append(Command(nil), req.Command...)
				p.mu.Lock()
				p.requests = append(p.requests, recorded)
				p.mu.Unlock()
			}
			// Leave create/join untouched; inject only on the first submitted command.
			inject := first && req.Type == ReqSubmit
			if inject {
				first = false
				if faults.ReleaseSubmit != nil {
					select {
					case p.submitHeld <- struct{}{}:
					default:
					}
					// Wait for explicit release, or stop promptly if the test tears down.
					select {
					case <-faults.ReleaseSubmit:
					case <-p.done:
						return
					}
				}
			}
			if inject && faults.DropSubmit {
				select {
				case p.requestFaulted <- struct{}{}:
				default:
				}
				continue
			}
			if req.Type == ReqSubmit && !p.pause(faults.RequestDelay) {
				return
			}
			if encoder.Encode(req) != nil {
				return
			}
			// A second identical request tests deduplication above TCP delivery.
			if inject && faults.DuplicateSubmit {
				if encoder.Encode(req) != nil {
					return
				}
			}
		}
	}()
	// Closing sockets unblocks the request reader before waiting for its completion.
	defer func() { server.Close(); client.Close(); <-requestDone }()
	// This goroutine forwards responses and can suppress an already committed reply.
	decoder, encoder := json.NewDecoder(server), json.NewEncoder(client)
	dropBudget := faults.DropCommitCount
	first := true
	for {
		var response serverResponse
		if decoder.Decode(&response) != nil {
			return
		}
		if response.Type == ResCommit && dropBudget > 0 {
			dropBudget--
			select {
			case p.commitFaulted <- struct{}{}:
			default:
			}
			continue
		}
		if first && response.Type == ResCommit {
			first = false
			if faults.DropCommit || faults.DisconnectOnCommit {
				select {
				case p.commitFaulted <- struct{}{}:
				default:
				}
				if faults.DisconnectOnCommit {
					return
				}
				continue // Drop this reply while allowing later responses through.
			}
		}
		if response.Type == ResCommit && !p.pause(faults.ResponseDelay) {
			return
		}
		if encoder.Encode(response) != nil {
			return
		}
	}
}

// close releases gates, closes tracked sockets, and waits for bridge cleanup.
// Called once by test cleanup.
func (p *faultProxy) close() {
	close(p.done)
	p.listener.Close()
	p.mu.Lock()
	for conn := range p.connections {
		conn.Close()
	}
	p.mu.Unlock()
	<-p.finished
}

// pause models delay while remaining interruptible by test cleanup.
func (p *faultProxy) pause(delay time.Duration) bool {
	if delay == 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-p.done:
		return false
	}
}

// disconnectAll models a temporary outage without stopping the proxy listener.
func (p *faultProxy) disconnectAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.connections {
		conn.Close()
	}
}

// Configure only future bridges; active bridges retain their original schedule.
func (p *faultProxy) configure(target string, faults proxyFaults) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target, p.faults = target, faults
}

// submissionHistory returns an independent snapshot of requests seen by the proxy.
func (p *faultProxy) submissionHistory() []clientRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]clientRequest(nil), p.requests...)
}
