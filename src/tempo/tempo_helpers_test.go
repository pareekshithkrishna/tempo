// Shared test application and TCP clients used to exercise the real server.
package tempo

import (
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"
)

// Test timeout to prevent hanging
const testTimeout = 5 * time.Second

type counterMachine struct{ Value int }

// Apply adds the integer to the counter, with invalid commands leaving state as is.
func (m *counterMachine) Apply(cmd Command, _ Meta) (Result, error) {
	var delta int
	if err := json.Unmarshal(cmd, &delta); err != nil {
		return nil, err
	}

	// Reject negative numbers
	if delta < 0 {
		return nil, errors.New("negative addition")
	}
	m.Value += delta
	return m.Snapshot(), nil
}

func (m *counterMachine) Snapshot() []byte {
	data, _ := json.Marshal(m.Value)
	return data
}

// Restore replaces the counter with the snapshot's value
func (m *counterMachine) Restore(data []byte) error {
	var value int
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	m.Value = value
	return nil
}

// startTestServer chooses a free local port and closes the server after the test.
// The caller supplies the WAL directory so restart tests can reuse its history.
func startTestServer(t testing.TB, dir string) Sequencer {
	s, err := StartSequencer(ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir}, func() StateMachine { return &counterMachine{} })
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

// wireClient allows us to mock the Tempo client
type wireClient struct {
	conn    net.Conn
	encoder *json.Encoder
	decoder *json.Decoder
	id      ClientID
	room    SessionID
}

// dialTestClient opens a real TCP connection and registers automatic socket cleanup.
func dialTestClient(t testing.TB, addr string, id ClientID) *wireClient {
	conn, err := net.DialTimeout("tcp", addr, testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &wireClient{conn: conn, encoder: json.NewEncoder(conn), decoder: json.NewDecoder(conn), id: id}
}

// send writes one request with a fresh deadline; it does not wait for a verdict.
func (c *wireClient) send(req clientRequest) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(testTimeout)); err != nil {
		return err
	}
	return c.encoder.Encode(req)
}

// receive waits for one response and fails the test on a read error or timeout.
func (c *wireClient) receive(t testing.TB) serverResponse {
	if err := c.conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	var response serverResponse
	if err := c.decoder.Decode(&response); err != nil {
		t.Fatal(err)
	}
	return response
}

// enter creates or joins a room, requires successful synchronization, and saves its ID.
func (c *wireClient) enter(t testing.TB, kind ReqType, room SessionID) serverResponse {
	if err := c.send(clientRequest{Type: kind, ClientID: c.id, SessionID: room}); err != nil {
		t.Fatal(err)
	}
	response := c.receive(t)
	if response.Type != ResSync {
		t.Fatalf("expected sync, got %+v", response)
	}
	c.room = response.SessionID
	return response
}

// submit encodes an addition using the supplied sequence, allowing deliberate retries.
func (c *wireClient) submit(sequence uint64, delta int) error {
	data, _ := json.Marshal(delta)
	return c.send(clientRequest{Type: ReqSubmit, ClientID: c.id, SessionID: c.room,
		CommandID: CommandID{ClientID: c.id, Sequence: sequence}, Command: data})
}

// assertCounter checks application state rather than just successful delivery.
func assertCounter(t testing.TB, snapshot []byte, expected int) {
	var value int
	if err := json.Unmarshal(snapshot, &value); err != nil {
		t.Fatal(err)
	}
	if value != expected {
		t.Fatalf("counter = %d, want %d", value, expected)
	}
}

// awaitSignal waits for a confirmed fault event instead of guessing with sleeps.
func awaitSignal(t testing.TB, signal <-chan struct{}) {
	select {
	case <-signal:
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for fault injection")
	}
}
