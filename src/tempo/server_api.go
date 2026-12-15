// The server handles all sessions. This includes WAL, committed states, and
// restoring joining and reconnecting clients. The server does this by starting
// a sequencer, with the sequencer handling all clients' TCP connections/request
package tempo

import "errors"

var ErrNotImplemented = errors.New("tempo: not implemented")

// SessionID identifies a session managed by the sequencer.
type SessionID uint64

// ClientID is a identity used across reconnections.
type ClientID string

// Command is an application-defined serialized action. Applications define its
// encoding so that the server and every client interpret it identically.
type Command []byte

// Result is the application-defined serialized output of an accepted command.
type Result []byte

// CommandID is attatched to a submission from the client
type CommandID struct {
	ClientID ClientID
	// Sequence is used to tell the client the next number to use for its next new command.
	Sequence uint64
}

// Meta contains the sequencer's authoritative ordering information. Positions
// and logical times start at one and increase within each session. Speculation
// uses provisional values that may differ from the eventual committed values.
type Meta struct {
	Pos         uint64
	LogicalTime uint64
	ClientID    ClientID
	// UnixMillis records the server's evaluation time in milliseconds since the
	// Unix epoch. Client predictions and older log records leave it at zero.
	UnixMillis int64
}

// StateMachine defines the deterministic application logic used by both sides.
// Identical initial states, commands, and metadata must produce identical states
// and results. Tempo serializes calls to each instance; applications must not
// mutate an instance while Tempo owns it.
type StateMachine interface {
	// Apply validates cmd and applies it to the current state. A validation
	// error must leave the state unchanged. Local speculative success is only
	// a prediction; only the sequencer can accept or reject a submission.
	Apply(cmd Command, meta Meta) (Result, error)

	// Snapshot returns an independent serialized copy of the current state.
	// The caller may retain or modify it without changing the state machine.
	Snapshot() []byte

	// Restore replaces the current state with snap, for synchronization,
	// rollback, or recovery. An invalid snapshot returns an error and leaves
	// the state unchanged. The implementation must not retain mutable aliases.
	Restore(snap []byte) error
}

// StateMachineFactory creates a fresh state machine in the same initial state
// on every call. Each session needs its own instance to keep rooms isolated.
// The factory must support concurrent calls for different sessions.
type StateMachineFactory func() StateMachine

// ServerConfig specifies the sequencer's network and storage settings.
type ServerConfig struct {
	CheckpointEvery uint64 // New command outcomes between checkpoints; 0 disables automatic saves.
	// ListenAddr is the TCP address to bind, for example "127.0.0.1:9000".
	// Port zero requests an available port, obtainable through Addr.
	ListenAddr string

	// WALDir stores durable session records, commands, and command identities.
	// Reusing this directory on restart restores previously committed state
	// and the information needed to recognize duplicate submissions.
	WALDir string
}

// Sequencer handles room creation, joining, command validation and ordering,
// and client synchronization over TCP. Commands from one client are processed
// in submission order. Accepted commands must be durably logged before being
// acknowledged or broadcast as committed. Rejected commands must not change
// the authoritative application state.
type Sequencer interface {
	// Addr returns the actual TCP listening address, including the bound port.
	Addr() string

	// Close stops accepting work, closes client connections, and closes the
	// WAL. It waits for server workers to exit and reports storage/close errors.
	Close() error
}
