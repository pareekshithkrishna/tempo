// A client creates or joins a session and maintains separate
// speculative and committed views. Server verdicts update committed state;
// conflicting predictions trigger rollback and replay of pending commands.
// Reconnection synchronizes with the server and resends unresolved submissions.
package tempo

import "time"

// ClientConfig identifies the server and the client joining a session.
type ClientConfig struct {
	// ServerAddr is the server's TCP address, for example "127.0.0.1:9000".
	ServerAddr string

	// ClientID is unique
	ClientID ClientID

	// SubmissionTimeout is the initial wait after sending before retrying a pending
	// command. Zero uses 500 ms; negative values are invalid. Retries back off.
	SubmissionTimeout time.Duration

	// SubmissionDelay adds a demo delay before each queued submission is sent.
	// Local prediction is immediate. Zero disables the delay.
	SubmissionDelay time.Duration

	// DisableAutoReconnect leaves recovery under application control. By default,
	// a detected disconnection retries the same server until recovery or Leave.
	DisableAutoReconnect bool
}

// EventType identifies a server verdict or a speculative state correction.
type EventType string

const (
	// EventCommit means the server accepts the command and commits the state.
	EventCommit EventType = "commit"
	// EventReject means the server rejected your command.
	EventReject EventType = "reject"
	// EventRollback means the client corrected it's prediction.
	EventRollback EventType = "rollback"
)

// Events are sent from the client to the application through the Session.Events
// channel. This will tell give the application information on what to show.
// Ex: We can use command to animate a command.
type Event struct {
	Type      EventType
	CommandID CommandID
	Command   Command
	Meta      Meta
	Result    Result

	// Err describes a rejection, it is nil for commits and rollbacks.
	Err error
}

// Session represents one client's connection to a room.
// Public methods must be safe to call concurrently.
type Session interface {
	// ID returns the room id to share with clients using JoinExisting.
	ID() SessionID

	// Submit assigns an ID, copies and queues cmd, and predicts its effect locally.
	// Local rejection still sends cmd to the server. A nil error means queued;
	// Events reports the server's verdict. An error means cmd was not queued.
	// During an outage Submit may return a disconnected error; recovery is automatic
	// unless DisableAutoReconnect is set. Already queued commands survive recovery.
	Submit(cmd Command) (CommandID, error)

	// View returns a snapshot of speculative state
	// Does not mutate state.
	View() []byte

	// CommittedView returns state only after commands are approved by the server
	// Does not mutate state.
	CommittedView() []byte

	// Events returns the same notification channel on every call, after state updates.
	// Rollback rebuilds predictions from committed state and pending commands;
	// local validation failures wait for server verdicts.
	// Callers must consume events.
	Events() <-chan Event

	// Reconnect establishes a new connection to the same room using the same room id.
	// It synchronizes committed state with the server and resends speculative moves
	// if still availabe with the server. It returns after synchronization, or on failure.
	// Reconnect returns an error after Leave.
	// Automatic recovery uses the same synchronization path; calling this manually
	// remains supported and is serialized with background reconnect attempts.
	Reconnect() error

	// Disconnect drops the current TCP connection without leaving the room or
	// discarding pending commands. Automatic recovery runs unless disabled.
	Disconnect() error

	// Leave disconnects and releases resources without deleting the room or undoing
	// commits. It does not wait for pending verdicts or events. Reconnect cannot be
	// called after Leave.
	Leave() error
}
