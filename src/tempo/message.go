package tempo

type ReqType int

const (
	ReqCreate ReqType = iota
	ReqJoin
	ReqSubmit
)

type clientRequest struct {
	Type      ReqType
	ClientID  ClientID
	SessionID SessionID
	CommandID CommandID
	Command   Command
}

type ResType int

const (
	ResSync ResType = iota
	ResCommit
	ResReject
	ResError
)

type serverResponse struct {
	Type      ResType
	SessionID SessionID

	// Used for ResSync
	Snapshot    []byte
	Position    uint64
	LogicalTime uint64

	// Used for ResCommit or ResReject
	CommandID CommandID

	// Used for ResCommit
	Command Command
	Meta    Meta
	Result  Result

	// Used for ResReject or ResError
	Error string

	// Used for ResSync
	NextSequence uint64
	Outcomes     []commandOutcome
}

type commandOutcome struct {
	CommandID CommandID
	Accepted  bool
	Meta      Meta
	Result    Result
	Error     string
}
