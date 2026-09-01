package core

// IDs carried over from the origin runtime. Only MsgID/ToolID/AgentID/ConvID
// survive as journal correlation fields; the actor scheduler that minted them is gone.
type (
	AgentID uint32
	ToolID  uint32
	ConvID  uint64
	MsgID   uint64
)

const (
	InvalidAgentID AgentID = 0
	InvalidToolID  ToolID  = 0
	InvalidConvID  ConvID  = 0
	InvalidMsgID   MsgID   = 0
)

// === Tool Status ===

type ToolStatus int

const (
	ToolPending ToolStatus = iota
	ToolComplete
	ToolFailed
	ToolTimeout
	ToolCanceled
)

func (s ToolStatus) String() string {
	switch s {
	case ToolPending:
		return "PENDING"
	case ToolComplete:
		return "COMPLETE"
	case ToolFailed:
		return "FAILED"
	case ToolTimeout:
		return "TIMEOUT"
	case ToolCanceled:
		return "CANCELED"
	default:
		return "UNKNOWN"
	}
}

// ToolChunk is an incremental piece of tool output.
type ToolChunk struct {
	Index   int    `json:"index"`
	Data    any    `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
	IsFinal bool   `json:"is_final,omitempty"`
	Raw     []byte `json:"raw,omitempty"`
}
