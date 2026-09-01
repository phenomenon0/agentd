// ============================================================================
// Approval Broker - Manages blocking confirmation channels for agent runs
// ============================================================================
// Provides:
// - Per-run approval channels for blocking on user confirmation
// - Thread-safe registration and signaling
// - Timeout support for confirmation requests
// - Integration with SSE streaming for UI interrupts

package core

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// ApprovalRequest represents a pending approval request
type ApprovalRequest struct {
	RunID       RunID         `json:"run_id"`
	RequestID   string        `json:"request_id"`
	ToolCallID  string        `json:"tool_call_id,omitempty"` // the deck may answer with this id instead of RequestID
	ToolName    string        `json:"tool_name"`
	ToolArgs    any           `json:"tool_args"`
	RiskLevel   ToolRisk      `json:"risk_level"`
	Description string        `json:"description"`
	FilePath    string        `json:"file_path,omitempty"`
	CreatedAt   time.Time     `json:"created_at"`
	Timeout     time.Duration `json:"timeout"`
}

// ApprovalResponse represents the user's response to an approval request
type ApprovalResponse struct {
	Approved bool   `json:"approved"`
	Reason   string `json:"reason,omitempty"`
}

// ApprovalBroker manages approval channels for runs
type ApprovalBroker struct {
	mu       sync.RWMutex
	channels map[string]chan ApprovalResponse // requestID -> response channel
	pending  map[RunID][]*ApprovalRequest     // runID -> pending requests
}

// NewApprovalBroker creates a new approval broker
func NewApprovalBroker() *ApprovalBroker {
	return &ApprovalBroker{
		channels: make(map[string]chan ApprovalResponse),
		pending:  make(map[RunID][]*ApprovalRequest),
	}
}

// RequestApproval creates an approval request and blocks until response or timeout
func (b *ApprovalBroker) RequestApproval(ctx context.Context, req *ApprovalRequest) (*ApprovalResponse, error) {
	b.mu.Lock()

	// Create response channel
	respChan := make(chan ApprovalResponse, 1)
	b.channels[req.RequestID] = respChan
	b.pending[req.RunID] = append(b.pending[req.RunID], req)

	b.mu.Unlock()

	// Cleanup on return
	defer func() {
		b.mu.Lock()
		delete(b.channels, req.RequestID)
		// Remove from pending
		pending := b.pending[req.RunID]
		for i, p := range pending {
			if p.RequestID == req.RequestID {
				b.pending[req.RunID] = append(pending[:i], pending[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
	}()

	// Set timeout context
	var timeoutCtx context.Context
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		timeoutCtx, cancel = context.WithTimeout(ctx, req.Timeout)
	} else {
		// Default 5 minute timeout
		timeoutCtx, cancel = context.WithTimeout(ctx, 5*time.Minute)
	}
	defer cancel()

	// Wait for response or timeout
	select {
	case resp := <-respChan:
		return &resp, nil
	case <-timeoutCtx.Done():
		if ctx.Err() != nil {
			return nil, fmt.Errorf("approval cancelled: %w", ctx.Err())
		}
		return nil, fmt.Errorf("approval timeout after %v", req.Timeout)
	}
}

// Approve signals approval for a request
func (b *ApprovalBroker) Approve(requestID string) error {
	return b.respond(requestID, ApprovalResponse{Approved: true})
}

// Reject signals rejection for a request
func (b *ApprovalBroker) Reject(requestID string, reason string) error {
	return b.respond(requestID, ApprovalResponse{Approved: false, Reason: reason})
}

// respond sends a response to a pending request
func (b *ApprovalBroker) respond(requestID string, resp ApprovalResponse) error {
	b.mu.RLock()
	ch, ok := b.channels[requestID]
	b.mu.RUnlock()

	if !ok {
		return fmt.Errorf("no pending approval request: %s", requestID)
	}

	// Non-blocking send (channel is buffered)
	select {
	case ch <- resp:
		return nil
	default:
		return fmt.Errorf("approval already responded: %s", requestID)
	}
}

// GetPendingRequests returns pending approval requests for a run
func (b *ApprovalBroker) GetPendingRequests(runID RunID) []*ApprovalRequest {
	b.mu.RLock()
	defer b.mu.RUnlock()

	pending := b.pending[runID]
	result := make([]*ApprovalRequest, len(pending))
	copy(result, pending)
	return result
}

// GetPendingRequest returns a specific pending request
func (b *ApprovalBroker) GetPendingRequest(requestID string) *ApprovalRequest {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, reqs := range b.pending {
		for _, req := range reqs {
			if req.RequestID == requestID {
				return req
			}
		}
	}
	return nil
}

// HasPendingRequests checks if a run has pending approval requests
func (b *ApprovalBroker) HasPendingRequests(runID RunID) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.pending[runID]) > 0
}

// CancelAll cancels all pending requests for a run
func (b *ApprovalBroker) CancelAll(runID RunID) {
	b.mu.Lock()
	defer b.mu.Unlock()

	pending := b.pending[runID]
	for _, req := range pending {
		if ch, ok := b.channels[req.RequestID]; ok {
			select {
			case ch <- ApprovalResponse{Approved: false, Reason: "run cancelled"}:
			default:
			}
			delete(b.channels, req.RequestID)
		}
	}
	delete(b.pending, runID)
}

// Stats returns broker statistics
func (b *ApprovalBroker) Stats() map[string]int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	totalPending := 0
	for _, reqs := range b.pending {
		totalPending += len(reqs)
	}

	return map[string]int{
		"pending_requests": totalPending,
		"active_runs":      len(b.pending),
	}
}
