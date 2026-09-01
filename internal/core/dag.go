package core

import (
	"fmt"
	"os"
	"sync"
)

// TaskNode represents a node in a simple dependency DAG.
// Use it to coordinate fan-in/fan-out workflows: register tasks with dependencies,
// mark them complete, and consume ready tasks.
type TaskNode struct {
	ID           string
	Deps         []string
	Dependents   []string
	RemainingDep int
}

// DAGManager tracks task dependencies and emits ready nodes.
// It is intentionally minimal and not tied into the scheduler; callers can
// use it to gate message sends or tool requests once deps are satisfied.
type DAGManager struct {
	mu        sync.Mutex
	nodes     map[string]*TaskNode
	readyCh   chan *TaskNode
	completed map[string]bool
}

// NewDAGManager creates a new DAG manager with a buffered ready channel.
func NewDAGManager(buffer int) *DAGManager {
	if buffer == 0 {
		buffer = 16
	}
	return &DAGManager{
		nodes:     make(map[string]*TaskNode),
		readyCh:   make(chan *TaskNode, buffer),
		completed: make(map[string]bool),
	}
}

// AddNode registers a node and its dependencies. If all deps are already
// complete (or none), it is emitted to the ready channel.
func (d *DAGManager) AddNode(id string, deps []string) {
	d.mu.Lock()

	if _, exists := d.nodes[id]; exists {
		d.mu.Unlock()
		return
	}

	node := &TaskNode{ID: id, Deps: deps, RemainingDep: len(deps)}
	d.nodes[id] = node

	// If deps already completed, adjust remaining.
	remaining := 0
	for _, dep := range deps {
		if d.completed[dep] {
			continue
		}
		remaining++
		// Track reverse edge
		if depNode, ok := d.nodes[dep]; ok {
			depNode.Dependents = append(depNode.Dependents, id)
		}
	}
	node.RemainingDep = remaining

	// Check if ready before unlocking
	shouldSend := node.RemainingDep == 0
	d.mu.Unlock()

	// Send to channel after releasing lock to prevent blocking while holding lock
	if shouldSend {
		select {
		case d.readyCh <- node:
			// Successfully sent
		default:
			// CRITICAL: Channel buffer full - task will be dropped, workflow may stall
			fmt.Fprintf(os.Stderr, "CRITICAL: DAGManager readyCh full, dropping task %s (increase buffer size)\n", node.ID)
		}
	}
}

// Complete marks a node as done and may emit dependents that become ready.
func (d *DAGManager) Complete(id string) {
	d.mu.Lock()

	if d.completed[id] {
		d.mu.Unlock()
		return
	}
	d.completed[id] = true

	node, ok := d.nodes[id]
	if !ok {
		d.mu.Unlock()
		return
	}

	// Collect ready nodes while holding lock
	var readyNodes []*TaskNode
	for _, depID := range node.Dependents {
		if depNode, ok := d.nodes[depID]; ok {
			if depNode.RemainingDep > 0 {
				depNode.RemainingDep--
				if depNode.RemainingDep == 0 {
					readyNodes = append(readyNodes, depNode)
				}
			}
		}
	}
	d.mu.Unlock()

	// Send ready nodes after releasing lock to prevent blocking
	for _, readyNode := range readyNodes {
		select {
		case d.readyCh <- readyNode:
			// Successfully sent
		default:
			// CRITICAL: Channel buffer full - task will be dropped, workflow may stall
			fmt.Fprintf(os.Stderr, "CRITICAL: DAGManager readyCh full, dropping task %s (increase buffer size)\n", readyNode.ID)
		}
	}
}

// Ready returns the channel that emits nodes whose dependencies are satisfied.
func (d *DAGManager) Ready() <-chan *TaskNode {
	return d.readyCh
}
