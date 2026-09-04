// ============================================================================
// Agent-GO HTTP Server
// ============================================================================
// Provides:
// - REST API for managing agent runs
// - SSE streaming for real-time events
// - Approval/rejection endpoints for interrupts
// - Health check and status endpoints

package server

import (
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/phenomenon0/agentd/internal/core"
	"github.com/phenomenon0/agentd/internal/tools"

	"github.com/google/uuid"
)

// ============================================================================
// Server Configuration
// ============================================================================

type ServerConfig struct {
	Port          int      `json:"port"`
	Host          string   `json:"host"`
	DBPath        string   `json:"db_path"`
	DefaultMode   string   `json:"default_mode"`
	LLMBaseURL    string   `json:"llm_base_url"`
	LLMModel      string   `json:"llm_model"`
	WorkspaceRoot string   `json:"workspace_root"`
	Token         string   `json:"-"`            // AGENTD_TOKEN; empty = open (local default)
	WrapKey       []byte   `json:"-"`            // run_secrets wrapping-key material (AGENTD_WRAP_KEY / --wrap-key-file); nil = vault disabled
	EgressAllow   []string `json:"egress_allow"` // extra hostnames; loopback + LLM host always allowed
}

func DefaultServerConfig() ServerConfig {
	homeDir, _ := os.UserHomeDir()
	return ServerConfig{
		Port:          4245,
		Host:          "127.0.0.1",
		DBPath:        filepath.Join(homeDir, ".agentd", "agentd.db"),
		DefaultMode:   "BUILD",
		LLMBaseURL:    "http://localhost:8080/v1", // llama.cpp default
		LLMModel:      "default",                  // llama.cpp uses loaded model
		WorkspaceRoot: ".",
	}
}

// ============================================================================
// Server
// ============================================================================

// Version is reported by GET /health (the deck shows it in the agent status pane).
const Version = "0.1.0-m3"

type Server struct {
	config   ServerConfig
	store    core.RunStore
	vault    core.SecretStore // run_secrets vault (spec C.2); agentd's store is SQLite and implements it
	runLog   *core.RunLog     // server-side journal writes (RUN_CANCELLED)
	recovery *core.RecoveryService
	workerID string

	// Active runs
	mu   sync.RWMutex
	runs map[string]*runState
}

type runState struct {
	loop      *core.AgentLoop
	cancel    context.CancelFunc
	done      chan struct{}
	cancelled atomic.Bool // set by POST /runs/{id}/cancel; distinguishes abort from SIGTERM (resumable)
}

func NewServer(config ServerConfig) (*Server, error) {
	workspaceRoot, err := canonicalWorkspaceRoot(config.WorkspaceRoot)
	if err != nil {
		return nil, fmt.Errorf("invalid configured workspace root: %w", err)
	}
	config.WorkspaceRoot = workspaceRoot

	// Create store (SQLite in agentd standalone; the vault wrap key, when
	// configured, enables run_secrets — spec C.2.3).
	storeCfg := core.DefaultSQLiteStoreConfig(config.DBPath)
	storeCfg.WrapKey = config.WrapKey
	store, err := core.NewSQLiteRunEventStore(storeCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create store: %w", err)
	}

	// Generate worker ID
	workerID := uuid.New().String()

	// Create checkpoint manager with defaults
	checkpoint := core.NewCheckpointManager(store, core.DefaultCheckpointConfig())

	// Create recovery service
	recoveryConfig := core.DefaultRecoveryConfig()
	recoveryConfig.WorkerID = workerID
	recoveryConfig.Tools = core.NewRegistry(tools.Builtins(nil)...) // names only; never runs a tool
	recovery := core.NewRecoveryService(store, checkpoint, recoveryConfig)

	core.InstallEgressGuard(append([]string{config.LLMBaseURL}, config.EgressAllow...)...)

	s := &Server{
		config:   config,
		store:    store,
		vault:    store, // SQLiteRunEventStore implements SecretStore; server talks only to the interface
		runLog:   core.NewRunLog(store),
		recovery: recovery,
		workerID: workerID,
		runs:     make(map[string]*runState),
	}
	recovery.SetRunHandler(s.resumeRun)
	return s, nil
}

func (s *Server) Close() error {
	return s.store.Close()
}

// ============================================================================
// HTTP Handlers
// ============================================================================

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// This API can execute shell and file tools. Cross-origin browser access is
	// intentionally disabled; same-origin requests and server-side clients do
	// not require CORS response headers.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// Opt-in bearer auth (the deck already sends Authorization when AGENT_TS_TOKEN/DECK_TOKEN is set).
	if s.config.Token != "" && r.URL.Path != "/health" {
		if !validBearerToken(r.Header.Get("Authorization"), s.config.Token) {
			writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
			return
		}
	}

	// Route requests
	switch {
	case r.URL.Path == "/health":
		s.handleHealth(w, r)
	case r.URL.Path == "/providers":
		s.handleProviders(w, r)
	case r.URL.Path == "/runs" && r.Method == "GET":
		s.handleListRuns(w, r)
	case r.URL.Path == "/runs" && r.Method == "POST":
		s.handleStartRun(w, r)
	case matchPath(r.URL.Path, "/runs/*/events"):
		s.handleRunEvents(w, r)
	case matchPath(r.URL.Path, "/runs/*/pause"):
		s.handlePause(w, r)
	case matchPath(r.URL.Path, "/runs/*/resume"):
		s.handleResume(w, r)
	case matchPath(r.URL.Path, "/runs/*/status"):
		s.handleGetRunStatus(w, r)
	case matchPath(r.URL.Path, "/runs/*/approve"):
		s.handleApprove(w, r)
	case matchPath(r.URL.Path, "/runs/*/reject"):
		s.handleReject(w, r)
	case matchPath(r.URL.Path, "/runs/*/cancel"):
		s.handleCancel(w, r)
	case matchPath(r.URL.Path, "/runs/*"):
		s.handleGetRun(w, r)
	default:
		http.NotFound(w, r)
	}
}

func validBearerToken(header, token string) bool {
	if token == "" {
		return true
	}
	expected := "Bearer " + token
	if len(header) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(header), []byte(expected)) == 1
}

func isLoopbackHost(host string) bool {
	host = strings.TrimSpace(strings.Trim(host, "[]"))
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func validateListenSecurity(config ServerConfig) error {
	if !isLoopbackHost(config.Host) && strings.TrimSpace(config.Token) == "" {
		return fmt.Errorf("refusing non-loopback host %q without AGENTD_TOKEN", config.Host)
	}
	return nil
}

func canonicalWorkspaceRoot(root string) (string, error) {
	if strings.TrimSpace(root) == "" {
		return "", errors.New("workspace root is empty")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("not a directory")
	}
	return filepath.Clean(real), nil
}

// resolveWorkspaceRoot treats relative request paths as children of the
// configured root and rejects traversal and symlink escapes.
func resolveWorkspaceRoot(baseRoot, requested string) (string, error) {
	base, err := canonicalWorkspaceRoot(baseRoot)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(requested) == "" {
		return base, nil
	}
	candidate := requested
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(base, candidate)
	}
	real, err := canonicalWorkspaceRoot(candidate)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(base, real)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("workspace root escapes configured root")
	}
	return real, nil
}

// matchPath checks if path matches pattern with * wildcards
func matchPath(path, pattern string) bool {
	// Simple implementation - just check prefix/suffix
	parts := splitPattern(pattern)
	if len(parts) != 2 {
		return path == pattern
	}
	return len(path) > len(parts[0])+len(parts[1]) &&
		path[:len(parts[0])] == parts[0] &&
		path[len(path)-len(parts[1]):] == parts[1]
}

func splitPattern(pattern string) []string {
	for i, c := range pattern {
		if c == '*' {
			return []string{pattern[:i], pattern[i+1:]}
		}
	}
	return nil
}

func extractRunID(path, pattern string) string {
	parts := splitPattern(pattern)
	if parts == nil {
		return ""
	}
	return path[len(parts[0]) : len(path)-len(parts[1])]
}

// ============================================================================
// Health Check
// ============================================================================

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	// Check LLM availability
	client := core.NewLLMClient(core.LLMClientConfig{
		BaseURL: s.config.LLMBaseURL,
		Timeout: 5 * time.Second,
	})

	llmStatus := "ok"
	if err := client.HealthCheck(r.Context()); err != nil {
		llmStatus = fmt.Sprintf("error: %v", err)
	}

	resp := map[string]any{
		"status":  "ok",
		"version": Version,
		"time":    time.Now().Format(time.RFC3339),
		"llm": map[string]string{
			"base_url": s.config.LLMBaseURL,
			"model":    s.config.LLMModel,
			"status":   llmStatus,
		},
		"broker": s.brokerStats(),
	}

	writeJSON(w, http.StatusOK, resp)
}

// ============================================================================
// Provider Configuration
// ============================================================================

// ProviderInfo describes an LLM provider
type ProviderInfo struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Description  string   `json:"description"`
	BaseURL      string   `json:"base_url"`
	DefaultModel string   `json:"default_model"`
	Models       []string `json:"models"`
	RequiresKey  bool     `json:"requires_key"`
	KeyEnvVar    string   `json:"key_env_var,omitempty"`
	Available    bool     `json:"available"`
}

func (s *Server) handleProviders(w http.ResponseWriter, r *http.Request) {
	// Check which providers are available
	ollamaAvailable := false
	ollamaModels := []string{}

	// Check Ollama
	ollamaURL := os.Getenv("OLLAMA_URL")
	if ollamaURL == "" {
		ollamaURL = "http://localhost:11434"
	}
	if resp, err := http.Get(ollamaURL + "/api/tags"); err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == 200 {
			ollamaAvailable = true
			var tagsResp struct {
				Models []struct {
					Name string `json:"name"`
				} `json:"models"`
			}
			if json.NewDecoder(resp.Body).Decode(&tagsResp) == nil {
				for _, m := range tagsResp.Models {
					ollamaModels = append(ollamaModels, m.Name)
				}
			}
		}
	}

	providers := []ProviderInfo{
		{
			ID:           "ollama",
			Name:         "Ollama (Local)",
			Description:  "Run models locally - FREE, private, offline",
			BaseURL:      ollamaURL + "/v1",
			DefaultModel: "qwen3:8b",
			Models:       ollamaModels,
			RequiresKey:  false,
			Available:    ollamaAvailable,
		},
		{
			ID:           "deepseek",
			Name:         "DeepSeek",
			Description:  "Best value cloud LLM - $0.14/M tokens",
			BaseURL:      "https://api.deepseek.com/v1",
			DefaultModel: "deepseek-chat",
			Models:       []string{"deepseek-chat", "deepseek-coder", "deepseek-reasoner"},
			RequiresKey:  true,
			KeyEnvVar:    "DEEPSEEK_API_KEY",
			Available:    os.Getenv("DEEPSEEK_API_KEY") != "",
		},
		{
			ID:           "cerebras",
			Name:         "Cerebras",
			Description:  "Ultra-fast inference - 2000+ tokens/sec",
			BaseURL:      "https://api.cerebras.ai/v1",
			DefaultModel: "llama-3.3-70b",
			Models:       []string{"llama-3.3-70b", "llama3.1-8b", "qwen-3-32b"},
			RequiresKey:  true,
			KeyEnvVar:    "CEREBRAS_API_KEY",
			Available:    os.Getenv("CEREBRAS_API_KEY") != "",
		},
		{
			ID:           "openrouter",
			Name:         "OpenRouter",
			Description:  "200+ models - GPT-4, Claude, Llama, etc.",
			BaseURL:      "https://openrouter.ai/api/v1",
			DefaultModel: "openai/gpt-4o-mini",
			Models:       []string{"openai/gpt-4o-mini", "openai/gpt-4o", "anthropic/claude-3-5-sonnet", "meta-llama/llama-3.1-70b"},
			RequiresKey:  true,
			KeyEnvVar:    "OPENROUTER_API_KEY",
			Available:    os.Getenv("OPENROUTER_API_KEY") != "",
		},
		{
			ID:           "anthropic",
			Name:         "Anthropic (Direct)",
			Description:  "Direct Claude API access",
			BaseURL:      "https://api.anthropic.com/v1",
			DefaultModel: "claude-3-5-sonnet-20241022",
			Models:       []string{"claude-3-5-sonnet-20241022", "claude-3-opus-20240229", "claude-3-haiku-20240307"},
			RequiresKey:  true,
			KeyEnvVar:    "ANTHROPIC_API_KEY",
			Available:    os.Getenv("ANTHROPIC_API_KEY") != "",
		},
	}

	// Include current server config
	resp := map[string]any{
		"providers": providers,
		"current": map[string]string{
			"base_url": s.config.LLMBaseURL,
			"model":    s.config.LLMModel,
		},
	}

	writeJSON(w, http.StatusOK, resp)
}

// ============================================================================
// Run Management
// ============================================================================

// LLMConfigOverride allows per-request LLM settings
type LLMConfigOverride struct {
	// Provider preset: "ollama", "deepseek", "cerebras", "openrouter", "anthropic"
	// If set, BaseURL and Model defaults are derived from the provider
	Provider string `json:"provider,omitempty"`

	// Direct config (overrides provider defaults if set)
	BaseURL string `json:"base_url,omitempty"`
	Model   string `json:"model,omitempty"`

	// API key for cloud providers (passed from browser secret field)
	APIKey string `json:"api_key,omitempty"`
}

// wireToolCall is the deck's flattened tool call (not OpenAI's {function:{…}} shape).
type wireToolCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"` // JSON string or object
}

// wireMessage is one deck history item (agent-ts ChatMessageWire).
type wireMessage struct {
	Role       string         `json:"role"` // "user", "assistant", "system", "tool"
	Content    string         `json:"content"`
	ToolCalls  []wireToolCall `json:"tool_calls,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	Name       string         `json:"name,omitempty"`
	IsError    bool           `json:"is_error,omitempty"` // informational; the tool message content already says so
}

func (m wireMessage) toCore() core.ChatMessage {
	out := core.ChatMessage{Role: m.Role, Content: m.Content, ToolCallID: m.ToolCallID, Name: m.Name}
	for _, tc := range m.ToolCalls {
		args := "{}"
		if len(tc.Arguments) > 0 {
			args = string(tc.Arguments)
			var str string
			if json.Unmarshal(tc.Arguments, &str) == nil { // already a JSON-encoded string
				args = str
			}
		}
		out.ToolCalls = append(out.ToolCalls, core.ToolCall{ID: tc.ID, Type: "function",
			Function: core.FunctionCall{Name: tc.Name, Arguments: args}})
	}
	return out
}

var runIDRe = regexp.MustCompile(`^[A-Za-z0-9_.\-:]{1,128}$`)

type StartRunRequest struct {
	// Legacy: single query (used if Messages is empty)
	Query string `json:"query,omitempty"`

	// New: full conversation history
	Messages []wireMessage `json:"messages,omitempty"`

	// Thread ID for correlation (UI uses this to group runs)
	ThreadID string `json:"thread_id,omitempty"`

	// Client-chosen run id (deck links artifacts/approvals by it); echoed when valid, else minted
	RunID string `json:"run_id,omitempty"`

	// Replaces the whole default system prompt when set
	SystemPrompt string `json:"system_prompt,omitempty"`

	// Workspace and mode
	WorkspaceRoot string `json:"workspace_root,omitempty"`
	Mode          string `json:"mode,omitempty"`
	MaxSteps      int    `json:"max_steps,omitempty"`

	// LLM config override (optional - uses server defaults if not provided)
	LLM *LLMConfigOverride `json:"llm,omitempty"`

	// Tool bridge URL for calling Control-Deck tools (image gen, etc.)
	ToolBridgeURL string `json:"tool_bridge_url,omitempty"`

	// Accepted for wire compatibility; not consumed (deck tools arrive via ToolBridgeURL; MCP client is v0.2)
	MCPURL string `json:"mcp_url,omitempty"`
}

type StartRunResponse struct {
	RunID string `json:"run_id"`
}

func (s *Server) handleStartRun(w http.ResponseWriter, r *http.Request) {
	var req StartRunRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// Extract user query from messages or legacy query field
	var userQuery string
	var messages []core.ChatMessage

	if len(req.Messages) > 0 {
		// New format: use messages array
		for _, m := range req.Messages {
			messages = append(messages, m.toCore())
		}
		// Extract last user message as the "query" for logging
		for i := len(req.Messages) - 1; i >= 0; i-- {
			if req.Messages[i].Role == "user" {
				userQuery = req.Messages[i].Content
				break
			}
		}
	} else if req.Query != "" {
		// Legacy format: single query
		userQuery = req.Query
		messages = []core.ChatMessage{
			{Role: "user", Content: req.Query},
		}
	} else {
		writeError(w, http.StatusBadRequest, "either 'query' or 'messages' is required")
		return
	}
	if req.LLM != nil && (strings.TrimSpace(req.LLM.BaseURL) == "" || strings.TrimSpace(req.LLM.Model) == "") {
		writeError(w, http.StatusBadRequest, "'llm' must be an object with non-empty 'base_url' and 'model' strings ('provider' string, 'api_key' string|null)")
		return
	}

	// Apply defaults
	workspace, err := resolveWorkspaceRoot(s.config.WorkspaceRoot, req.WorkspaceRoot)
	if err != nil {
		writeError(w, http.StatusBadRequest, "workspace_root must resolve inside the configured workspace")
		return
	}
	mode := req.Mode
	if mode == "" {
		mode = s.config.DefaultMode
	}
	maxSteps := req.MaxSteps
	if maxSteps == 0 {
		maxSteps = 50
	}

	// LLM config: use override if provided, else server defaults
	llmBaseURL := s.config.LLMBaseURL
	llmModel := s.config.LLMModel
	llmAPIKey := ""
	llmProvider := ""

	if req.LLM != nil {
		llmProvider = req.LLM.Provider
		// Apply provider preset first (if specified)
		if req.LLM.Provider != "" {
			switch strings.ToLower(req.LLM.Provider) {
			case "ollama":
				llmBaseURL = "http://localhost:11434/v1"
				if llmModel == "" || llmModel == "default" {
					llmModel = "qwen3:8b"
				}
			case "deepseek":
				llmBaseURL = "https://api.deepseek.com/v1"
				if llmModel == "" || llmModel == "default" {
					llmModel = "deepseek-chat"
				}
			case "deepseek-r1", "deepseek-reasoner":
				llmBaseURL = "https://api.deepseek.com/v1"
				llmModel = "deepseek-reasoner"
			case "deepseek-coder":
				llmBaseURL = "https://api.deepseek.com/v1"
				llmModel = "deepseek-coder"
			case "cerebras":
				llmBaseURL = "https://api.cerebras.ai/v1"
				if llmModel == "" || llmModel == "default" {
					llmModel = "llama-3.3-70b"
				}
			case "openrouter":
				llmBaseURL = "https://openrouter.ai/api/v1"
				if llmModel == "" || llmModel == "default" {
					llmModel = "openai/gpt-4o-mini"
				}
			case "anthropic":
				llmBaseURL = "https://api.anthropic.com/v1"
				if llmModel == "" || llmModel == "default" {
					llmModel = "claude-3-5-sonnet-20241022"
				}
			}
		}

		// Direct overrides take precedence
		if req.LLM.BaseURL != "" {
			llmBaseURL = req.LLM.BaseURL
		}
		if req.LLM.Model != "" {
			llmModel = req.LLM.Model
		}
		if req.LLM.APIKey != "" {
			llmAPIKey = req.LLM.APIKey
		}
	}

	// Thread ID: use provided or generate
	threadID := req.ThreadID
	if threadID == "" {
		threadID = uuid.New().String()
	}

	loop, err := s.newLoop(loopParams{
		workspace: workspace, mode: core.ParseAgentMode(mode), maxSteps: maxSteps,
		llm:           core.LLMClientConfig{Provider: llmProvider, BaseURL: llmBaseURL, Model: llmModel, APIKey: llmAPIKey, Timeout: 120 * time.Second},
		toolBridgeURL: req.ToolBridgeURL,
		systemPrompt:  req.SystemPrompt,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("failed to create agent: %v", err))
		return
	}

	// Create run context
	ctx, cancel := context.WithCancel(context.Background())
	runID := req.RunID
	if !runIDRe.MatchString(runID) {
		runID = uuid.New().String()
	}

	state := &runState{
		loop:   loop,
		cancel: cancel,
		done:   make(chan struct{}),
	}

	s.mu.Lock()
	if _, busy := s.runs[runID]; busy {
		s.mu.Unlock()
		cancel()
		writeError(w, http.StatusConflict, "run already active")
		return
	}
	s.runs[runID] = state
	s.mu.Unlock()

	// Secrets vault (spec C.2.4): persist the api key BEFORE the loop starts,
	// so a crash/resume on this or another node can rebuild the client. Only
	// the key_name is remembered by the run — RunConfig stays key-free
	// (runlog.go:166) and the live loop already holds the key in memory.
	// Unkeyed (local) runs have no vault row and are unchanged. A keyed run
	// with no wrap key configured fails here with a clear error instead of
	// starting a run that could never resume.
	//
	// After the busy check, not before it: the row is one-per-(run,key) and an
	// upsert, so saving ahead of the check would let a duplicate POST for an
	// already-active run overwrite the live run's stored key and hand its next
	// resume the wrong credential — while still answering 409.
	if llmAPIKey != "" {
		if err := s.vault.SaveSecret(ctx, core.RunID(runID), core.VaultKeyLLMAPIKey, llmAPIKey); err != nil {
			s.mu.Lock()
			delete(s.runs, runID)
			s.mu.Unlock()
			cancel()
			close(state.done)
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("failed to store run secret: %v", err))
			return
		}
	}

	// Start run in background
	go func() {
		defer close(state.done)
		defer func() {
			s.mu.Lock()
			delete(s.runs, runID)
			s.mu.Unlock()
		}()

		// Use RunWithMessages for full conversation history
		result, err := loop.RunWithMessages(ctx, messages, userQuery, core.RunID(runID), threadID)
		switch {
		case err != nil && state.cancelled.Load() && errors.Is(err, context.Canceled):
			// Terminal for the deck (one RunError{aborted}); other interruptions stay resumable.
			if jerr := s.runLog.Emit(&core.RunEvent{RunID: core.RunID(runID), Type: core.RunEventRunCancelled,
				Payload: &core.RunEventPayload{CancelReason: "aborted via POST /runs/{id}/cancel"}}); jerr != nil {
				log.Printf("Run %s: journal RUN_CANCELLED failed: %v", runID, jerr)
			}
			log.Printf("Run %s cancelled", runID)
		case err != nil && errors.Is(err, core.ErrSuspended):
			log.Printf("Run %s suspended awaiting approval", runID)
		case err != nil:
			log.Printf("Run %s failed: %v", runID, err)
		default:
			log.Printf("Run %s completed: success=%v, steps=%d", runID, result.Success, result.StepsUsed)
		}
	}()

	writeJSON(w, http.StatusCreated, StartRunResponse{RunID: runID})
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	// The cap is the point of the parameter: a caller grouping the corpus by
	// (task_id, harness) needs more than a screenful, and one that asks for
	// everything should still not be able to ask this process for an unbounded
	// scan of someone else's journal.
	limit := 50
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 {
		limit = min(n, 5000)
	}

	infos, err := s.store.ListRuns(status, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// One query, whole rows. This used to be a status lookup per row, which
	// meant the listing could afford to show only the status; a caller asking
	// "which runs failed, and why" had to fetch every run individually.
	runs := make([]map[string]any, len(infos))
	for i, info := range infos {
		runs[i] = map[string]any{
			"run_id":       string(info.RunID),
			"status":       string(info.Status),
			"started_at":   info.StartedAt.UnixMilli(),
			"current_step": info.CurrentStep,
			"last_error":   info.LastError,
			// The two columns that make the listing groupable. They were on
			// the row all along and only this projection hid them, which made
			// the grading query reachable from SQL but not from the API.
			"task_id": info.TaskID,
			"harness": info.Harness,
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	runID := extractRunID(r.URL.Path, "/runs/*")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "invalid run ID")
		return
	}

	info, err := s.store.GetRunInfo(r.Context(), core.RunID(runID))
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	pendingApprovals := 0
	if info.Status == core.RunStatusAwaitingApproval {
		pendingApprovals = 1
	}

	// event_count is runs.last_seq, not len(Query(...)). Query caps at 1000
	// rows, so the old count silently stopped being a count exactly when a run
	// got long enough for the number to matter.
	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":            runID,
		"status":            string(info.Status),
		"event_count":       info.LastSeq,
		"pending_approvals": pendingApprovals,
		"last_error":        info.LastError,
	})
}

// ============================================================================
// Pause/Resume Handlers
// ============================================================================

func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	runID := extractRunID(r.URL.Path, "/runs/*/pause")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "invalid run ID")
		return
	}

	// Mark run as pause_requested - it will pause at the next step boundary
	if err := s.recovery.MarkRunPauseRequested(r.Context(), core.RunID(runID)); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":  runID,
		"status":  "paused_requested",
		"message": "Run will pause at next step boundary",
	})
}

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	runID := extractRunID(r.URL.Path, "/runs/*/resume")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "invalid run ID")
		return
	}

	// Get current status to validate
	info, err := s.store.GetRunInfo(r.Context(), core.RunID(runID))
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	// Only allow resume from paused states
	switch info.Status {
	case core.RunStatusPaused, core.RunStatusPausedRequested:
		// OK to resume
	case core.RunStatusNeedsReview:
		// A crash interrupted a non-idempotent tool; the human decides to write it off
		if r.URL.Query().Get("interrupted") != "fail" {
			writeError(w, http.StatusBadRequest, "run needs review: retry with ?interrupted=fail to journal the interrupted tool calls as failed and continue")
			return
		}
		failed, err := s.recovery.FailInterruptedTools(r.Context(), core.RunID(runID))
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		go s.recovery.RecoverNow(context.Background(), core.RunID(runID))
		writeJSON(w, http.StatusOK, map[string]any{"run_id": runID, "status": "queued", "failed_tools": failed})
		return
	default:
		writeError(w, http.StatusBadRequest, fmt.Sprintf("cannot resume run in status: %s", info.Status))
		return
	}

	// Mark as queued - recovery service will pick it up
	if err := s.recovery.ResumeRunAfterApproval(r.Context(), core.RunID(runID)); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	go s.recovery.RecoverNow(context.Background(), core.RunID(runID))

	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":  runID,
		"status":  "queued",
		"message": "Run queued for resumption",
	})
}

func (s *Server) handleGetRunStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		writeError(w, http.StatusMethodNotAllowed, "GET required")
		return
	}

	runID := extractRunID(r.URL.Path, "/runs/*/status")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "invalid run ID")
		return
	}

	// Get extended run info
	info, err := s.store.GetRunInfo(r.Context(), core.RunID(runID))
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	// Format response with all runtime information
	resp := map[string]any{
		"run_id":          runID,
		"status":          string(info.Status),
		"current_step":    info.CurrentStep,
		"max_steps":       info.MaxSteps,
		"run_timeout_sec": info.RunTimeoutSec,
		"waiting_reason":  info.WaitingReason,
		"last_error":      info.LastError,
		"started_at":      info.StartedAt.Format(time.RFC3339),
	}

	// Add ended_at if present
	if info.EndedAt != nil {
		resp["ended_at"] = info.EndedAt.Format(time.RFC3339)
	}

	// Add lease info if present
	if info.LeaseOwner != "" {
		leaseInfo := map[string]any{
			"owner": info.LeaseOwner,
		}
		if info.LeaseExpiresAt != nil {
			leaseInfo["expires_at"] = info.LeaseExpiresAt.Format(time.RFC3339)
		}
		if info.LastHeartbeatAt != nil {
			leaseInfo["last_heartbeat"] = info.LastHeartbeatAt.Format(time.RFC3339)
		}
		resp["lease"] = leaseInfo
	}

	// Pending approval: a suspended run has exactly one, keyed by runs.waiting_reason.
	if info.Status == core.RunStatusAwaitingApproval && info.WaitingReason != "" {
		pa := map[string]any{"request_id": info.WaitingReason}
		if ev := s.findApprovalRequest(core.RunID(runID), info.WaitingReason); ev != nil {
			if pl, _ := ev.Payload.(*core.RunEventPayload); pl != nil {
				pa["tool_name"] = pl.ToolName
				pa["description"] = fmt.Sprintf("%s(%v)", pl.ToolName, pl.Input)
				pa["risk_level"] = pl.RiskLevel
			}
		}
		resp["pending_approvals"] = []map[string]any{pa}
	}

	writeJSON(w, http.StatusOK, resp)
}

// ============================================================================
// Event Streaming / Polling
// ============================================================================

func (s *Server) handleRunEvents(w http.ResponseWriter, r *http.Request) {
	runID := extractRunID(r.URL.Path, "/runs/*/events")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "invalid run ID")
		return
	}

	if r.Method == "POST" {
		s.handleAppendEvents(w, r, runID)
		return
	}

	// Get starting sequence
	afterSeq := uint64(0)
	if seqStr := r.URL.Query().Get("after_seq"); seqStr != "" {
		fmt.Sscanf(seqStr, "%d", &afterSeq)
	}
	// Also support from_seq for backward compatibility
	if seqStr := r.URL.Query().Get("from_seq"); seqStr != "" {
		fmt.Sscanf(seqStr, "%d", &afterSeq)
	}

	// Get limit for polling mode
	limit := 0
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		fmt.Sscanf(limitStr, "%d", &limit)
	}

	// Check for polling mode vs SSE mode
	// Polling mode: Accept: application/json or ?mode=poll
	isPoll := r.URL.Query().Get("mode") == "poll" ||
		r.Header.Get("Accept") == "application/json"

	if isPoll {
		s.handleRunEventsPolling(w, r, runID, afterSeq, limit)
	} else {
		s.handleRunEventsSSE(w, r, runID, afterSeq)
	}
}

// handleRunEventsPolling returns events as JSON for incremental polling
// Limits on a foreign batch. Both are trust-boundary caps, not tuning: the body
// arrives from a harness agentd does not run, and an unbounded batch is an
// unbounded transaction in someone else's journal.
const (
	maxForeignBatchBytes  = 4 << 20 // 4 MiB
	maxForeignBatchEvents = 500
)

// harnessNamePattern keeps harness a groupable label rather than free text: it
// is a GROUP BY key, and a key that can be "Claude Code" and "claude-code" and
// "claude_code" splits one harness into three rows nobody can compare.
var harnessNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

// handleAppendEvents is the foreign-tape door: a harness agentd does not drive
// -- Hermes, Claude Code, OMP -- posts its own run here, so one journal holds
// every harness's work and "the same task, run by each of them" becomes a
// GROUP BY (task_id, harness) instead of three incomparable log formats.
//
// agentd deliberately does not try to CONSTRAIN those harnesses. Its egress
// hull works by mutating http.DefaultTransport, which reaches Go code in this
// process and nothing else; a subprocess harness was never inside it and
// cannot be put inside it without OS-level containment that Hermes already
// ships. So agentd takes the tape and leaves containment where it lives.
//
// The one thing this endpoint refuses is writing into a run agentd itself
// drives. The journal is not inert: resolveApproval reads it back to decide
// whether a tool was approved, so an unguarded append is a way to post
// CONFIRMATION_APPROVED into a live run and retroactively approve a tool a
// human denied. Foreign tapes get foreign runs.
func (s *Server) handleAppendEvents(w http.ResponseWriter, r *http.Request, runID string) {
	var req struct {
		Harness string `json:"harness"`
		TaskID  string `json:"task_id"`
		Events  []struct {
			Type string `json:"type"`
			// Verbatim, not decoded into core.RunEventPayload. Decoding through
			// the typed struct loses every field agentd has no name for -- a
			// Claude Code hook's permission_decision, cwd, hook_event_name --
			// silently, which is the opposite of what a tape is for. Worse, it
			// INVENTS: PolicyDecision is a value struct, so a round trip stamps
			// {"decision":{"Allow":false}} onto a foreign event no policy ever
			// judged, and the corpus records a denial that never happened.
			//
			// Stored raw, the read path still decodes the fields it knows (the
			// histogram and `agentd show` are unaffected) and the fields it does
			// not know survive on disk for whoever comes looking.
			Payload   json.RawMessage `json:"payload"`
			Metadata  map[string]any  `json:"metadata"`
			DedupeKey string          `json:"dedupe_key"`
			TS        int64           `json:"ts"` // unix ms; 0 = now
		} `json:"events"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxForeignBatchBytes)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("bad request body: %v (expected {\"harness\":..., \"task_id\":..., \"events\":[{\"type\":...}]})", err))
		return
	}

	// Validate the whole batch before appending any of it: a half-written tape
	// is worse than a rejected one, because it looks like a complete run.
	if !harnessNamePattern.MatchString(req.Harness) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("harness %q must match %s (e.g. hermes, claude-code, omp)", req.Harness, harnessNamePattern))
		return
	}
	if req.Harness == "agentd" {
		writeError(w, http.StatusBadRequest, `harness "agentd" is reserved for runs this process drives; name the harness that actually ran the task`)
		return
	}
	if len(req.Events) == 0 {
		writeError(w, http.StatusBadRequest, "events is empty: nothing to append")
		return
	}
	if len(req.Events) > maxForeignBatchEvents {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("%d events exceeds the %d per batch limit; post in chunks (seq is assigned per event, so chunking is safe)", len(req.Events), maxForeignBatchEvents))
		return
	}
	for i, e := range req.Events {
		if !core.IsKnownRunEventType(core.RunEventType(e.Type)) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("events[%d].type %q is not in the journal vocabulary; accepted: %s",
				i, e.Type, strings.Join(core.RunEventTypeNames(), " ")))
			return
		}
		// A scalar payload is stored verbatim and then decodes to nothing on
		// every read, so it would be a row that exists and says nothing.
		if len(e.Payload) > 0 && e.Payload[0] != '{' {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("events[%d].payload must be a JSON object (extra keys are kept verbatim), got %s", i, trunc(string(e.Payload), 40)))
			return
		}
	}

	// A run agentd drives has harness NULL or "agentd". Refuse to write into it.
	if info, err := s.store.GetRunInfo(r.Context(), core.RunID(runID)); err == nil {
		switch {
		case info.Harness == "" || info.Harness == "agentd":
			writeError(w, http.StatusConflict, fmt.Sprintf("run %s is driven by agentd itself; foreign events belong on their own run id", runID))
			return
		case info.Harness != req.Harness:
			writeError(w, http.StatusConflict, fmt.Sprintf("run %s already belongs to harness %q, not %q", runID, info.Harness, req.Harness))
			return
		}
	}

	appended, duplicates := 0, 0
	var lastSeq uint64
	for i, e := range req.Events {
		meta := e.Metadata
		if meta == nil {
			meta = map[string]any{}
		}
		// Batch-level harness/task_id are the ergonomic form: state them once
		// per POST instead of repeating them on every event. Append reads them
		// off metadata, which is also where thread_id already lives.
		meta["harness"] = req.Harness
		if req.TaskID != "" {
			meta["task_id"] = req.TaskID
		}
		ev := &core.RunEvent{
			RunID:     core.RunID(runID),
			Type:      core.RunEventType(e.Type),
			Metadata:  meta,
			DedupeKey: e.DedupeKey,
		}
		if len(e.Payload) > 0 {
			ev.Payload = e.Payload // json.RawMessage marshals through untouched
		}
		if e.TS > 0 {
			ev.Timestamp = time.UnixMilli(e.TS).UTC()
		}
		switch err := s.store.Append(ev); {
		case errors.Is(err, core.ErrDuplicateEvent):
			// A retried batch is the normal case over a flaky link, not an
			// error: the dedupe key already did its job.
			duplicates++
		case err != nil:
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("append events[%d] (%d appended, %d duplicate before this): %v", i, appended, duplicates, err))
			return
		default:
			appended++
			lastSeq = ev.SeqNum
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":     runID,
		"harness":    req.Harness,
		"task_id":    req.TaskID,
		"appended":   appended,
		"duplicates": duplicates,
		"last_seq":   lastSeq,
	})
}

func (s *Server) handleRunEventsPolling(w http.ResponseWriter, r *http.Request, runID string, afterSeq uint64, limit int) {
	if limit == 0 || limit > 1000 {
		limit = 100 // Default limit
	}

	// Query events after the given sequence
	events, err := s.store.Query(core.RunID(runID), afterSeq+1, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Get run status
	status, _ := s.store.GetRunStatus(core.RunID(runID))

	// Convert to AG-UI format (journal-only events are skipped; last_seq still advances past them)
	aguiEvents := make([]map[string]any, 0, len(events))
	var lastSeq uint64
	for _, event := range events {
		lastSeq = event.SeqNum
		if agui := mapToAGUI(event); agui != nil {
			agui["seq"] = event.SeqNum
			aguiEvents = append(aguiEvents, agui)
		}
	}

	// Determine if there are more events
	hasMore := len(events) == limit

	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":   runID,
		"status":   status,
		"events":   aguiEvents,
		"last_seq": lastSeq,
		"has_more": hasMore,
	})
}

// handleRunEventsSSE streams events via Server-Sent Events
func (s *Server) handleRunEventsSSE(w http.ResponseWriter, r *http.Request, runID string, fromSeq uint64) {
	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	// Create context for streaming
	ctx := r.Context()

	// Start tailing events
	eventCh := s.store.TailChannel(ctx, core.RunID(runID), fromSeq, 100*time.Millisecond)

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-eventCh:
			if !ok {
				// Channel closed, run complete
				fmt.Fprintf(w, "event: done\ndata: {\"run_id\": %q}\n\n", runID)
				flusher.Flush()
				return
			}

			// Convert to AG-UI format; journal-only events never reach the stream
			aguiEvent := mapToAGUI(event)
			if aguiEvent == nil {
				continue
			}
			aguiEvent["seq"] = event.SeqNum

			data, _ := json.Marshal(aguiEvent)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", aguiEvent["type"], string(data))
			flusher.Flush()
		}
	}
}

// mapToAGUI converts a journal event to the AG-UI event the deck's chat mapper accepts
// (control-deck app/api/chat/_lib/publish.ts). Returns nil for journal-only events: the deck
// warns on every type it does not know, so only the whitelist below reaches the stream.
func mapToAGUI(event *core.RunEvent) map[string]any {
	base := map[string]any{
		"threadId":      string(event.RunID),
		"runId":         string(event.RunID),
		"timestamp":     event.Timestamp.Format(time.RFC3339),
		"schemaVersion": 2,
	}
	payload, _ := event.Payload.(*core.RunEventPayload)
	if payload == nil {
		payload = &core.RunEventPayload{}
	}
	toolCallID := payload.ToolCallID
	if toolCallID == "" {
		toolCallID = fmt.Sprintf("step-%d", event.Correlation)
	}
	jsonEnvelope := func(v any) map[string]any { return map[string]any{"format": "json", "data": v} }

	switch event.Type {
	case core.RunEventRunStarted:
		base["type"] = "RunStarted"
		base["model"] = "agentd"
		if payload.RunConfig != nil {
			base["input"] = jsonEnvelope(payload.RunConfig.UserQuery)
		}
	case core.RunEventPlacementDecided:
		base["type"] = "LLMResolved"
		base["provider"] = payload.Provider
		base["modelId"] = payload.Model
		base["local"] = isLocalURL(payload.BaseURL)
	case core.RunEventRunCompleted:
		base["type"] = "RunFinished"
		base["inputTokens"] = payload.PromptTokens
		base["outputTokens"] = payload.CompletionTokens
	case core.RunEventRunFailed:
		base["type"] = "RunError"
		base["error"] = map[string]any{"message": payload.Error}
	case core.RunEventRunCancelled:
		base["type"] = "RunError"
		base["error"] = map[string]any{"message": "aborted"}
	case core.RunEventToolCallStarted:
		base["type"] = "ToolCallStart"
		base["toolCallId"] = toolCallID
		base["toolName"] = payload.ToolName
		base["args"] = jsonEnvelope(payload.Input)
	case core.RunEventToolCallCompleted:
		base["type"] = "ToolCallResult"
		base["toolCallId"] = toolCallID
		base["toolName"] = payload.ToolName
		base["success"] = true
		base["durationMs"] = payload.DurationMs
		base["result"] = jsonEnvelope(payload.Output)
	case core.RunEventToolCallFailed:
		base["type"] = "ToolCallResult"
		base["toolCallId"] = toolCallID
		base["toolName"] = payload.ToolName
		base["success"] = false
		base["durationMs"] = payload.DurationMs
		base["result"] = jsonEnvelope(map[string]any{"error": payload.Output})
	case core.RunEventConfirmationRequested:
		base["type"] = "InterruptRequested"
		base["toolCallId"] = toolCallID
		base["toolName"] = payload.ToolName
		base["args"] = jsonEnvelope(payload.Input)
		base["data"] = map[string]any{"kind": "approval", "approvalId": payload.RequestID,
			"toolName": payload.ToolName, "riskLevel": payload.RiskLevel}
	case core.RunEventConfirmationApproved, core.RunEventConfirmationDenied:
		approved := event.Type == core.RunEventConfirmationApproved
		decision := "denied"
		if approved {
			decision = "approved"
		}
		base["type"] = "InterruptResolved"
		base["approved"] = approved
		base["data"] = map[string]any{"kind": "approval", "approvalId": payload.RequestID,
			"decision": decision, "reason": payload.Error}
	case core.RunEventTextMessageStart:
		base["type"] = "TextMessageStart"
		base["messageId"] = payload.MessageID
		base["role"] = cmp.Or(payload.Role, "assistant")
	case core.RunEventTextMessageContent:
		base["type"] = "TextMessageContent"
		base["messageId"] = payload.MessageID
		base["delta"] = payload.Delta
	case core.RunEventTextMessageEnd:
		base["type"] = "TextMessageEnd"
		base["messageId"] = payload.MessageID
	case core.RunEventStepStarted:
		base["type"] = "StepStarted"
		base["stepIndex"] = payload.StepIndex
		base["description"] = payload.StepDescription
	case core.RunEventStepCompleted, core.RunEventStepFailed:
		base["type"] = "StepFinished"
		base["stepIndex"] = payload.StepIndex
		base["success"] = event.Type == core.RunEventStepCompleted
	case core.RunEventArtifactCreated:
		base["type"] = "ArtifactCreated"
		base["artifactId"] = payload.ArtifactID
		base["toolCallId"] = payload.ToolCallID
		base["url"] = payload.URL
		base["name"] = payload.Name
		base["mimeType"] = payload.MimeType
	default:
		return nil // LLM_CALL_*, RUN_RESUMED, CHECKPOINT_*, FILE_*, …: journal-only.
		// FILE_WRITTEN/PATCH_APPLIED deliberately stay here: EmitFileOperation has
		// zero callers, so mapping them would ship a case nothing can reach.
	}
	return base
}

// isLocalURL reports whether an LLM base URL points at this machine or the LAN/tailnet.
func isLocalURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast())
}

// ============================================================================
// Approval Handlers
// ============================================================================

func (s *Server) handleApprove(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	runID := extractRunID(r.URL.Path, "/runs/*/approve")

	// Get request ID from body or use first pending
	var req struct {
		RequestID string `json:"request_id"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	requestID, err := s.resolveApproval(r.Context(), runID, req.RequestID)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	if err := s.decideApproval(r.Context(), core.RunID(runID), requestID, true, ""); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"approved": true, "request_id": requestID})
}

func (s *Server) handleReject(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	runID := extractRunID(r.URL.Path, "/runs/*/reject")

	var req struct {
		RequestID string `json:"request_id"`
		Reason    string `json:"reason"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	requestID, err := s.resolveApproval(r.Context(), runID, req.RequestID)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	if err := s.decideApproval(r.Context(), core.RunID(runID), requestID, false, req.Reason); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"rejected": true, "request_id": requestID})
}

// resolveApproval maps what the client sent (approval id, tool call id, or nothing) to the
// suspended run's pending request id (runs.waiting_reason). The deck's chat mapper drops
// data.approvalId today, so the UI often answers with the toolCallId or with no id at all.
//
// It returns an error rather than a bool because the four ways this can fail are
// four different operator situations -- the run does not exist, it is not parked
// on an approval, it is parked but has lost its request id, the id sent belongs
// to some other request -- and collapsing them into one "no pending approval
// requests" 404 makes the operator re-derive by hand what the function already
// knew. The run's actual status is the single most useful thing to say: a run
// that already completed and a run that is still thinking need opposite responses.
func (s *Server) resolveApproval(ctx context.Context, runID, id string) (string, error) {
	info, err := s.store.GetRunInfo(ctx, core.RunID(runID))
	if err != nil {
		return "", fmt.Errorf("run %s: %w", runID, err)
	}
	if info.Status != core.RunStatusAwaitingApproval {
		return "", fmt.Errorf("run %s is %s, not awaiting approval: there is nothing to decide", runID, info.Status)
	}
	if info.WaitingReason == "" {
		return "", fmt.Errorf("run %s is awaiting approval but its request id is missing from the journal; resume it to re-request", runID)
	}
	requestID := info.WaitingReason
	if id == "" || id == requestID {
		return requestID, nil
	}
	if ev := s.findApprovalRequest(core.RunID(runID), requestID); ev != nil {
		if pl, _ := ev.Payload.(*core.RunEventPayload); pl != nil && pl.ToolCallID == id {
			return requestID, nil
		}
	}
	return "", fmt.Errorf("run %s: %q matches neither the pending request id (%s) nor its tool call id; send that id, or omit it to answer whatever is pending", runID, id, requestID)
}

// findApprovalRequest returns the CONFIRMATION_REQUESTED event carrying requestID.
func (s *Server) findApprovalRequest(runID core.RunID, requestID string) *core.RunEvent {
	events, _ := s.store.QueryByType(runID, core.RunEventConfirmationRequested)
	for _, ev := range events {
		if pl, _ := ev.Payload.(*core.RunEventPayload); pl != nil && pl.RequestID == requestID {
			return ev
		}
	}
	return nil
}

// decideApproval journals the decision (idempotent via the approval:<request_id> dedupe key),
// re-queues the run, and kicks recovery so the parked step resumes promptly.
func (s *Server) decideApproval(ctx context.Context, runID core.RunID, requestID string, approved bool, reason string) error {
	if err := s.journalDecision(ctx, runID, requestID, approved, reason); err != nil {
		return err
	}
	// The suspending goroutine may still hold the lease for a moment; retry briefly.
	// ponytail: 20x250ms poll; the 15 s recovery scan is the fallback if it never frees.
	go func() {
		for i := 0; i < 20; i++ {
			err := s.recovery.RecoverNow(context.Background(), runID)
			if err == nil || !errors.Is(err, core.ErrLeaseHeld) {
				if err != nil {
					log.Printf("Run %s: recover after approval: %v", runID, err)
				}
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
	}()
	return nil
}

// journalDecision records the approval decision (idempotent) and re-queues the run.
func (s *Server) journalDecision(ctx context.Context, runID core.RunID, requestID string, approved bool, reason string) error {
	evType := core.RunEventConfirmationApproved
	if !approved {
		evType = core.RunEventConfirmationDenied
	}
	err := s.runLog.Emit(&core.RunEvent{RunID: runID, Type: evType,
		DedupeKey: core.ApprovalDedupeKey(requestID),
		Payload:   &core.RunEventPayload{RequestID: requestID, Error: reason}})
	if err != nil && !errors.Is(err, core.ErrDuplicateEvent) {
		return err
	}
	return s.recovery.ResumeRunAfterApproval(ctx, runID)
}

// brokerStats keeps the /health "broker" shape from the broker era; data now comes from
// the journal (runs parked awaiting approval) and the in-process run table.
func (s *Server) brokerStats() map[string]any {
	waiting, _ := s.store.ListRuns(string(core.RunStatusAwaitingApproval), 1000)
	s.mu.RLock()
	active := len(s.runs)
	s.mu.RUnlock()
	return map[string]any{"pending_requests": len(waiting), "active_runs": active}
}

// handleCancel aborts an in-process run. The run goroutine journals RUN_CANCELLED once the loop
// unwinds, which the stream surfaces as exactly one RunError{aborted} followed by event: done.
// ponytail: only runs started by this process via POST /runs are cancellable; resumed runs 404.
func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}
	runID := extractRunID(r.URL.Path, "/runs/*/cancel")
	s.mu.RLock()
	state := s.runs[runID]
	s.mu.RUnlock()
	if state == nil {
		writeError(w, http.StatusNotFound, "run not found")
		return
	}
	state.cancelled.Store(true)
	state.cancel()
	writeJSON(w, http.StatusOK, map[string]any{"run_id": runID, "status": "cancelling",
		"message": "Run will abort at next step boundary"})
}

// ============================================================================
// Helpers
// ============================================================================

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// ============================================================================
// Main
// ============================================================================

// ============================================================================
// Loop construction, resume, CLI entry points
// ============================================================================

type loopParams struct {
	workspace     string
	mode          core.AgentMode
	maxSteps      int
	llm           core.LLMClientConfig
	toolBridgeURL string
	systemPrompt  string
}

// newLoop is the one place a loop is built: HTTP start, resume, and CLI all use it.
func (s *Server) newLoop(p loopParams) (*core.AgentLoop, error) {
	workspace, err := resolveWorkspaceRoot(s.config.WorkspaceRoot, p.workspace)
	if err != nil {
		return nil, fmt.Errorf("workspace is outside configured root: %w", err)
	}
	p.workspace = workspace
	ws, err := core.NewWorkspace(core.DefaultWorkspaceConfig(p.workspace))
	if err != nil {
		return nil, fmt.Errorf("failed to create workspace: %w", err)
	}
	core.AllowEgress(p.llm.BaseURL, p.toolBridgeURL)
	return core.NewAgentLoop(core.AgentLoopConfig{
		WorkspaceRoot: p.workspace,
		LLM:           p.llm,
		Mode:          p.mode,
		MaxSteps:      p.maxSteps,
		StepTimeout:   5 * time.Minute,
		ToolBridgeURL: p.toolBridgeURL,
		SystemPrompt:  p.systemPrompt,
		Tools:         core.NewRegistry(tools.Builtins(ws)...),
	}, s.store)
}

// resumeRun is the RecoveryService handler: rebuild the loop from the run's journaled
// config and continue it. LLM api keys are never journaled (runlog.go:166), but the
// secrets vault (spec C.2.5) restores the key from run_secrets before the loop is
// built — this is what lets a keyed-provider run resume on this or another node.
func (s *Server) resumeRun(ctx context.Context, runID core.RunID, snap *core.Snapshot, _ uint64) error {
	started, err := s.store.QueryByType(runID, core.RunEventRunStarted)
	if err != nil || len(started) == 0 {
		return fmt.Errorf("run %s: no RUN_STARTED event", runID)
	}
	p, _ := started[0].Payload.(*core.RunEventPayload)
	if p == nil || p.RunConfig == nil {
		return fmt.Errorf("run %s: RUN_STARTED has no config", runID)
	}
	rc := p.RunConfig
	llm := core.LLMClientConfig{Provider: rc.LLMProvider, BaseURL: cmp.Or(rc.LLMBaseURL, s.config.LLMBaseURL),
		Model: cmp.Or(rc.LLMModel, s.config.LLMModel), Timeout: 120 * time.Second}
	if err := s.restoreRunSecret(ctx, runID, &llm); err != nil {
		return fmt.Errorf("run %s: %w", runID, err)
	}
	loop, err := s.newLoop(loopParams{
		workspace: cmp.Or(rc.WorkspaceRoot, s.config.WorkspaceRoot), mode: rc.Mode, maxSteps: cmp.Or(rc.MaxSteps, 50),
		llm:           llm,
		toolBridgeURL: rc.ToolBridgeURL,
	})
	if err != nil {
		return err
	}
	_, err = loop.Resume(ctx, runID, snap)
	return err
}

// restoreRunSecret is the vault half of resume (spec C.2.5): the journaled
// config is immutable, the api key is not. A run that started keyed has a
// run_secrets row — a live row injects the key into the rebuilt LLM client, a
// revoked row refuses the attempt with a clear error (no auth retry), and an
// absent row (local backends) resumes exactly as before the vault.
func (s *Server) restoreRunSecret(ctx context.Context, runID core.RunID, llm *core.LLMClientConfig) error {
	if s.vault == nil {
		return nil
	}
	switch st, err := s.vault.SecretState(ctx, runID, core.VaultKeyLLMAPIKey); {
	case err != nil:
		return fmt.Errorf("read secrets vault: %w", err)
	case st == core.SecretRevoked:
		return fmt.Errorf("resume refused: %s was revoked (re-store the key to start a fresh attempt)", core.VaultKeyLLMAPIKey)
	case st == core.SecretLive:
		secrets, err := s.vault.LoadSecrets(ctx, runID)
		if err != nil {
			return fmt.Errorf("load secrets vault: %w", err)
		}
		llm.APIKey = secrets[core.VaultKeyLLMAPIKey]
	}
	return nil
}

// RunPrompt starts one AUTO-mode run from the CLI and streams its journal to out.
func (s *Server) RunPrompt(ctx context.Context, prompt string, out io.Writer) (*core.RunResult, error) {
	loop, err := s.newLoop(loopParams{
		workspace: s.config.WorkspaceRoot, mode: core.ParseAgentMode("AUTO"), maxSteps: 50,
		llm: core.LLMClientConfig{BaseURL: s.config.LLMBaseURL, Model: s.config.LLMModel, Timeout: 120 * time.Second},
	})
	if err != nil {
		return nil, err
	}
	runID := core.RunID(uuid.New().String())
	fmt.Fprintf(out, "run %s\n", runID)
	defer s.tail(runID, out)()
	return loop.RunWithID(ctx, prompt, runID)
}

// ResumeRun continues an interrupted run from the CLI.
func (s *Server) ResumeRun(ctx context.Context, runID string, failInterrupted bool, out io.Writer) error {
	id := core.RunID(runID)
	if failInterrupted {
		failed, err := s.recovery.FailInterruptedTools(ctx, id)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "journaled as failed: %v\n", failed)
	}
	defer s.tail(id, out)()
	err := s.recovery.RecoverNow(ctx, id)
	if errors.Is(err, core.ErrLeaseHeld) {
		if info, e := s.store.GetRunInfo(ctx, id); e == nil {
			return fmt.Errorf("%w (status %s, lease expires %s)", err, info.Status, leaseStr(info.LeaseExpiresAt))
		}
	}
	return err
}

// DecideRun approves/rejects a run's pending approval from the CLI and continues it in-process.
func (s *Server) DecideRun(ctx context.Context, runID string, approved bool, reason string, out io.Writer) error {
	requestID, err := s.resolveApproval(ctx, runID, "")
	if err != nil {
		return err
	}
	if err := s.journalDecision(ctx, core.RunID(runID), requestID, approved, reason); err != nil {
		return err
	}
	fmt.Fprintf(out, "request %s %s\n", requestID, map[bool]string{true: "approved", false: "rejected"}[approved])
	return s.ResumeRun(ctx, runID, false, out)
}

// PrintRuns lists recent runs, newest first.
func (s *Server) PrintRuns(out io.Writer) error {
	infos, err := s.store.ListRuns("", 20)
	if err != nil {
		return err
	}
	for _, info := range infos {
		fmt.Fprintf(out, "%s  %-16s step %-3d %s", info.RunID, info.Status, info.CurrentStep, info.StartedAt.Format(time.DateTime))
		// A listing of failures that does not say why is a listing you have to
		// leave to act on; last_error is now populated on every terminal path.
		if info.LastError != "" {
			fmt.Fprintf(out, "  %s", trunc(info.LastError, 60))
		}
		fmt.Fprintln(out)
	}
	return nil
}

// PrintRunStats summarises one run: the row (status, step, why it ended) plus
// the aggregates the journal already implies. --events appends the stream.
//
// This is the read half of the journal finally having a reader. Everything it
// prints was already recorded and already computed by GetRunStats, which until
// now had no caller at all -- a run log nothing could read back.
func (s *Server) PrintRunStats(ctx context.Context, runID string, showEvents bool, out io.Writer) error {
	info, err := s.store.GetRunInfo(ctx, core.RunID(runID))
	if err != nil {
		return err
	}
	stats, err := s.runLog.GetRunStats(core.RunID(runID))
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "%s\n", info.RunID)
	fmt.Fprintf(out, "  status    %s", info.Status)
	if info.EndedAt != nil {
		fmt.Fprintf(out, "  (%s)", info.EndedAt.Sub(info.StartedAt).Round(time.Millisecond))
	}
	fmt.Fprintf(out, "\n  started   %s\n", info.StartedAt.Format(time.DateTime))
	if info.MaxSteps > 0 {
		fmt.Fprintf(out, "  step      %d/%d\n", info.CurrentStep, info.MaxSteps)
	} else {
		// max_steps is 0 for rows written before the column existed; "5/0"
		// reads as a budget of zero rather than as no budget recorded.
		fmt.Fprintf(out, "  step      %d\n", info.CurrentStep)
	}
	if stats.UserQuery != "" {
		fmt.Fprintf(out, "  query     %s\n", trunc(stats.UserQuery, 100))
	}
	if info.WaitingReason != "" {
		fmt.Fprintf(out, "  waiting   %s\n", info.WaitingReason)
	}
	if info.LastError != "" {
		fmt.Fprintf(out, "  error     %s\n", info.LastError)
	}
	fmt.Fprintf(out, "  events    %d\n", info.LastSeq)
	fmt.Fprintf(out, "  llm       %d calls, %d tokens\n", stats.LLMCalls, stats.TotalTokens)
	// FilesModified is deliberately not printed: nothing emits FILE_WRITTEN, so
	// it is structurally zero and a zero that means "unmeasured" reads as "none".
	if len(stats.ToolCalls) > 0 {
		names := make([]string, 0, len(stats.ToolCalls))
		for n := range stats.ToolCalls {
			names = append(names, n)
		}
		slices.SortFunc(names, func(a, b string) int {
			return cmp.Or(cmp.Compare(stats.ToolCalls[b], stats.ToolCalls[a]), cmp.Compare(a, b))
		})
		attempts := 0
		fmt.Fprintf(out, "  tools     ")
		for i, n := range names {
			if i > 0 {
				fmt.Fprintf(out, "  ")
			}
			fmt.Fprintf(out, "%s x%d", n, stats.ToolCalls[n])
			attempts += stats.ToolCalls[n]
		}
		fmt.Fprintf(out, "  (%d ok, %d failed", stats.ToolsCalled, stats.ToolsFailed)
		// An attempt that reached neither outcome is a tool call parked on a
		// confirmation nobody answered. Left unprinted it reads as success.
		if unresolved := attempts - stats.ToolsCalled - stats.ToolsFailed; unresolved > 0 {
			fmt.Fprintf(out, ", %d unresolved", unresolved)
		}
		fmt.Fprintln(out, ")")
	}

	if !showEvents {
		return nil
	}
	events, err := s.runLog.GetRunEvents(core.RunID(runID))
	if err != nil {
		return err
	}
	fmt.Fprintln(out)
	for _, ev := range events {
		fmt.Fprintf(out, "%4d %-24s %s\n", ev.SeqNum, ev.Type, eventSummary(ev))
	}
	return nil
}

// PrintTools answers the cross-run question the journal could hold but nothing
// asked: which tools does this agent actually reach for, and how do those calls
// end. With a name it lists every invocation of that one tool.
//
// ponytail: a full scan -- every run, every event, in Go. The live journal is
// 202 events; an index on tool_name would be a schema migration to speed up a
// query that already returns instantly. Revisit when a scan is visibly slow,
// not before.
func (s *Server) PrintTools(ctx context.Context, name string, out io.Writer) error {
	infos, err := s.store.ListRuns("", 0)
	if err != nil {
		return err
	}
	type outcome struct{ started, ok, failed int }
	agg := map[string]*outcome{}
	for _, info := range infos {
		events, err := s.runLog.GetRunEvents(info.RunID)
		if err != nil {
			return err
		}
		for _, ev := range events {
			p, _ := ev.Payload.(*core.RunEventPayload)
			if p == nil || p.ToolName == "" {
				continue
			}
			if name != "" && p.ToolName != name {
				continue
			}
			if agg[p.ToolName] == nil {
				agg[p.ToolName] = &outcome{}
			}
			switch ev.Type {
			case core.RunEventToolCallStarted:
				agg[p.ToolName].started++
				if name != "" {
					args, _ := json.Marshal(p.Input)
					fmt.Fprintf(out, "%s  %-16s %s\n", info.RunID, info.Status, trunc(string(args), 90))
				}
			case core.RunEventToolCallCompleted:
				agg[p.ToolName].ok++
			case core.RunEventToolCallFailed:
				agg[p.ToolName].failed++
				if name != "" {
					fmt.Fprintf(out, "%s  %-16s FAILED %s\n", info.RunID, "", trunc(p.Error, 90))
				}
			}
		}
	}
	if len(agg) == 0 {
		fmt.Fprintf(out, "no tool calls journaled%s\n", map[bool]string{true: " for " + name}[name != ""])
		return nil
	}
	names := make([]string, 0, len(agg))
	for n := range agg {
		names = append(names, n)
	}
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(agg[b].started, agg[a].started), cmp.Compare(a, b))
	})
	if name != "" {
		fmt.Fprintln(out)
	}
	for _, n := range names {
		o := agg[n]
		fmt.Fprintf(out, "%-24s %3d calls  %3d ok  %3d failed", n, o.started, o.ok, o.failed)
		if u := o.started - o.ok - o.failed; u > 0 {
			fmt.Fprintf(out, "  %3d unresolved", u)
		}
		fmt.Fprintln(out)
	}
	return nil
}

// tail prints new journal events for runID to out; call the returned func to stop.
func (s *Server) tail(runID core.RunID, out io.Writer) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	last, _ := s.store.GetLastSeqNum(runID)
	go func() {
		defer close(done)
		for ev := range s.store.TailChannel(ctx, runID, last, 200*time.Millisecond) {
			fmt.Fprintf(out, "%4d %-20s %s\n", ev.SeqNum, ev.Type, eventSummary(ev))
		}
	}()
	return func() { // TailChannel closes itself once the run is completed/failed
		select {
		case <-done:
		case <-time.After(time.Second):
			cancel()
			<-done
		}
	}
}

func eventSummary(ev *core.RunEvent) string {
	p, _ := ev.Payload.(*core.RunEventPayload)
	if p == nil {
		return ""
	}
	switch {
	case p.Error != "":
		return "error: " + p.Error
	case p.ToolName != "":
		// A completed call carries an output and no input. Marshalling the
		// absent field printed "null" next to the tool name, which reads as a
		// tool that returned nothing rather than as the wrong field.
		detail := p.Input
		if detail == nil {
			detail = p.Output
		}
		args, _ := json.Marshal(detail)
		return p.ToolName + " " + trunc(string(args), 80)
	case p.Message != nil:
		return trunc(p.Message.Content, 80)
	case p.StepDescription != "":
		return p.StepDescription
	}
	return ""
}

func leaseStr(t *time.Time) string {
	if t == nil {
		return "unknown"
	}
	return t.Format(time.TimeOnly)
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// Run serves config until SIGINT/SIGTERM.
func Run(config ServerConfig) error {
	if err := validateListenSecurity(config); err != nil {
		return err
	}
	// Create server
	server, err := NewServer(config)
	if err != nil {
		return fmt.Errorf("failed to create server: %w", err)
	}
	defer server.Close()

	// Start recovery service for automatic run resumption
	recoveryCtx, recoveryCancel := context.WithCancel(context.Background())
	if err := server.recovery.Start(recoveryCtx); err != nil {
		log.Printf("Warning: Failed to start recovery service: %v", err)
	} else {
		log.Printf("  Recovery: enabled (worker=%s)", server.workerID)
	}

	// Create HTTP server
	addr := fmt.Sprintf("%s:%d", config.Host, config.Port)
	httpServer := &http.Server{
		Addr:    addr,
		Handler: server,
	}

	// Graceful shutdown
	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-shutdown
		log.Println("Shutting down...")

		// Stop recovery service first
		recoveryCancel()
		server.recovery.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		httpServer.Shutdown(ctx)
	}()

	log.Printf("Agent-GO server starting on %s", addr)
	log.Printf("  Workspace: %s", config.WorkspaceRoot)
	log.Printf("  LLM: %s (%s)", config.LLMBaseURL, config.LLMModel)
	log.Printf("  Database: %s", config.DBPath)

	if err := httpServer.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}

	log.Println("Server stopped")
	return nil
}
