// ============================================================================
// LLM Client - OpenAI-compatible client for local LLMs
// ============================================================================
// Supports:
// - Ollama (localhost:11434/v1)
// - llama-server (localhost:8080/v1)
// - vLLM (localhost:8000/v1)
// - Any OpenAI-compatible API

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// LLMClientConfig configures the LLM client
type LLMClientConfig struct {
	BaseURL     string        `json:"base_url"`           // Base URL with /v1 suffix
	Provider    string        `json:"provider,omitempty"` // label only (deck LLMResolved); routing is by BaseURL
	APIKey      string        `json:"api_key"`            // API key (optional for local)
	Model       string        `json:"model"`              // Model name
	Temperature float64       `json:"temperature"`        // Sampling temperature
	MaxTokens   int           `json:"max_tokens"`         // Max completion tokens
	Timeout     time.Duration `json:"timeout"`            // Request timeout
}

// DefaultLLMClientConfig returns config for local Ollama
func DefaultLLMClientConfig() LLMClientConfig {
	return LLMClientConfig{
		BaseURL:     "http://localhost:11434/v1",
		APIKey:      "local",
		Model:       "qwen2.5:7b",
		Temperature: 0.7,
		MaxTokens:   4096,
		Timeout:     120 * time.Second,
	}
}

// LLMClient provides OpenAI-compatible chat completions
type LLMClient struct {
	config     LLMClientConfig
	httpClient *http.Client
}

// ChatCompleter is the loop's tool-call-capable LLM boundary. Hosts that
// delegate a turn to another runtime (for example, a durable Fabric child
// task) implement this interface; standalone agentd leaves it nil and uses
// LLMClient's OpenAI-compatible HTTP implementation instead.
//
// The interface intentionally matches the loop's actual call shape rather
// than exposing HTTP-oriented helpers such as health checks or simple text
// completion. Tool definitions and full responses (including tool calls,
// finish reason, usage, and reasoning content) must cross this boundary
// without being flattened into text.
type ChatCompleter interface {
	CompletionWithTools(ctx context.Context, messages []ChatMessage, tools []ToolDef) (*ChatCompletionResponse, error)
}

var _ ChatCompleter = (*LLMClient)(nil)

// NewLLMClient creates a new LLM client
func NewLLMClient(config LLMClientConfig) *LLMClient {
	return &LLMClient{
		config: config,
		httpClient: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// ============================================================================
// Chat Completion Types (OpenAI-compatible)
// ============================================================================

// ChatMessage represents a message in the conversation
type ChatMessage struct {
	Role             string     `json:"role"`                        // system, user, assistant, tool
	Content          string     `json:"content"`                     // always present: LM Studio 400s on assistant tool_calls messages without it
	ReasoningContent string     `json:"reasoning_content,omitempty"` // thinking models (llama-server --reasoning-format); journaled, round-tripped
	Name             string     `json:"name,omitempty"`              // For tool messages
	ToolCalls        []ToolCall `json:"tool_calls,omitempty"`        // For assistant messages
	ToolCallID       string     `json:"tool_call_id,omitempty"`      // For tool response messages
}

// ToolCall represents an LLM tool call request
type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"` // "function"
	Function FunctionCall `json:"function"`
}

// FunctionCall represents the function to call
type FunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"` // JSON string
}

// ChatCompletionRequest is the request payload
type ChatCompletionRequest struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	Temperature float64       `json:"temperature,omitempty"`
	MaxTokens   int           `json:"max_tokens,omitempty"`
	Tools       []ToolDef     `json:"tools,omitempty"`
	ToolChoice  string        `json:"tool_choice,omitempty"` // "auto", "none", "required"
	Stream      bool          `json:"stream,omitempty"`
}

// ToolDef defines a tool for the LLM
type ToolDef struct {
	Type     string          `json:"type"` // "function"
	Function ToolFunctionDef `json:"function"`
}

// ToolFunctionDef defines a function tool
type ToolFunctionDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"` // JSON Schema
}

// ChatCompletionResponse is the response payload
type ChatCompletionResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   Usage    `json:"usage"`
}

// Choice represents a completion choice
type Choice struct {
	Index        int         `json:"index"`
	Message      ChatMessage `json:"message"`
	FinishReason string      `json:"finish_reason"` // "stop", "tool_calls", "length"
}

// Usage tracks token usage
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ============================================================================
// Client Methods
// ============================================================================

// ChatCompletion sends a chat completion request
func (c *LLMClient) ChatCompletion(ctx context.Context, req ChatCompletionRequest) (*ChatCompletionResponse, error) {
	// Apply defaults
	if req.Model == "" {
		req.Model = c.config.Model
	}
	if req.Temperature == 0 {
		req.Temperature = c.config.Temperature
	}
	if req.MaxTokens == 0 {
		req.MaxTokens = c.config.MaxTokens
	}

	// Serialize request
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	// Create HTTP request
	url := strings.TrimSuffix(c.config.BaseURL, "/") + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	if c.config.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.config.APIKey)
	}

	// Execute request
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	// Read response
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	// Check for error
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("LLM error %d: %s", resp.StatusCode, string(respBody))
	}

	// Parse response
	var result ChatCompletionResponse
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	return &result, nil
}

// SimpleCompletion sends a simple text prompt and returns the response
func (c *LLMClient) SimpleCompletion(ctx context.Context, prompt string) (string, error) {
	resp, err := c.ChatCompletion(ctx, ChatCompletionRequest{
		Messages: []ChatMessage{
			{Role: "user", Content: prompt},
		},
	})
	if err != nil {
		return "", err
	}

	if len(resp.Choices) == 0 {
		return "", fmt.Errorf("no choices in response")
	}

	return resp.Choices[0].Message.Content, nil
}

// CompletionWithTools sends a completion request with tools
// It also handles llama.cpp style tool calls embedded in content as <tool_call> tags
func (c *LLMClient) CompletionWithTools(ctx context.Context, messages []ChatMessage, tools []ToolDef) (*ChatCompletionResponse, error) {
	resp, err := c.ChatCompletion(ctx, ChatCompletionRequest{
		Messages:   messages,
		Tools:      tools,
		ToolChoice: "auto",
	})
	if err != nil {
		return nil, err
	}

	// Post-process: extract tool calls from content if not in ToolCalls array
	// This handles llama.cpp which returns tool calls as <tool_call>JSON</tool_call> in content
	if len(resp.Choices) > 0 {
		choice := &resp.Choices[0]
		if len(choice.Message.ToolCalls) == 0 && choice.Message.Content != "" {
			toolCalls := parseToolCallsFromContent(choice.Message.Content)
			if len(toolCalls) > 0 {
				choice.Message.ToolCalls = toolCalls
				choice.FinishReason = "tool_calls"
				// Clear content since we extracted the tool calls
				choice.Message.Content = ""
			}
		}
	}

	return resp, nil
}

// parseToolCallsFromContent extracts tool calls from content that contains
// <tool_call>{"name": "...", "arguments": {...}}</tool_call> tags
// This is common with llama.cpp and some other local LLM servers
func parseToolCallsFromContent(content string) []ToolCall {
	var toolCalls []ToolCall

	// Find all <tool_call>...</tool_call> blocks
	start := 0
	callIndex := 0
	for {
		startTag := strings.Index(content[start:], "<tool_call>")
		if startTag == -1 {
			break
		}
		startTag += start + len("<tool_call>")

		endTag := strings.Index(content[startTag:], "</tool_call>")
		if endTag == -1 {
			break
		}
		endTag += startTag

		jsonStr := strings.TrimSpace(content[startTag:endTag])

		// Parse the JSON - could be {"name": "...", "arguments": {...}}
		var callData struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal([]byte(jsonStr), &callData); err == nil && callData.Name != "" {
			argsJSON, _ := json.Marshal(callData.Arguments)
			toolCalls = append(toolCalls, ToolCall{
				ID:   fmt.Sprintf("call_%d", callIndex),
				Type: "function",
				Function: FunctionCall{
					Name:      callData.Name,
					Arguments: string(argsJSON),
				},
			})
			callIndex++
		}

		start = endTag + len("</tool_call>")
	}

	return toolCalls
}

// ============================================================================
// Health Check
// ============================================================================

// HealthCheck checks if the LLM backend is available
func (c *LLMClient) HealthCheck(ctx context.Context) error {
	url := strings.TrimSuffix(c.config.BaseURL, "/") + "/models"

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}

	if c.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.config.APIKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("health check failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check returned %d", resp.StatusCode)
	}

	return nil
}

// ListModels returns available models
func (c *LLMClient) ListModels(ctx context.Context) ([]string, error) {
	url := strings.TrimSuffix(c.config.BaseURL, "/") + "/models"

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	if c.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.config.APIKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("list models failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var result struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}

	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}

	models := make([]string, len(result.Data))
	for i, m := range result.Data {
		models[i] = m.ID
	}

	return models, nil
}

// ============================================================================
// Tool Definition Helpers
// ============================================================================

// MakeToolDef creates a tool definition from name, description, and parameters
func MakeToolDef(name, description string, parameters map[string]any) ToolDef {
	return ToolDef{
		Type: "function",
		Function: ToolFunctionDef{
			Name:        name,
			Description: description,
			Parameters:  parameters,
		},
	}
}

// bridgeToolDefs are the Control-Deck tools reachable through ToolBridgeURL.
// Fallback only: registerBridgeTools reads the live GET /api/tools/catalog first.
func bridgeToolDefs() []ToolDef {
	return []ToolDef{
		// === Bridge Tools (routed to Control-Deck) ===
		MakeToolDef("generate_image", "Generate an image from a text prompt", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"prompt": map[string]any{
					"type":        "string",
					"description": "Text description of the image to generate",
				},
				"width": map[string]any{
					"type":        "integer",
					"description": "Image width in pixels (default 512)",
				},
				"height": map[string]any{
					"type":        "integer",
					"description": "Image height in pixels (default 512)",
				},
				"seed": map[string]any{
					"type":        "integer",
					"description": "Random seed for reproducibility",
				},
			},
			"required": []string{"prompt"},
		}),
		MakeToolDef("edit_image", "Edit an existing image based on an instruction", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"image_id": map[string]any{
					"type":        "string",
					"description": "ID of the uploaded image to edit",
				},
				"instruction": map[string]any{
					"type":        "string",
					"description": "Natural language instruction describing the edit",
				},
				"seed": map[string]any{
					"type":        "integer",
					"description": "Random seed for reproducibility",
				},
			},
			"required": []string{"image_id", "instruction"},
		}),
		MakeToolDef("generate_audio", "Generate audio from a text prompt", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"prompt": map[string]any{
					"type":        "string",
					"description": "Text description of the audio to generate",
				},
				"duration": map[string]any{
					"type":        "integer",
					"description": "Duration in seconds (default 10, max 30)",
				},
				"seed": map[string]any{
					"type":        "integer",
					"description": "Random seed for reproducibility",
				},
			},
			"required": []string{"prompt"},
		}),
		MakeToolDef("analyze_image", "Analyze an image and answer questions about it", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"image_id": map[string]any{
					"type":        "string",
					"description": "ID of the uploaded image to analyze",
				},
				"question": map[string]any{
					"type":        "string",
					"description": "Question to answer about the image (default: describe the image)",
				},
			},
			"required": []string{"image_id"},
		}),
		MakeToolDef("execute_code", "Execute code in a sandboxed environment", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"language": map[string]any{
					"type":        "string",
					"description": "Programming language (python, javascript, typescript, go, rust, bash)",
				},
				"code": map[string]any{
					"type":        "string",
					"description": "Code to execute",
				},
				"timeout": map[string]any{
					"type":        "integer",
					"description": "Timeout in milliseconds (default 30000)",
				},
			},
			"required": []string{"language", "code"},
		}),
	}
}
