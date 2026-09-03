package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/phenomenon0/agentd/internal/server"
)

// loadEnvFile loads environment variables from a .env file
func loadEnvFile(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return // File doesn't exist, skip silently
	}

	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		// Only set if not already set (env vars take precedence)
		if os.Getenv(key) == "" {
			os.Setenv(key, value)
		}
	}
}

func main() {
	// Load .env file from current directory and home directory
	loadEnvFile(".env")
	if home, err := os.UserHomeDir(); err == nil {
		loadEnvFile(filepath.Join(home, ".agentgo", ".env"))
	}

	config := server.DefaultServerConfig()

	// AGENTGO_LLM_PROVIDER - Easy provider switching
	// Options: ollama, deepseek, cerebras, openrouter, llama.cpp
	if provider := os.Getenv("AGENTGO_LLM_PROVIDER"); provider != "" {
		switch strings.ToLower(provider) {
		case "ollama":
			ollamaURL := os.Getenv("OLLAMA_URL")
			if ollamaURL == "" {
				ollamaURL = "http://localhost:11434"
			}
			config.LLMBaseURL = ollamaURL + "/v1"
			if model := os.Getenv("OLLAMA_MODEL"); model != "" {
				config.LLMModel = model
			} else {
				config.LLMModel = "qwen3:8b"
			}
			log.Printf("LLM Provider: Ollama (%s)", config.LLMModel)

		case "deepseek":
			config.LLMBaseURL = "https://api.deepseek.com/v1"
			if model := os.Getenv("DEEPSEEK_MODEL"); model != "" {
				config.LLMModel = model
			} else {
				config.LLMModel = "deepseek-chat"
			}
			// Note: API key is passed via request headers by the UI
			log.Printf("LLM Provider: DeepSeek (%s)", config.LLMModel)

		case "cerebras":
			config.LLMBaseURL = "https://api.cerebras.ai/v1"
			if model := os.Getenv("CEREBRAS_MODEL"); model != "" {
				config.LLMModel = model
			} else {
				config.LLMModel = "llama-3.3-70b"
			}
			log.Printf("LLM Provider: Cerebras (%s)", config.LLMModel)

		case "openrouter":
			config.LLMBaseURL = "https://openrouter.ai/api/v1"
			if model := os.Getenv("OPENROUTER_MODEL"); model != "" {
				config.LLMModel = model
			} else {
				config.LLMModel = "openai/gpt-4o-mini"
			}
			log.Printf("LLM Provider: OpenRouter (%s)", config.LLMModel)

		case "llama.cpp", "llamacpp", "local":
			llamaURL := os.Getenv("LLAMA_CPP_URL")
			if llamaURL == "" {
				llamaURL = "http://localhost:8080"
			}
			config.LLMBaseURL = llamaURL + "/v1"
			config.LLMModel = "default"
			log.Printf("LLM Provider: llama.cpp (%s)", llamaURL)
		}
	}

	// Override from environment (these take precedence over provider presets)
	if port := os.Getenv("AGENTGO_PORT"); port != "" {
		fmt.Sscanf(port, "%d", &config.Port)
	}
	if host := os.Getenv("AGENTGO_HOST"); host != "" {
		config.Host = host
	}
	if db := os.Getenv("AGENTGO_DB"); db != "" {
		config.DBPath = db
	}
	if llm := os.Getenv("LLM_BASE_URL"); llm != "" {
		config.LLMBaseURL = llm
	}
	if model := os.Getenv("LLM_MODEL"); model != "" {
		config.LLMModel = model
	}
	if ws := os.Getenv("AGENTGO_WORKSPACE"); ws != "" {
		config.WorkspaceRoot = ws
	}
	if allow := os.Getenv("AGENTD_EGRESS_ALLOW"); allow != "" {
		config.EgressAllow = strings.Split(allow, ",")
	}
	config.Token = os.Getenv("AGENTD_TOKEN")

	// Resolve workspace path
	if config.WorkspaceRoot == "." {
		wd, err := os.Getwd()
		if err != nil {
			log.Fatalf("Failed to get working directory: %v", err)
		}
		config.WorkspaceRoot = wd
	}

	args := os.Args[1:]
	cmd := "serve"
	if len(args) > 0 {
		cmd, args = args[0], args[1:]
	}
	if cmd == "serve" {
		if err := server.Run(config); err != nil {
			log.Fatal(err)
		}
		return
	}

	// CLI paths: same store and recovery service, no HTTP listener, no scan loop
	s, err := server.NewServer(config)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch cmd {
	case "run":
		if len(args) == 0 {
			log.Fatal("usage: agentd run <prompt>")
		}
		res, err := s.RunPrompt(ctx, strings.Join(args, " "), os.Stdout)
		if errors.Is(err, context.Canceled) {
			fmt.Println("interrupted; resume with: agentd resume", res.RunID)
			return
		}
		if err != nil {
			log.Fatalf("run: %v", err)
		}
		fmt.Println(res.Output)
	case "resume":
		if len(args) == 0 {
			log.Fatal("usage: agentd resume <run_id> [--fail-interrupted]")
		}
		err := s.ResumeRun(ctx, args[0], len(args) > 1 && args[1] == "--fail-interrupted", os.Stdout)
		if errors.Is(err, context.Canceled) {
			fmt.Println("interrupted; resume with: agentd resume", args[0])
			return
		}
		if err != nil {
			log.Fatalf("resume: %v", err)
		}
	case "approve", "reject":
		if len(args) == 0 {
			log.Fatal("usage: agentd approve|reject <run_id> [reason]")
		}
		if err := s.DecideRun(ctx, args[0], cmd == "approve", strings.Join(args[1:], " "), os.Stdout); err != nil {
			log.Fatalf("%s: %v", cmd, err)
		}
	case "runs":
		if err := s.PrintRuns(os.Stdout); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatalf("unknown command %q (serve|run|resume|approve|reject|runs)", cmd)
	}
}
