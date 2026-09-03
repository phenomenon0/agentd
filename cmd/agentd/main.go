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

	// Secrets vault wrap key (gap-close spec C.2.3): inline material in
	// AGENTD_WRAP_KEY, else a mounted key file (AGENTD_WRAP_KEY_FILE or
	// --wrap-key-file) — the same env-carried pattern AGENTD_TOKEN uses above.
	// No key configured = vault disabled: SaveSecret fails with a clear error
	// rather than minting an ephemeral key that a resume on another node could
	// not recover. --wrap-key-file is pulled out of args first so it may sit
	// before or after the subcommand without confusing command dispatch.
	args := os.Args[1:]
	wrapKeyFile := ""
	for i := 0; i < len(args); {
		switch {
		case args[i] == "--wrap-key-file" && i+1 < len(args):
			wrapKeyFile = args[i+1]
			args = append(args[:i], args[i+2:]...)
		case strings.HasPrefix(args[i], "--wrap-key-file="):
			wrapKeyFile = strings.TrimPrefix(args[i], "--wrap-key-file=")
			args = append(args[:i], args[i+1:]...)
		default:
			i++
		}
	}
	switch {
	case os.Getenv("AGENTD_WRAP_KEY") != "":
		config.WrapKey = []byte(os.Getenv("AGENTD_WRAP_KEY"))
	case os.Getenv("AGENTD_WRAP_KEY_FILE") != "":
		config.WrapKey = mustReadWrapKeyFile(os.Getenv("AGENTD_WRAP_KEY_FILE"))
	case wrapKeyFile != "":
		config.WrapKey = mustReadWrapKeyFile(wrapKeyFile)
	}

	// Resolve workspace path
	if config.WorkspaceRoot == "." {
		wd, err := os.Getwd()
		if err != nil {
			log.Fatalf("Failed to get working directory: %v", err)
		}
		config.WorkspaceRoot = wd
	}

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

	// tape and status are handled before the store is opened. tape POSTs to a
	// running agentd over HTTP and status only reads the resolved config, so
	// neither needs the journal -- and `tape claude-hook` runs on every single
	// tool call of every Claude Code session, where opening a SQLite file the
	// server already holds would be a cost paid thousands of times for nothing.
	switch cmd {
	case "tape":
		if err := runTape(args); err != nil {
			log.Fatal(err)
		}
		return
	case "status":
		printStatus(config, os.Stdout)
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
	case "show":
		if len(args) == 0 {
			log.Fatal("usage: agentd show <run_id> [--events]")
		}
		if err := s.PrintRunStats(ctx, args[0], len(args) > 1 && args[1] == "--events", os.Stdout); err != nil {
			log.Fatalf("show: %v", err)
		}
	case "tools":
		if err := s.PrintTools(ctx, strings.Join(args, " "), os.Stdout); err != nil {
			log.Fatalf("tools: %v", err)
		}
	default:
		log.Fatalf("unknown command %q (serve|status|run|resume|approve|reject|runs|show|tools|tape)", cmd)
	}
}

// mustReadWrapKeyFile reads run_secrets wrapping-key material from a file,
// trimming the trailing newline (gap-close spec C.2.3). Fatal on error: an
// explicitly configured key that cannot be read must stop startup loudly,
// never silently disable the vault.
func mustReadWrapKeyFile(path string) []byte {
	data, err := os.ReadFile(path)
	if err != nil {
		log.Fatalf("wrap key file %s: %v", path, err)
	}
	material := strings.TrimSpace(string(data))
	if material == "" {
		log.Fatalf("wrap key file %s is empty", path)
	}
	return []byte(material)
}
