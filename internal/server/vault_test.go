package server

// Secrets vault end-to-end (gap-close spec C.4): a keyed run captures its
// api key at start (handleStartRun), and the recovery path restores it on
// resume (resumeRun → restoreRunSecret) — the fix for "keyed-provider runs
// cannot resume". The fake LLM asserts the Authorization: Bearer header, so a
// missing injection fails the gate exactly like a real auth failure would.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/internal/core"
)

const (
	vaultTestSecret  = "sk-vault-0123456789abcdef0123456789abcdef0123456789"
	vaultTestWrapKey = "agentd-vault-e2e-wrap-key-material-0001"
)

// keyedLLM answers chat completions and counts calls whose Authorization
// header does not match the expected bearer (badAuth). With bash=true it asks
// for one `touch approved.txt` bash call first (so BUILD-mode runs park on
// approval); otherwise it answers "done" immediately.
type keyedLLM struct {
	secret  string
	bash    bool
	calls   atomic.Int32
	badAuth atomic.Int32
}

func (f *keyedLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	if r.Header.Get("Authorization") != "Bearer "+f.secret {
		f.badAuth.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]any{"error": "missing or wrong bearer token"})
		return
	}
	var body struct {
		Messages []map[string]any `json:"messages"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	msg := map[string]any{"role": "assistant", "content": "done"}
	finish := "stop"
	if f.bash {
		sawTool := false
		for _, m := range body.Messages {
			if m["tool_call_id"] == "call_bash_1" {
				sawTool = true
			}
		}
		if !sawTool {
			msg = map[string]any{"role": "assistant", "content": "", "tool_calls": []map[string]any{
				{"id": "call_bash_1", "type": "function", "function": map[string]any{
					"name": "bash", "arguments": `{"command":"touch approved.txt"}`}}}}
			finish = "tool_calls"
		}
	}
	json.NewEncoder(w).Encode(map[string]any{
		"id": "x", "model": "m",
		"choices": []map[string]any{{"index": 0, "finish_reason": finish, "message": msg}},
		"usage":   map[string]any{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
	})
}

func startVaultServer(t *testing.T, db, ws, llmURL string, wrapKey []byte) (*Server, *httptest.Server) {
	t.Helper()
	s, err := NewServer(ServerConfig{DBPath: db, DefaultMode: "BUILD",
		LLMBaseURL: llmURL, LLMModel: "m", WorkspaceRoot: ws, WrapKey: wrapKey})
	if err != nil {
		t.Fatal(err)
	}
	return s, httptest.NewServer(s)
}

func keyedDeckBody(runID, llmURL string) map[string]any {
	b := deckBody(runID, llmURL)
	b["llm"].(map[string]any)["api_key"] = vaultTestSecret
	return b
}

// scanNoSecret asserts the secret never appears in the raw db (or its WAL/SHM).
func scanNoSecret(t *testing.T, db, secret string) {
	t.Helper()
	for _, f := range []string{db, db + "-wal", db + "-shm"} {
		if b, err := os.ReadFile(f); err == nil && strings.Contains(string(b), secret) {
			t.Errorf("secret %q found in %s", secret, f)
		}
	}
}

// TestVaultStartKeyedRunAuthenticatesAndStoresSecret: a keyed run started over
// HTTP authenticates on its live calls (key in memory, as before) and the
// vault row is durable and encrypted — nothing lands in the DB as plaintext.
func TestVaultStartKeyedRunAuthenticatesAndStoresSecret(t *testing.T) {
	llm := &keyedLLM{secret: vaultTestSecret}
	llmSrv := httptest.NewServer(llm)
	defer llmSrv.Close()
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")

	s, api := startVaultServer(t, db, t.TempDir(), llmSrv.URL+"/v1", []byte(vaultTestWrapKey))
	defer api.Close()

	resp, out := postJSON(t, api.URL+"/runs", keyedDeckBody("vault-live-run", llmSrv.URL+"/v1"))
	if resp.StatusCode != 201 {
		t.Fatalf("start: %d %v", resp.StatusCode, out)
	}
	waitStatus(t, api.URL, "vault-live-run", "completed")

	if llm.badAuth.Load() != 0 || llm.calls.Load() == 0 {
		t.Fatalf("live calls: %d with bad auth %d; want ≥1 call, 0 bad auth", llm.calls.Load(), llm.badAuth.Load())
	}
	// The vault row exists, is live, and decrypts back to the key.
	st, err := s.vault.SecretState(context.Background(), core.RunID("vault-live-run"), core.VaultKeyLLMAPIKey)
	if err != nil || st != core.SecretLive {
		t.Fatalf("vault state = %v, %v; want live", st, err)
	}
	sec, err := s.vault.LoadSecrets(context.Background(), core.RunID("vault-live-run"))
	if err != nil || sec[core.VaultKeyLLMAPIKey] != vaultTestSecret {
		t.Fatalf("vault load = %v, %v", sec, err)
	}
	s.Close()
	scanNoSecret(t, db, vaultTestSecret)
}

// TestVaultStartKeyedRunFailsClosedWithoutWrapKey: with no wrap key the vault
// is disabled; a keyed run must fail with a clear error BEFORE it starts —
// never run with an ephemeral key that could not resume. Unkeyed runs are
// unaffected (the rest of the suite starts them vault-less).
func TestVaultStartKeyedRunFailsClosedWithoutWrapKey(t *testing.T) {
	llm := &keyedLLM{secret: vaultTestSecret}
	llmSrv := httptest.NewServer(llm)
	defer llmSrv.Close()

	s, api := startVaultServer(t, filepath.Join(t.TempDir(), "agentd.db"), t.TempDir(), llmSrv.URL+"/v1", nil)
	defer s.Close()
	defer api.Close()

	resp, out := postJSON(t, api.URL+"/runs", keyedDeckBody("vault-nokey-run", llmSrv.URL+"/v1"))
	if resp.StatusCode != 500 {
		t.Fatalf("want 500 (vault disabled), got %d %v", resp.StatusCode, out)
	}
	if errMsg, _ := out["error"].(string); !strings.Contains(errMsg, "no wrap key configured") {
		t.Errorf("error must explain the missing wrap key, got %q", errMsg)
	}
	if llm.calls.Load() != 0 {
		t.Errorf("keyed run started without a vault: %d LLM calls", llm.calls.Load())
	}
}

// TestVaultKeyedRunResumesAfterRestart is the C.4.1 shape in-process: a keyed
// BUILD run on daemon A parks on approval and is killed; daemon B (fresh
// process over the same DB) approves and resumes — the post-resume LLM call
// must carry the injected Authorization header.
func TestVaultKeyedRunResumesAfterRestart(t *testing.T) {
	llm := &keyedLLM{secret: vaultTestSecret, bash: true}
	llmSrv := httptest.NewServer(llm)
	defer llmSrv.Close()
	dir := t.TempDir()
	db, ws := filepath.Join(dir, "agentd.db"), t.TempDir()

	sA, apiA := startVaultServer(t, db, ws, llmSrv.URL+"/v1", []byte(vaultTestWrapKey))
	resp, out := postJSON(t, apiA.URL+"/runs", keyedDeckBody("vault-restart-run", llmSrv.URL+"/v1"))
	if resp.StatusCode != 201 {
		t.Fatalf("start: %d %v", resp.StatusCode, out)
	}
	// BUILD mode confirms bash (RiskExec): the run must park durably.
	st := waitStatus(t, apiA.URL, "vault-restart-run", "awaiting_approval")
	pending, _ := st["pending_approvals"].([]any)
	if len(pending) != 1 {
		t.Fatalf("want one pending approval, got %v", st)
	}
	reqID, _ := pending[0].(map[string]any)["request_id"].(string)
	if reqID == "" {
		t.Fatalf("no request_id: %v", pending)
	}
	if llm.calls.Load() != 1 || llm.badAuth.Load() != 0 {
		t.Fatalf("pre-kill calls: %d with bad auth %d; want 1, 0", llm.calls.Load(), llm.badAuth.Load())
	}

	// Daemon A dies with the approval outstanding (kill -9 equivalent: close).
	apiA.Close()
	sA.Close()

	// Daemon B: same DB, same wrap key; approve, and the recovery path resumes.
	sB, apiB := startVaultServer(t, db, ws, llmSrv.URL+"/v1", []byte(vaultTestWrapKey))
	defer sB.Close()
	defer apiB.Close()
	resp, out = postJSON(t, apiB.URL+"/runs/vault-restart-run/approve", map[string]any{"request_id": reqID})
	if resp.StatusCode != 200 {
		t.Fatalf("approve: %d %v", resp.StatusCode, out)
	}
	waitStatus(t, apiB.URL, "vault-restart-run", "completed")

	if _, err := os.Stat(filepath.Join(ws, "approved.txt")); err != nil {
		t.Fatalf("approved tool never ran: %v", err)
	}
	// Exactly one extra call, made by B after resume, authenticated by the
	// vault-injected key. Without the injection this call would carry no
	// bearer and the fake would 401 it (run fails, status never completes).
	if llm.calls.Load() != 2 {
		t.Errorf("LLM calls = %d, want 2 (start + post-resume)", llm.calls.Load())
	}
	if llm.badAuth.Load() != 0 {
		t.Errorf("post-resume LLM call missing the vault-injected key: %d bad-auth calls", llm.badAuth.Load())
	}
	sB.Close()
	scanNoSecret(t, db, vaultTestSecret)
}

// TestVaultResumeInjectsKeyAfterRecovery drives the recovery path directly
// (internal/core/recovery.go RecoverNow → resumeRun): a keyed run that died
// right after start resumes on a fresh server and the rebuilt LLM client
// authenticates with the injected key.
func TestVaultResumeInjectsKeyAfterRecovery(t *testing.T) {
	llm := &keyedLLM{secret: vaultTestSecret}
	llmSrv := httptest.NewServer(llm)
	defer llmSrv.Close()
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	ws := t.TempDir()
	cfg := ServerConfig{DBPath: db, DefaultMode: "BUILD", LLMBaseURL: llmSrv.URL + "/v1",
		LLMModel: "m", WorkspaceRoot: ws, WrapKey: []byte(vaultTestWrapKey)}

	// Phase A: the keyed run starts and the process dies before any model
	// call — the store holds exactly what the start path would have journaled
	// (RUN_STARTED with the key-free RunConfig + the vault row).
	run := core.RunID("vault-crash-run")
	sA, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sA.store.Append(&core.RunEvent{RunID: run, Type: core.RunEventRunStarted,
		Payload: &core.RunEventPayload{RunConfig: &core.RunConfig{Mode: core.ModeAuto, UserQuery: "do it",
			WorkspaceRoot: ws, MaxSteps: 5, LLMBaseURL: cfg.LLMBaseURL, LLMModel: "m", LLMProvider: "deepseek"}}}); err != nil {
		t.Fatal(err)
	}
	if err := sA.vault.SaveSecret(context.Background(), run, core.VaultKeyLLMAPIKey, vaultTestSecret); err != nil {
		t.Fatal(err)
	}
	sA.Close() // "kill A"

	// Phase B: a fresh server resumes through RecoveryService. The injected
	// key must reach the LLM client — the fake 401s without it.
	sB, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()
	if err := sB.recovery.RecoverNow(context.Background(), run); err != nil {
		t.Fatalf("recover: %v", err)
	}
	info, err := sB.store.GetRunInfo(context.Background(), run)
	if err != nil {
		t.Fatal(err)
	}
	if info.Status != core.RunStatusCompleted {
		t.Fatalf("status = %s, want completed (%s)", info.Status, info.LastError)
	}
	if llm.calls.Load() != 1 || llm.badAuth.Load() != 0 {
		t.Errorf("post-resume calls = %d with bad auth %d; want 1, 0", llm.calls.Load(), llm.badAuth.Load())
	}
}

// TestVaultRevokedKeyRefusesResume: after RevokeSecret a resume attempt fails
// with a clear error and never retries auth (the fake sees zero calls).
func TestVaultRevokedKeyRefusesResume(t *testing.T) {
	llm := &keyedLLM{secret: vaultTestSecret}
	llmSrv := httptest.NewServer(llm)
	defer llmSrv.Close()
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	ws := t.TempDir()
	cfg := ServerConfig{DBPath: db, DefaultMode: "BUILD", LLMBaseURL: llmSrv.URL + "/v1",
		LLMModel: "m", WorkspaceRoot: ws, WrapKey: []byte(vaultTestWrapKey)}

	run := core.RunID("vault-revoked-run")
	sA, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sA.store.Append(&core.RunEvent{RunID: run, Type: core.RunEventRunStarted,
		Payload: &core.RunEventPayload{RunConfig: &core.RunConfig{Mode: core.ModeAuto, UserQuery: "do it",
			WorkspaceRoot: ws, MaxSteps: 5, LLMBaseURL: cfg.LLMBaseURL, LLMModel: "m", LLMProvider: "deepseek"}}}); err != nil {
		t.Fatal(err)
	}
	if err := sA.vault.SaveSecret(context.Background(), run, core.VaultKeyLLMAPIKey, vaultTestSecret); err != nil {
		t.Fatal(err)
	}
	if err := sA.vault.RevokeSecret(context.Background(), run, core.VaultKeyLLMAPIKey); err != nil {
		t.Fatal(err)
	}
	sA.Close()

	sB, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()
	err = sB.recovery.RecoverNow(context.Background(), run)
	if err == nil || !strings.Contains(err.Error(), "revoked") {
		t.Fatalf("resume after revoke: want a clear revoked error, got %v", err)
	}
	if llm.calls.Load() != 0 {
		t.Errorf("auth retried after revoke: %d LLM calls", llm.calls.Load())
	}
	// The refusal surfaced through the recovery path (run marked failed).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := sB.store.GetRunInfo(context.Background(), run); err == nil && info.Status == core.RunStatusFailed {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("revoked resume never surfaced as a failed run")
}
