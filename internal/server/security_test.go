package server

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestDefaultServerConfigUsesLoopback(t *testing.T) {
	cfg := DefaultServerConfig()
	if !isLoopbackHost(cfg.Host) {
		t.Fatalf("default host must be loopback, got %q", cfg.Host)
	}
}

func TestValidateListenSecurity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		host    string
		token   string
		wantErr bool
	}{
		{name: "ipv4 loopback", host: "127.0.0.1"},
		{name: "ipv6 loopback", host: "::1"},
		{name: "localhost", host: "localhost"},
		{name: "all interfaces unauthenticated", host: "0.0.0.0", wantErr: true},
		{name: "empty means all interfaces", host: "", wantErr: true},
		{name: "authenticated public bind", host: "0.0.0.0", token: "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateListenSecurity(ServerConfig{Host: tc.host, Token: tc.token})
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateListenSecurity() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestResolveWorkspaceRootRejectsTraversalAndSymlinkEscape(t *testing.T) {
	base := t.TempDir()
	inside := filepath.Join(base, "inside")
	outside := t.TempDir()
	if err := os.Mkdir(inside, 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := resolveWorkspaceRoot(base, "inside")
	if err != nil {
		t.Fatalf("inside workspace rejected: %v", err)
	}
	want, _ := filepath.EvalSymlinks(inside)
	if got != want {
		t.Fatalf("inside workspace = %q, want %q", got, want)
	}
	if _, err := resolveWorkspaceRoot(base, outside); err == nil {
		t.Fatal("absolute workspace outside configured root was accepted")
	}
	if _, err := resolveWorkspaceRoot(base, filepath.Join("..", filepath.Base(outside))); err == nil {
		t.Fatal("relative traversal outside configured root was accepted")
	}

	link := filepath.Join(base, "escape")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := resolveWorkspaceRoot(base, link); err == nil {
		t.Fatal("symlink escape outside configured root was accepted")
	}
}

func TestServeHTTPSecurityHeadersAndBearerAuth(t *testing.T) {
	root := t.TempDir()
	s, err := NewServer(ServerConfig{
		DBPath:        filepath.Join(t.TempDir(), "agentd.db"),
		DefaultMode:   "BUILD",
		LLMBaseURL:    "http://127.0.0.1:8080/v1",
		LLMModel:      "m",
		WorkspaceRoot: root,
		Token:         "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	req := httptest.NewRequest(http.MethodGet, "/runs", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want %d", rr.Code, http.StatusUnauthorized)
	}
	if got := rr.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("unsafe wildcard CORS header present: %q", got)
	}
	if got := rr.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q", got)
	}

	req = httptest.NewRequest(http.MethodGet, "/runs", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rr = httptest.NewRecorder()
	s.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d, want %d; body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
}

func TestStartRunRejectsWorkspaceOutsideConfiguredRoot(t *testing.T) {
	root := t.TempDir()
	s, err := NewServer(ServerConfig{
		DBPath:        filepath.Join(t.TempDir(), "agentd.db"),
		DefaultMode:   "BUILD",
		LLMBaseURL:    "http://127.0.0.1:8080/v1",
		LLMModel:      "m",
		WorkspaceRoot: root,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	body := `{"query":"do work","workspace_root":` + strconv.Quote(t.TempDir()) + `}`
	req := httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("outside workspace status = %d, want %d; body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
}
