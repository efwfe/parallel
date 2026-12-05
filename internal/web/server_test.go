package web

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"testing"

	"parallel/internal/config"
	"parallel/internal/mihomo"
	"parallel/internal/probe"
)

func newTestServer(t *testing.T, adminToken string) (*httptest.Server, *config.Store) {
	t.Helper()
	dir := t.TempDir()
	store, err := config.NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr, err := mihomo.NewManager("/bin/true", "", dir, "127.0.0.1:9091", "ctrl-secret", logger)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	prober := probe.NewProber(store, mgr, 7890, "127.0.0.1:9091", "ctrl-secret", 17891, logger)
	env := config.EnvConfig{
		DataDir:    dir,
		ProxyPort:  7890,
		WebPort:    9090,
		BindAddr:   "127.0.0.1",
		AdminToken: adminToken,
	}
	srv, err := NewServer(context.Background(), store, mgr, prober, env, logger)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Explicitly bind listener to 127.0.0.1 during test execution.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1: %v", err)
	}
	ts := httptest.NewUnstartedServer(srv.Handler())
	ts.Listener = ln
	ts.Start()
	t.Cleanup(ts.Close)
	return ts, store
}

func TestWebSecurityHeadersAuthAndCSRF(t *testing.T) {
	ts, _ := newTestServer(t, "test-admin-token-123456")

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	client := &http.Client{Jar: jar}

	// 1. Unauthenticated /api/status must return 401 and security headers.
	resp, err := client.Get(ts.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Frame-Options") != "DENY" {
		t.Errorf("missing X-Frame-Options: DENY")
	}
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("missing X-Content-Type-Options: nosniff")
	}
	if !strings.Contains(resp.Header.Get("Content-Security-Policy"), "default-src 'self'") {
		t.Errorf("unexpected CSP header: %q", resp.Header.Get("Content-Security-Policy"))
	}

	// 2. Disallowed HTTP methods (DELETE) must return 405.
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/status", nil)
	delResp, err := client.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE /api/status: %v", err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for DELETE, got %d", delResp.StatusCode)
	}

	// 3. Login with wrong token fails with 401.
	badLogin, err := client.Post(ts.URL+"/api/login", "application/json", strings.NewReader(`{"token":"wrong"}`))
	if err != nil {
		t.Fatalf("bad login: %v", err)
	}
	badLogin.Body.Close()
	if badLogin.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong token, got %d", badLogin.StatusCode)
	}

	// 4. Login with valid token succeeds and returns CSRF token.
	loginResp, err := client.Post(ts.URL+"/api/login", "application/json", strings.NewReader(`{"token":"test-admin-token-123456"}`))
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	var loginBody struct {
		Authenticated bool   `json:"authenticated"`
		CSRFToken     string `json:"csrfToken"`
	}
	if err := json.NewDecoder(loginResp.Body).Decode(&loginBody); err != nil {
		t.Fatalf("decode login response: %v", err)
	}
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK || !loginBody.Authenticated || loginBody.CSRFToken == "" {
		t.Fatalf("unexpected login response: status=%d body=%+v", loginResp.StatusCode, loginBody)
	}

	// 5. Authenticated POST without X-CSRF-Token must fail with 403.
	noCSRFResp, err := client.Post(ts.URL+"/api/settings", "application/json", bytes.NewBufferString(`{"preferredRegion":"JP","videoPoolSize":3,"generalPoolSize":5}`))
	if err != nil {
		t.Fatalf("POST without CSRF: %v", err)
	}
	noCSRFResp.Body.Close()
	if noCSRFResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 without CSRF token, got %d", noCSRFResp.StatusCode)
	}

	// 6. Authenticated POST with valid X-CSRF-Token succeeds.
	okReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/settings", bytes.NewBufferString(`{"preferredRegion":"JP","videoPoolSize":3,"generalPoolSize":5,"autoRefreshHours":6}`))
	okReq.Header.Set("Content-Type", "application/json")
	okReq.Header.Set("X-CSRF-Token", loginBody.CSRFToken)
	okResp, err := client.Do(okReq)
	if err != nil {
		t.Fatalf("POST with CSRF: %v", err)
	}
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with CSRF token, got %d", okResp.StatusCode)
	}
}
