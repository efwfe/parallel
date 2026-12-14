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
	"time"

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

func TestBearerAuthAndScheduleAPI(t *testing.T) {
	const token = "test-admin-token-123456"
	ts, store := newTestServer(t, token)

	err := store.SetSubscription(
		config.SubscriptionInfo{URL: "https://example.com/sub"},
		[]map[string]any{
			{"name": "HK-1", "type": "vmess", "server": "hk1.example.com", "port": 443},
			{"name": "JP-1", "type": "vmess", "server": "jp1.example.com", "port": 443},
			{"name": "SG-Disabled", "type": "vmess", "server": "sg1.example.com", "port": 443},
		},
		map[string]string{
			"HK-1":        "HK",
			"JP-1":        "JP",
			"SG-Disabled": "SG",
		},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}
	if _, err := store.ToggleNode("SG-Disabled", true); err != nil {
		t.Fatalf("ToggleNode: %v", err)
	}

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	client := &http.Client{Jar: jar}

	doBearer := func(method, path, body string) *http.Response {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Bearer auth works on GET /api/me, GET /api/status, GET /api/schedule without cookies or CSRF.
	meResp := doBearer(http.MethodGet, "/api/me", "")
	var meBody struct {
		Authenticated bool   `json:"authenticated"`
		AuthType      string `json:"authType"`
	}
	if err := json.NewDecoder(meResp.Body).Decode(&meBody); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	meResp.Body.Close()
	if meResp.StatusCode != http.StatusOK || !meBody.Authenticated || meBody.AuthType != "bearer" {
		t.Fatalf("unexpected /api/me response: status=%d body=%+v", meResp.StatusCode, meBody)
	}

	statusResp := doBearer(http.MethodGet, "/api/status", "")
	statusResp.Body.Close()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET /api/status with bearer, got %d", statusResp.StatusCode)
	}

	schedResp := doBearer(http.MethodGet, "/api/schedule", "")
	schedResp.Body.Close()
	if schedResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET /api/schedule with bearer, got %d", schedResp.StatusCode)
	}

	// 2. Invalid Bearer token must fail with 401 even when a valid session cookie exists.
	loginResp, err := client.Post(ts.URL+"/api/login", "application/json", strings.NewReader(`{"token":"`+token+`"}`))
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 login, got %d", loginResp.StatusCode)
	}

	badBearerReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/schedule", nil)
	badBearerReq.Header.Set("Authorization", "Bearer wrong-token")
	badBearerResp, err := client.Do(badBearerReq)
	if err != nil {
		t.Fatalf("bad bearer request: %v", err)
	}
	badBearerResp.Body.Close()
	if badBearerResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for invalid bearer even with session cookie, got %d", badBearerResp.StatusCode)
	}

	// 3. Reject unknown or disabled nodes on POST /api/schedule/pools.
	unknownResp := doBearer(http.MethodPost, "/api/schedule/pools", `{"video":["Missing-Node"]}`)
	unknownResp.Body.Close()
	if unknownResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown node, got %d", unknownResp.StatusCode)
	}

	disabledResp := doBearer(http.MethodPost, "/api/schedule/pools", `{"video":["SG-Disabled"]}`)
	disabledResp.Body.Close()
	if disabledResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for disabled node, got %d", disabledResp.StatusCode)
	}

	// 4. Pin video and streaming pools via POST /api/schedule/pools.
	pinResp := doBearer(http.MethodPost, "/api/schedule/pools", `{"video":["JP-1"],"streaming":["HK-1"]}`)
	var pinBody struct {
		OK    bool `json:"ok"`
		Pools struct {
			VideoPool     []string `json:"videoPool"`
			StreamingPool []string `json:"streamingPool"`
			GeneralPool   []string `json:"generalPool"`
		} `json:"pools"`
		Mode map[string]string `json:"mode"`
	}
	if err := json.NewDecoder(pinResp.Body).Decode(&pinBody); err != nil {
		t.Fatalf("decode pin response: %v", err)
	}
	pinResp.Body.Close()
	if pinResp.StatusCode != http.StatusOK || !pinBody.OK {
		t.Fatalf("unexpected pin response: status=%d body=%+v", pinResp.StatusCode, pinBody)
	}
	if len(pinBody.Pools.VideoPool) != 1 || pinBody.Pools.VideoPool[0] != "JP-1" || pinBody.Mode["video"] != "pinned" {
		t.Fatalf("unexpected pinned video pool: %+v", pinBody)
	}
	if len(pinBody.Pools.StreamingPool) != 1 || pinBody.Pools.StreamingPool[0] != "HK-1" || pinBody.Mode["streaming"] != "pinned" {
		t.Fatalf("unexpected pinned streaming pool: %+v", pinBody)
	}
	if pinBody.Mode["general"] != "auto" {
		t.Fatalf("expected general pool mode auto, got %q", pinBody.Mode["general"])
	}

	// 5. Reset single pool with {"pool":"video"}, keeping streaming pinned.
	resetVideoResp := doBearer(http.MethodPost, "/api/schedule/reset", `{"pool":"video"}`)
	var resetVideoBody struct {
		OK   bool              `json:"ok"`
		Mode map[string]string `json:"mode"`
	}
	if err := json.NewDecoder(resetVideoResp.Body).Decode(&resetVideoBody); err != nil {
		t.Fatalf("decode reset video response: %v", err)
	}
	resetVideoResp.Body.Close()
	if resetVideoResp.StatusCode != http.StatusOK || !resetVideoBody.OK || resetVideoBody.Mode["video"] != "auto" || resetVideoBody.Mode["streaming"] != "pinned" {
		t.Fatalf("unexpected reset video response: status=%d body=%+v", resetVideoResp.StatusCode, resetVideoBody)
	}

	// 6. Clear streaming pool with empty slice [] via partial update.
	clearStreamResp := doBearer(http.MethodPost, "/api/schedule/pools", `{"streaming":[]}`)
	var clearStreamBody struct {
		Mode map[string]string `json:"mode"`
	}
	if err := json.NewDecoder(clearStreamResp.Body).Decode(&clearStreamBody); err != nil {
		t.Fatalf("decode clear stream response: %v", err)
	}
	clearStreamResp.Body.Close()
	if clearStreamResp.StatusCode != http.StatusOK || clearStreamBody.Mode["streaming"] != "auto" {
		t.Fatalf("expected streaming mode auto after [], got status=%d body=%+v", clearStreamResp.StatusCode, clearStreamBody)
	}

	// 7. Reset all with empty body and trigger rebalance with empty body.
	resetAllResp := doBearer(http.MethodPost, "/api/schedule/reset", "")
	resetAllResp.Body.Close()
	if resetAllResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on empty-body /api/schedule/reset, got %d", resetAllResp.StatusCode)
	}

	rebalanceResp := doBearer(http.MethodPost, "/api/schedule/rebalance", "")
	rebalanceResp.Body.Close()
	if rebalanceResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on empty-body /api/schedule/rebalance, got %d", rebalanceResp.StatusCode)
	}
}

func TestDesktopModeLoopbackAutoSession(t *testing.T) {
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

	startSrv := func(desktopMode bool) *httptest.Server {
		env := config.EnvConfig{
			DataDir:     dir,
			ProxyPort:   7890,
			WebPort:     9090,
			BindAddr:    "127.0.0.1",
			AdminToken:  "desktop-test-admin-token-1234",
			DesktopMode: desktopMode,
		}
		srv, err := NewServer(context.Background(), store, mgr, prober, env, logger)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen 127.0.0.1: %v", err)
		}
		ts := httptest.NewUnstartedServer(srv.Handler())
		ts.Listener = ln
		ts.Start()
		t.Cleanup(ts.Close)
		return ts
	}

	// 1. DesktopMode: false keeps /api/me requiring authentication.
	nonDesktopTS := startSrv(false)
	resp, err := http.Get(nonDesktopTS.URL + "/api/me")
	if err != nil {
		t.Fatalf("GET non-desktop /api/me: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 when DesktopMode is false, got %d", resp.StatusCode)
	}

	// 2. DesktopMode: true on 127.0.0.1 auto-issues session cookie + CSRF token.
	desktopTS := startSrv(true)
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	client := &http.Client{Jar: jar}

	meResp, err := client.Get(desktopTS.URL + "/api/me")
	if err != nil {
		t.Fatalf("GET desktop /api/me: %v", err)
	}
	var meBody struct {
		Authenticated bool   `json:"authenticated"`
		AuthType      string `json:"authType"`
		DesktopMode   bool   `json:"desktopMode"`
		CSRFToken     string `json:"csrfToken"`
	}
	if err := json.NewDecoder(meResp.Body).Decode(&meBody); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	meResp.Body.Close()
	if meResp.StatusCode != http.StatusOK || !meBody.Authenticated || !meBody.DesktopMode || meBody.AuthType != "desktop" || meBody.CSRFToken == "" {
		t.Fatalf("unexpected desktop /api/me response: status=%d body=%+v", meResp.StatusCode, meBody)
	}

	// 3. Subsequent GET /api/status succeeds with the issued session cookie.
	statusResp, err := client.Get(desktopTS.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status: %v", err)
	}
	statusResp.Body.Close()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/status in desktop mode, got %d", statusResp.StatusCode)
	}

	// 4. POST without X-CSRF-Token is still rejected with 403.
	noCSRFResp, err := client.Post(desktopTS.URL+"/api/probe/latency", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST without CSRF: %v", err)
	}
	noCSRFResp.Body.Close()
	if noCSRFResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 without CSRF token in desktop mode, got %d", noCSRFResp.StatusCode)
	}

	// 5. POST with X-CSRF-Token succeeds with 202 Accepted.
	req, err := http.NewRequest(http.MethodPost, desktopTS.URL+"/api/probe/latency", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-CSRF-Token", meBody.CSRFToken)
	csrfResp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST with CSRF: %v", err)
	}
	csrfResp.Body.Close()
	if csrfResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 with CSRF token in desktop mode, got %d", csrfResp.StatusCode)
	}
}

func TestUpdateSettingsProxyHostAndPort(t *testing.T) {
	const token = "settings-proxy-test-token-1234"
	ts, _ := newTestServer(t, token)

	doBearer := func(method, path, body string) *http.Response {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Reject invalid proxyHost.
	badHost := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"proxyHost":"not an ip","proxyPort":7890}`)
	badHost.Body.Close()
	if badHost.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid proxyHost, got %d", badHost.StatusCode)
	}

	// 2. Reject reserved internal port conflict (9091).
	badPort := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"proxyHost":"127.0.0.1","proxyPort":9091}`)
	badPort.Body.Close()
	if badPort.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for conflicting proxyPort 9091, got %d", badPort.StatusCode)
	}

	// 3. Persist valid host and port and verify via GET /api/status.
	okResp := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"proxyHost":"127.0.0.1","proxyPort":10808}`)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 updating proxyHost/proxyPort, got %d", okResp.StatusCode)
	}

	stResp := doBearer(http.MethodGet, "/api/status", "")
	defer stResp.Body.Close()
	var st struct {
		ProxyHost string `json:"proxyHost"`
		ProxyPort int    `json:"proxyPort"`
		Settings  struct {
			ProxyHost string `json:"proxyHost"`
			ProxyPort int    `json:"proxyPort"`
		} `json:"settings"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	if st.ProxyHost != "127.0.0.1" || st.ProxyPort != 10808 || st.Settings.ProxyHost != "127.0.0.1" || st.Settings.ProxyPort != 10808 {
		t.Fatalf("unexpected /api/status proxy endpoint: %+v", st)
	}
}

func TestStatusReturnsSavedSubscriptionURL(t *testing.T) {
	const token = "sub-url-test-token-123456"
	ts, store := newTestServer(t, token)

	const wantURL = "https://sub.example.com/api/v1/client/subscribe?token=secret-abc"
	err := store.SetSubscription(
		config.SubscriptionInfo{URL: wantURL},
		[]map[string]any{
			{"name": "HK-1", "type": "vless", "server": "hk1.example.com", "port": 443},
		},
		map[string]string{"HK-1": "HK"},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/status", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/status: %v", err)
	}
	defer resp.Body.Close()

	var payload struct {
		Subscription struct {
			HasURL bool   `json:"hasUrl"`
			URL    string `json:"url"`
		} `json:"subscription"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	if !payload.Subscription.HasURL || payload.Subscription.URL != wantURL {
		t.Fatalf("expected subscription.url=%q, got %+v", wantURL, payload.Subscription)
	}
}

func TestCustomRulesAndConnectionsAPI(t *testing.T) {
	const token = "rules-connections-test-token-123"
	ts, _ := newTestServer(t, token)

	doBearer := func(method, path, body string) *http.Response {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Reject invalid rule values (comma injection / newline / unsupported target).
	badComma := doBearer(http.MethodPost, "/api/rules/add", `{"type":"DOMAIN-SUFFIX","value":"a.com,DIRECT","target":"video"}`)
	badComma.Body.Close()
	if badComma.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for comma in rule value, got %d", badComma.StatusCode)
	}

	badTarget := doBearer(http.MethodPost, "/api/rules/add", `{"type":"DOMAIN-SUFFIX","value":"example.com","target":"invalid"}`)
	badTarget.Body.Close()
	if badTarget.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid rule target, got %d", badTarget.StatusCode)
	}

	// 2. Add rule (with URL cleanup & normalization) and verify via GET /api/rules.
	addResp := doBearer(http.MethodPost, "/api/rules/add", `{"type":"DOMAIN-SUFFIX","value":"https://Video.Example.CN:8443/watch","target":"video"}`)
	var addBody struct {
		OK    bool                `json:"ok"`
		Rules []config.CustomRule `json:"rules"`
	}
	if err := json.NewDecoder(addResp.Body).Decode(&addBody); err != nil {
		t.Fatalf("decode add response: %v", err)
	}
	addResp.Body.Close()
	if addResp.StatusCode != http.StatusOK || !addBody.OK || len(addBody.Rules) != 1 || addBody.Rules[0].Value != "video.example.cn" || addBody.Rules[0].Target != "video" {
		t.Fatalf("unexpected add response: status=%d body=%+v", addResp.StatusCode, addBody)
	}

	// 3. GET /api/connections returns connections slice and persisted rules.
	connResp := doBearer(http.MethodGet, "/api/connections", "")
	var connBody struct {
		Connections []any               `json:"connections"`
		Rules       []config.CustomRule `json:"rules"`
	}
	if err := json.NewDecoder(connResp.Body).Decode(&connBody); err != nil {
		t.Fatalf("decode /api/connections: %v", err)
	}
	connResp.Body.Close()
	if connResp.StatusCode != http.StatusOK || len(connBody.Rules) != 1 || connBody.Rules[0].Value != "video.example.cn" {
		t.Fatalf("unexpected /api/connections response: status=%d body=%+v", connResp.StatusCode, connBody)
	}

	// 4. Delete rule and verify empty rules via GET /api/rules.
	delResp := doBearer(http.MethodPost, "/api/rules/delete", `{"type":"DOMAIN-SUFFIX","value":"video.example.cn"}`)
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on delete rule, got %d", delResp.StatusCode)
	}

	listResp := doBearer(http.MethodGet, "/api/rules", "")
	var listBody struct {
		Rules []config.CustomRule `json:"rules"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&listBody); err != nil {
		t.Fatalf("decode /api/rules: %v", err)
	}
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || len(listBody.Rules) != 0 {
		t.Fatalf("expected empty rules after delete, got status=%d body=%+v", listResp.StatusCode, listBody)
	}
}

func TestRoutingModeSwitchAPI(t *testing.T) {
	const token = "routing-mode-test-token-1234"
	ts, _ := newTestServer(t, token)

	doBearer := func(method, path, body string) *http.Response {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Invalid mode must be rejected with 400.
	badMode := doBearer(http.MethodPost, "/api/mode", `{"routingMode":"direct"}`)
	badMode.Body.Close()
	if badMode.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid routingMode, got %d", badMode.StatusCode)
	}

	// 2. Switch to global mode and verify /api/status.
	globalResp := doBearer(http.MethodPost, "/api/mode", `{"routingMode":"global"}`)
	var modeOut struct {
		OK          bool   `json:"ok"`
		RoutingMode string `json:"routingMode"`
	}
	if err := json.NewDecoder(globalResp.Body).Decode(&modeOut); err != nil {
		t.Fatalf("decode global mode response: %v", err)
	}
	globalResp.Body.Close()
	if globalResp.StatusCode != http.StatusOK || !modeOut.OK || modeOut.RoutingMode != "global" {
		t.Fatalf("unexpected global mode response: status=%d body=%+v", globalResp.StatusCode, modeOut)
	}

	stResp := doBearer(http.MethodGet, "/api/status", "")
	var st struct {
		RoutingMode string `json:"routingMode"`
		Settings    struct {
			RoutingMode string `json:"routingMode"`
		} `json:"settings"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	stResp.Body.Close()
	if st.RoutingMode != "global" || st.Settings.RoutingMode != "global" {
		t.Fatalf("expected routingMode global in /api/status, got %+v", st)
	}

	// 3. Switch back to rule mode.
	ruleResp := doBearer(http.MethodPost, "/api/mode", `{"routingMode":"rule"}`)
	ruleResp.Body.Close()
	if ruleResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 switching back to rule mode, got %d", ruleResp.StatusCode)
	}
}

func TestUpdateSettingsLocalSubnets(t *testing.T) {
	const token = "local-subnets-test-token-1234"
	ts, _ := newTestServer(t, token)

	doBearer := func(method, path, body string) *http.Response {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Reject invalid CIDR.
	badCIDR := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"localSubnets":["not-a-cidr"]}`)
	badCIDR.Body.Close()
	if badCIDR.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid localSubnet, got %d", badCIDR.StatusCode)
	}

	// 2. Persist custom subnets and verify in GET /api/status.
	okResp := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"localSubnets":["10.10.10.0/24","192.168.50.0/24","172.16.0.5"]}`)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 updating localSubnets, got %d", okResp.StatusCode)
	}

	stResp := doBearer(http.MethodGet, "/api/status", "")
	defer stResp.Body.Close()
	var st struct {
		Settings struct {
			LocalSubnets []string `json:"localSubnets"`
		} `json:"settings"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	want := []string{"10.10.10.0/24", "192.168.50.0/24", "172.16.0.5/32"}
	if len(st.Settings.LocalSubnets) != len(want) {
		t.Fatalf("expected %v, got %v", want, st.Settings.LocalSubnets)
	}
	for i := range want {
		if st.Settings.LocalSubnets[i] != want[i] {
			t.Fatalf("localSubnets[%d] = %q, want %q", i, st.Settings.LocalSubnets[i], want[i])
		}
	}
}

func TestDesktopModeSessionPersistenceAndRenewal(t *testing.T) {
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

	const adminToken = "desktop-persist-test-token-1234"
	startLoopbackSrv := func(desktopMode bool) (*Server, *httptest.Server) {
		env := config.EnvConfig{
			DataDir:     dir,
			ProxyPort:   7890,
			WebPort:     9090,
			BindAddr:    "127.0.0.1",
			AdminToken:  adminToken,
			DesktopMode: desktopMode,
		}
		srv, err := NewServer(context.Background(), store, mgr, prober, env, logger)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen 127.0.0.1: %v", err)
		}
		ts := httptest.NewUnstartedServer(srv.Handler())
		ts.Listener = ln
		ts.Start()
		t.Cleanup(ts.Close)
		return srv, ts
	}

	desktopSrv, desktopTS := startLoopbackSrv(true)
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	client := &http.Client{Jar: jar}

	// 1. Desktop /api/me sets parallel_session with MaxAge == 0 (session cookie).
	meResp, err := client.Get(desktopTS.URL + "/api/me")
	if err != nil {
		t.Fatalf("GET desktop /api/me: %v", err)
	}
	meResp.Body.Close()
	if meResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on desktop /api/me, got %d", meResp.StatusCode)
	}
	var sessionCookie *http.Cookie
	for _, c := range meResp.Cookies() {
		if c.Name == sessionCookieName {
			sessionCookie = c
			break
		}
	}
	if sessionCookie == nil || sessionCookie.Value == "" {
		t.Fatalf("expected %s cookie to be set", sessionCookieName)
	}
	if sessionCookie.MaxAge != 0 {
		t.Fatalf("expected desktop session cookie MaxAge == 0, got %d", sessionCookie.MaxAge)
	}

	// 2. Desktop session has desktop == true and slides forward on GET /api/status.
	desktopSrv.sessMu.Lock()
	sess, ok := desktopSrv.sessions[sessionCookie.Value]
	if !ok || !sess.desktop {
		desktopSrv.sessMu.Unlock()
		t.Fatalf("expected desktop session entry in server map, ok=%v desktop=%v", ok, sess.desktop)
	}
	sess.expiresAt = time.Now().Add(time.Hour)
	desktopSrv.sessions[sessionCookie.Value] = sess
	desktopSrv.sessMu.Unlock()

	statusResp, err := client.Get(desktopTS.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status: %v", err)
	}
	statusResp.Body.Close()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/status, got %d", statusResp.StatusCode)
	}

	desktopSrv.sessMu.Lock()
	renewedSess, ok := desktopSrv.sessions[sessionCookie.Value]
	desktopSrv.sessMu.Unlock()
	if !ok {
		t.Fatalf("expected desktop session to remain present")
	}
	if !renewedSess.expiresAt.After(time.Now().Add(24 * time.Hour)) {
		t.Fatalf("expected desktop session expiresAt to slide past 24h, got %v", renewedSess.expiresAt)
	}

	// 3. Clearing/expiring desktop session causes 401 on /api/status, then /api/me re-issues session + CSRF.
	desktopSrv.sessMu.Lock()
	delete(desktopSrv.sessions, sessionCookie.Value)
	desktopSrv.sessMu.Unlock()

	expiredResp, err := client.Get(desktopTS.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status after clear: %v", err)
	}
	expiredResp.Body.Close()
	if expiredResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 after desktop session cleared, got %d", expiredResp.StatusCode)
	}

	reauthResp, err := client.Get(desktopTS.URL + "/api/me")
	if err != nil {
		t.Fatalf("GET /api/me for reauth: %v", err)
	}
	var reauthBody struct {
		Authenticated bool   `json:"authenticated"`
		DesktopMode   bool   `json:"desktopMode"`
		CSRFToken     string `json:"csrfToken"`
	}
	if err := json.NewDecoder(reauthResp.Body).Decode(&reauthBody); err != nil {
		t.Fatalf("decode reauth /api/me: %v", err)
	}
	reauthResp.Body.Close()
	if reauthResp.StatusCode != http.StatusOK || !reauthBody.Authenticated || !reauthBody.DesktopMode || reauthBody.CSRFToken == "" {
		t.Fatalf("unexpected reauth /api/me response: status=%d body=%+v", reauthResp.StatusCode, reauthBody)
	}

	recoveredStatus, err := client.Get(desktopTS.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status after reauth: %v", err)
	}
	recoveredStatus.Body.Close()
	if recoveredStatus.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/status after reauth, got %d", recoveredStatus.StatusCode)
	}

	postReq, err := http.NewRequest(http.MethodPost, desktopTS.URL+"/api/probe/latency", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("X-CSRF-Token", reauthBody.CSRFToken)
	postResp, err := client.Do(postReq)
	if err != nil {
		t.Fatalf("POST /api/probe/latency after reauth: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 on POST after reauth, got %d", postResp.StatusCode)
	}

	// 4. Non-desktop sessions are NOT renewed and /api/me does NOT auto-issue sessions.
	nonDesktopSrv, nonDesktopTS := startLoopbackSrv(false)
	ndJar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	ndClient := &http.Client{Jar: ndJar}

	loginResp, err := ndClient.Post(nonDesktopTS.URL+"/api/login", "application/json", strings.NewReader(`{"token":"`+adminToken+`"}`))
	if err != nil {
		t.Fatalf("POST /api/login: %v", err)
	}
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on non-desktop login, got %d", loginResp.StatusCode)
	}
	var ndCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == sessionCookieName {
			ndCookie = c
			break
		}
	}
	if ndCookie == nil {
		t.Fatalf("expected non-desktop session cookie")
	}

	fixedExpiry := time.Now().Add(time.Hour)
	nonDesktopSrv.sessMu.Lock()
	ndSess := nonDesktopSrv.sessions[ndCookie.Value]
	ndSess.expiresAt = fixedExpiry
	nonDesktopSrv.sessions[ndCookie.Value] = ndSess
	nonDesktopSrv.sessMu.Unlock()

	ndStatus, err := ndClient.Get(nonDesktopTS.URL + "/api/status")
	if err != nil {
		t.Fatalf("GET non-desktop /api/status: %v", err)
	}
	ndStatus.Body.Close()
	if ndStatus.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on non-desktop /api/status, got %d", ndStatus.StatusCode)
	}

	nonDesktopSrv.sessMu.Lock()
	afterSess := nonDesktopSrv.sessions[ndCookie.Value]
	if !afterSess.expiresAt.Equal(fixedExpiry) {
		nonDesktopSrv.sessMu.Unlock()
		t.Fatalf("expected non-desktop session expiresAt not to slide, got %v want %v", afterSess.expiresAt, fixedExpiry)
	}
	// Force expiry and verify /api/me rejects instead of auto-issuing.
	afterSess.expiresAt = time.Now().Add(-time.Minute)
	nonDesktopSrv.sessions[ndCookie.Value] = afterSess
	nonDesktopSrv.sessMu.Unlock()

	ndMe, err := ndClient.Get(nonDesktopTS.URL + "/api/me")
	if err != nil {
		t.Fatalf("GET non-desktop /api/me after expiry: %v", err)
	}
	ndMe.Body.Close()
	if ndMe.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on expired non-desktop /api/me, got %d", ndMe.StatusCode)
	}
}

func TestFastestNodeAPI(t *testing.T) {
	const token = "fastest-node-test-token-123"
	ts, store := newTestServer(t, token)

	doBearer := func(method, path string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, ts.URL+path, nil)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Unauthenticated request returns 401.
	unauthResp, err := http.Get(ts.URL + "/api/nodes/fastest")
	if err != nil {
		t.Fatalf("unauth GET /api/nodes/fastest: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", unauthResp.StatusCode)
	}

	// 2. Non-GET method returns 405.
	postResp := doBearer(http.MethodPost, "/api/nodes/fastest")
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST, got %d", postResp.StatusCode)
	}

	// 3. Empty store returns 404.
	emptyResp := doBearer(http.MethodGet, "/api/nodes/fastest")
	emptyResp.Body.Close()
	if emptyResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 when no nodes exist, got %d", emptyResp.StatusCode)
	}

	// 4. Invalid query parameters return 400.
	for _, badPath := range []string{
		"/api/nodes/fastest?format=xml",
		"/api/nodes/fastest?limit=0",
		"/api/nodes/fastest?limit=25",
		"/api/nodes/fastest?includeConfig=notabool",
	} {
		badResp := doBearer(http.MethodGet, badPath)
		badResp.Body.Close()
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", badPath, badResp.StatusCode)
		}
	}

	// 5. Populate nodes & metrics and verify JSON, text, region, limit, and includeConfig.
	now := time.Now().UTC()
	err = store.SetSubscription(
		config.SubscriptionInfo{URL: "https://example.com/sub"},
		[]map[string]any{
			{"name": "HK-Fastest", "type": "vless", "server": "hk1.example.com", "port": 443},
			{"name": "JP-Fast", "type": "trojan", "server": "jp1.example.com", "port": 443},
			{"name": "HK-Second", "type": "vmess", "server": "hk2.example.com", "port": 443},
		},
		map[string]string{
			"HK-Fastest": "HK",
			"JP-Fast":    "JP",
			"HK-Second":  "HK",
		},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}
	if err := store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		metrics["HK-Fastest"].LatencyMs = 35
		metrics["HK-Fastest"].SpeedMbps = 180
		metrics["HK-Fastest"].SpeedEWMA = 180
		metrics["HK-Fastest"].SpeedTestedAt = now.Add(-5 * time.Minute)

		metrics["JP-Fast"].LatencyMs = 55
		metrics["JP-Fast"].SpeedMbps = 140
		metrics["JP-Fast"].SpeedEWMA = 140
		metrics["JP-Fast"].SpeedTestedAt = now.Add(-5 * time.Minute)
		metrics["JP-Fast"].UnlockNetflix = true

		metrics["HK-Second"].LatencyMs = 42
		metrics["HK-Second"].SpeedMbps = 95
		metrics["HK-Second"].SpeedEWMA = 95
		metrics["HK-Second"].SpeedTestedAt = now.Add(-5 * time.Minute)
		metrics["HK-Second"].UnlockDisney = true
	}); err != nil {
		t.Fatalf("UpdateMetrics: %v", err)
	}

	rebalanceResp := doBearer(http.MethodPost, "/api/schedule/rebalance")
	rebalanceResp.Body.Close()
	if rebalanceResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on rebalance, got %d", rebalanceResp.StatusCode)
	}

	jsonResp := doBearer(http.MethodGet, "/api/nodes/fastest")
	var jsonBody struct {
		Node struct {
			mihomo.FastestNodeInfo
			InVideoPool     bool           `json:"inVideoPool"`
			InStreamingPool bool           `json:"inStreamingPool"`
			InGeneralPool   bool           `json:"inGeneralPool"`
			Config          map[string]any `json:"config"`
		} `json:"node"`
		Nodes []struct {
			Name string `json:"name"`
		} `json:"nodes"`
		Proxy struct {
			Host         string `json:"host"`
			Port         int    `json:"port"`
			DownloadPort int    `json:"downloadPort"`
			AuthRequired bool   `json:"authRequired"`
		} `json:"proxy"`
		Maintenance struct {
			Active          bool       `json:"active"`
			IntervalMinutes int        `json:"intervalMinutes"`
			Stale           bool       `json:"stale"`
			LastSpeedTestAt *time.Time `json:"lastSpeedTestAt"`
		} `json:"maintenance"`
	}
	if err := json.NewDecoder(jsonResp.Body).Decode(&jsonBody); err != nil {
		t.Fatalf("decode fastest JSON: %v", err)
	}
	jsonResp.Body.Close()
	if jsonResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", jsonResp.StatusCode)
	}
	if jsonBody.Node.Name != "HK-Fastest" || len(jsonBody.Nodes) != 1 || jsonBody.Node.Config != nil {
		t.Fatalf("unexpected fastest node JSON payload: %+v", jsonBody)
	}
	if !jsonBody.Node.InVideoPool || !jsonBody.Node.InGeneralPool {
		t.Fatalf("expected HK-Fastest to belong to video and general pools, got %+v", jsonBody.Node)
	}
	if jsonBody.Proxy.Port != 7890 || !jsonBody.Maintenance.Active || jsonBody.Maintenance.IntervalMinutes != 30 || jsonBody.Maintenance.Stale || jsonBody.Maintenance.LastSpeedTestAt == nil {
		t.Fatalf("unexpected proxy/maintenance metadata: proxy=%+v maintenance=%+v", jsonBody.Proxy, jsonBody.Maintenance)
	}

	// Text format for curl scripts.
	textResp := doBearer(http.MethodGet, "/api/nodes/fastest?format=text&limit=2")
	textBytes, err := io.ReadAll(textResp.Body)
	textResp.Body.Close()
	if err != nil {
		t.Fatalf("read text response: %v", err)
	}
	if textResp.StatusCode != http.StatusOK || !strings.HasPrefix(textResp.Header.Get("Content-Type"), "text/plain") {
		t.Fatalf("unexpected text response status=%d ct=%q", textResp.StatusCode, textResp.Header.Get("Content-Type"))
	}
	if string(textBytes) != "HK-Fastest\nJP-Fast\n" {
		t.Fatalf("unexpected text body: %q", string(textBytes))
	}

	// Region + includeConfig.
	cfgResp := doBearer(http.MethodGet, "/api/nodes/fastest?region=jp&includeConfig=true")
	var cfgBody struct {
		Node struct {
			Name   string         `json:"name"`
			Config map[string]any `json:"config"`
		} `json:"node"`
	}
	if err := json.NewDecoder(cfgResp.Body).Decode(&cfgBody); err != nil {
		t.Fatalf("decode includeConfig JSON: %v", err)
	}
	cfgResp.Body.Close()
	if cfgResp.StatusCode != http.StatusOK || cfgBody.Node.Name != "JP-Fast" || cfgBody.Node.Config["server"] != "jp1.example.com" {
		t.Fatalf("unexpected region/includeConfig payload: %+v", cfgBody)
	}

	// Unlock filter and minSpeed filter.
	nfResp := doBearer(http.MethodGet, "/api/nodes/fastest?unlock=netflix&format=text")
	nfBytes, _ := io.ReadAll(nfResp.Body)
	nfResp.Body.Close()
	if nfResp.StatusCode != http.StatusOK || string(nfBytes) != "JP-Fast\n" {
		t.Fatalf("expected JP-Fast for unlock=netflix, got status=%d body=%q", nfResp.StatusCode, string(nfBytes))
	}

	tooFastResp := doBearer(http.MethodGet, "/api/nodes/fastest?minSpeed=999")
	tooFastResp.Body.Close()
	if tooFastResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 when no node meets minSpeed=999, got %d", tooFastResp.StatusCode)
	}

	badUnlockResp := doBearer(http.MethodGet, "/api/nodes/fastest?unlock=hbo")
	badUnlockResp.Body.Close()
	if badUnlockResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid unlock param, got %d", badUnlockResp.StatusCode)
	}
}

func TestUpdateSettingsDownloadPortAndSpeedOptions(t *testing.T) {
	const token = "download-port-settings-token-123"
	ts, _ := newTestServer(t, token)

	doBearer := func(method, path, body string) *http.Response {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Reject downloadProxyPort conflicting with main proxyPort (7890).
	conflictResp := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"downloadProxyPort":7890}`)
	conflictResp.Body.Close()
	if conflictResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for downloadProxyPort conflicting with proxyPort, got %d", conflictResp.StatusCode)
	}

	// 2. Reject invalid speedTestUrls scheme.
	badURLResp := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"speedTestUrls":["ftp://example.com/file"]}`)
	badURLResp.Body.Close()
	if badURLResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-http speedTestUrls, got %d", badURLResp.StatusCode)
	}

	// 3. Persist valid downloadProxyPort, speedProbeIntervalMinutes, and speedTestUrls.
	okResp := doBearer(http.MethodPost, "/api/settings", `{"preferredRegion":"HK","videoPoolSize":4,"generalPoolSize":6,"autoRefreshHours":12,"downloadProxyPort":7895,"speedProbeIntervalMinutes":15,"speedTestUrls":["https://speed.example.com/1m.bin"]}`)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 updating speed settings, got %d", okResp.StatusCode)
	}

	stResp := doBearer(http.MethodGet, "/api/status", "")
	defer stResp.Body.Close()
	var st struct {
		Settings struct {
			DownloadProxyPort         int      `json:"downloadProxyPort"`
			SpeedProbeIntervalMinutes int      `json:"speedProbeIntervalMinutes"`
			SpeedTestURLs             []string `json:"speedTestUrls"`
		} `json:"settings"`
		SpeedMaintenance struct {
			Active          bool `json:"active"`
			IntervalMinutes int  `json:"intervalMinutes"`
		} `json:"speedMaintenance"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	if st.Settings.DownloadProxyPort != 7895 || st.Settings.SpeedProbeIntervalMinutes != 15 || len(st.Settings.SpeedTestURLs) != 1 || st.Settings.SpeedTestURLs[0] != "https://speed.example.com/1m.bin" {
		t.Fatalf("unexpected speed settings in /api/status: %+v", st.Settings)
	}
	if !st.SpeedMaintenance.Active || st.SpeedMaintenance.IntervalMinutes != 15 {
		t.Fatalf("unexpected speedMaintenance in /api/status: %+v", st.SpeedMaintenance)
	}
}
