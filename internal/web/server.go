package web

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"parallel/internal/config"
	"parallel/internal/mihomo"
	"parallel/internal/probe"
	"parallel/internal/sub"
)

//go:embed static/*
var staticFS embed.FS

const (
	// TODO(security): prefix cookie with __Host- once served exclusively over HTTPS with COOKIE_SECURE=true.
	sessionCookieName = "parallel_session"
	sessionTTL        = 24 * time.Hour
	desktopSessionTTL = 30 * 24 * time.Hour
	maxRequestBody    = 2 << 20 // 2 MiB
	maxRecentConns    = 150
)

type connectionLogEntry struct {
	ID              string    `json:"id"`
	SourceIP        string    `json:"sourceIp,omitempty"`
	Host            string    `json:"host"`
	DestinationIP   string    `json:"destinationIp,omitempty"`
	DestinationPort string    `json:"destinationPort,omitempty"`
	Network         string    `json:"network,omitempty"`
	Rule            string    `json:"rule"`
	RulePayload     string    `json:"rulePayload,omitempty"`
	Chains          []string  `json:"chains"`
	Outbound        string    `json:"outbound"`
	Direct          bool      `json:"direct"`
	UploadBytes     int64     `json:"uploadBytes"`
	DownloadBytes   int64     `json:"downloadBytes"`
	Active          bool      `json:"active"`
	LastSeen        time.Time `json:"lastSeen"`
}

type sessionEntry struct {
	expiresAt time.Time
	csrfToken string
	desktop   bool
}

type rateBucket struct {
	tokens     float64
	lastRefill time.Time
}

type ipLimiter struct {
	mu      sync.Mutex
	buckets map[string]*rateBucket
	rate    float64
	burst   float64
}

func newIPLimiter(ratePerSec, burst float64) *ipLimiter {
	return &ipLimiter{
		buckets: make(map[string]*rateBucket),
		rate:    ratePerSec,
		burst:   burst,
	}
}

func (l *ipLimiter) Allow(ip string) bool {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.buckets) > 4096 {
		cutoff := now.Add(-10 * time.Minute)
		for k, b := range l.buckets {
			if b.lastRefill.Before(cutoff) {
				delete(l.buckets, k)
			}
		}
	}

	b, ok := l.buckets[ip]
	if !ok {
		l.buckets[ip] = &rateBucket{tokens: l.burst - 1, lastRefill: now}
		return true
	}
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens += elapsed * l.rate
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.lastRefill = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Server serves the embedded dashboard UI and authenticated JSON control API.
type Server struct {
	bgCtx        context.Context
	store        *config.Store
	mgr          *mihomo.Manager
	prober       *probe.Prober
	proxyPort    int
	webPort      int
	adminDigest  [32]byte
	cookieSecure bool
	desktopMode  bool
	logger       *slog.Logger

	sessMu   sync.Mutex
	sessions map[string]sessionEntry

	apiLimiter   *ipLimiter
	loginLimiter *ipLimiter

	rateMu         sync.Mutex
	prevDL         int64
	prevUL         int64
	prevSampleTime time.Time

	connMu      sync.Mutex
	recentConns map[string]connectionLogEntry

	handler http.Handler
}

// NewServer constructs the HTTP handler with auth, CSRF, rate limiting, and security headers.
func NewServer(
	bgCtx context.Context,
	store *config.Store,
	mgr *mihomo.Manager,
	prober *probe.Prober,
	env config.EnvConfig,
	logger *slog.Logger,
) (*Server, error) {
	subFS, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}

	s := &Server{
		bgCtx:        bgCtx,
		store:        store,
		mgr:          mgr,
		prober:       prober,
		proxyPort:    env.ProxyPort,
		webPort:      env.WebPort,
		adminDigest:  sha256.Sum256([]byte(env.AdminToken)),
		cookieSecure: env.CookieSecure,
		desktopMode:  env.DesktopMode,
		logger:       logger,
		sessions:     make(map[string]sessionEntry),
		recentConns:  make(map[string]connectionLogEntry),
		apiLimiter:   newIPLimiter(10, 30),
		loginLimiter: newIPLimiter(5.0/60.0, 10),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/api/login", s.handleLogin)
	mux.HandleFunc("/api/logout", s.requireAuth(true, s.handleLogout))
	mux.HandleFunc("/api/me", s.handleMeRoute)
	mux.HandleFunc("/api/status", s.requireAuth(false, s.handleStatus))
	mux.HandleFunc("/api/nodes", s.requireAuth(false, s.handleNodes))
	mux.HandleFunc("/api/nodes/fastest", s.requireAuth(false, s.handleFastestNode))
	mux.HandleFunc("/api/nodes/toggle", s.requireAuth(true, s.handleToggleNode))
	mux.HandleFunc("/api/subscription/import", s.requireAuth(true, s.handleImportSub))
	mux.HandleFunc("/api/subscription/refresh", s.requireAuth(true, s.handleRefreshSub))
	mux.HandleFunc("/api/probe/latency", s.requireAuth(true, s.handleProbeLatency))
	mux.HandleFunc("/api/probe/speed", s.requireAuth(true, s.handleProbeSpeed))
	mux.HandleFunc("/api/settings", s.requireAuth(true, s.handleUpdateSettings))
	mux.HandleFunc("/api/mode", s.requireAuth(true, s.handleSetMode))
	mux.HandleFunc("/api/schedule", s.requireAuth(false, s.handleGetSchedule))
	mux.HandleFunc("/api/schedule/pools", s.requireAuth(true, s.handleSetSchedulePools))
	mux.HandleFunc("/api/schedule/reset", s.requireAuth(true, s.handleResetSchedule))
	mux.HandleFunc("/api/schedule/rebalance", s.requireAuth(true, s.handleRebalanceSchedule))
	mux.HandleFunc("/api/connections", s.requireAuth(false, s.handleConnections))
	mux.HandleFunc("/api/rules", s.requireAuth(false, s.handleGetRules))
	mux.HandleFunc("/api/rules/add", s.requireAuth(true, s.handleAddRule))
	mux.HandleFunc("/api/rules/delete", s.requireAuth(true, s.handleDeleteRule))
	mux.Handle("/", http.FileServer(http.FS(subFS)))

	s.handler = s.withSecurityMiddleware(mux)
	return s, nil
}

// Handler returns the root HTTP handler (useful for tests and http.Server).
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) withSecurityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
		w.Header().Set("Referrer-Policy", "no-referrer")

		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}

		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Cache-Control", "no-store")
			ip := clientIP(r)
			if r.URL.Path == "/api/login" {
				if !s.loginLimiter.Allow(ip) {
					writeError(w, http.StatusTooManyRequests, "too many login attempts")
					return
				}
			} else if !s.apiLimiter.Allow(ip) {
				writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) requireAuth(checkCSRF bool, next func(http.ResponseWriter, *http.Request, sessionEntry)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if authHeader := strings.TrimSpace(r.Header.Get("Authorization")); authHeader != "" {
			if len(authHeader) <= 7 || !strings.EqualFold(authHeader[:7], "Bearer ") {
				if !s.loginLimiter.Allow(clientIP(r)) {
					writeError(w, http.StatusTooManyRequests, "too many authentication attempts")
					return
				}
				writeError(w, http.StatusUnauthorized, "invalid authorization header")
				return
			}
			token := strings.TrimSpace(authHeader[7:])
			gotDigest := sha256.Sum256([]byte(token))
			if token == "" || subtle.ConstantTimeCompare(gotDigest[:], s.adminDigest[:]) != 1 {
				if !s.loginLimiter.Allow(clientIP(r)) {
					writeError(w, http.StatusTooManyRequests, "too many authentication attempts")
					return
				}
				writeError(w, http.StatusUnauthorized, "invalid bearer token")
				return
			}
			next(w, r, sessionEntry{})
			return
		}

		cookie, err := r.Cookie(sessionCookieName)
		if err != nil || cookie.Value == "" {
			writeError(w, http.StatusUnauthorized, "authentication required")
			return
		}

		now := time.Now()
		s.sessMu.Lock()
		sess, ok := s.sessions[cookie.Value]
		if ok && now.After(sess.expiresAt) {
			delete(s.sessions, cookie.Value)
			ok = false
		} else if ok && sess.desktop && s.desktopMode && isLoopbackRequest(r) {
			sess.expiresAt = now.Add(desktopSessionTTL)
			s.sessions[cookie.Value] = sess
		}
		s.sessMu.Unlock()

		if !ok {
			writeError(w, http.StatusUnauthorized, "session expired or invalid")
			return
		}

		if checkCSRF {
			gotCSRF := r.Header.Get("X-CSRF-Token")
			if gotCSRF == "" || subtle.ConstantTimeCompare([]byte(gotCSRF), []byte(sess.csrfToken)) != 1 {
				writeError(w, http.StatusForbidden, "invalid CSRF token")
				return
			}
		}

		next(w, r, sess)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	gotDigest := sha256.Sum256([]byte(strings.TrimSpace(req.Token)))
	if subtle.ConstantTimeCompare(gotDigest[:], s.adminDigest[:]) != 1 {
		writeError(w, http.StatusUnauthorized, "invalid admin token")
		return
	}

	sessionID, err := config.GenerateRandomHex(32)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create session")
		return
	}
	csrfToken, err := config.GenerateRandomHex(24)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create session")
		return
	}

	now := time.Now()
	s.sessMu.Lock()
	for k, v := range s.sessions {
		if now.After(v.expiresAt) {
			delete(s.sessions, k)
		}
	}
	s.sessions[sessionID] = sessionEntry{
		expiresAt: now.Add(sessionTTL),
		csrfToken: csrfToken,
	}
	s.sessMu.Unlock()

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    sessionID,
		Path:     "/",
		MaxAge:   int(sessionTTL.Seconds()),
		HttpOnly: true,
		Secure:   s.cookieSecure,
		SameSite: http.SameSiteStrictMode,
	})

	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"csrfToken":     csrfToken,
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if cookie, err := r.Cookie(sessionCookieName); err == nil && cookie.Value != "" {
		s.sessMu.Lock()
		delete(s.sessions, cookie.Value)
		s.sessMu.Unlock()
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   s.cookieSecure,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleMeRoute(w http.ResponseWriter, r *http.Request) {
	if s.desktopMode && isLoopbackRequest(r) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		if cookie, err := r.Cookie(sessionCookieName); err == nil && cookie.Value != "" {
			now := time.Now()
			s.sessMu.Lock()
			sess, ok := s.sessions[cookie.Value]
			if ok && now.After(sess.expiresAt) {
				delete(s.sessions, cookie.Value)
				ok = false
			} else if ok && sess.desktop {
				sess.expiresAt = now.Add(desktopSessionTTL)
				s.sessions[cookie.Value] = sess
			}
			s.sessMu.Unlock()
			if ok {
				writeJSON(w, http.StatusOK, map[string]any{
					"authenticated": true,
					"authType":      "desktop",
					"desktopMode":   true,
					"csrfToken":     sess.csrfToken,
				})
				return
			}
		}

		sessionID, err := config.GenerateRandomHex(32)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "failed to create session")
			return
		}
		csrfToken, err := config.GenerateRandomHex(24)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "failed to create session")
			return
		}

		now := time.Now()
		s.sessMu.Lock()
		for k, v := range s.sessions {
			if now.After(v.expiresAt) {
				delete(s.sessions, k)
			}
		}
		s.sessions[sessionID] = sessionEntry{
			expiresAt: now.Add(desktopSessionTTL),
			csrfToken: csrfToken,
			desktop:   true,
		}
		s.sessMu.Unlock()

		http.SetCookie(w, &http.Cookie{
			Name:     sessionCookieName,
			Value:    sessionID,
			Path:     "/",
			HttpOnly: true,
			Secure:   s.cookieSecure,
			SameSite: http.SameSiteStrictMode,
		})

		writeJSON(w, http.StatusOK, map[string]any{
			"authenticated": true,
			"authType":      "desktop",
			"desktopMode":   true,
			"csrfToken":     csrfToken,
		})
		return
	}

	s.requireAuth(false, s.handleMe)(w, r)
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request, sess sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if sess.csrfToken == "" {
		writeJSON(w, http.StatusOK, map[string]any{
			"authenticated": true,
			"authType":      "bearer",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"authType":      "session",
		"csrfToken":     sess.csrfToken,
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	conns, err := s.mgr.GetConnections(r.Context())
	if err != nil {
		conns = &mihomo.ConnectionsSnapshot{}
	}
	s.recordConnections(conns)

	dlRate, ulRate := s.computeRates(conns.DownloadTotal, conns.UploadTotal)

	type nodeTraffic struct {
		Name          string `json:"name"`
		ActiveConns   int    `json:"activeConns"`
		UploadBytes   int64  `json:"uploadBytes"`
		DownloadBytes int64  `json:"downloadBytes"`
	}
	byNode := make(map[string]*nodeTraffic)
	for _, c := range conns.Connections {
		nodeName := "DIRECT"
		if len(c.Chains) > 0 && c.Chains[0] != "" {
			nodeName = c.Chains[0]
		}
		entry, ok := byNode[nodeName]
		if !ok {
			entry = &nodeTraffic{Name: nodeName}
			byNode[nodeName] = entry
		}
		entry.ActiveConns++
		entry.UploadBytes += c.Upload
		entry.DownloadBytes += c.Download
	}
	nodeStats := make([]nodeTraffic, 0, len(byNode))
	for _, v := range byNode {
		nodeStats = append(nodeStats, *v)
	}
	sort.Slice(nodeStats, func(i, j int) bool {
		if nodeStats[i].ActiveConns != nodeStats[j].ActiveConns {
			return nodeStats[i].ActiveConns > nodeStats[j].ActiveConns
		}
		return nodeStats[i].DownloadBytes > nodeStats[j].DownloadBytes
	})

	healthyCount := 0
	for _, m := range state.Metrics {
		if m != nil && !m.Disabled && m.LatencyMs > 0 {
			healthyCount++
		}
	}

	effectivePort := state.Settings.EffectiveProxyPort(s.proxyPort)
	effectiveHost := state.Settings.EffectiveProxyHost()
	routingMode := state.Settings.RoutingMode
	if routingMode == "" {
		routingMode = "rule"
	}

	speedURLs := state.Settings.SpeedTestURLs
	if speedURLs == nil {
		speedURLs = []string{}
	}
	var fastestNode any
	if ranked := mihomo.RankFastestDownloadNodes(state, "", time.Now().UTC()); len(ranked) > 0 {
		fastestNode = ranked[0]
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"mihomoRunning":    s.mgr.IsRunning(),
		"routingMode":      routingMode,
		"proxyHost":        effectiveHost,
		"proxyPort":        effectivePort,
		"latencyTesting":   s.prober.IsLatencyTesting(),
		"speedTesting":     s.prober.IsSpeedTesting(),
		"nodeCount":        len(state.RawProxies),
		"healthyCount":     healthyCount,
		"fastestNode":      fastestNode,
		"speedMaintenance": s.speedMaintenancePayload(),
		"subscription": map[string]any{
			"hasUrl":    state.Subscription.URL != "",
			"url":       state.Subscription.URL,
			"maskedUrl": maskSubscriptionURL(state.Subscription.URL),
			"upload":    state.Subscription.Upload,
			"download":  state.Subscription.Download,
			"total":     state.Subscription.Total,
			"expire":    state.Subscription.Expire,
			"updatedAt": state.Subscription.UpdatedAt,
		},
		"settings": map[string]any{
			"routingMode":               routingMode,
			"localSubnets":              state.Settings.LocalSubnets,
			"preferredRegion":           state.Settings.PreferredRegion,
			"videoPoolSize":             state.Settings.VideoPoolSize,
			"generalPoolSize":           state.Settings.GeneralPoolSize,
			"proxyHost":                 effectiveHost,
			"proxyPort":                 effectivePort,
			"downloadProxyPort":         s.prober.EffectiveDownloadPort(),
			"proxyUser":                 state.Settings.ProxyUser,
			"proxyPassSet":              state.Settings.ProxyPass != "",
			"autoRefreshHours":          state.Settings.AutoRefreshHours,
			"speedProbeIntervalMinutes": int(s.prober.EffectiveSpeedProbeInterval() / time.Minute),
			"speedTestUrls":             speedURLs,
		},
		"pools":         pool,
		"poolOverrides": state.PoolOverrides,
		"traffic": map[string]any{
			"downloadTotal":   conns.DownloadTotal,
			"uploadTotal":     conns.UploadTotal,
			"downloadRateBps": dlRate,
			"uploadRateBps":   ulRate,
			"activeConns":     len(conns.Connections),
			"nodeStats":       nodeStats,
		},
	})
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()

	inVideo := toSet(pool.VideoPool)
	inStreaming := toSet(pool.StreamingPool)
	inGeneral := toSet(pool.GeneralPool)
	fastestName := ""
	if ranked := mihomo.RankFastestDownloadNodes(state, "", time.Now().UTC()); len(ranked) > 0 {
		fastestName = ranked[0].Name
	}

	type nodeView struct {
		*config.NodeMetric
		InVideoPool       bool `json:"inVideoPool"`
		InStreamingPool   bool `json:"inStreamingPool"`
		InGeneralPool     bool `json:"inGeneralPool"`
		IsFastestDownload bool `json:"isFastestDownload"`
	}

	list := make([]nodeView, 0, len(state.Metrics))
	for _, m := range state.Metrics {
		if m == nil {
			continue
		}
		list = append(list, nodeView{
			NodeMetric:        m,
			InVideoPool:       inVideo[m.Name],
			InStreamingPool:   inStreaming[m.Name],
			InGeneralPool:     inGeneral[m.Name],
			IsFastestDownload: fastestName != "" && m.Name == fastestName,
		})
	}

	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if a.Disabled != b.Disabled {
			return !a.Disabled
		}
		aHealthy := a.LatencyMs > 0
		bHealthy := b.LatencyMs > 0
		if aHealthy != bHealthy {
			return aHealthy
		}
		if a.SpeedMbps != b.SpeedMbps {
			return a.SpeedMbps > b.SpeedMbps
		}
		if a.LatencyMs > 0 && b.LatencyMs > 0 && a.LatencyMs != b.LatencyMs {
			return a.LatencyMs < b.LatencyMs
		}
		return a.Name < b.Name
	})

	writeJSON(w, http.StatusOK, map[string]any{"nodes": list})
}

func (s *Server) handleFastestNode(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	q := r.URL.Query()
	format := strings.ToLower(strings.TrimSpace(q.Get("format")))
	if format == "" {
		format = "json"
	}
	if format != "json" && format != "text" {
		writeError(w, http.StatusBadRequest, "invalid format: must be json or text")
		return
	}

	limit := 1
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 || n > 20 {
			writeError(w, http.StatusBadRequest, "invalid limit: must be between 1 and 20")
			return
		}
		limit = n
	}

	includeConfig := false
	if rawCfg := strings.TrimSpace(q.Get("includeConfig")); rawCfg != "" {
		b, err := strconv.ParseBool(rawCfg)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid includeConfig: must be a boolean")
			return
		}
		includeConfig = b
	}

	minSpeed := 0.0
	hasMinSpeed := false
	if rawMin := strings.TrimSpace(q.Get("minSpeed")); rawMin != "" {
		v, err := strconv.ParseFloat(rawMin, 64)
		if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			writeError(w, http.StatusBadRequest, "invalid minSpeed: must be a non-negative number")
			return
		}
		minSpeed = v
		hasMinSpeed = true
	}

	unlockFilter := strings.ToLower(strings.TrimSpace(q.Get("unlock")))
	switch unlockFilter {
	case "", "netflix", "disney", "any", "all":
	default:
		writeError(w, http.StatusBadRequest, "invalid unlock: must be netflix, disney, any, or all")
		return
	}

	region := q.Get("region")
	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	ranked := mihomo.RankFastestDownloadNodes(state, region, time.Now().UTC())
	if hasMinSpeed || unlockFilter != "" {
		filtered := make([]mihomo.FastestNodeInfo, 0, len(ranked))
		for _, n := range ranked {
			if hasMinSpeed && n.EffectiveSpeedMbps < minSpeed {
				continue
			}
			switch unlockFilter {
			case "netflix":
				if !n.UnlockNetflix {
					continue
				}
			case "disney":
				if !n.UnlockDisney {
					continue
				}
			case "any":
				if !n.UnlockNetflix && !n.UnlockDisney {
					continue
				}
			case "all":
				if !n.UnlockNetflix || !n.UnlockDisney {
					continue
				}
			}
			filtered = append(filtered, n)
		}
		ranked = filtered
	}
	if len(ranked) == 0 {
		writeError(w, http.StatusNotFound, "no available download node")
		return
	}
	if limit < len(ranked) {
		ranked = ranked[:limit]
	}

	if format == "text" {
		lines := make([]string, len(ranked))
		for i, n := range ranked {
			lines[i] = n.Name
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, strings.Join(lines, "\n")+"\n")
		return
	}

	var rawByName map[string]map[string]any
	if includeConfig {
		rawByName = make(map[string]map[string]any, len(state.RawProxies))
		for _, raw := range state.RawProxies {
			if name, _ := raw["name"].(string); name != "" {
				rawByName[name] = raw
			}
		}
	}

	inVideo := toSet(pool.VideoPool)
	inStreaming := toSet(pool.StreamingPool)
	inGeneral := toSet(pool.GeneralPool)

	type fastestNodeView struct {
		mihomo.FastestNodeInfo
		InVideoPool     bool           `json:"inVideoPool"`
		InStreamingPool bool           `json:"inStreamingPool"`
		InGeneralPool   bool           `json:"inGeneralPool"`
		Config          map[string]any `json:"config,omitempty"`
	}

	views := make([]fastestNodeView, 0, len(ranked))
	for _, n := range ranked {
		view := fastestNodeView{
			FastestNodeInfo: n,
			InVideoPool:     inVideo[n.Name],
			InStreamingPool: inStreaming[n.Name],
			InGeneralPool:   inGeneral[n.Name],
		}
		if includeConfig {
			view.Config = rawByName[n.Name]
		}
		views = append(views, view)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"node":  views[0],
		"nodes": views,
		"proxy": map[string]any{
			"host":         state.Settings.EffectiveProxyHost(),
			"port":         state.Settings.EffectiveProxyPort(s.proxyPort),
			"downloadPort": s.prober.EffectiveDownloadPort(),
			"authRequired": state.Settings.ProxyUser != "" && state.Settings.ProxyPass != "",
		},
		"maintenance": s.speedMaintenancePayload(),
	})
}

func (s *Server) speedMaintenancePayload() map[string]any {
	interval := s.prober.EffectiveSpeedProbeInterval()
	intervalMin := int(interval / time.Minute)
	lastSpeedAt := s.prober.LastSpeedProbeAt()
	stale := lastSpeedAt.IsZero() || (interval > 0 && time.Since(lastSpeedAt) > interval)
	maintenance := map[string]any{
		"active":          intervalMin > 0,
		"intervalMinutes": intervalMin,
		"speedTesting":    s.prober.IsSpeedTesting(),
		"latencyTesting":  s.prober.IsLatencyTesting(),
		"stale":           stale,
	}
	if !lastSpeedAt.IsZero() {
		maintenance["lastSpeedTestAt"] = lastSpeedAt
	}
	return maintenance
}

func (s *Server) handleToggleNode(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Name     string `json:"name"`
		Disabled bool   `json:"disabled"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "node name is required")
		return
	}

	found, err := s.store.ToggleNode(req.Name, req.Disabled)
	if err != nil {
		s.logger.Error("toggle node failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to update node")
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "node not found")
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config after toggle failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleImportSub(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		URL  string `json:"url"`
		YAML string `json:"yaml"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	var body []byte
	var info config.SubscriptionInfo
	var err error

	rawYAML := strings.TrimSpace(req.YAML)
	rawURL := strings.TrimSpace(req.URL)
	if rawYAML != "" {
		body = []byte(rawYAML)
		info = config.SubscriptionInfo{UpdatedAt: time.Now().UTC()}
	} else if rawURL != "" {
		body, info, err = sub.FetchSubscription(r.Context(), rawURL)
		if err != nil {
			s.logger.Warn("subscription fetch failed", "err", err)
			writeError(w, http.StatusBadRequest, "failed to fetch subscription URL")
			return
		}
	} else {
		writeError(w, http.StatusBadRequest, "provide either url or yaml")
		return
	}

	if err := s.applyImportedBody(r.Context(), body, info); err != nil {
		s.logger.Warn("subscription parse/apply failed", "err", err)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	go func() {
		if err := s.prober.RunLatencyTest(s.bgCtx); err != nil {
			s.logger.Warn("post-import latency probe failed", "err", err)
		}
		s.prober.TriggerInitialSpeedProbe(s.bgCtx)
	}()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"nodeCount": len(s.store.Snapshot().RawProxies),
	})
}

func (s *Server) handleRefreshSub(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	state := s.store.Snapshot()
	if state.Subscription.URL == "" {
		writeError(w, http.StatusBadRequest, "no saved subscription URL to refresh")
		return
	}

	body, info, err := sub.FetchSubscription(r.Context(), state.Subscription.URL)
	if err != nil {
		s.logger.Warn("subscription refresh fetch failed", "err", err)
		writeError(w, http.StatusBadGateway, "failed to refresh subscription")
		return
	}
	if err := s.applyImportedBody(r.Context(), body, info); err != nil {
		s.logger.Warn("subscription refresh apply failed", "err", err)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	go func() {
		if err := s.prober.RunLatencyTest(s.bgCtx); err != nil {
			s.logger.Warn("post-refresh latency probe failed", "err", err)
		}
		s.prober.TriggerInitialSpeedProbe(s.bgCtx)
	}()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"nodeCount": len(s.store.Snapshot().RawProxies),
	})
}

func (s *Server) applyImportedBody(ctx context.Context, body []byte, info config.SubscriptionInfo) error {
	proxies, err := sub.ParseClashProxies(body)
	if err != nil {
		return err
	}
	regions := make(map[string]string, len(proxies))
	for _, p := range proxies {
		name, _ := p["name"].(string)
		regions[name] = sub.ClassifyRegion(name)
	}
	if err := s.store.SetSubscription(info, proxies, regions); err != nil {
		return errors.New("failed to save subscription")
	}
	if err := s.prober.ApplyConfig(ctx); err != nil {
		return errors.New("failed to reload proxy engine")
	}
	return nil
}

func (s *Server) handleProbeLatency(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	go func() {
		if err := s.prober.RunLatencyTest(s.bgCtx); err != nil {
			s.logger.Warn("manual latency probe failed", "err", err)
		}
	}()
	writeJSON(w, http.StatusAccepted, map[string]bool{"started": true})
}

func (s *Server) handleProbeSpeed(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	go func() {
		if err := s.prober.RunSpeedAndUnlockTest(s.bgCtx); err != nil {
			s.logger.Warn("manual speed probe failed", "err", err)
		}
	}()
	writeJSON(w, http.StatusAccepted, map[string]bool{"started": true})
}

func (s *Server) handleUpdateSettings(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req config.Settings
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	current := s.store.Snapshot().Settings
	if strings.TrimSpace(req.RoutingMode) == "" {
		req.RoutingMode = current.RoutingMode
	}
	if req.LocalSubnets == nil {
		req.LocalSubnets = current.LocalSubnets
	}
	if req.SpeedProbeIntervalMinutes == nil {
		req.SpeedProbeIntervalMinutes = current.SpeedProbeIntervalMinutes
	}
	if req.SpeedTestURLs == nil {
		req.SpeedTestURLs = current.SpeedTestURLs
	}
	if strings.TrimSpace(req.ProxyUser) != "" && strings.TrimSpace(req.ProxyPass) == "" && current.ProxyPass != "" {
		req.ProxyPass = current.ProxyPass
	}
	if req.ProxyPort > 0 && (req.ProxyPort == s.webPort || req.ProxyPort == 9091 || (req.ProxyPort >= 17891 && req.ProxyPort < 17891+mihomo.ProbeWorkerCount)) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("proxyPort %d conflicts with reserved service port", req.ProxyPort))
		return
	}
	effectiveProxyPort := req.EffectiveProxyPort(s.proxyPort)
	if req.DownloadProxyPort > 0 && (req.DownloadProxyPort == effectiveProxyPort || req.DownloadProxyPort == s.webPort || req.DownloadProxyPort == 9091 || (req.DownloadProxyPort >= 17891 && req.DownloadProxyPort < 17891+mihomo.ProbeWorkerCount)) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("downloadProxyPort %d conflicts with another service port", req.DownloadProxyPort))
		return
	}

	if err := s.store.UpdateSettings(req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("reload config after settings update failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleSetMode(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		RoutingMode string `json:"routingMode"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if strings.TrimSpace(req.RoutingMode) == "" {
		writeError(w, http.StatusBadRequest, "routingMode is required")
		return
	}

	next := s.store.Snapshot().Settings
	next.RoutingMode = req.RoutingMode
	if err := next.ValidateAndNormalize(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.store.UpdateSettings(next); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("reload config after routingMode update failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"routingMode": next.RoutingMode,
	})
}

func (s *Server) handleGetSchedule(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	writeJSON(w, http.StatusOK, s.buildSchedulePayload(false, state, pool))
}

func (s *Server) handleSetSchedulePools(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Video     *[]string `json:"video"`
		Streaming *[]string `json:"streaming"`
		General   *[]string `json:"general"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.Video == nil && req.Streaming == nil && req.General == nil {
		writeError(w, http.StatusBadRequest, "provide at least one pool override (video, streaming, or general)")
		return
	}

	if _, err := s.store.UpdatePoolOverrides(req.Video, req.Streaming, req.General); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config after schedule pool update failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}

	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	writeJSON(w, http.StatusOK, s.buildSchedulePayload(true, state, pool))
}

func (s *Server) handleResetSchedule(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Pool string `json:"pool"`
	}
	if err := decodeOptionalJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if _, err := s.store.ResetPoolOverrides(req.Pool); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config after schedule reset failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}

	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	writeJSON(w, http.StatusOK, s.buildSchedulePayload(true, state, pool))
}

func (s *Server) handleRebalanceSchedule(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		ProbeLatency bool `json:"probeLatency"`
	}
	if err := decodeOptionalJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.ProbeLatency {
		if err := s.prober.RunLatencyTest(r.Context()); err != nil {
			s.logger.Error("latency probe during rebalance failed", "err", err)
			writeError(w, http.StatusInternalServerError, "failed to run latency probe")
			return
		}
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config during rebalance failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}

	state := s.store.Snapshot()
	pool := s.prober.PoolSnapshot()
	writeJSON(w, http.StatusOK, s.buildSchedulePayload(true, state, pool))
}

func (s *Server) buildSchedulePayload(includeOK bool, state config.AppState, pool mihomo.PoolSnapshot) map[string]any {
	modeOf := func(override []string) string {
		if len(override) > 0 {
			return "pinned"
		}
		return "auto"
	}
	payload := map[string]any{
		"pools":     pool,
		"overrides": state.PoolOverrides,
		"mode": map[string]string{
			"video":     modeOf(state.PoolOverrides.Video),
			"streaming": modeOf(state.PoolOverrides.Streaming),
			"general":   modeOf(state.PoolOverrides.General),
		},
		"settings": map[string]any{
			"routingMode":      state.Settings.RoutingMode,
			"localSubnets":     state.Settings.LocalSubnets,
			"preferredRegion":  state.Settings.PreferredRegion,
			"videoPoolSize":    state.Settings.VideoPoolSize,
			"generalPoolSize":  state.Settings.GeneralPoolSize,
			"proxyHost":        state.Settings.EffectiveProxyHost(),
			"proxyPort":        state.Settings.EffectiveProxyPort(s.proxyPort),
			"proxyUser":        state.Settings.ProxyUser,
			"proxyPassSet":     state.Settings.ProxyPass != "",
			"autoRefreshHours": state.Settings.AutoRefreshHours,
		},
		"testing": map[string]bool{
			"latency": s.prober.IsLatencyTesting(),
			"speed":   s.prober.IsSpeedTesting(),
		},
	}
	if includeOK {
		payload["ok"] = true
	}
	return payload
}

func (s *Server) handleConnections(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	conns, err := s.mgr.GetConnections(r.Context())
	if err != nil {
		conns = &mihomo.ConnectionsSnapshot{}
	}
	entries := s.recordConnections(conns)
	state := s.store.Snapshot()
	rules := state.CustomRules
	if rules == nil {
		rules = []config.CustomRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"connections": entries,
		"rules":       rules,
	})
}

func (s *Server) handleGetRules(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rules := s.store.Snapshot().CustomRules
	if rules == nil {
		rules = []config.CustomRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": rules})
}

func (s *Server) handleAddRule(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req config.CustomRule
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	rules, err := s.store.AddCustomRule(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config after add rule failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}
	if rules == nil {
		rules = []config.CustomRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"rules": rules,
	})
}

func (s *Server) handleDeleteRule(w http.ResponseWriter, r *http.Request, _ sessionEntry) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Type  string `json:"type"`
		Value string `json:"value"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if strings.TrimSpace(req.Value) == "" {
		writeError(w, http.StatusBadRequest, "rule value is required")
		return
	}
	rules, err := s.store.DeleteCustomRule(req.Type, req.Value)
	if err != nil {
		s.logger.Error("delete rule failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to delete rule")
		return
	}
	if err := s.prober.ApplyConfig(r.Context()); err != nil {
		s.logger.Error("apply config after delete rule failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to reload proxy config")
		return
	}
	if rules == nil {
		rules = []config.CustomRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"rules": rules,
	})
}

func (s *Server) recordConnections(snap *mihomo.ConnectionsSnapshot) []connectionLogEntry {
	now := time.Now().UTC()

	s.connMu.Lock()
	defer s.connMu.Unlock()

	for id, entry := range s.recentConns {
		entry.Active = false
		s.recentConns[id] = entry
	}

	if snap != nil {
		for _, c := range snap.Connections {
			isProbe := false
			for _, ch := range c.Chains {
				if strings.HasPrefix(ch, "__PROBE") {
					isProbe = true
					break
				}
			}
			if isProbe {
				continue
			}
			id := strings.TrimSpace(c.ID)
			if id == "" {
				id = c.Metadata.Host + "|" + c.Metadata.DestinationIP + "|" + c.Metadata.DestinationPort
			}
			host := strings.TrimSpace(c.Metadata.Host)
			if host == "" {
				host = strings.TrimSpace(c.Metadata.DestinationIP)
			}
			outbound := "DIRECT"
			if len(c.Chains) > 0 && strings.TrimSpace(c.Chains[0]) != "" {
				outbound = c.Chains[0]
			}
			chains := append([]string(nil), c.Chains...)
			s.recentConns[id] = connectionLogEntry{
				ID:              id,
				SourceIP:        c.Metadata.SourceIP,
				Host:            host,
				DestinationIP:   c.Metadata.DestinationIP,
				DestinationPort: c.Metadata.DestinationPort,
				Network:         c.Metadata.Network,
				Rule:            c.Rule,
				RulePayload:     c.RulePayload,
				Chains:          chains,
				Outbound:        outbound,
				Direct:          strings.EqualFold(outbound, "DIRECT"),
				UploadBytes:     c.Upload,
				DownloadBytes:   c.Download,
				Active:          true,
				LastSeen:        now,
			}
		}
	}

	if len(s.recentConns) > maxRecentConns {
		type candidate struct {
			id       string
			active   bool
			lastSeen time.Time
		}
		all := make([]candidate, 0, len(s.recentConns))
		for id, entry := range s.recentConns {
			all = append(all, candidate{id: id, active: entry.Active, lastSeen: entry.LastSeen})
		}
		sort.Slice(all, func(i, j int) bool {
			if all[i].active != all[j].active {
				return !all[i].active
			}
			return all[i].lastSeen.Before(all[j].lastSeen)
		})
		excess := len(s.recentConns) - maxRecentConns
		for i := 0; i < excess; i++ {
			delete(s.recentConns, all[i].id)
		}
	}

	out := make([]connectionLogEntry, 0, len(s.recentConns))
	for _, entry := range s.recentConns {
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Active != out[j].Active {
			return out[i].Active
		}
		if !out[i].LastSeen.Equal(out[j].LastSeen) {
			return out[i].LastSeen.After(out[j].LastSeen)
		}
		return out[i].DownloadBytes > out[j].DownloadBytes
	})
	return out
}

func (s *Server) computeRates(dlTotal, ulTotal int64) (int64, int64) {
	now := time.Now()
	s.rateMu.Lock()
	defer s.rateMu.Unlock()

	if s.prevSampleTime.IsZero() {
		s.prevDL = dlTotal
		s.prevUL = ulTotal
		s.prevSampleTime = now
		return 0, 0
	}
	elapsed := now.Sub(s.prevSampleTime).Seconds()
	if elapsed <= 0.2 {
		return 0, 0
	}
	dlRate := int64(float64(dlTotal-s.prevDL) / elapsed)
	ulRate := int64(float64(ulTotal-s.prevUL) / elapsed)
	if dlRate < 0 {
		dlRate = 0
	}
	if ulRate < 0 {
		ulRate = 0
	}
	s.prevDL = dlTotal
	s.prevUL = ulTotal
	s.prevSampleTime = now
	return dlRate, ulRate
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("trailing data after JSON object")
	}
	return nil
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("trailing data after JSON object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func isLoopbackRequest(r *http.Request) bool {
	ip := net.ParseIP(strings.TrimSpace(clientIP(r)))
	return ip != nil && ip.IsLoopback()
}

func maskSubscriptionURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host + "/***"
}

func toSet(items []string) map[string]bool {
	out := make(map[string]bool, len(items))
	for _, it := range items {
		out[it] = true
	}
	return out
}
