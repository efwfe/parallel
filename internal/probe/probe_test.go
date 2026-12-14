package probe

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"parallel/internal/config"
	"parallel/internal/mihomo"
)

func TestPassiveConnectionTrackerDetectsFailures(t *testing.T) {
	dir := t.TempDir()
	store, err := config.NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	err = store.SetSubscription(
		config.SubscriptionInfo{},
		[]map[string]any{
			{"name": "Node-Good", "type": "vless", "server": "good.example.com", "port": 443},
			{"name": "Node-Bad", "type": "vless", "server": "bad.example.com", "port": 443},
		},
		map[string]string{"Node-Good": "HK", "Node-Bad": "JP"},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewProber(store, nil, 7890, "127.0.0.1:9091", "sec", 17891, logger)
	ctx := context.Background()
	t0 := time.Now()

	// First sample: both connections start (Node-Bad sent upload with 0 download).
	p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{
		Connections: []mihomo.Connection{
			{ID: "c-good", Upload: 200, Download: 0, Chains: []string{"Node-Good", mihomo.GroupGeneral}},
			{ID: "c-bad", Upload: 200, Download: 0, Chains: []string{"Node-Bad", mihomo.GroupGeneral}},
			{ID: "c-probe", Upload: 200, Download: 0, Chains: []string{"Node-Bad", mihomo.GroupProbe}},
		},
	}, t0)

	// Second sample 250ms later: Node-Good receives response; Node-Bad still has Download == 0.
	p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{
		Connections: []mihomo.Connection{
			{ID: "c-good", Upload: 200, Download: 4096, Chains: []string{"Node-Good", mihomo.GroupGeneral}},
			{ID: "c-bad", Upload: 300, Download: 0, Chains: []string{"Node-Bad", mihomo.GroupGeneral}},
		},
	}, t0.Add(250*time.Millisecond))

	// Third sample: both close -> Node-Good gets success, Node-Bad gets failure.
	changed := p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{}, t0.Add(500*time.Millisecond))
	if !changed {
		t.Fatalf("expected changed=true after connection failure was recorded")
	}

	// Simulate an observed mihomo error log mentioning Node-Bad.
	p.observeMihomoLog(`level=warning msg="[TCP] dial Node-Bad error: i/o timeout"`)
	p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{}, t0.Add(600*time.Millisecond))

	snap := store.Snapshot()
	good := snap.Metrics["Node-Good"]
	bad := snap.Metrics["Node-Bad"]
	if good == nil || good.RealConnSuccess != 1 || good.RealConnFails != 0 || good.RealRespEWMA < 200 {
		t.Fatalf("unexpected telemetry for Node-Good: %+v", good)
	}
	if bad == nil || bad.RealConnSuccess != 0 || bad.RealConnFails != 2 {
		t.Fatalf("expected Node-Bad RealConnFails=2 (closed w/o download + error log), got %+v", bad)
	}
}

func TestNeedsSpeedRefresh(t *testing.T) {
	dir := t.TempDir()
	store, err := config.NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	err = store.SetSubscription(
		config.SubscriptionInfo{},
		[]map[string]any{
			{"name": "Node-A", "type": "vless", "server": "a.example.com", "port": 443},
			{"name": "Node-B", "type": "vless", "server": "b.example.com", "port": 443},
		},
		map[string]string{"Node-A": "HK", "Node-B": "JP"},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewProber(store, nil, 7890, "127.0.0.1:9091", "sec", 17891, logger)
	p.SetSpeedProbeInterval(30 * time.Minute)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	// 1. No healthy nodes (LatencyMs == 0) -> false.
	if p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=false when no healthy nodes exist")
	}

	// 2. Healthy nodes exist, none speed-tested -> true.
	if err := store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		metrics["Node-A"].LatencyMs = 40
		metrics["Node-B"].LatencyMs = 60
	}); err != nil {
		t.Fatalf("UpdateMetrics: %v", err)
	}
	if !p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=true for untested healthy nodes")
	}

	// 3. Fresh speed data on a healthy node -> false.
	if err := store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		metrics["Node-A"].SpeedMbps = 100
		metrics["Node-A"].SpeedTestedAt = now.Add(-10 * time.Minute)
	}); err != nil {
		t.Fatalf("UpdateMetrics: %v", err)
	}
	if p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=false when a healthy node has fresh speed")
	}

	// 4. Stale speed data -> true.
	if err := store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		metrics["Node-A"].SpeedTestedAt = now.Add(-45 * time.Minute)
	}); err != nil {
		t.Fatalf("UpdateMetrics: %v", err)
	}
	if !p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=true when speed data is stale")
	}

	// 5. Failover: fresh speed node goes down (ConsecutiveFails >= 3), another healthy untested node remains -> true.
	if err := store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		metrics["Node-A"].SpeedTestedAt = now.Add(-5 * time.Minute)
		metrics["Node-A"].ConsecutiveFails = 3
		metrics["Node-A"].LatencyMs = -1
	}); err != nil {
		t.Fatalf("UpdateMetrics: %v", err)
	}
	if !p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=true when only fast node went down")
	}

	// 6. Cooldown enforcement: recent sweep suppresses immediate refresh -> false.
	p.speedMetaMu.Lock()
	p.lastSpeedSweep = now.Add(-1 * time.Minute)
	p.speedMetaMu.Unlock()
	if p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=false during cooldown")
	}

	// 7. Disabled interval (0) -> false even after cooldown.
	p.speedMetaMu.Lock()
	p.lastSpeedSweep = time.Time{}
	p.speedMetaMu.Unlock()
	p.SetSpeedProbeInterval(0)
	if p.needsSpeedRefresh(now) {
		t.Fatalf("expected needsSpeedRefresh=false when interval is 0")
	}
}

func TestPassiveConnectionTrackerEstimatesDownloadSpeed(t *testing.T) {
	dir := t.TempDir()
	store, err := config.NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	err = store.SetSubscription(
		config.SubscriptionInfo{},
		[]map[string]any{
			{"name": "Node-DL", "type": "vless", "server": "dl.example.com", "port": 443},
		},
		map[string]string{"Node-DL": "HK"},
	)
	if err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewProber(store, nil, 7890, "127.0.0.1:9091", "sec", 17891, logger)
	ctx := context.Background()
	t0 := time.Now().UTC()

	// Sample 1: connection begins.
	p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{
		Connections: []mihomo.Connection{
			{ID: "dl-1", Upload: 128, Download: 1024, Chains: []string{"Node-DL", mihomo.GroupGeneral}},
		},
	}, t0)

	// Sample 2 (5s later): downloaded 5 MiB (5*1024*1024 bytes) -> ~8.39 Mbps.
	p.SampleConnections(ctx, &mihomo.ConnectionsSnapshot{
		Connections: []mihomo.Connection{
			{ID: "dl-1", Upload: 256, Download: 1024 + 5*1024*1024, Chains: []string{"Node-DL", mihomo.GroupGeneral}},
		},
	}, t0.Add(5*time.Second))

	snap := store.Snapshot()
	m := snap.Metrics["Node-DL"]
	if m == nil || m.SpeedMbps < 8.0 || m.SpeedMbps > 9.0 || m.SpeedTestedAt.IsZero() {
		t.Fatalf("expected passive speed ~8.4 Mbps on Node-DL, got %+v", m)
	}
}

func TestMeasureDownloadMbpsFallback(t *testing.T) {
	failSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream down", http.StatusServiceUnavailable)
	}))
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failSrv: %v", err)
	}
	failSrv.Listener = ln1
	failSrv.Start()
	defer failSrv.Close()

	payload := bytes.Repeat([]byte("a"), 512*1024)
	okSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen okSrv: %v", err)
	}
	okSrv.Listener = ln2
	okSrv.Start()
	defer okSrv.Close()

	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()

	mbps := measureDownloadMbps(context.Background(), transport, []string{failSrv.URL, okSrv.URL})
	if mbps <= 0 {
		t.Fatalf("expected fallback speed test URL to yield > 0 Mbps, got %v", mbps)
	}
}

func TestSelectTopSpeedRefreshCandidates(t *testing.T) {
	now := time.Now().UTC()
	state := config.AppState{
		Settings: config.DefaultSettings(),
		Metrics: map[string]*config.NodeMetric{
			"Video-1":     {Name: "Video-1", Server: "s1", LatencyMs: 50, SpeedMbps: 100},
			"Fastest-2":   {Name: "Fastest-2", Server: "s2", LatencyMs: 40, SpeedMbps: 150},
			"LowLat-3":    {Name: "LowLat-3", Server: "s3", LatencyMs: 15},
			"Dead-4":      {Name: "Dead-4", Server: "s4", LatencyMs: -1, ConsecutiveFails: 3},
			"Disabled-5":  {Name: "Disabled-5", Server: "s5", LatencyMs: 10, Disabled: true},
			"Duplicate-6": {Name: "Duplicate-6", Server: "s3", LatencyMs: 18},
		},
		RawProxies: []map[string]any{
			{"name": "Video-1", "server": "s1"},
			{"name": "Fastest-2", "server": "s2"},
			{"name": "LowLat-3", "server": "s3"},
			{"name": "Dead-4", "server": "s4"},
			{"name": "Disabled-5", "server": "s5"},
			{"name": "Duplicate-6", "server": "s3"},
		},
	}
	pool := mihomo.PoolSnapshot{VideoPool: []string{"Video-1"}}

	cands := selectTopSpeedRefreshCandidates(state, pool, now, 3)
	if len(cands) != 3 {
		t.Fatalf("expected 3 candidates, got %d", len(cands))
	}
	if cands[0].Name != "Video-1" || cands[1].Name != "Fastest-2" || cands[2].Name != "LowLat-3" {
		t.Fatalf("unexpected candidate order: [%s, %s, %s]", cands[0].Name, cands[1].Name, cands[2].Name)
	}
}
