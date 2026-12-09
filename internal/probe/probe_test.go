package probe

import (
	"context"
	"io"
	"log/slog"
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
