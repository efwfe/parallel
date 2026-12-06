package probe

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"parallel/internal/config"
	"parallel/internal/mihomo"
	"parallel/internal/sub"
)

const (
	speedTestURL    = "https://speed.cloudflare.com/__down?bytes=2000000"
	netflixCheckURL = "https://www.netflix.com/title/80018499"
	disneyCheckURL  = "https://www.disneyplus.com/"
	maxSpeedNodes   = 24
)

// Prober runs health, throughput, and streaming unlock probes and keeps mihomo config synchronized.
type Prober struct {
	store            *config.Store
	mgr              *mihomo.Manager
	proxyPort        int
	controllerAddr   string
	controllerSecret string
	probePort        int
	logger           *slog.Logger

	latencyRunning atomic.Bool
	speedRunning   atomic.Bool

	poolMu     sync.RWMutex
	lastPool   mihomo.PoolSnapshot
	hasApplied bool
}

// NewProber constructs a Prober.
func NewProber(
	store *config.Store,
	mgr *mihomo.Manager,
	proxyPort int,
	controllerAddr string,
	controllerSecret string,
	probePort int,
	logger *slog.Logger,
) *Prober {
	return &Prober{
		store:            store,
		mgr:              mgr,
		proxyPort:        proxyPort,
		controllerAddr:   controllerAddr,
		controllerSecret: controllerSecret,
		probePort:        probePort,
		logger:           logger,
	}
}

// ApplyConfig regenerates mihomo YAML from Store and reloads mihomo.
func (p *Prober) ApplyConfig(ctx context.Context) error {
	state := p.store.Snapshot()
	prev := p.PoolSnapshot()
	yamlBytes, pool, err := mihomo.GenerateConfigWithPrev(state, prev, p.proxyPort, p.controllerAddr, p.controllerSecret, p.probePort)
	if err != nil {
		return err
	}
	if err := p.mgr.Reload(ctx, yamlBytes); err != nil {
		return err
	}
	p.poolMu.Lock()
	p.lastPool = pool
	p.hasApplied = true
	p.poolMu.Unlock()
	p.logger.Info("applied mihomo config",
		"videoPool", pool.VideoPool,
		"streamingPool", pool.StreamingPool,
		"generalPool", pool.GeneralPool,
	)
	return nil
}

// ApplyConfigIfChanged regenerates mihomo YAML and reloads only when pool membership changes.
func (p *Prober) ApplyConfigIfChanged(ctx context.Context) error {
	state := p.store.Snapshot()
	p.poolMu.RLock()
	prev := p.lastPool
	applied := p.hasApplied
	p.poolMu.RUnlock()

	yamlBytes, pool, err := mihomo.GenerateConfigWithPrev(state, prev, p.proxyPort, p.controllerAddr, p.controllerSecret, p.probePort)
	if err != nil {
		return err
	}
	if applied && poolsSameSet(prev, pool) {
		p.logger.Debug("pools unchanged; skipping mihomo reload")
		return nil
	}
	videoChanged := !sameStringSet(prev.VideoPool, pool.VideoPool)
	streamingChanged := !sameStringSet(prev.StreamingPool, pool.StreamingPool)
	generalChanged := !sameStringSet(prev.GeneralPool, pool.GeneralPool)
	if err := p.mgr.Reload(ctx, yamlBytes); err != nil {
		return err
	}
	p.poolMu.Lock()
	p.lastPool = pool
	p.hasApplied = true
	p.poolMu.Unlock()
	p.logger.Info("pools changed; reloaded mihomo config",
		"videoChanged", videoChanged,
		"streamingChanged", streamingChanged,
		"generalChanged", generalChanged,
		"videoPool", pool.VideoPool,
		"streamingPool", pool.StreamingPool,
		"generalPool", pool.GeneralPool,
	)
	return nil
}

func poolsSameSet(a, b mihomo.PoolSnapshot) bool {
	return sameStringSet(a.VideoPool, b.VideoPool) &&
		sameStringSet(a.StreamingPool, b.StreamingPool) &&
		sameStringSet(a.GeneralPool, b.GeneralPool)
}

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, s := range a {
		seen[s]++
	}
	for _, s := range b {
		if seen[s] == 0 {
			return false
		}
		seen[s]--
	}
	return true
}

// PoolSnapshot returns the most recently generated parallel pool assignment.
func (p *Prober) PoolSnapshot() mihomo.PoolSnapshot {
	p.poolMu.RLock()
	defer p.poolMu.RUnlock()
	return p.lastPool
}

// IsLatencyTesting reports whether a latency sweep is active.
func (p *Prober) IsLatencyTesting() bool {
	return p.latencyRunning.Load()
}

// IsSpeedTesting reports whether a speed & unlock test is active.
func (p *Prober) IsSpeedTesting() bool {
	return p.speedRunning.Load()
}

// RunLatencyTest probes all enabled nodes concurrently and updates mihomo pools.
func (p *Prober) RunLatencyTest(ctx context.Context) error {
	if !p.latencyRunning.CompareAndSwap(false, true) {
		return nil
	}
	defer p.latencyRunning.Store(false)

	return p.runLatencyInternal(ctx)
}

func (p *Prober) runLatencyInternal(ctx context.Context) error {
	state := p.store.Snapshot()
	var targets []string
	for _, raw := range state.RawProxies {
		name, _ := raw["name"].(string)
		if name == "" {
			continue
		}
		if m := state.Metrics[name]; m != nil && m.Disabled {
			continue
		}
		targets = append(targets, name)
	}
	if len(targets) == 0 {
		return nil
	}

	results := make(map[string]int, len(targets))
	var resMu sync.Mutex

	jobs := make(chan string, len(targets))
	for _, t := range targets {
		jobs <- t
	}
	close(jobs)

	workers := 4
	if len(targets) < workers {
		workers = len(targets)
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for name := range jobs {
				if ctx.Err() != nil {
					return
				}
				delay, err := p.mgr.TestDelay(ctx, name, 3500)
				if err != nil {
					delay = -1
				}
				resMu.Lock()
				results[name] = delay
				resMu.Unlock()
			}
		}()
	}
	wg.Wait()

	now := time.Now().UTC()
	if err := p.store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		for name, delay := range results {
			if m, ok := metrics[name]; ok && m != nil {
				if delay > 0 {
					m.ConsecutiveFails = 0
					m.SuccessCount++
					if m.LatencyEWMA <= 0 {
						m.LatencyEWMA = float64(delay)
					} else {
						diff := math.Abs(float64(delay) - m.LatencyEWMA)
						m.LatencyJitterMs = 0.3*diff + 0.7*m.LatencyJitterMs
						m.LatencyEWMA = 0.3*float64(delay) + 0.7*m.LatencyEWMA
					}
					m.LatencyMs = int(math.Round(m.LatencyEWMA))
				} else {
					m.ConsecutiveFails++
					m.FailureCount++
					if m.ConsecutiveFails >= 3 || m.LatencyEWMA <= 0 {
						m.LatencyMs = -1
					}
				}
				if m.SuccessCount+m.FailureCount > 40 {
					m.SuccessCount /= 2
					m.FailureCount /= 2
				}
				m.LastChecked = now
			}
		}
	}); err != nil {
		return err
	}

	return p.ApplyConfigIfChanged(ctx)
}

// RunSpeedAndUnlockTest measures throughput and Netflix/Disney+ unlock on top healthy nodes.
func (p *Prober) RunSpeedAndUnlockTest(ctx context.Context) error {
	if !p.speedRunning.CompareAndSwap(false, true) {
		return nil
	}
	defer p.speedRunning.Store(false)

	state := p.store.Snapshot()
	hasTestedLatency := false
	for _, m := range state.Metrics {
		if m != nil && !m.Disabled && m.LatencyMs > 0 {
			hasTestedLatency = true
			break
		}
	}
	if !hasTestedLatency {
		if err := p.runLatencyInternal(ctx); err != nil {
			p.logger.Warn("pre-speed latency sweep failed", "err", err)
		}
		state = p.store.Snapshot()
	}

	var candidates []*config.NodeMetric
	for _, m := range state.Metrics {
		if m == nil || m.Disabled || m.LatencyMs <= 0 {
			continue
		}
		candidates = append(candidates, m)
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].LatencyMs < candidates[j].LatencyMs
	})
	candidates = prioritizeDistinctServers(candidates)
	if len(candidates) > maxSpeedNodes {
		candidates = candidates[:maxSpeedNodes]
	}
	if len(candidates) == 0 {
		return nil
	}

	proxyURL, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", p.probePort))
	if err != nil {
		return err
	}
	transport := &http.Transport{
		Proxy:             http.ProxyURL(proxyURL),
		DisableKeepAlives: true,
	}
	defer transport.CloseIdleConnections()

	type probeOutcome struct {
		speedMbps     float64
		unlockNetflix bool
		unlockDisney  bool
	}
	outcomes := make(map[string]probeOutcome, len(candidates))

	for _, node := range candidates {
		if ctx.Err() != nil {
			break
		}
		if err := p.mgr.SelectProbeProxy(ctx, node.Name); err != nil {
			p.logger.Warn("select probe proxy failed", "node", node.Name, "err", err)
			continue
		}

		speedMbps := measureDownloadMbps(ctx, transport)
		nf := checkNetflixUnlock(ctx, transport)
		dp := checkDisneyUnlock(ctx, transport)

		outcomes[node.Name] = probeOutcome{
			speedMbps:     speedMbps,
			unlockNetflix: nf,
			unlockDisney:  dp,
		}
		transport.CloseIdleConnections()
	}

	now := time.Now().UTC()
	if err := p.store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		for name, out := range outcomes {
			if m, ok := metrics[name]; ok && m != nil {
				if out.speedMbps > 0 {
					if m.SpeedEWMA > 0 && !m.SpeedTestedAt.IsZero() && now.Sub(m.SpeedTestedAt) < 12*time.Hour {
						m.SpeedEWMA = 0.5*out.speedMbps + 0.5*m.SpeedEWMA
					} else {
						m.SpeedEWMA = out.speedMbps
					}
					m.SpeedMbps = math.Round(m.SpeedEWMA*10) / 10
					m.SpeedTestedAt = now
					m.SpeedTestFailed = false
				} else {
					m.SpeedTestedAt = now
					if m.SpeedEWMA > 0 {
						m.SpeedEWMA *= 0.5
						m.SpeedMbps = math.Round(m.SpeedEWMA*10) / 10
						if m.SpeedMbps < 0.5 {
							m.SpeedEWMA = 0
							m.SpeedMbps = 0
							m.SpeedTestFailed = true
						}
					} else {
						m.SpeedMbps = 0
						m.SpeedTestFailed = true
					}
				}
				m.UnlockNetflix = out.unlockNetflix
				m.UnlockDisney = out.unlockDisney
				m.LastChecked = now
			}
		}
	}); err != nil {
		return err
	}

	return p.ApplyConfigIfChanged(ctx)
}

// StartBackgroundLoop runs periodic node health checks and subscription auto-refreshes.
func (p *Prober) StartBackgroundLoop(ctx context.Context) {
	healthTicker := time.NewTicker(120 * time.Second)
	refreshTicker := time.NewTicker(5 * time.Minute)
	defer healthTicker.Stop()
	defer refreshTicker.Stop()

	// Initial latency probe shortly after startup if nodes are already stored.
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(4 * time.Second):
			if len(p.store.Snapshot().RawProxies) > 0 && p.mgr.IsRunning() {
				if err := p.RunLatencyTest(ctx); err != nil {
					p.logger.Warn("initial latency probe failed", "err", err)
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-healthTicker.C:
			if !p.mgr.IsRunning() || p.speedRunning.Load() {
				continue
			}
			if len(p.store.Snapshot().RawProxies) == 0 {
				continue
			}
			if err := p.RunLatencyTest(ctx); err != nil {
				p.logger.Warn("periodic latency probe failed", "err", err)
			}
		case <-refreshTicker.C:
			p.maybeRefreshSubscription(ctx)
		}
	}
}

func (p *Prober) maybeRefreshSubscription(ctx context.Context) {
	state := p.store.Snapshot()
	if state.Subscription.URL == "" || state.Settings.AutoRefreshHours <= 0 {
		return
	}
	interval := time.Duration(state.Settings.AutoRefreshHours) * time.Hour
	if time.Since(state.Subscription.UpdatedAt) < interval {
		return
	}
	body, info, err := sub.FetchSubscription(ctx, state.Subscription.URL)
	if err != nil {
		p.logger.Warn("auto-refresh subscription fetch failed", "err", err)
		return
	}
	proxies, err := sub.ParseClashProxies(body)
	if err != nil {
		p.logger.Warn("auto-refresh subscription parse failed", "err", err)
		return
	}
	regions := make(map[string]string, len(proxies))
	for _, px := range proxies {
		name, _ := px["name"].(string)
		regions[name] = sub.ClassifyRegion(name)
	}
	if err := p.store.SetSubscription(info, proxies, regions); err != nil {
		p.logger.Warn("auto-refresh subscription save failed", "err", err)
		return
	}
	if err := p.ApplyConfig(ctx); err != nil {
		p.logger.Warn("auto-refresh config reload failed", "err", err)
		return
	}
	_ = p.RunLatencyTest(ctx)
}

func prioritizeDistinctServers(sortedCandidates []*config.NodeMetric) []*config.NodeMetric {
	if len(sortedCandidates) <= 1 {
		return sortedCandidates
	}
	seen := make(map[string]bool, len(sortedCandidates))
	primary := make([]*config.NodeMetric, 0, len(sortedCandidates))
	secondary := make([]*config.NodeMetric, 0, len(sortedCandidates))
	for _, c := range sortedCandidates {
		srv := strings.ToLower(strings.TrimSpace(c.Server))
		if srv == "" || !seen[srv] {
			if srv != "" {
				seen[srv] = true
			}
			primary = append(primary, c)
		} else {
			secondary = append(secondary, c)
		}
	}
	return append(primary, secondary...)
}

func measureDownloadMbps(ctx context.Context, transport *http.Transport) float64 {
	cctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, speedTestURL, nil)
	if err != nil {
		return 0
	}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0
	}

	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<20))
	elapsed := time.Since(start).Seconds()
	if n <= 0 || elapsed <= 0 {
		return 0
	}
	// Accept partial downloads when timeout fires mid-stream if enough bytes arrived.
	if err != nil && n < 64*1024 {
		return 0
	}
	return float64(n*8) / elapsed / 1e6
}

func checkNetflixUnlock(ctx context.Context, transport *http.Transport) bool {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, netflixCheckURL, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8192))
	return resp.StatusCode == http.StatusOK
}

func checkDisneyUnlock(ctx context.Context, transport *http.Transport) bool {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, disneyCheckURL, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8192))
	if resp.StatusCode != http.StatusOK {
		return false
	}
	finalURL := strings.ToLower(resp.Request.URL.String())
	return !strings.Contains(finalURL, "unavailable") && !strings.Contains(finalURL, "preview")
}
