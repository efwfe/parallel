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
	netflixCheckURL           = "https://www.netflix.com/title/80018499"
	disneyCheckURL            = "https://www.disneyplus.com/"
	maxSpeedNodes             = 24
	topSpeedRefreshLimit      = 6
	defaultSpeedProbeInterval = 30 * time.Minute
	minSpeedProbeCooldown     = 3 * time.Minute
	passiveSpeedMinBytes      = 2 << 20
	passiveSpeedMinDelta      = 256 * 1024
)

var defaultSpeedTestURLs = []string{
	"https://speed.cloudflare.com/__down?bytes=2000000",
	"https://proof.ovh.net/files/1Mb.dat",
	"https://speed.hetzner.de/1MB.bin",
}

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

	speedMetaMu          sync.RWMutex
	speedProbeInterval   time.Duration
	defaultDownloadPort  int
	defaultSpeedTestURLs []string
	lastSpeedSweep       time.Time
	lastFullSpeedSweep   time.Time

	poolMu     sync.RWMutex
	lastPool   mihomo.PoolSnapshot
	hasApplied bool

	trackMu          sync.Mutex
	trackedConns     map[string]trackedConn
	pendingSucc      map[string]int
	pendingFails     map[string]int
	pendingRespMs    map[string][]float64
	pendingSpeedMbps map[string][]float64
	pendingEvents    int
}

type trackedConn struct {
	node             string
	firstSeen        time.Time
	lastSampleTime   time.Time
	upload           int64
	download         int64
	peakDownloadMbps float64
	responded        bool
	penalized        bool
	speedRecorded    bool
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
	p := &Prober{
		store:              store,
		mgr:                mgr,
		proxyPort:          proxyPort,
		controllerAddr:     controllerAddr,
		controllerSecret:   controllerSecret,
		probePort:          probePort,
		logger:             logger,
		speedProbeInterval: defaultSpeedProbeInterval,
		trackedConns:       make(map[string]trackedConn),
		pendingSucc:        make(map[string]int),
		pendingFails:       make(map[string]int),
		pendingRespMs:      make(map[string][]float64),
		pendingSpeedMbps:   make(map[string][]float64),
	}
	if mgr != nil {
		mgr.SetLogObserver(p.observeMihomoLog)
	}
	return p
}

// ApplyConfig regenerates mihomo YAML from Store and reloads mihomo.
func (p *Prober) ApplyConfig(ctx context.Context) error {
	state := p.store.Snapshot()
	prev := p.PoolSnapshot()
	p.speedMetaMu.RLock()
	dlPort := p.defaultDownloadPort
	p.speedMetaMu.RUnlock()

	yamlBytes, pool, err := mihomo.GenerateConfigFull(state, prev, p.proxyPort, dlPort, p.controllerAddr, p.controllerSecret, p.probePort)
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
		"fastestDownload", pool.FastestDownload,
	)
	return nil
}

// ApplyConfigIfChanged regenerates mihomo YAML and reloads only when pool membership or fastest download node changes.
func (p *Prober) ApplyConfigIfChanged(ctx context.Context) error {
	state := p.store.Snapshot()
	p.poolMu.RLock()
	prev := p.lastPool
	applied := p.hasApplied
	p.poolMu.RUnlock()

	p.speedMetaMu.RLock()
	dlPort := p.defaultDownloadPort
	p.speedMetaMu.RUnlock()

	yamlBytes, pool, err := mihomo.GenerateConfigFull(state, prev, p.proxyPort, dlPort, p.controllerAddr, p.controllerSecret, p.probePort)
	if err != nil {
		return err
	}
	effectiveDLPort := state.Settings.EffectiveDownloadProxyPort(dlPort)
	fastestChanged := effectiveDLPort > 0 && prev.FastestDownload != pool.FastestDownload
	if applied && poolsSameSet(prev, pool) && !fastestChanged {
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
		"fastestChanged", fastestChanged,
		"videoPool", pool.VideoPool,
		"streamingPool", pool.StreamingPool,
		"generalPool", pool.GeneralPool,
		"fastestDownload", pool.FastestDownload,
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

// SetSpeedProbeInterval configures the default active download speed probing interval.
// Values <= 0 disable periodic active speed probing unless overridden in Settings.
func (p *Prober) SetSpeedProbeInterval(d time.Duration) {
	p.speedMetaMu.Lock()
	p.speedProbeInterval = d
	p.speedMetaMu.Unlock()
}

// SetDefaultDownloadPort sets the fallback dedicated fastest-download proxy port.
func (p *Prober) SetDefaultDownloadPort(port int) {
	p.speedMetaMu.Lock()
	p.defaultDownloadPort = port
	p.speedMetaMu.Unlock()
}

// EffectiveDownloadPort returns the active dedicated fastest-download proxy port (0 if disabled).
func (p *Prober) EffectiveDownloadPort() int {
	p.speedMetaMu.RLock()
	fallback := p.defaultDownloadPort
	p.speedMetaMu.RUnlock()
	if p.store == nil {
		return fallback
	}
	return p.store.Snapshot().Settings.EffectiveDownloadProxyPort(fallback)
}

// SetDefaultSpeedTestURLs sets fallback speed test URLs configured via environment.
func (p *Prober) SetDefaultSpeedTestURLs(urls []string) {
	p.speedMetaMu.Lock()
	p.defaultSpeedTestURLs = append([]string(nil), urls...)
	p.speedMetaMu.Unlock()
}

func (p *Prober) effectiveSpeedTestURLs(state config.AppState) []string {
	p.speedMetaMu.RLock()
	fallback := p.defaultSpeedTestURLs
	p.speedMetaMu.RUnlock()

	urls := state.Settings.EffectiveSpeedTestURLs(fallback)
	if len(urls) > 0 {
		return urls
	}
	return append([]string(nil), defaultSpeedTestURLs...)
}

// SpeedProbeInterval returns the configured default active download speed probing interval.
func (p *Prober) SpeedProbeInterval() time.Duration {
	p.speedMetaMu.RLock()
	d := p.speedProbeInterval
	p.speedMetaMu.RUnlock()
	return d
}

// EffectiveSpeedProbeInterval returns the effective speed probe interval taking Settings overrides into account.
func (p *Prober) EffectiveSpeedProbeInterval() time.Duration {
	d := p.SpeedProbeInterval()
	if p.store == nil {
		return d
	}
	mins := p.store.Snapshot().Settings.EffectiveSpeedProbeIntervalMinutes(int(d / time.Minute))
	return time.Duration(mins) * time.Minute
}

// TriggerInitialSpeedProbe runs a full speed & unlock test if active maintenance needs fresh speed data.
func (p *Prober) TriggerInitialSpeedProbe(ctx context.Context) {
	if p.mgr != nil && p.mgr.IsRunning() && p.needsSpeedRefresh(time.Now().UTC()) {
		if err := p.RunSpeedAndUnlockTest(ctx); err != nil {
			p.logger.Warn("initial speed probe failed", "err", err)
		}
	}
}

// LastSpeedProbeAt returns the timestamp of the most recent download speed measurement.
func (p *Prober) LastSpeedProbeAt() time.Time {
	p.speedMetaMu.RLock()
	last := p.lastSpeedSweep
	p.speedMetaMu.RUnlock()
	if !last.IsZero() {
		return last
	}
	if p.store == nil {
		return time.Time{}
	}
	snap := p.store.Snapshot()
	for _, m := range snap.Metrics {
		if m != nil && !m.SpeedTestedAt.IsZero() && m.SpeedTestedAt.After(last) {
			last = m.SpeedTestedAt
		}
	}
	return last
}

func (p *Prober) needsSpeedRefresh(now time.Time) bool {
	if p.store == nil {
		return false
	}
	interval := p.EffectiveSpeedProbeInterval()
	p.speedMetaMu.RLock()
	lastSweep := p.lastSpeedSweep
	p.speedMetaMu.RUnlock()

	if interval <= 0 {
		return false
	}
	if !lastSweep.IsZero() && now.Sub(lastSweep) < minSpeedProbeCooldown {
		return false
	}

	metrics := p.store.Snapshot().Metrics
	healthyCount := 0
	for _, m := range metrics {
		if m == nil || m.Disabled || m.LatencyMs <= 0 || m.ConsecutiveFails >= 3 {
			continue
		}
		healthyCount++
		if m.SpeedMbps > 0 && !m.SpeedTestedAt.IsZero() && now.Sub(m.SpeedTestedAt) < interval {
			return false
		}
	}
	return healthyCount > 0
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

	workers := 6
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

	state := p.ensureLatencyTested(ctx)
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
	return p.runSpeedProbe(ctx, state, candidates, true)
}

// RunTopSpeedRefresh runs a lightweight download speed refresh on top nodes without unlock checks.
func (p *Prober) RunTopSpeedRefresh(ctx context.Context) error {
	if !p.speedRunning.CompareAndSwap(false, true) {
		return nil
	}
	defer p.speedRunning.Store(false)

	state := p.ensureLatencyTested(ctx)
	candidates := selectTopSpeedRefreshCandidates(state, p.PoolSnapshot(), time.Now().UTC(), topSpeedRefreshLimit)
	return p.runSpeedProbe(ctx, state, candidates, false)
}

func (p *Prober) ensureLatencyTested(ctx context.Context) config.AppState {
	state := p.store.Snapshot()
	for _, m := range state.Metrics {
		if m != nil && !m.Disabled && m.LatencyMs > 0 {
			return state
		}
	}
	if err := p.runLatencyInternal(ctx); err != nil {
		p.logger.Warn("pre-speed latency sweep failed", "err", err)
	}
	return p.store.Snapshot()
}

func selectTopSpeedRefreshCandidates(state config.AppState, pool mihomo.PoolSnapshot, now time.Time, limit int) []*config.NodeMetric {
	if limit <= 0 {
		return nil
	}
	healthy := make(map[string]*config.NodeMetric)
	healthyList := make([]*config.NodeMetric, 0, len(state.Metrics))
	for _, m := range state.Metrics {
		if m == nil || m.Disabled || m.LatencyMs <= 0 || m.ConsecutiveFails >= 3 {
			continue
		}
		healthy[m.Name] = m
		healthyList = append(healthyList, m)
	}
	if len(healthyList) == 0 {
		return nil
	}

	out := make([]*config.NodeMetric, 0, limit)
	added := make(map[string]bool, limit)
	addName := func(name string) {
		if len(out) >= limit || added[name] {
			return
		}
		if m, ok := healthy[name]; ok {
			added[name] = true
			out = append(out, m)
		}
	}

	for _, name := range pool.VideoPool {
		addName(name)
	}
	for _, info := range mihomo.RankFastestDownloadNodes(state, "", now) {
		addName(info.Name)
	}

	sort.Slice(healthyList, func(i, j int) bool {
		return healthyList[i].LatencyMs < healthyList[j].LatencyMs
	})
	for _, m := range prioritizeDistinctServers(healthyList) {
		addName(m.Name)
	}
	return out
}

func (p *Prober) runSpeedProbe(ctx context.Context, state config.AppState, candidates []*config.NodeMetric, checkUnlock bool) error {
	if len(candidates) == 0 {
		return nil
	}
	speedURLs := p.effectiveSpeedTestURLs(state)

	type probeOutcome struct {
		speedMbps     float64
		unlockNetflix bool
		unlockDisney  bool
	}
	outcomes := make(map[string]probeOutcome, len(candidates))
	var outMu sync.Mutex

	jobs := make(chan *config.NodeMetric, len(candidates))
	for _, node := range candidates {
		jobs <- node
	}
	close(jobs)

	workers := mihomo.ProbeWorkerCount
	if len(candidates) < workers {
		workers = len(candidates)
	}

	var workerWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		workerWG.Add(1)
		go func(workerIdx int) {
			defer workerWG.Done()
			groupName := mihomo.ProbeGroupName(workerIdx)
			proxyURL, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", p.probePort+workerIdx))
			if err != nil {
				p.logger.Warn("invalid probe proxy URL", "worker", workerIdx, "err", err)
				return
			}
			transport := &http.Transport{
				Proxy:             http.ProxyURL(proxyURL),
				DisableKeepAlives: true,
			}
			defer transport.CloseIdleConnections()

			for node := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := p.mgr.SelectProbeProxyGroup(ctx, groupName, node.Name); err != nil {
					p.logger.Warn("select probe proxy failed", "group", groupName, "node", node.Name, "err", err)
					continue
				}

				var (
					speedMbps float64
					nf        bool
					dp        bool
					subWG     sync.WaitGroup
				)
				if checkUnlock {
					subWG.Add(3)
					go func() {
						defer subWG.Done()
						speedMbps = measureDownloadMbps(ctx, transport, speedURLs)
					}()
					go func() {
						defer subWG.Done()
						nf = checkNetflixUnlock(ctx, transport)
					}()
					go func() {
						defer subWG.Done()
						dp = checkDisneyUnlock(ctx, transport)
					}()
					subWG.Wait()
				} else {
					speedMbps = measureDownloadMbps(ctx, transport, speedURLs)
				}

				outMu.Lock()
				outcomes[node.Name] = probeOutcome{
					speedMbps:     speedMbps,
					unlockNetflix: nf,
					unlockDisney:  dp,
				}
				outMu.Unlock()
				transport.CloseIdleConnections()
			}
		}(w)
	}
	workerWG.Wait()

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
				if checkUnlock {
					m.UnlockNetflix = out.unlockNetflix
					m.UnlockDisney = out.unlockDisney
				}
				m.LastChecked = now
			}
		}
	}); err != nil {
		return err
	}

	if err := p.ApplyConfigIfChanged(ctx); err != nil {
		return err
	}
	p.speedMetaMu.Lock()
	p.lastSpeedSweep = now
	if checkUnlock {
		p.lastFullSpeedSweep = now
	}
	p.speedMetaMu.Unlock()
	return nil
}

// StartBackgroundLoop runs periodic node health checks, active speed maintenance, passive connection tracking, and subscription auto-refreshes.
func (p *Prober) StartBackgroundLoop(ctx context.Context) {
	passiveTicker := time.NewTicker(10 * time.Second)
	healthTicker := time.NewTicker(120 * time.Second)
	speedCheckTicker := time.NewTicker(1 * time.Minute)
	refreshTicker := time.NewTicker(5 * time.Minute)
	defer passiveTicker.Stop()
	defer healthTicker.Stop()
	defer speedCheckTicker.Stop()
	defer refreshTicker.Stop()

	// Initial latency and speed probe shortly after startup if nodes are already stored.
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(4 * time.Second):
			if len(p.store.Snapshot().RawProxies) > 0 && p.mgr.IsRunning() {
				if err := p.RunLatencyTest(ctx); err != nil {
					p.logger.Warn("initial latency probe failed", "err", err)
				}
				p.TriggerInitialSpeedProbe(ctx)
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-passiveTicker.C:
			if !p.mgr.IsRunning() {
				continue
			}
			snap, err := p.mgr.GetConnections(ctx)
			if err != nil {
				continue
			}
			if changed := p.SampleConnections(ctx, snap, time.Now()); changed {
				if err := p.ApplyConfigIfChanged(ctx); err != nil {
					p.logger.Warn("passive rebalance reload failed", "err", err)
				}
			}
		case <-healthTicker.C:
			if !p.mgr.IsRunning() || p.speedRunning.Load() {
				continue
			}
			if len(p.store.Snapshot().RawProxies) == 0 {
				continue
			}
			if err := p.RunLatencyTest(ctx); err != nil {
				p.logger.Warn("periodic latency probe failed", "err", err)
			} else if p.needsSpeedRefresh(time.Now().UTC()) {
				p.speedMetaMu.RLock()
				hasFull := !p.lastFullSpeedSweep.IsZero()
				p.speedMetaMu.RUnlock()
				go func() {
					var err error
					if hasFull {
						err = p.RunTopSpeedRefresh(ctx)
					} else {
						err = p.RunSpeedAndUnlockTest(ctx)
					}
					if err != nil {
						p.logger.Warn("failover speed probe failed", "err", err)
					}
				}()
			}
		case <-speedCheckTicker.C:
			interval := p.EffectiveSpeedProbeInterval()
			if interval <= 0 || !p.mgr.IsRunning() || len(p.store.Snapshot().RawProxies) == 0 {
				continue
			}
			now := time.Now().UTC()
			p.speedMetaMu.RLock()
			lastSweep := p.lastSpeedSweep
			lastFull := p.lastFullSpeedSweep
			p.speedMetaMu.RUnlock()

			fullInterval := interval * 4
			if fullInterval < 2*time.Hour {
				fullInterval = 2 * time.Hour
			}
			if lastFull.IsZero() || now.Sub(lastFull) >= fullInterval {
				if err := p.RunSpeedAndUnlockTest(ctx); err != nil {
					p.logger.Warn("periodic full speed probe failed", "err", err)
				}
			} else if lastSweep.IsZero() || now.Sub(lastSweep) >= interval {
				if err := p.RunTopSpeedRefresh(ctx); err != nil {
					p.logger.Warn("periodic top speed refresh failed", "err", err)
				}
			}
		case <-refreshTicker.C:
			p.maybeRefreshSubscription(ctx)
		}
	}
}

func (p *Prober) observeMihomoLog(line string) {
	lower := strings.ToLower(line)
	hasErr := false
	for _, kw := range []string{"error", "timeout", "eof", "reset", "refused", "failed", "closed"} {
		if strings.Contains(lower, kw) {
			hasErr = true
			break
		}
	}
	if !hasErr {
		return
	}

	metrics := p.store.Snapshot().Metrics
	bestMatch := ""
	for name, m := range metrics {
		if m == nil || m.Disabled || name == "" {
			continue
		}
		if len(name) > len(bestMatch) && strings.Contains(line, name) {
			bestMatch = name
		}
	}
	if bestMatch == "" {
		return
	}

	p.trackMu.Lock()
	if p.pendingFails == nil {
		p.pendingFails = make(map[string]int)
	}
	p.pendingFails[bestMatch]++
	p.pendingEvents++
	p.trackMu.Unlock()
}

// SampleConnections inspects active/closed connections to track real-world response times and failures.
func (p *Prober) SampleConnections(ctx context.Context, snap *mihomo.ConnectionsSnapshot, now time.Time) bool {
	if p.store == nil {
		return false
	}

	activeIDs := make(map[string]bool)

	p.trackMu.Lock()
	if p.trackedConns == nil {
		p.trackedConns = make(map[string]trackedConn)
	}
	if p.pendingSucc == nil {
		p.pendingSucc = make(map[string]int)
	}
	if p.pendingFails == nil {
		p.pendingFails = make(map[string]int)
	}
	if p.pendingRespMs == nil {
		p.pendingRespMs = make(map[string][]float64)
	}
	if p.pendingSpeedMbps == nil {
		p.pendingSpeedMbps = make(map[string][]float64)
	}

	if snap != nil {
		for _, c := range snap.Connections {
			nodeName := extractOutboundNode(c.Chains)
			if nodeName == "" {
				continue
			}
			id := strings.TrimSpace(c.ID)
			if id == "" {
				id = nodeName + "|" + c.Metadata.Host
			}
			activeIDs[id] = true

			prev, existed := p.trackedConns[id]
			if !existed {
				responded := c.Download > 0
				p.trackedConns[id] = trackedConn{
					node:           nodeName,
					firstSeen:      now,
					lastSampleTime: now,
					upload:         c.Upload,
					download:       c.Download,
					responded:      responded,
				}
				continue
			}

			if !prev.responded && c.Download > 0 {
				prev.responded = true
				respMs := float64(now.Sub(prev.firstSeen).Milliseconds())
				if respMs > 0 && respMs < 60000 {
					p.pendingRespMs[prev.node] = append(p.pendingRespMs[prev.node], respMs)
					p.pendingEvents++
				}
			} else if !prev.responded && !prev.penalized && c.Upload > 0 && now.Sub(prev.firstSeen) >= 15*time.Second {
				p.pendingFails[prev.node]++
				p.pendingEvents++
				prev.penalized = true
			}

			if c.Download > prev.download && !prev.lastSampleTime.IsZero() {
				deltaBytes := c.Download - prev.download
				dt := now.Sub(prev.lastSampleTime).Seconds()
				if deltaBytes >= passiveSpeedMinDelta && dt >= 0.5 && dt <= 30 {
					mbps := float64(deltaBytes*8) / dt / 1e6
					if mbps > prev.peakDownloadMbps {
						prev.peakDownloadMbps = mbps
					}
				}
			}
			if c.Download >= passiveSpeedMinBytes && !prev.speedRecorded && prev.peakDownloadMbps > 0 {
				p.pendingSpeedMbps[prev.node] = append(p.pendingSpeedMbps[prev.node], prev.peakDownloadMbps)
				p.pendingEvents++
				prev.speedRecorded = true
			}

			prev.lastSampleTime = now
			prev.upload = c.Upload
			prev.download = c.Download
			p.trackedConns[id] = prev
		}
	}

	for id, tc := range p.trackedConns {
		if activeIDs[id] {
			continue
		}
		if tc.responded {
			p.pendingSucc[tc.node]++
			p.pendingEvents++
			if tc.download >= passiveSpeedMinBytes && !tc.speedRecorded && tc.peakDownloadMbps > 0 {
				p.pendingSpeedMbps[tc.node] = append(p.pendingSpeedMbps[tc.node], tc.peakDownloadMbps)
				p.pendingEvents++
			}
		} else if !tc.penalized && tc.upload > 0 {
			p.pendingFails[tc.node]++
			p.pendingEvents++
		}
		delete(p.trackedConns, id)
	}

	if len(p.pendingSucc) == 0 && len(p.pendingFails) == 0 && len(p.pendingRespMs) == 0 && len(p.pendingSpeedMbps) == 0 {
		p.trackMu.Unlock()
		return false
	}

	succCopy := p.pendingSucc
	failsCopy := p.pendingFails
	respCopy := p.pendingRespMs
	speedCopy := p.pendingSpeedMbps
	hadFails := len(failsCopy) > 0
	events := p.pendingEvents

	p.pendingSucc = make(map[string]int)
	p.pendingFails = make(map[string]int)
	p.pendingRespMs = make(map[string][]float64)
	p.pendingSpeedMbps = make(map[string][]float64)
	if hadFails || events >= 5 {
		p.pendingEvents = 0
	}
	p.trackMu.Unlock()

	if err := p.store.UpdateMetrics(func(metrics map[string]*config.NodeMetric) {
		for name, n := range succCopy {
			if m, ok := metrics[name]; ok && m != nil {
				m.RealConnSuccess += n
				decayRealConnWindow(m)
			}
		}
		for name, n := range failsCopy {
			if m, ok := metrics[name]; ok && m != nil {
				m.RealConnFails += n
				decayRealConnWindow(m)
			}
		}
		for name, samples := range respCopy {
			if m, ok := metrics[name]; ok && m != nil {
				for _, ms := range samples {
					if m.RealRespEWMA <= 0 {
						m.RealRespEWMA = ms
					} else {
						m.RealRespEWMA = 0.3*ms + 0.7*m.RealRespEWMA
					}
				}
			}
		}
		for name, samples := range speedCopy {
			if m, ok := metrics[name]; ok && m != nil {
				for _, mbps := range samples {
					if mbps <= 0 {
						continue
					}
					if m.SpeedEWMA > 0 {
						m.SpeedEWMA = 0.25*mbps + 0.75*m.SpeedEWMA
					} else {
						m.SpeedEWMA = mbps
					}
					m.SpeedMbps = math.Round(m.SpeedEWMA*10) / 10
					m.SpeedTestedAt = now.UTC()
					m.SpeedTestFailed = false
				}
			}
		}
	}); err != nil {
		p.logger.Warn("persist passive telemetry failed", "err", err)
		return false
	}

	return hadFails || events >= 5
}

func decayRealConnWindow(m *config.NodeMetric) {
	if m.RealConnSuccess+m.RealConnFails > 60 {
		m.RealConnSuccess /= 2
		m.RealConnFails /= 2
	}
}

func extractOutboundNode(chains []string) string {
	if len(chains) == 0 {
		return ""
	}
	for _, c := range chains {
		if strings.HasPrefix(c, "__PROBE") {
			return ""
		}
	}
	node := strings.TrimSpace(chains[0])
	switch strings.ToUpper(node) {
	case "", "DIRECT", "REJECT", "COMPATIBLE", "PASS":
		return ""
	}
	return node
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
	if p.needsSpeedRefresh(time.Now().UTC()) {
		if err := p.RunSpeedAndUnlockTest(ctx); err != nil {
			p.logger.Warn("post-refresh speed probe failed", "err", err)
		}
	}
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

func measureDownloadMbps(ctx context.Context, transport *http.Transport, urls []string) float64 {
	if len(urls) == 0 {
		urls = defaultSpeedTestURLs
	}
	for _, rawURL := range urls {
		if ctx.Err() != nil {
			return 0
		}
		if mbps := measureSingleURLMbps(ctx, transport, rawURL); mbps > 0 {
			return mbps
		}
	}
	return 0
}

func measureSingleURLMbps(ctx context.Context, transport *http.Transport, rawURL string) float64 {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, rawURL, nil)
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
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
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
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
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
