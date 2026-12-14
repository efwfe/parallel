package mihomo

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"parallel/internal/config"
)

const (
	GroupVideo           = "⚡ 视频高速并行"
	GroupStreaming       = "🎬 流媒体解锁"
	GroupGeneral         = "🌐 日常粘性并行"
	GroupFastestDownload = "🚀 最快下载"
	GroupProbe           = "__PROBE__"

	ProbeWorkerCount = 4

	DefaultTestURL = "https://www.gstatic.com/generate_204"

	incumbentHysteresisBonus = 1.15
)

// ProbeGroupName returns the internal selector group name for probe worker idx.
func ProbeGroupName(idx int) string {
	if idx <= 0 {
		return GroupProbe
	}
	return fmt.Sprintf("__PROBE_%d__", idx)
}

func buildProbeListenersAndGroups(probePort int, targets []string) ([]map[string]any, []map[string]any) {
	listeners := make([]map[string]any, 0, ProbeWorkerCount)
	groups := make([]map[string]any, 0, ProbeWorkerCount)
	for i := 0; i < ProbeWorkerCount; i++ {
		groupName := ProbeGroupName(i)
		listeners = append(listeners, map[string]any{
			"name":   fmt.Sprintf("probe-in-%d", i),
			"type":   "http",
			"port":   probePort + i,
			"listen": "127.0.0.1",
			"proxy":  groupName,
		})
		groups = append(groups, map[string]any{
			"name":    groupName,
			"type":    "select",
			"proxies": targets,
		})
	}
	return listeners, groups
}

type poolScene int

const (
	sceneVideo poolScene = iota
	sceneStreaming
	sceneGeneral
)

// PoolSnapshot records which proxy node names are currently assigned to each parallel pool.
type PoolSnapshot struct {
	VideoPool       []string `json:"videoPool"`
	StreamingPool   []string `json:"streamingPool"`
	GeneralPool     []string `json:"generalPool"`
	FastestDownload string   `json:"fastestDownload,omitempty"`
}

// FastestNodeInfo describes a candidate node ranked by active download throughput and health.
type FastestNodeInfo struct {
	Name               string    `json:"name"`
	Type               string    `json:"type"`
	Server             string    `json:"server"`
	Region             string    `json:"region"`
	LatencyMs          int       `json:"latencyMs"`
	EffectiveLatencyMs float64   `json:"effectiveLatencyMs"`
	SpeedMbps          float64   `json:"speedMbps"`
	EffectiveSpeedMbps float64   `json:"effectiveSpeedMbps"`
	SpeedTestedAt      time.Time `json:"speedTestedAt,omitempty"`
	LatencyJitterMs    float64   `json:"latencyJitterMs,omitempty"`
	UnlockNetflix      bool      `json:"unlockNetflix"`
	UnlockDisney       bool      `json:"unlockDisney"`
	LastChecked        time.Time `json:"lastChecked,omitempty"`
}

type rankedNode struct {
	name             string
	nodeType         string
	server           string
	region           string
	latencyMs        int
	latencyEWMA      float64
	jitterMs         float64
	speedMbps        float64
	speedEWMA        float64
	speedTestedAt    time.Time
	speedTestFailed  bool
	successCount     int
	failureCount     int
	consecutiveFails int
	unlockNetflix    bool
	unlockDisney     bool
	realConnSuccess  int
	realConnFails    int
	realRespEWMA     float64
	lastChecked      time.Time
}

// GenerateConfig renders a mihomo configuration YAML from the current AppState.
func GenerateConfig(state config.AppState, proxyPort int, controllerAddr string, controllerSecret string, probePort int) ([]byte, PoolSnapshot, error) {
	return GenerateConfigWithPrev(state, PoolSnapshot{}, proxyPort, controllerAddr, controllerSecret, probePort)
}

// GenerateConfigWithPrev renders a mihomo configuration YAML using prev pools for hysteresis stability.
func GenerateConfigWithPrev(state config.AppState, prev PoolSnapshot, proxyPort int, controllerAddr string, controllerSecret string, probePort int) ([]byte, PoolSnapshot, error) {
	return GenerateConfigFull(state, prev, proxyPort, 0, controllerAddr, controllerSecret, probePort)
}

// GenerateConfigFull renders a mihomo configuration YAML including an optional dedicated fastest-download port.
func GenerateConfigFull(state config.AppState, prev PoolSnapshot, proxyPort int, downloadPort int, controllerAddr string, controllerSecret string, probePort int) ([]byte, PoolSnapshot, error) {
	var snapshot PoolSnapshot

	settings := state.Settings
	if err := settings.ValidateAndNormalize(); err != nil {
		settings = config.DefaultSettings()
	}

	effectivePort := settings.EffectiveProxyPort(proxyPort)
	effectiveDownloadPort := settings.EffectiveDownloadProxyPort(downloadPort)
	bindAddr := settings.EffectiveProxyHost()
	allowLan := bindAddr != "127.0.0.1" && bindAddr != "::1"

	doc := map[string]any{
		"mixed-port":          effectivePort,
		"allow-lan":           allowLan,
		"bind-address":        bindAddr,
		"mode":                "rule",
		"log-level":           "warning",
		"external-controller": controllerAddr,
		"secret":              controllerSecret,
		"geodata-mode":        true,
		"geo-auto-update":     false,
		"dns": map[string]any{
			"enable":        true,
			"ipv6":          false,
			"enhanced-mode": "fake-ip",
			// Resolve DNS through the proxy rules so the foreign fallback DoH
			// stays reachable even when the host bypasses OpenClash.
			"respect-rules":           true,
			"nameserver":              []string{"223.5.5.5", "119.29.29.29"},
			"proxy-server-nameserver": []string{"223.5.5.5", "119.29.29.29"},
			"fallback":                []string{"https://1.1.1.1/dns-query", "https://8.8.8.8/dns-query"},
		},
	}

	if settings.ProxyUser != "" && settings.ProxyPass != "" {
		doc["authentication"] = []string{fmt.Sprintf("%s:%s", settings.ProxyUser, settings.ProxyPass)}
	}

	if len(state.RawProxies) == 0 {
		probeListeners, probeGroups := buildProbeListenersAndGroups(probePort, []string{"DIRECT"})
		doc["proxies"] = []any{}
		groups := []map[string]any{
			{"name": GroupVideo, "type": "select", "proxies": []string{"DIRECT"}},
			{"name": GroupStreaming, "type": "select", "proxies": []string{"DIRECT"}},
			{"name": GroupGeneral, "type": "select", "proxies": []string{"DIRECT"}},
		}
		groups, allListeners := appendFastestDownloadListenerAndGroup(groups, probeListeners, effectiveDownloadPort, bindAddr, "")
		doc["listeners"] = allListeners
		doc["proxy-groups"] = append(groups, probeGroups...)
		doc["rules"] = []string{"MATCH,DIRECT"}

		out, err := yaml.Marshal(doc)
		return out, snapshot, err
	}

	allNames, candidates, poolCandidates := buildPoolCandidates(state)

	enabledByName := make(map[string]bool, len(candidates))
	for _, c := range candidates {
		enabledByName[c.name] = true
	}

	now := time.Now().UTC()
	videoNodes := resolveOverridePool(state.PoolOverrides.Video, enabledByName)
	if len(videoNodes) == 0 {
		videoNodes = selectVideoPool(poolCandidates, settings.PreferredRegion, settings.VideoPoolSize, toNameSet(prev.VideoPool), now)
	}
	streamingNodes := resolveOverridePool(state.PoolOverrides.Streaming, enabledByName)
	if len(streamingNodes) == 0 {
		streamingNodes = selectStreamingPool(poolCandidates, settings.PreferredRegion, toNameSet(prev.StreamingPool), now)
	}
	generalNodes := resolveOverridePool(state.PoolOverrides.General, enabledByName)
	if len(generalNodes) == 0 {
		generalNodes = selectGeneralPool(poolCandidates, settings.GeneralPoolSize, toNameSet(prev.GeneralPool), now)
	}

	snapshot.VideoPool = videoNodes
	snapshot.StreamingPool = streamingNodes
	snapshot.GeneralPool = generalNodes
	if fastestList := RankFastestDownloadNodes(state, "", now); len(fastestList) > 0 {
		snapshot.FastestDownload = fastestList[0].Name
	}

	videoTargets := nonEmptyOrDirect(videoNodes)
	streamingTargets := nonEmptyOrDirect(streamingNodes)
	generalTargets := nonEmptyOrDirect(generalNodes)
	probeTargets := nonEmptyOrDirect(allNames)

	probeListeners, probeGroups := buildProbeListenersAndGroups(probePort, probeTargets)
	doc["proxies"] = state.RawProxies
	groups := []map[string]any{
		{
			"name":     GroupVideo,
			"type":     "load-balance",
			"strategy": "consistent-hashing",
			"url":      DefaultTestURL,
			"interval": 180,
			"lazy":     false,
			"proxies":  videoTargets,
		},
		{
			"name":      GroupStreaming,
			"type":      "url-test",
			"url":       DefaultTestURL,
			"interval":  180,
			"lazy":      false,
			"tolerance": 150,
			"proxies":   streamingTargets,
		},
		{
			"name":     GroupGeneral,
			"type":     "load-balance",
			"strategy": "consistent-hashing",
			"url":      DefaultTestURL,
			"interval": 180,
			"lazy":     false,
			"proxies":  generalTargets,
		},
	}
	groups, allListeners := appendFastestDownloadListenerAndGroup(groups, probeListeners, effectiveDownloadPort, bindAddr, snapshot.FastestDownload)
	doc["listeners"] = allListeners
	doc["proxy-groups"] = append(groups, probeGroups...)
	rules := make([]string, 0, len(settings.LocalSubnets)+len(state.CustomRules)+20)
	for _, cidr := range settings.LocalSubnets {
		rules = append(rules, fmt.Sprintf("IP-CIDR,%s,DIRECT,no-resolve", cidr))
	}
	rules = append(rules,
		"GEOIP,LAN,DIRECT,no-resolve",
		"GEOSITE,private,DIRECT",
	)
	for _, rawRule := range state.CustomRules {
		cr, err := config.ValidateAndNormalizeCustomRule(rawRule)
		if err != nil {
			continue
		}
		target := ""
		switch cr.Target {
		case "video":
			target = GroupVideo
		case "streaming":
			target = GroupStreaming
		case "general":
			target = GroupGeneral
		case "direct":
			target = "DIRECT"
		default:
			continue
		}
		rules = append(rules, fmt.Sprintf("%s,%s,%s", cr.Type, cr.Value, target))
	}
	if settings.RoutingMode != "global" {
		rules = append(rules,
			"GEOSITE,cn,DIRECT",
			"GEOIP,CN,DIRECT,no-resolve",
		)
	}
	rules = append(rules,
		"GEOSITE,youtube,"+GroupVideo,
		"DOMAIN-SUFFIX,googlevideo.com,"+GroupVideo,
		"GEOSITE,twitch,"+GroupVideo,
		"GEOSITE,bahamut,"+GroupVideo,
		"DOMAIN-KEYWORD,emby,"+GroupVideo,
		"GEOSITE,netflix,"+GroupStreaming,
		"GEOSITE,disney,"+GroupStreaming,
		"GEOSITE,hbo,"+GroupStreaming,
		"GEOSITE,primevideo,"+GroupStreaming,
		"GEOSITE,openai,"+GroupStreaming,
		"DOMAIN-SUFFIX,claude.ai,"+GroupStreaming,
		"DOMAIN-SUFFIX,anthropic.com,"+GroupStreaming,
		"MATCH,"+GroupGeneral,
	)
	doc["rules"] = rules

	out, err := yaml.Marshal(doc)
	return out, snapshot, err
}

func appendFastestDownloadListenerAndGroup(
	groups []map[string]any,
	listeners []map[string]any,
	effectiveDownloadPort int,
	bindAddr string,
	fastestName string,
) ([]map[string]any, []map[string]any) {
	if effectiveDownloadPort <= 0 {
		return groups, listeners
	}
	fastestTargets := []string{"DIRECT"}
	if fastestName != "" {
		fastestTargets = []string{fastestName}
	}
	dlListen := bindAddr
	if dlListen == "*" {
		dlListen = "0.0.0.0"
	}
	groups = append(groups, map[string]any{
		"name":    GroupFastestDownload,
		"type":    "select",
		"proxies": fastestTargets,
	})
	listeners = append(listeners, map[string]any{
		"name":   "fastest-download-in",
		"type":   "mixed",
		"port":   effectiveDownloadPort,
		"listen": dlListen,
		"proxy":  GroupFastestDownload,
	})
	return groups, listeners
}

func buildPoolCandidates(state config.AppState) ([]string, []rankedNode, []rankedNode) {
	allNames := make([]string, 0, len(state.RawProxies))
	candidates := make([]rankedNode, 0, len(state.RawProxies))
	for _, raw := range state.RawProxies {
		name, _ := raw["name"].(string)
		if name == "" {
			continue
		}
		allNames = append(allNames, name)
		m := state.Metrics[name]
		if m != nil && m.Disabled {
			continue
		}
		nodeType, _ := raw["type"].(string)
		server, _ := raw["server"].(string)
		rn := rankedNode{name: name, nodeType: nodeType, server: server, region: "OTHER"}
		if m != nil {
			if rn.nodeType == "" {
				rn.nodeType = m.Type
			}
			if rn.server == "" {
				rn.server = m.Server
			}
			rn.region = m.Region
			rn.latencyMs = m.LatencyMs
			rn.latencyEWMA = m.LatencyEWMA
			rn.jitterMs = m.LatencyJitterMs
			rn.speedMbps = m.SpeedMbps
			rn.speedEWMA = m.SpeedEWMA
			rn.speedTestedAt = m.SpeedTestedAt
			rn.speedTestFailed = m.SpeedTestFailed
			rn.successCount = m.SuccessCount
			rn.failureCount = m.FailureCount
			rn.consecutiveFails = m.ConsecutiveFails
			rn.unlockNetflix = m.UnlockNetflix
			rn.unlockDisney = m.UnlockDisney
			rn.realConnSuccess = m.RealConnSuccess
			rn.realConnFails = m.RealConnFails
			rn.realRespEWMA = m.RealRespEWMA
			rn.lastChecked = m.LastChecked
		}
		candidates = append(candidates, rn)
	}

	// Prefer healthy or untested nodes below the circuit-breaker threshold (< 3 consecutive fails).
	healthyOrUntested := make([]rankedNode, 0, len(candidates))
	for _, c := range candidates {
		if c.latencyMs >= 0 && c.consecutiveFails < 3 {
			healthyOrUntested = append(healthyOrUntested, c)
		}
	}
	poolCandidates := healthyOrUntested
	if len(poolCandidates) == 0 {
		poolCandidates = candidates
	}
	return allNames, candidates, poolCandidates
}

// RankFastestDownloadNodes returns enabled nodes ordered by health, reliability, and effective download throughput.
func RankFastestDownloadNodes(state config.AppState, region string, now time.Time) []FastestNodeInfo {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, _, poolCandidates := buildPoolCandidates(state)
	if len(poolCandidates) == 0 {
		return nil
	}

	normRegion := strings.ToUpper(strings.TrimSpace(region))
	if normRegion != "" && normRegion != "ALL" && normRegion != "AUTO" {
		poolCandidates = filterByRegion(poolCandidates, normRegion)
	}
	if len(poolCandidates) == 0 {
		return nil
	}

	ranked := make([]rankedNode, len(poolCandidates))
	copy(ranked, poolCandidates)

	effSpeeds := make(map[string]float64, len(ranked))
	effLats := make(map[string]float64, len(ranked))
	for _, n := range ranked {
		effSpeeds[n.name] = effectiveSpeed(n, now)
		effLats[n.name] = effectiveLatency(n)
	}

	isRealUnreliable := func(n rankedNode) bool {
		realTotal := n.realConnSuccess + n.realConnFails
		if realTotal < 3 {
			return false
		}
		realSuccessRate := float64(n.realConnSuccess+1) / float64(realTotal+1)
		return realSuccessRate < 0.60
	}
	speedAvailTier := func(n rankedNode, effSpeed float64) int {
		if effSpeed > 0 {
			return 0
		}
		if !n.speedTestFailed {
			return 1
		}
		return 2
	}

	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		aHealth, bHealth := healthTier(a.latencyMs, a.consecutiveFails), healthTier(b.latencyMs, b.consecutiveFails)
		if aHealth != bHealth {
			return aHealth < bHealth
		}

		aUnrel, bUnrel := isRealUnreliable(a), isRealUnreliable(b)
		if aUnrel != bUnrel {
			return !aUnrel
		}

		sa, sb := effSpeeds[a.name], effSpeeds[b.name]
		aSpeedTier, bSpeedTier := speedAvailTier(a, sa), speedAvailTier(b, sb)
		if aSpeedTier != bSpeedTier {
			return aSpeedTier < bSpeedTier
		}

		if math.Abs(sa-sb) > 0.1 {
			return sa > sb
		}

		la, lb := effLats[a.name], effLats[b.name]
		if la > 0 && lb > 0 && math.Abs(la-lb) > 1e-9 {
			return la < lb
		}

		if math.Abs(a.jitterMs-b.jitterMs) > 1e-9 {
			return a.jitterMs < b.jitterMs
		}
		return a.name < b.name
	})

	out := make([]FastestNodeInfo, 0, len(ranked))
	for _, n := range ranked {
		out = append(out, FastestNodeInfo{
			Name:               n.name,
			Type:               n.nodeType,
			Server:             n.server,
			Region:             n.region,
			LatencyMs:          n.latencyMs,
			EffectiveLatencyMs: math.Round(effLats[n.name]*10) / 10,
			SpeedMbps:          n.speedMbps,
			EffectiveSpeedMbps: math.Round(effSpeeds[n.name]*10) / 10,
			SpeedTestedAt:      n.speedTestedAt,
			LatencyJitterMs:    n.jitterMs,
			UnlockNetflix:      n.unlockNetflix,
			UnlockDisney:       n.unlockDisney,
			LastChecked:        n.lastChecked,
		})
	}
	return out
}

func rankForScene(nodes []rankedNode, scene poolScene, prevSet map[string]bool, now time.Time) []rankedNode {
	ranked := make([]rankedNode, len(nodes))
	copy(ranked, nodes)

	scores := make(map[string]float64, len(ranked))
	for _, n := range ranked {
		scores[n.name] = scoreNode(n, scene, now, prevSet[n.name])
	}

	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		aRank, bRank := healthTier(a.latencyMs, a.consecutiveFails), healthTier(b.latencyMs, b.consecutiveFails)
		if aRank != bRank {
			return aRank < bRank
		}
		sa, sb := scores[a.name], scores[b.name]
		if math.Abs(sa-sb) > 1e-9 {
			return sa > sb
		}
		la, lb := effectiveLatency(a), effectiveLatency(b)
		if la > 0 && lb > 0 && la != lb {
			return la < lb
		}
		return a.name < b.name
	})
	return ranked
}

func scoreNode(n rankedNode, scene poolScene, now time.Time, isIncumbent bool) float64 {
	effLat := effectiveLatency(n)
	latScore := 0.35
	if effLat > 0 {
		latScore = 1.0 / (1.0 + effLat/150.0)
	}

	jitterScore := 1.0 / (1.0 + n.jitterMs/50.0)

	effSpeed := effectiveSpeed(n, now)
	reliability := float64(n.successCount+2) / float64(n.successCount+n.failureCount+2)
	if n.consecutiveFails > 0 {
		reliability *= math.Pow(0.75, float64(n.consecutiveFails))
	}

	realTotal := n.realConnSuccess + n.realConnFails
	realSuccessRate := 1.0
	if realTotal >= 3 {
		realSuccessRate = float64(n.realConnSuccess+1) / float64(realTotal+1)
		reliability = 0.35*reliability + 0.65*realSuccessRate
		if realSuccessRate < 0.60 {
			reliability *= 0.5
		}
	}

	var speedScore float64
	if effSpeed > 0 {
		speedScore = effSpeed / (effSpeed + 50.0)
	} else if n.speedTestFailed {
		speedScore = 0.0
		reliability *= 0.4
	} else {
		// Conservative ~3.2 Mbps default for untested nodes so they never outrank fast tested ones.
		speedScore = 0.06
	}

	var score float64
	switch scene {
	case sceneVideo:
		score = 0.40*speedScore + 0.35*latScore + 0.15*jitterScore + 0.10*reliability
	case sceneStreaming:
		score = 0.45*latScore + 0.25*reliability + 0.15*jitterScore + 0.15*speedScore
	default:
		score = 0.60*latScore + 0.15*reliability + 0.15*speedScore + 0.10*jitterScore
	}

	if realTotal >= 3 {
		score *= 0.35 + 0.65*realSuccessRate
		if realSuccessRate < 0.60 {
			score *= 0.70
		}
	}

	if isIncumbent {
		score *= incumbentHysteresisBonus
	}
	return score
}

func effectiveLatency(n rankedNode) float64 {
	probeLat := 0.0
	if n.latencyEWMA > 0 {
		probeLat = n.latencyEWMA
	} else if n.latencyMs > 0 {
		probeLat = float64(n.latencyMs)
	}
	if n.realRespEWMA > 0 {
		if probeLat > 0 {
			return 0.6*probeLat + 0.4*n.realRespEWMA
		}
		return n.realRespEWMA
	}
	return probeLat
}

func effectiveSpeed(n rankedNode, now time.Time) float64 {
	base := n.speedEWMA
	if base <= 0 {
		base = n.speedMbps
	}
	if base <= 0 {
		return 0
	}
	if n.speedTestedAt.IsZero() {
		return base
	}
	ageHours := now.Sub(n.speedTestedAt).Hours()
	if ageHours < 0 {
		ageHours = 0
	}
	return base * math.Pow(0.5, ageHours/12.0)
}

func healthTier(latencyMs int, consecutiveFails int) int {
	switch {
	case latencyMs < 0 || consecutiveFails >= 3:
		return 2
	case latencyMs > 0:
		return 0
	default:
		return 1
	}
}

func selectVideoPool(candidates []rankedNode, preferredRegion string, limit int, prevSet map[string]bool, now time.Time) []string {
	if limit <= 0 || len(candidates) == 0 {
		return nil
	}
	chosen := candidates
	if preferredRegion != "" && preferredRegion != "AUTO" {
		regional := filterByRegion(candidates, preferredRegion)
		if len(regional) >= 2 || (len(regional) > 0 && len(candidates) < 2) {
			chosen = regional
		}
	}
	ranked := rankForScene(chosen, sceneVideo, prevSet, now)

	topSpeed := 0.0
	for _, n := range ranked {
		if sp := effectiveSpeed(n, now); sp > topSpeed {
			topSpeed = sp
		}
	}
	if topSpeed >= 3.0 {
		filtered := make([]rankedNode, 0, len(ranked))
		for _, n := range ranked {
			sp := effectiveSpeed(n, now)
			if sp >= 0.5*topSpeed {
				filtered = append(filtered, n)
			}
		}
		if len(filtered) > 0 {
			ranked = filtered
		} else if len(ranked) > 0 {
			ranked = ranked[:1]
		}
	}

	stable := make([]rankedNode, 0, len(ranked))
	for _, n := range ranked {
		effLat := effectiveLatency(n)
		if n.jitterMs <= 300 && (effLat <= 0 || effLat <= 800) {
			stable = append(stable, n)
		}
	}
	if len(stable) > 0 {
		ranked = stable
	}

	return takeDiverseNames(ranked, limit)
}

func selectStreamingPool(candidates []rankedNode, preferredRegion string, prevSet map[string]bool, now time.Time) []string {
	if len(candidates) == 0 {
		return nil
	}
	unlocked := make([]rankedNode, 0, len(candidates))
	for _, c := range candidates {
		if c.unlockNetflix || c.unlockDisney {
			unlocked = append(unlocked, c)
		}
	}
	chosen := candidates
	if len(unlocked) > 0 {
		chosen = unlocked
		if preferredRegion != "" && preferredRegion != "AUTO" {
			regionalUnlocked := filterByRegion(unlocked, preferredRegion)
			if len(regionalUnlocked) > 0 {
				chosen = regionalUnlocked
			}
		}
	} else if preferredRegion != "" && preferredRegion != "AUTO" {
		regional := filterByRegion(candidates, preferredRegion)
		if len(regional) > 0 {
			chosen = regional
		}
	}
	ranked := rankForScene(chosen, sceneStreaming, prevSet, now)
	return takeNames(ranked, 8)
}

func selectGeneralPool(candidates []rankedNode, limit int, prevSet map[string]bool, now time.Time) []string {
	if limit <= 0 || len(candidates) == 0 {
		return nil
	}
	ranked := rankForScene(candidates, sceneGeneral, prevSet, now)
	return takeDiverseNames(ranked, limit)
}

func resolveOverridePool(override []string, enabledByName map[string]bool) []string {
	if len(override) == 0 || len(enabledByName) == 0 {
		return nil
	}
	out := make([]string, 0, len(override))
	seen := make(map[string]bool, len(override))
	for _, raw := range override {
		name := strings.TrimSpace(raw)
		if name == "" || seen[name] || !enabledByName[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func toNameSet(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	set := make(map[string]bool, len(names))
	for _, name := range names {
		set[name] = true
	}
	return set
}

func filterByRegion(nodes []rankedNode, region string) []rankedNode {
	out := make([]rankedNode, 0, len(nodes))
	for _, n := range nodes {
		if n.region == region {
			out = append(out, n)
		}
	}
	return out
}

func takeNames(nodes []rankedNode, limit int) []string {
	if limit > len(nodes) {
		limit = len(nodes)
	}
	out := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, nodes[i].name)
	}
	return out
}

func takeDiverseNames(nodes []rankedNode, limit int) []string {
	if limit <= 0 || len(nodes) == 0 {
		return nil
	}
	if limit > len(nodes) {
		limit = len(nodes)
	}
	out := make([]string, 0, limit)
	seenServers := make(map[string]bool, limit)
	skipped := make([]rankedNode, 0, len(nodes))

	for _, n := range nodes {
		srv := strings.ToLower(strings.TrimSpace(n.server))
		if srv == "" || !seenServers[srv] {
			if srv != "" {
				seenServers[srv] = true
			}
			out = append(out, n.name)
			if len(out) == limit {
				return out
			}
		} else {
			skipped = append(skipped, n)
		}
	}

	for _, n := range skipped {
		out = append(out, n.name)
		if len(out) == limit {
			break
		}
	}
	return out
}

func nonEmptyOrDirect(names []string) []string {
	if len(names) == 0 {
		return []string{"DIRECT"}
	}
	return names
}
