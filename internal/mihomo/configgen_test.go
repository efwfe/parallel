package mihomo

import (
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"parallel/internal/config"
)

func TestGenerateConfigBootstrapEmpty(t *testing.T) {
	state := config.AppState{
		Settings: config.DefaultSettings(),
		Metrics:  map[string]*config.NodeMetric{},
	}
	out, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "secret", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig bootstrap failed: %v", err)
	}
	if len(pool.VideoPool) != 0 || len(pool.GeneralPool) != 0 {
		t.Fatalf("expected empty pools on bootstrap, got %+v", pool)
	}
	if !strings.Contains(string(out), "mixed-port: 7890") {
		t.Errorf("missing mixed-port in generated config")
	}
	if !strings.Contains(string(out), "MATCH,DIRECT") {
		t.Errorf("expected MATCH,DIRECT fallback rule on bootstrap")
	}
}

func TestGenerateConfigParallelPoolsAndAuth(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "HK"
	settings.VideoPoolSize = 2
	settings.GeneralPoolSize = 3
	settings.ProxyUser = "alice"
	settings.ProxyPass = "s3cretPass"

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-Fast", "type": "vmess", "server": "hk1.example.com", "port": 443},
			{"name": "HK-Second", "type": "vmess", "server": "hk2.example.com", "port": 443},
			{"name": "JP-Unlock", "type": "trojan", "server": "jp1.example.com", "port": 443},
			{"name": "HK-Disabled", "type": "vmess", "server": "hk3.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Fast":     {Name: "HK-Fast", Region: "HK", LatencyMs: 35, SpeedMbps: 120},
			"HK-Second":   {Name: "HK-Second", Region: "HK", LatencyMs: 45, SpeedMbps: 80},
			"JP-Unlock":   {Name: "JP-Unlock", Region: "JP", LatencyMs: 65, SpeedMbps: 95, UnlockNetflix: true},
			"HK-Disabled": {Name: "HK-Disabled", Region: "HK", LatencyMs: 20, Disabled: true},
		},
	}

	out, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "ctrl-sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}

	if len(pool.VideoPool) != 2 || pool.VideoPool[0] != "HK-Fast" || pool.VideoPool[1] != "HK-Second" {
		t.Fatalf("unexpected VideoPool: %+v", pool.VideoPool)
	}
	if len(pool.StreamingPool) != 1 || pool.StreamingPool[0] != "JP-Unlock" {
		t.Fatalf("unexpected StreamingPool: %+v", pool.StreamingPool)
	}
	if len(pool.GeneralPool) != 3 {
		t.Fatalf("expected 3 nodes in GeneralPool, got %+v", pool.GeneralPool)
	}

	var parsed struct {
		MixedPort      int              `yaml:"mixed-port"`
		AllowLAN       bool             `yaml:"allow-lan"`
		Authentication []string         `yaml:"authentication"`
		ProxyGroups    []map[string]any `yaml:"proxy-groups"`
		Rules          []string         `yaml:"rules"`
	}
	if err := yaml.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("generated YAML invalid: %v", err)
	}
	if parsed.MixedPort != 7890 || !parsed.AllowLAN {
		t.Errorf("unexpected port/lan settings: %+v", parsed)
	}
	if len(parsed.Authentication) != 1 || parsed.Authentication[0] != "alice:s3cretPass" {
		t.Errorf("unexpected authentication config: %+v", parsed.Authentication)
	}
	wantGroups := 3 + ProbeWorkerCount
	if len(parsed.ProxyGroups) != wantGroups {
		t.Errorf("expected %d proxy-groups, got %d", wantGroups, len(parsed.ProxyGroups))
	}
	hasCNDirect := false
	for _, r := range parsed.Rules {
		if r == "GEOSITE,cn,DIRECT" {
			hasCNDirect = true
			break
		}
	}
	if !hasCNDirect {
		t.Errorf("missing GEOSITE,cn,DIRECT rule")
	}
}

func TestHysteresisPreventsPoolFlapping(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "HK"
	settings.VideoPoolSize = 1
	settings.GeneralPoolSize = 1

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-Incumbent", "type": "vmess", "server": "hk1.example.com", "port": 443},
			{"name": "HK-Challenger", "type": "vmess", "server": "hk2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Incumbent":  {Name: "HK-Incumbent", Region: "HK", LatencyMs: 52, SpeedMbps: 95},
			"HK-Challenger": {Name: "HK-Challenger", Region: "HK", LatencyMs: 48, SpeedMbps: 100},
		},
	}

	prev := PoolSnapshot{
		VideoPool:   []string{"HK-Incumbent"},
		GeneralPool: []string{"HK-Incumbent"},
	}

	_, pool, err := GenerateConfigWithPrev(state, prev, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfigWithPrev failed: %v", err)
	}
	if len(pool.VideoPool) != 1 || pool.VideoPool[0] != "HK-Incumbent" {
		t.Fatalf("expected hysteresis to retain HK-Incumbent in VideoPool, got %+v", pool.VideoPool)
	}
	if len(pool.GeneralPool) != 1 || pool.GeneralPool[0] != "HK-Incumbent" {
		t.Fatalf("expected hysteresis to retain HK-Incumbent in GeneralPool, got %+v", pool.GeneralPool)
	}
}

func TestVideoPoolSpeedFloor(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "HK"
	settings.VideoPoolSize = 4

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-Ultra", "type": "vmess", "server": "hk1.example.com", "port": 443},
			{"name": "HK-Fast", "type": "vmess", "server": "hk2.example.com", "port": 443},
			{"name": "HK-Slow", "type": "vmess", "server": "hk3.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Ultra": {Name: "HK-Ultra", Region: "HK", LatencyMs: 40, SpeedMbps: 200},
			"HK-Fast":  {Name: "HK-Fast", Region: "HK", LatencyMs: 45, SpeedMbps: 120},
			"HK-Slow":  {Name: "HK-Slow", Region: "HK", LatencyMs: 30, SpeedMbps: 20},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 2 || pool.VideoPool[0] != "HK-Ultra" || pool.VideoPool[1] != "HK-Fast" {
		t.Fatalf("expected HK-Slow to be filtered by 50%% speed floor, got %+v", pool.VideoPool)
	}
}

func TestSceneScoringDifferentiatesVideoAndGeneral(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 1
	settings.GeneralPoolSize = 1

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Bandwidth-King", "type": "vmess", "server": "n1.example.com", "port": 443},
			{"name": "LowLat-King", "type": "vmess", "server": "n2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Bandwidth-King": {Name: "Bandwidth-King", Region: "US", LatencyMs: 180, SpeedMbps: 300, SuccessCount: 10},
			"LowLat-King":    {Name: "LowLat-King", Region: "HK", LatencyMs: 25, SpeedMbps: 30, SuccessCount: 10},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 1 || pool.VideoPool[0] != "Bandwidth-King" {
		t.Fatalf("expected VideoPool to prefer Bandwidth-King, got %+v", pool.VideoPool)
	}
	if len(pool.GeneralPool) != 1 || pool.GeneralPool[0] != "LowLat-King" {
		t.Fatalf("expected GeneralPool to prefer LowLat-King, got %+v", pool.GeneralPool)
	}
}

func TestSpeedTestFailedAndUntestedDoNotBeatMeasuredNodes(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 4
	settings.GeneralPoolSize = 3

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Measured-Fast", "type": "vless", "server": "s1.example.com", "port": 443},
			{"name": "Speed-Failed", "type": "vless", "server": "s2.example.com", "port": 443},
			{"name": "Untested-Node", "type": "vless", "server": "s3.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Measured-Fast": {Name: "Measured-Fast", Region: "JP", LatencyMs: 400, SpeedMbps: 6.5, SuccessCount: 5},
			"Speed-Failed":  {Name: "Speed-Failed", Region: "JP", LatencyMs: 300, SpeedMbps: 0, SpeedTestFailed: true, SuccessCount: 5},
			"Untested-Node": {Name: "Untested-Node", Region: "US", LatencyMs: 390, SpeedMbps: 0, SuccessCount: 5},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 1 || pool.VideoPool[0] != "Measured-Fast" {
		t.Fatalf("expected only Measured-Fast in VideoPool after 50%% floor, got %+v", pool.VideoPool)
	}
	if len(pool.GeneralPool) != 3 || pool.GeneralPool[0] != "Measured-Fast" {
		t.Fatalf("expected Measured-Fast first in GeneralPool, got %+v", pool.GeneralPool)
	}
	if pool.GeneralPool[1] != "Untested-Node" || pool.GeneralPool[2] != "Speed-Failed" {
		t.Fatalf("expected Untested-Node before Speed-Failed in GeneralPool, got %+v", pool.GeneralPool)
	}
}

func TestParallelPoolServerDiversity(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 3
	settings.GeneralPoolSize = 3

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Shared-A1", "type": "vless", "server": "shared.example.com", "port": 443},
			{"name": "Shared-A2", "type": "vless", "server": "shared.example.com", "port": 443},
			{"name": "Unique-B", "type": "vless", "server": "unique.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Shared-A1": {Name: "Shared-A1", Region: "SG", LatencyMs: 50, SpeedMbps: 100, SuccessCount: 5},
			"Shared-A2": {Name: "Shared-A2", Region: "SG", LatencyMs: 55, SpeedMbps: 95, SuccessCount: 5},
			"Unique-B":  {Name: "Unique-B", Region: "SG", LatencyMs: 80, SpeedMbps: 80, SuccessCount: 5},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 3 || pool.VideoPool[0] != "Shared-A1" || pool.VideoPool[1] != "Unique-B" || pool.VideoPool[2] != "Shared-A2" {
		t.Fatalf("expected distinct servers prioritized in VideoPool, got %+v", pool.VideoPool)
	}
	if len(pool.GeneralPool) != 3 || pool.GeneralPool[0] != "Shared-A1" || pool.GeneralPool[1] != "Unique-B" || pool.GeneralPool[2] != "Shared-A2" {
		t.Fatalf("expected distinct servers prioritized in GeneralPool, got %+v", pool.GeneralPool)
	}
}

func TestGeneratedGroupsHardening(t *testing.T) {
	settings := config.DefaultSettings()
	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "SG-1", "type": "vless", "server": "sg1.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"SG-1": {Name: "SG-1", Region: "SG", LatencyMs: 50, SpeedMbps: 10},
		},
	}

	out, _, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}

	var parsed struct {
		ProxyGroups []map[string]any `yaml:"proxy-groups"`
	}
	if err := yaml.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal failed: %v", err)
	}

	checked := 0
	for _, g := range parsed.ProxyGroups {
		name, _ := g["name"].(string)
		if name == GroupVideo || name == GroupStreaming || name == GroupGeneral {
			checked++
			if g["url"] != "https://www.gstatic.com/generate_204" {
				t.Errorf("group %s unexpected url: %v", name, g["url"])
			}
			if g["interval"] != 180 {
				t.Errorf("group %s expected interval 180, got %v", name, g["interval"])
			}
			if name == GroupVideo && g["strategy"] != "consistent-hashing" {
				t.Errorf("group %s expected strategy consistent-hashing, got %v", name, g["strategy"])
			}
			if name == GroupStreaming && g["tolerance"] != 150 {
				t.Errorf("group %s expected tolerance 150, got %v", name, g["tolerance"])
			}
			if lazy, ok := g["lazy"].(bool); !ok || lazy {
				t.Errorf("group %s expected lazy=false, got %v (ok=%v)", name, g["lazy"], ok)
			}
		}
	}
	if checked != 3 {
		t.Fatalf("expected 3 hardened groups, checked %d", checked)
	}
}

func TestPoolOverridesPinAndFallback(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "HK"
	settings.VideoPoolSize = 2
	settings.GeneralPoolSize = 2

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-Fast", "type": "vmess", "server": "hk1.example.com", "port": 443},
			{"name": "JP-Slow", "type": "vmess", "server": "jp1.example.com", "port": 443},
			{"name": "SG-Mid", "type": "vmess", "server": "sg1.example.com", "port": 443},
			{"name": "US-Disabled", "type": "vmess", "server": "us1.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Fast":     {Name: "HK-Fast", Region: "HK", LatencyMs: 30, SpeedMbps: 150},
			"JP-Slow":     {Name: "JP-Slow", Region: "JP", LatencyMs: 90, SpeedMbps: 40, UnlockNetflix: true},
			"SG-Mid":      {Name: "SG-Mid", Region: "SG", LatencyMs: 60, SpeedMbps: 90},
			"US-Disabled": {Name: "US-Disabled", Region: "US", LatencyMs: 120, SpeedMbps: 200, Disabled: true},
		},
		PoolOverrides: config.PoolOverrides{
			Video:     []string{"JP-Slow", "US-Disabled", "NonExistent"},
			Streaming: []string{"SG-Mid"},
			General:   []string{"US-Disabled", "NonExistent"},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 1 || pool.VideoPool[0] != "JP-Slow" {
		t.Fatalf("expected VideoPool to pin [JP-Slow], got %+v", pool.VideoPool)
	}
	if len(pool.StreamingPool) != 1 || pool.StreamingPool[0] != "SG-Mid" {
		t.Fatalf("expected StreamingPool to pin [SG-Mid], got %+v", pool.StreamingPool)
	}
	if len(pool.GeneralPool) != 2 || pool.GeneralPool[0] != "HK-Fast" {
		t.Fatalf("expected GeneralPool to fall back to auto selection, got %+v", pool.GeneralPool)
	}
}

func TestVideoPoolExcludesHighJitterOutliers(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 4

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Stable-Node", "type": "vless", "server": "s1.example.com", "port": 443},
			{"name": "Jittery-Node", "type": "vless", "server": "s2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Stable-Node":  {Name: "Stable-Node", Region: "SG", LatencyMs: 200, LatencyJitterMs: 40, SpeedMbps: 12, SuccessCount: 10},
			"Jittery-Node": {Name: "Jittery-Node", Region: "JP", LatencyMs: 950, LatencyJitterMs: 520, SpeedMbps: 12, SuccessCount: 10},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.VideoPool) != 1 || pool.VideoPool[0] != "Stable-Node" {
		t.Fatalf("expected VideoPool to exclude Jittery-Node, got %+v", pool.VideoPool)
	}
}

func TestGenerateConfigCustomProxyHostAndPort(t *testing.T) {
	cases := []struct {
		name         string
		host         string
		port         int
		wantBind     string
		wantPort     int
		wantAllowLan bool
	}{
		{
			name:         "loopback only",
			host:         "127.0.0.1",
			port:         10808,
			wantBind:     "127.0.0.1",
			wantPort:     10808,
			wantAllowLan: false,
		},
		{
			name:         "specific lan ip",
			host:         "192.168.1.50",
			port:         8899,
			wantBind:     "192.168.1.50",
			wantPort:     8899,
			wantAllowLan: true,
		},
		{
			name:         "defaults fallback",
			host:         "",
			port:         0,
			wantBind:     "*",
			wantPort:     7890,
			wantAllowLan: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			settings := config.DefaultSettings()
			settings.ProxyHost = tc.host
			settings.ProxyPort = tc.port
			state := config.AppState{
				Settings: settings,
			}
			out, _, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
			if err != nil {
				t.Fatalf("GenerateConfig failed: %v", err)
			}
			var parsed struct {
				MixedPort   int    `yaml:"mixed-port"`
				BindAddress string `yaml:"bind-address"`
				AllowLan    bool   `yaml:"allow-lan"`
			}
			if err := yaml.Unmarshal(out, &parsed); err != nil {
				t.Fatalf("yaml.Unmarshal failed: %v", err)
			}
			if parsed.MixedPort != tc.wantPort {
				t.Errorf("mixed-port = %d, want %d", parsed.MixedPort, tc.wantPort)
			}
			if parsed.BindAddress != tc.wantBind {
				t.Errorf("bind-address = %q, want %q", parsed.BindAddress, tc.wantBind)
			}
			if parsed.AllowLan != tc.wantAllowLan {
				t.Errorf("allow-lan = %v, want %v", parsed.AllowLan, tc.wantAllowLan)
			}
		})
	}
}

func TestGenerateConfigCustomRulesPrecedence(t *testing.T) {
	state := config.AppState{
		Settings: config.DefaultSettings(),
		RawProxies: []map[string]any{
			{"name": "HK-1", "type": "vless", "server": "hk1.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-1": {Name: "HK-1", Region: "HK", LatencyMs: 40, SpeedMbps: 100},
		},
		CustomRules: []config.CustomRule{
			{Type: "DOMAIN-SUFFIX", Value: "video-site.example.cn", Target: "video"},
			{Type: "DOMAIN", Value: "stream.example.org", Target: "streaming"},
			{Type: "DOMAIN-KEYWORD", Value: "mycloud", Target: "general"},
			{Type: "DOMAIN-SUFFIX", Value: "internal.example.net", Target: "direct"},
		},
	}

	out, _, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}

	var parsed struct {
		Rules []string `yaml:"rules"`
	}
	if err := yaml.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal failed: %v", err)
	}

	idxOf := func(rule string) int {
		for i, r := range parsed.Rules {
			if r == rule {
				return i
			}
		}
		return -1
	}

	cnIdx := idxOf("GEOSITE,cn,DIRECT")
	if cnIdx < 0 {
		t.Fatalf("missing GEOSITE,cn,DIRECT in rules: %+v", parsed.Rules)
	}

	wantCustom := []string{
		"DOMAIN-SUFFIX,video-site.example.cn," + GroupVideo,
		"DOMAIN,stream.example.org," + GroupStreaming,
		"DOMAIN-KEYWORD,mycloud," + GroupGeneral,
		"DOMAIN-SUFFIX,internal.example.net,DIRECT",
	}
	for _, want := range wantCustom {
		idx := idxOf(want)
		if idx < 0 {
			t.Fatalf("missing custom rule %q in %+v", want, parsed.Rules)
		}
		if idx >= cnIdx {
			t.Errorf("custom rule %q (idx %d) must precede GEOSITE,cn,DIRECT (idx %d)", want, idx, cnIdx)
		}
	}
}

func TestGenerateConfigGlobalMode(t *testing.T) {
	baseProxies := []map[string]any{
		{"name": "HK-1", "type": "vless", "server": "hk1.example.com", "port": 443},
	}
	baseMetrics := map[string]*config.NodeMetric{
		"HK-1": {Name: "HK-1", Region: "HK", LatencyMs: 40, SpeedMbps: 100},
	}

	contains := func(list []string, target string) bool {
		for _, item := range list {
			if item == target {
				return true
			}
		}
		return false
	}

	// 1. Global mode bypasses local networks + 10.10.10.0/24 and skips CN direct rules.
	globalSettings := config.DefaultSettings()
	globalSettings.RoutingMode = "global"
	globalOut, _, err := GenerateConfig(config.AppState{
		Settings:   globalSettings,
		RawProxies: baseProxies,
		Metrics:    baseMetrics,
	}, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig global failed: %v", err)
	}
	var globalParsed struct {
		Rules []string `yaml:"rules"`
	}
	if err := yaml.Unmarshal(globalOut, &globalParsed); err != nil {
		t.Fatalf("yaml.Unmarshal global failed: %v", err)
	}

	for _, want := range []string{
		"IP-CIDR,10.10.10.0/24,DIRECT,no-resolve",
		"GEOIP,LAN,DIRECT,no-resolve",
		"GEOSITE,private,DIRECT",
		"MATCH," + GroupGeneral,
	} {
		if !contains(globalParsed.Rules, want) {
			t.Errorf("global mode missing %q in rules: %+v", want, globalParsed.Rules)
		}
	}
	for _, forbid := range []string{"GEOSITE,cn,DIRECT", "GEOIP,CN,DIRECT,no-resolve"} {
		if contains(globalParsed.Rules, forbid) {
			t.Errorf("global mode must not include %q in rules: %+v", forbid, globalParsed.Rules)
		}
	}

	// 2. Rule mode keeps CN direct rules alongside local/10.10.10.0/24 bypass.
	ruleSettings := config.DefaultSettings()
	ruleSettings.RoutingMode = "rule"
	ruleOut, _, err := GenerateConfig(config.AppState{
		Settings:   ruleSettings,
		RawProxies: baseProxies,
		Metrics:    baseMetrics,
	}, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig rule failed: %v", err)
	}
	var ruleParsed struct {
		Rules []string `yaml:"rules"`
	}
	if err := yaml.Unmarshal(ruleOut, &ruleParsed); err != nil {
		t.Fatalf("yaml.Unmarshal rule failed: %v", err)
	}
	for _, want := range []string{
		"IP-CIDR,10.10.10.0/24,DIRECT,no-resolve",
		"GEOSITE,cn,DIRECT",
		"GEOIP,CN,DIRECT,no-resolve",
	} {
		if !contains(ruleParsed.Rules, want) {
			t.Errorf("rule mode missing %q in rules: %+v", want, ruleParsed.Rules)
		}
	}
}

func TestLatencyWeightedSelectionPrefersFastResponse(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 2
	settings.GeneralPoolSize = 2

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Slow-Resp", "type": "vless", "server": "s1.example.com", "port": 443},
			{"name": "Fast-Resp", "type": "vless", "server": "s2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Slow-Resp": {Name: "Slow-Resp", Region: "US", LatencyMs: 450, LatencyJitterMs: 30, SpeedMbps: 35, UnlockNetflix: true, SuccessCount: 10},
			"Fast-Resp": {Name: "Fast-Resp", Region: "HK", LatencyMs: 80, LatencyJitterMs: 30, SpeedMbps: 25, UnlockNetflix: true, SuccessCount: 10},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.GeneralPool) == 0 || pool.GeneralPool[0] != "Fast-Resp" {
		t.Fatalf("expected Fast-Resp ranked first in GeneralPool, got %+v", pool.GeneralPool)
	}
	if len(pool.StreamingPool) == 0 || pool.StreamingPool[0] != "Fast-Resp" {
		t.Fatalf("expected Fast-Resp ranked first in StreamingPool, got %+v", pool.StreamingPool)
	}
	if len(pool.VideoPool) == 0 || pool.VideoPool[0] != "Fast-Resp" {
		t.Fatalf("expected Fast-Resp ranked first in VideoPool, got %+v", pool.VideoPool)
	}
}

func TestRealConnectionFailureRateDemotesNode(t *testing.T) {
	settings := config.DefaultSettings()
	settings.PreferredRegion = "AUTO"
	settings.VideoPoolSize = 2
	settings.GeneralPoolSize = 2

	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "Flaky-Fast", "type": "vless", "server": "s1.example.com", "port": 443},
			{"name": "Reliable-Mid", "type": "vless", "server": "s2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Flaky-Fast":   {Name: "Flaky-Fast", Region: "HK", LatencyMs: 80, SpeedMbps: 30, UnlockNetflix: true, RealConnSuccess: 5, RealConnFails: 5},
			"Reliable-Mid": {Name: "Reliable-Mid", Region: "HK", LatencyMs: 160, SpeedMbps: 30, UnlockNetflix: true, RealConnSuccess: 10, RealConnFails: 0},
		},
	}

	_, pool, err := GenerateConfig(state, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	if len(pool.GeneralPool) == 0 || pool.GeneralPool[0] != "Reliable-Mid" {
		t.Fatalf("expected Reliable-Mid ranked first in GeneralPool, got %+v", pool.GeneralPool)
	}
	if len(pool.StreamingPool) == 0 || pool.StreamingPool[0] != "Reliable-Mid" {
		t.Fatalf("expected Reliable-Mid ranked first in StreamingPool, got %+v", pool.StreamingPool)
	}
	if len(pool.VideoPool) == 0 || pool.VideoPool[0] != "Reliable-Mid" {
		t.Fatalf("expected Reliable-Mid ranked first in VideoPool, got %+v", pool.VideoPool)
	}
}

func TestGenerateConfigCustomLocalSubnets(t *testing.T) {
	settings := config.DefaultSettings()
	settings.RoutingMode = "global"
	settings.LocalSubnets = []string{"10.10.10.0/24", "192.168.50.0/24", "172.16.1.10"}

	out, _, err := GenerateConfig(config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-1", "type": "vless", "server": "hk1.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-1": {Name: "HK-1", Region: "HK", LatencyMs: 40, SpeedMbps: 100},
		},
	}, 7890, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfig failed: %v", err)
	}
	var parsed struct {
		Rules []string `yaml:"rules"`
	}
	if err := yaml.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal failed: %v", err)
	}

	idxOf := func(rule string) int {
		for i, r := range parsed.Rules {
			if r == rule {
				return i
			}
		}
		return -1
	}

	lanIdx := idxOf("GEOIP,LAN,DIRECT,no-resolve")
	if lanIdx < 0 {
		t.Fatalf("missing GEOIP,LAN,DIRECT,no-resolve in %+v", parsed.Rules)
	}
	for _, want := range []string{
		"IP-CIDR,10.10.10.0/24,DIRECT,no-resolve",
		"IP-CIDR,192.168.50.0/24,DIRECT,no-resolve",
		"IP-CIDR,172.16.1.10/32,DIRECT,no-resolve",
	} {
		idx := idxOf(want)
		if idx < 0 || idx >= lanIdx {
			t.Errorf("expected custom local subnet rule %q before GEOIP,LAN (idx=%d, lanIdx=%d)", want, idx, lanIdx)
		}
	}
}

func TestRankFastestDownloadNodes(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	state := config.AppState{
		Settings: config.DefaultSettings(),
		RawProxies: []map[string]any{
			{"name": "HK-Fast", "type": "vless", "server": "hk1.example.com", "port": 443},
			{"name": "HK-StaleUltra", "type": "vless", "server": "hk2.example.com", "port": 443},
			{"name": "JP-Mid", "type": "trojan", "server": "jp1.example.com", "port": 443},
			{"name": "SG-UntestedFastLat", "type": "vmess", "server": "sg1.example.com", "port": 443},
			{"name": "US-SpeedFailed", "type": "vmess", "server": "us1.example.com", "port": 443},
			{"name": "HK-Unreliable", "type": "vless", "server": "hk3.example.com", "port": 443},
			{"name": "HK-CircuitBroken", "type": "vless", "server": "hk4.example.com", "port": 443},
			{"name": "HK-Disabled", "type": "vless", "server": "hk5.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Fast": {
				Name: "HK-Fast", Type: "vless", Region: "HK",
				LatencyMs: 40, SpeedMbps: 120, SpeedEWMA: 120, SpeedTestedAt: now.Add(-10 * time.Minute),
			},
			// 200 Mbps tested 24h ago -> decayed to 50 Mbps, loses to fresh 120 Mbps HK-Fast.
			"HK-StaleUltra": {
				Name: "HK-StaleUltra", Type: "vless", Region: "HK",
				LatencyMs: 30, SpeedMbps: 200, SpeedEWMA: 200, SpeedTestedAt: now.Add(-24 * time.Hour),
			},
			"JP-Mid": {
				Name: "JP-Mid", Type: "trojan", Region: "JP",
				LatencyMs: 60, SpeedMbps: 80, SpeedEWMA: 80, SpeedTestedAt: now.Add(-5 * time.Minute),
			},
			"SG-UntestedFastLat": {
				Name: "SG-UntestedFastLat", Type: "vmess", Region: "SG",
				LatencyMs: 15,
			},
			"US-SpeedFailed": {
				Name: "US-SpeedFailed", Type: "vmess", Region: "US",
				LatencyMs: 50, SpeedTestFailed: true,
			},
			"HK-Unreliable": {
				Name: "HK-Unreliable", Type: "vless", Region: "HK",
				LatencyMs: 25, SpeedMbps: 300, SpeedEWMA: 300, SpeedTestedAt: now.Add(-2 * time.Minute),
				RealConnSuccess: 1, RealConnFails: 5,
			},
			"HK-CircuitBroken": {
				Name: "HK-CircuitBroken", Type: "vless", Region: "HK",
				LatencyMs: -1, ConsecutiveFails: 3, SpeedMbps: 500,
			},
			"HK-Disabled": {
				Name: "HK-Disabled", Type: "vless", Region: "HK",
				LatencyMs: 10, SpeedMbps: 500, Disabled: true,
			},
		},
	}

	ranked := RankFastestDownloadNodes(state, "", now)
	wantOrder := []string{
		"HK-Fast",
		"JP-Mid",
		"HK-StaleUltra",
		"SG-UntestedFastLat",
		"US-SpeedFailed",
		"HK-Unreliable",
	}
	if len(ranked) != len(wantOrder) {
		t.Fatalf("expected %d ranked nodes (excluding disabled & circuit-broken), got %d: %+v", len(wantOrder), len(ranked), ranked)
	}
	for i, wantName := range wantOrder {
		if ranked[i].Name != wantName {
			t.Fatalf("ranked[%d].Name = %q, want %q (full order: %+v)", i, ranked[i].Name, wantName, ranked)
		}
	}

	// Region filter should restrict to JP only.
	jpRanked := RankFastestDownloadNodes(state, "jp", now)
	if len(jpRanked) != 1 || jpRanked[0].Name != "JP-Mid" {
		t.Fatalf("expected [JP-Mid] for region=jp, got %+v", jpRanked)
	}

	// Untested healthy nodes fall back to lowest latency first.
	untestedState := config.AppState{
		Settings: config.DefaultSettings(),
		RawProxies: []map[string]any{
			{"name": "Slow-Lat", "type": "vless", "server": "s1.example.com", "port": 443},
			{"name": "Fast-Lat", "type": "vless", "server": "s2.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"Slow-Lat": {Name: "Slow-Lat", Region: "HK", LatencyMs: 120},
			"Fast-Lat": {Name: "Fast-Lat", Region: "JP", LatencyMs: 25},
		},
	}
	untestedRanked := RankFastestDownloadNodes(untestedState, "", now)
	if len(untestedRanked) != 2 || untestedRanked[0].Name != "Fast-Lat" {
		t.Fatalf("expected Fast-Lat first when speeds are untested, got %+v", untestedRanked)
	}
}

func TestGenerateConfigFastestDownloadListener(t *testing.T) {
	settings := config.DefaultSettings()
	settings.DownloadProxyPort = 7895
	state := config.AppState{
		Settings: settings,
		RawProxies: []map[string]any{
			{"name": "HK-Fast", "type": "vless", "server": "hk1.example.com", "port": 443},
			{"name": "JP-Mid", "type": "vless", "server": "jp1.example.com", "port": 443},
		},
		Metrics: map[string]*config.NodeMetric{
			"HK-Fast": {Name: "HK-Fast", Region: "HK", LatencyMs: 40, SpeedMbps: 180, SpeedEWMA: 180},
			"JP-Mid":  {Name: "JP-Mid", Region: "JP", LatencyMs: 50, SpeedMbps: 90, SpeedEWMA: 90},
		},
	}

	out, pool, err := GenerateConfigFull(state, PoolSnapshot{}, 7890, 0, "127.0.0.1:9091", "sec", 17891)
	if err != nil {
		t.Fatalf("GenerateConfigFull failed: %v", err)
	}
	if pool.FastestDownload != "HK-Fast" {
		t.Fatalf("expected FastestDownload=HK-Fast, got %q", pool.FastestDownload)
	}

	var parsed struct {
		Listeners   []map[string]any `yaml:"listeners"`
		ProxyGroups []map[string]any `yaml:"proxy-groups"`
	}
	if err := yaml.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal failed: %v", err)
	}

	foundListener := false
	for _, ln := range parsed.Listeners {
		if ln["name"] == "fastest-download-in" {
			foundListener = true
			if ln["port"] != 7895 || ln["type"] != "mixed" || ln["proxy"] != GroupFastestDownload || ln["listen"] != "0.0.0.0" {
				t.Fatalf("unexpected fastest-download listener: %+v", ln)
			}
		}
	}
	if !foundListener {
		t.Fatalf("missing fastest-download-in listener in %+v", parsed.Listeners)
	}

	foundGroup := false
	for _, g := range parsed.ProxyGroups {
		if g["name"] == GroupFastestDownload {
			foundGroup = true
			proxies, _ := g["proxies"].([]any)
			if len(proxies) != 1 || proxies[0] != "HK-Fast" {
				t.Fatalf("unexpected %s proxies: %+v", GroupFastestDownload, g["proxies"])
			}
		}
	}
	if !foundGroup {
		t.Fatalf("missing %s proxy group", GroupFastestDownload)
	}
}
