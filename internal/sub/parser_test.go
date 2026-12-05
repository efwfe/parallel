package sub

import (
	"context"
	"encoding/base64"
	"testing"
)

func TestParseClashProxiesRawAndJunkFilter(t *testing.T) {
	raw := []byte(`
proxies:
  - name: "剩余流量：120GB"
    type: ss
    server: 1.1.1.1
    port: 443
  - name: "HK-01"
    type: vmess
    server: hk1.example.com
    port: 443
  - name: "HK-01"
    type: vmess
    server: hk1.example.com
    port: 443
  - name: "HK-01"
    type: vmess
    server: hk2.example.com
    port: 443
  - name: "JP-Tokyo-02"
    type: trojan
    server: jp2.example.com
    port: 443
`)
	proxies, err := ParseClashProxies(raw)
	if err != nil {
		t.Fatalf("ParseClashProxies failed: %v", err)
	}
	if len(proxies) != 3 {
		t.Fatalf("expected 3 proxies after filtering & deduplication, got %d", len(proxies))
	}
	if proxies[0]["name"] != "HK-01" {
		t.Errorf("unexpected first proxy name: %v", proxies[0]["name"])
	}
	if proxies[1]["name"] != "HK-01 #2" {
		t.Errorf("expected disambiguated duplicate name 'HK-01 #2', got %v", proxies[1]["name"])
	}
	if proxies[2]["name"] != "JP-Tokyo-02" {
		t.Errorf("unexpected third proxy name: %v", proxies[2]["name"])
	}
}

func TestParseClashProxiesBase64(t *testing.T) {
	yamlStr := `proxies:
  - name: "SG-01"
    type: vless
    server: sg1.example.com
    port: 443
`
	encoded := base64.StdEncoding.EncodeToString([]byte(yamlStr))
	proxies, err := ParseClashProxies([]byte(encoded))
	if err != nil {
		t.Fatalf("ParseClashProxies(base64) failed: %v", err)
	}
	if len(proxies) != 1 || proxies[0]["name"] != "SG-01" {
		t.Fatalf("unexpected decoded proxies: %+v", proxies)
	}
}

func TestClassifyRegion(t *testing.T) {
	cases := map[string]string{
		"🇭🇰 香港 IEPL 01": "HK",
		"Tokyo BGP 02":      "JP",
		"台湾 Hinet":          "TW",
		"狮城 SG-03":          "SG",
		"Los Angeles US-1":  "US",
		"Unknown Node":      "OTHER",
	}
	for name, want := range cases {
		if got := ClassifyRegion(name); got != want {
			t.Errorf("ClassifyRegion(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestFetchSubscriptionSSRFRejected(t *testing.T) {
	badURLs := []string{
		"http://127.0.0.1:8080/sub",
		"http://169.254.169.254/latest/meta-data/",
		"file:///etc/passwd",
		"ftp://example.com/sub.yaml",
	}
	for _, u := range badURLs {
		if _, _, err := FetchSubscription(context.Background(), u); err == nil {
			t.Errorf("expected SSRF/scheme rejection for %q", u)
		}
	}
}
