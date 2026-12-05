package sub

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"parallel/internal/config"
)

const (
	maxSubURLLen   = 2048
	maxSubBodySize = 10 << 20 // 10 MiB
	subUserAgent   = "clash.meta/v1.19.0"
)

var junkNodeKeywords = []string{
	"剩余流量",
	"套餐到期",
	"过期时间",
	"距离下次重置",
	"重置时间",
	"官网",
	"最新网址",
	"traffic",
	"expire",
	"http://",
	"https://",
}

var regionPatterns = []struct {
	code string
	re   *regexp.Regexp
}{
	{code: "HK", re: regexp.MustCompile(`(?i)(香港|hong\s*kong|🇭🇰|\bhk\b)`)},
	{code: "JP", re: regexp.MustCompile(`(?i)(日本|japan|tokyo|osaka|🇯🇵|\bjp\b)`)},
	{code: "TW", re: regexp.MustCompile(`(?i)(台湾|台灣|taiwan|taipei|🇹🇼|\btw\b)`)},
	{code: "SG", re: regexp.MustCompile(`(?i)(新加坡|狮城|singapore|🇸🇬|\bsg\b)`)},
	{code: "US", re: regexp.MustCompile(`(?i)(美国|美國|united\s*states|los\s*angeles|san\s*jose|seattle|new\s*york|🇺🇸|\bus\b)`)},
}

// ValidateSubscriptionURL checks that rawURL is a safe HTTP/HTTPS URL.
func ValidateSubscriptionURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, errors.New("subscription URL cannot be empty")
	}
	if len(trimmed) > maxSubURLLen {
		return nil, errors.New("subscription URL is too long")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, errors.New("subscription URL must use http or https")
	}
	host := parsed.Hostname()
	if host == "" {
		return nil, errors.New("subscription URL missing hostname")
	}
	if ip := net.ParseIP(host); ip != nil && isDisallowedIP(ip) {
		return nil, errors.New("subscription host IP is not allowed")
	}
	return parsed, nil
}

// FetchSubscription downloads a Clash subscription with SSRF protection and size limits.
func FetchSubscription(ctx context.Context, rawURL string) ([]byte, config.SubscriptionInfo, error) {
	var info config.SubscriptionInfo
	parsed, err := ValidateSubscriptionURL(rawURL)
	if err != nil {
		return nil, info, err
	}

	dialer := &net.Dialer{
		Timeout: 10 * time.Second,
		Control: func(network, address string, c syscall.RawConn) error {
			host, _, splitErr := net.SplitHostPort(address)
			if splitErr != nil {
				return splitErr
			}
			ip := net.ParseIP(host)
			if ip == nil {
				return errors.New("resolved address is not an IP")
			}
			if isDisallowedIP(ip) {
				return fmt.Errorf("blocked connection to restricted IP %s", ip.String())
			}
			return nil
		},
	}

	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		DisableKeepAlives:     true,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		Timeout:   25 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			if _, err := ValidateSubscriptionURL(req.URL.String()); err != nil {
				return err
			}
			return nil
		},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, info, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", subUserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return nil, info, fmt.Errorf("fetch subscription: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, info, fmt.Errorf("subscription server returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSubBodySize+1))
	if err != nil {
		return nil, info, fmt.Errorf("read subscription body: %w", err)
	}
	if len(body) > maxSubBodySize {
		return nil, info, errors.New("subscription exceeds 10MB limit")
	}

	info = parseUserinfoHeader(resp.Header.Get("Subscription-Userinfo"))
	info.URL = parsed.String()
	info.UpdatedAt = time.Now().UTC()
	return body, info, nil
}

// ParseClashProxies parses Clash YAML (or Base64-encoded Clash YAML), filters info nodes, and deduplicates.
func ParseClashProxies(data []byte) ([]map[string]any, error) {
	proxies, err := extractProxiesFromYAML(data)
	if err != nil || len(proxies) == 0 {
		if decoded, decOK := tryDecodeBase64(data); decOK {
			if p2, err2 := extractProxiesFromYAML(decoded); err2 == nil && len(p2) > 0 {
				proxies = p2
				err = nil
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("parse clash YAML: %w", err)
	}
	if len(proxies) == 0 {
		return nil, errors.New("no valid proxies found in subscription")
	}

	seenIdentity := make(map[string]bool, len(proxies))
	seenNames := make(map[string]int, len(proxies))
	result := make([]map[string]any, 0, len(proxies))

	for _, raw := range proxies {
		name := strings.TrimSpace(asString(raw["name"]))
		ptype := strings.TrimSpace(asString(raw["type"]))
		server := strings.TrimSpace(asString(raw["server"]))
		if name == "" || ptype == "" || server == "" {
			continue
		}
		if isJunkNode(name) {
			continue
		}

		port := asString(raw["port"])
		identity := strings.ToLower(ptype + "|" + server + "|" + port + "|" + name)
		if seenIdentity[identity] {
			continue
		}
		seenIdentity[identity] = true

		uniqueName := name
		if count := seenNames[uniqueName]; count > 0 {
			for {
				count++
				candidate := fmt.Sprintf("%s #%d", name, count)
				if seenNames[candidate] == 0 {
					uniqueName = candidate
					seenNames[name] = count
					break
				}
			}
		}
		seenNames[uniqueName] = 1

		clean := make(map[string]any, len(raw))
		for k, v := range raw {
			clean[k] = v
		}
		clean["name"] = uniqueName
		clean["type"] = ptype
		clean["server"] = server
		result = append(result, clean)
	}

	if len(result) == 0 {
		return nil, errors.New("no usable proxy nodes remained after filtering")
	}
	return result, nil
}

// ClassifyRegion maps a node name to HK, JP, TW, SG, US, or OTHER.
func ClassifyRegion(name string) string {
	for _, pat := range regionPatterns {
		if pat.re.MatchString(name) {
			return pat.code
		}
	}
	return "OTHER"
}

func extractProxiesFromYAML(data []byte) ([]map[string]any, error) {
	var doc struct {
		Proxies []map[string]any `yaml:"proxies"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return doc.Proxies, nil
}

func tryDecodeBase64(data []byte) ([]byte, bool) {
	s := strings.TrimSpace(string(data))
	if s == "" {
		return nil, false
	}
	encodings := []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	}
	for _, enc := range encodings {
		if out, err := enc.DecodeString(s); err == nil && len(out) > 0 {
			return out, true
		}
	}
	return nil, false
}

func isJunkNode(name string) bool {
	lower := strings.ToLower(name)
	for _, kw := range junkNodeKeywords {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func parseUserinfoHeader(header string) config.SubscriptionInfo {
	var info config.SubscriptionInfo
	if strings.TrimSpace(header) == "" {
		return info
	}
	parts := strings.Split(header, ";")
	for _, part := range parts {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		val, err := strconv.ParseInt(strings.TrimSpace(kv[1]), 10, 64)
		if err != nil {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(kv[0])) {
		case "upload":
			info.Upload = val
		case "download":
			info.Download = val
		case "total":
			info.Total = val
		case "expire":
			info.Expire = val
		}
	}
	return info
}

func isDisallowedIP(ip net.IP) bool {
	return ip.IsLoopback() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatInt(int64(x), 10)
	default:
		return ""
	}
}
