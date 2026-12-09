package mihomo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// ConnectionsSnapshot represents active traffic and connections from mihomo controller.
type ConnectionsSnapshot struct {
	DownloadTotal int64        `json:"downloadTotal"`
	UploadTotal   int64        `json:"uploadTotal"`
	Connections   []Connection `json:"connections"`
}

// Connection describes a single active proxied connection in mihomo.
type Connection struct {
	ID          string   `json:"id"`
	Upload      int64    `json:"upload"`
	Download    int64    `json:"download"`
	Start       string   `json:"start"`
	Chains      []string `json:"chains"`
	Rule        string   `json:"rule"`
	RulePayload string   `json:"rulePayload"`
	Metadata    struct {
		SourceIP        string `json:"sourceIP"`
		Host            string `json:"host"`
		DestinationIP   string `json:"destinationIP"`
		DestinationPort string `json:"destinationPort"`
		Network         string `json:"network"`
	} `json:"metadata"`
}

// Manager supervises the embedded mihomo process and talks to its local controller API.
type Manager struct {
	binPath          string
	geoDir           string
	workDir          string
	configPath       string
	controllerAddr   string
	controllerSecret string
	logger           *slog.Logger
	httpClient       *http.Client

	mu      sync.Mutex
	running atomic.Bool

	logMu       sync.RWMutex
	logObserver func(line string)
}

// NewManager prepares the mihomo working directory and returns a Manager.
func NewManager(binPath, geoDir, dataDir, controllerAddr, controllerSecret string, logger *slog.Logger) (*Manager, error) {
	workDir := filepath.Join(dataDir, "mihomo")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		return nil, fmt.Errorf("create mihomo workdir: %w", err)
	}
	m := &Manager{
		binPath:          binPath,
		geoDir:           geoDir,
		workDir:          workDir,
		configPath:       filepath.Join(workDir, "config.yaml"),
		controllerAddr:   controllerAddr,
		controllerSecret: controllerSecret,
		logger:           logger,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
	if err := m.syncGeoFiles(); err != nil {
		logger.Warn("failed to copy geodata files; mihomo may use existing files", "err", err)
	}
	return m, nil
}

// WriteConfig writes config.yaml atomically to mihomo's working directory.
func (m *Manager) WriteConfig(yamlBytes []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return writeFileAtomic(m.configPath, yamlBytes, 0o600)
}

// SetLogObserver registers an optional callback invoked for each line written by mihomo.
func (m *Manager) SetLogObserver(fn func(line string)) {
	m.logMu.Lock()
	defer m.logMu.Unlock()
	m.logObserver = fn
}

func (m *Manager) observeLine(line string) {
	m.logMu.RLock()
	fn := m.logObserver
	m.logMu.RUnlock()
	if fn != nil {
		fn(line)
	}
}

type lineObserverWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
	fn  func(string)
}

func newLineObserverWriter(fn func(string)) *lineObserverWriter {
	return &lineObserverWriter{fn: fn}
}

func (w *lineObserverWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, b := range p {
		if b == '\n' {
			line := w.buf.String()
			w.buf.Reset()
			w.fn(line)
			continue
		}
		if b != '\r' {
			w.buf.WriteByte(b)
			if w.buf.Len() > 8192 {
				line := w.buf.String()
				w.buf.Reset()
				w.fn(line)
			}
		}
	}
	return len(p), nil
}

// Run starts mihomo and restarts it with backoff if it exits while ctx is active.
func (m *Manager) Run(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		cmd := exec.CommandContext(ctx, m.binPath, "-d", m.workDir, "-f", m.configPath)
		configureCmd(cmd)
		cmd.Stdout = io.MultiWriter(os.Stdout, newLineObserverWriter(m.observeLine))
		cmd.Stderr = io.MultiWriter(os.Stderr, newLineObserverWriter(m.observeLine))

		if err := cmd.Start(); err != nil {
			m.running.Store(false)
			m.logger.Error("failed to start mihomo", "err", err)
		} else {
			m.running.Store(true)
			m.logger.Info("mihomo process started", "pid", cmd.Process.Pid)
			err := cmd.Wait()
			m.running.Store(false)
			if ctx.Err() != nil {
				m.logger.Info("mihomo process stopped")
				return
			}
			m.logger.Warn("mihomo exited unexpectedly", "err", err)
		}

		if time.Since(start) > 30*time.Second {
			backoff = time.Second
		} else {
			backoff *= 2
			if backoff > 15*time.Second {
				backoff = 15 * time.Second
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

// IsRunning reports whether the mihomo child process is currently alive.
func (m *Manager) IsRunning() bool {
	return m.running.Load()
}

// Reload writes the new config YAML and instructs mihomo to reload it without restarting.
func (m *Manager) Reload(ctx context.Context, yamlBytes []byte) error {
	if err := m.WriteConfig(yamlBytes); err != nil {
		return err
	}
	if !m.IsRunning() {
		return nil
	}
	payload, err := json.Marshal(map[string]string{"path": m.configPath})
	if err != nil {
		return err
	}
	req, err := m.newRequest(ctx, http.MethodPut, "/configs?force=true", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("reload mihomo config: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("mihomo reload returned HTTP %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

// TestDelay measures a node's RTT in milliseconds using mihomo's built-in delay endpoint.
func (m *Manager) TestDelay(ctx context.Context, proxyName string, timeoutMs int) (int, error) {
	if !m.IsRunning() {
		return -1, errors.New("mihomo is not running")
	}
	q := url.Values{}
	q.Set("url", DefaultTestURL)
	q.Set("timeout", fmt.Sprintf("%d", timeoutMs))
	path := fmt.Sprintf("/proxies/%s/delay?%s", url.PathEscape(proxyName), q.Encode())

	req, err := m.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return -1, err
	}
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return -1, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return -1, fmt.Errorf("delay test HTTP %d", resp.StatusCode)
	}
	var out struct {
		Delay int `json:"delay"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&out); err != nil {
		return -1, err
	}
	if out.Delay <= 0 {
		return -1, errors.New("non-positive delay")
	}
	return out.Delay, nil
}

// SelectProbeProxy switches the internal __PROBE__ selector group to proxyName.
func (m *Manager) SelectProbeProxy(ctx context.Context, proxyName string) error {
	return m.SelectProbeProxyGroup(ctx, GroupProbe, proxyName)
}

// SelectProbeProxyGroup switches the specified internal probe selector group to proxyName.
func (m *Manager) SelectProbeProxyGroup(ctx context.Context, groupName, proxyName string) error {
	if groupName == "" {
		groupName = GroupProbe
	}
	payload, err := json.Marshal(map[string]string{"name": proxyName})
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/proxies/%s", url.PathEscape(groupName))
	req, err := m.newRequest(ctx, http.MethodPut, path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("select probe proxy (%s) returned HTTP %d", groupName, resp.StatusCode)
	}
	return nil
}

// GetConnections fetches live connection and traffic totals from mihomo.
func (m *Manager) GetConnections(ctx context.Context) (*ConnectionsSnapshot, error) {
	if !m.IsRunning() {
		return &ConnectionsSnapshot{}, nil
	}
	req, err := m.newRequest(ctx, http.MethodGet, "/connections", nil)
	if err != nil {
		return nil, err
	}
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("connections API HTTP %d", resp.StatusCode)
	}
	var snap ConnectionsSnapshot
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (m *Manager) newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	endpoint := "http://" + m.controllerAddr + path
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, err
	}
	if m.controllerSecret != "" {
		req.Header.Set("Authorization", "Bearer "+m.controllerSecret)
	}
	return req, nil
}

func (m *Manager) syncGeoFiles() error {
	if m.geoDir == "" {
		return nil
	}
	files := []string{"geoip.metadb", "geosite.dat", "geoip.dat"}
	for _, name := range files {
		src := filepath.Join(m.geoDir, name)
		dst := filepath.Join(m.workDir, name)
		if _, err := os.Stat(dst); err == nil {
			continue
		}
		if _, err := os.Stat(src); err != nil {
			continue
		}
		if err := copyFile(src, dst); err != nil {
			return fmt.Errorf("copy %s: %w", name, err)
		}
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Close()
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
