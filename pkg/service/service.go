package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"parallel/internal/config"
	"parallel/internal/mihomo"
	"parallel/internal/probe"
	"parallel/internal/web"
)

const (
	defaultControllerAddr = "127.0.0.1:9091"
	defaultProbePort      = 17891
)

// Options configures a standalone or embedded Parallel service instance.
type Options struct {
	DataDir     string
	ProxyPort   int
	WebPort     int
	BindAddr    string
	MihomoBin   string
	GeoDir      string
	DesktopMode bool
	Logger      *slog.Logger
}

// Service owns the running mihomo engine, prober, and web dashboard HTTP server.
type Service struct {
	ctx              context.Context
	cancel           context.CancelFunc
	httpSrv          *http.Server
	mgrDone          chan struct{}
	prober           *probe.Prober
	store            *config.Store
	defaultProxyPort int
	webURL           string
	logger           *slog.Logger

	stopOnce sync.Once
}

// Start initializes configuration, starts mihomo and background probing, and begins serving the Web/Desktop UI.
func Start(parentCtx context.Context, opts Options) (*Service, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelInfo,
		}))
	}

	env, err := buildEnvConfig(opts, logger)
	if err != nil {
		return nil, err
	}

	store, err := config.NewStore(env.DataDir)
	if err != nil {
		return nil, fmt.Errorf("initialize state store: %w", err)
	}

	controllerSecret, err := config.GenerateRandomHex(24)
	if err != nil {
		return nil, fmt.Errorf("generate controller secret: %w", err)
	}

	mgr, err := mihomo.NewManager(env.MihomoBin, env.GeoDir, env.DataDir, defaultControllerAddr, controllerSecret, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize mihomo manager: %w", err)
	}

	ctx, cancel := context.WithCancel(parentCtx)

	prober := probe.NewProber(store, mgr, env.ProxyPort, defaultControllerAddr, controllerSecret, defaultProbePort, logger)
	prober.SetSpeedProbeInterval(time.Duration(env.SpeedProbeIntervalMinutes) * time.Minute)
	prober.SetDefaultDownloadPort(env.DownloadProxyPort)
	prober.SetDefaultSpeedTestURLs(env.SpeedTestURLs)
	if err := prober.ApplyConfig(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("write initial mihomo config: %w", err)
	}

	mgrDone := make(chan struct{})
	go func() {
		defer close(mgrDone)
		mgr.Run(ctx)
	}()
	go prober.StartBackgroundLoop(ctx)

	webSrv, err := web.NewServer(ctx, store, mgr, prober, env, logger)
	if err != nil {
		cancel()
		<-mgrDone
		return nil, fmt.Errorf("initialize web server: %w", err)
	}

	ln, err := listenWeb(env.BindAddr, env.WebPort, env.DesktopMode)
	if err != nil {
		cancel()
		<-mgrDone
		return nil, fmt.Errorf("listen web server: %w", err)
	}

	httpSrv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           webSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	webHost := ln.Addr().String()
	if env.DesktopMode {
		if _, port, splitErr := net.SplitHostPort(webHost); splitErr == nil {
			webHost = net.JoinHostPort("127.0.0.1", port)
		}
	}

	svc := &Service{
		ctx:              ctx,
		cancel:           cancel,
		httpSrv:          httpSrv,
		mgrDone:          mgrDone,
		prober:           prober,
		store:            store,
		defaultProxyPort: env.ProxyPort,
		webURL:           "http://" + webHost,
		logger:           logger,
	}

	go func() {
		logger.Info("parallel service listening",
			"proxyPort", env.ProxyPort,
			"webURL", svc.webURL,
			"desktopMode", env.DesktopMode,
			"mihomoBin", env.MihomoBin,
		)
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("web server error", "err", err)
			cancel()
		}
	}()

	return svc, nil
}

// WebURL returns the local HTTP URL serving the dashboard UI.
func (s *Service) WebURL() string {
	return s.webURL
}

// ProxyAddr returns the current connectable mixed HTTP/SOCKS5 proxy address.
func (s *Service) ProxyAddr() string {
	settings := s.store.Snapshot().Settings
	host := settings.EffectiveProxyHost()
	if host == "*" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	port := settings.EffectiveProxyPort(s.defaultProxyPort)
	return net.JoinHostPort(host, fmt.Sprintf("%d", port))
}

// TriggerLatencyTest launches an asynchronous all-node latency probe.
func (s *Service) TriggerLatencyTest() {
	go func() {
		if err := s.prober.RunLatencyTest(s.ctx); err != nil {
			s.logger.Warn("tray latency probe failed", "err", err)
		}
	}()
}

// TriggerRebalance reapplies routing pools from latest metrics in the background.
func (s *Service) TriggerRebalance() {
	go func() {
		if err := s.prober.ApplyConfig(s.ctx); err != nil {
			s.logger.Warn("tray rebalance failed", "err", err)
		}
	}()
}

// Shutdown gracefully stops the HTTP server and embedded mihomo child process.
func (s *Service) Shutdown(timeout time.Duration) {
	s.stopOnce.Do(func() {
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		s.cancel()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
			s.logger.Warn("web server shutdown error", "err", err)
		}
		select {
		case <-s.mgrDone:
		case <-shutdownCtx.Done():
			s.logger.Warn("timed out waiting for mihomo process to stop")
		}
	})
}

func buildEnvConfig(opts Options, logger *slog.Logger) (config.EnvConfig, error) {
	if !opts.DesktopMode {
		return config.LoadEnvConfig()
	}

	dataDir := strings.TrimSpace(opts.DataDir)
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv("DATA_DIR"))
	}
	if dataDir == "" {
		if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
			dataDir = filepath.Join(cfgDir, "parallel")
		} else {
			dataDir = filepath.Join(".", "data")
		}
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return config.EnvConfig{}, fmt.Errorf("create desktop data dir: %w", err)
	}

	proxyPort := opts.ProxyPort
	if proxyPort <= 0 {
		proxyPort = 7890
	}
	webPort := opts.WebPort
	if webPort <= 0 {
		webPort = 9090
	}
	bindAddr := strings.TrimSpace(opts.BindAddr)
	if bindAddr == "" {
		bindAddr = "127.0.0.1"
	}

	mihomoBin := discoverMihomoBin(opts.MihomoBin, dataDir)
	geoDir := discoverGeoDir(opts.GeoDir, dataDir)

	token, err := config.GenerateRandomHex(32)
	if err != nil {
		return config.EnvConfig{}, fmt.Errorf("generate ephemeral admin token: %w", err)
	}

	logger.Info("desktop runtime paths resolved",
		"dataDir", dataDir,
		"mihomoBin", mihomoBin,
		"geoDir", geoDir,
	)

	return config.EnvConfig{
		DataDir:                   dataDir,
		ProxyPort:                 proxyPort,
		WebPort:                   webPort,
		BindAddr:                  bindAddr,
		MihomoBin:                 mihomoBin,
		GeoDir:                    geoDir,
		AdminToken:                token,
		DesktopMode:               true,
		SpeedProbeIntervalMinutes: 30,
	}, nil
}

func listenWeb(bindAddr string, webPort int, desktopMode bool) (net.Listener, error) {
	primary := fmt.Sprintf("%s:%d", bindAddr, webPort)
	ln, err := net.Listen("tcp", primary)
	if err == nil || !desktopMode {
		return ln, err
	}
	return net.Listen("tcp", net.JoinHostPort(bindAddr, "0"))
}

func discoverMihomoBin(explicit, dataDir string) string {
	binName := "mihomo"
	if runtime.GOOS == "windows" {
		binName = "mihomo.exe"
	}

	candidates := []string{
		strings.TrimSpace(explicit),
		strings.TrimSpace(os.Getenv("MIHOMO_BIN")),
	}
	if exePath, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exePath)
		candidates = append(candidates,
			filepath.Join(exeDir, binName),
			filepath.Join(exeDir, "resources", binName),
			filepath.Join(exeDir, "..", "Resources", binName),
		)
	}
	candidates = append(candidates, filepath.Join(dataDir, "bin", binName))

	for _, c := range candidates {
		if c == "" {
			continue
		}
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}

	if pathBin, err := exec.LookPath(binName); err == nil {
		return pathBin
	}
	if exePath, err := os.Executable(); err == nil {
		return filepath.Join(filepath.Dir(exePath), binName)
	}
	return binName
}

func discoverGeoDir(explicit, dataDir string) string {
	candidates := []string{
		strings.TrimSpace(explicit),
		strings.TrimSpace(os.Getenv("GEO_DIR")),
	}
	if exePath, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exePath)
		candidates = append(candidates,
			filepath.Join(exeDir, "geo"),
			filepath.Join(exeDir, "resources", "geo"),
			filepath.Join(exeDir, "..", "Resources", "geo"),
		)
	}
	candidates = append(candidates, filepath.Join(dataDir, "mihomo"))

	for _, c := range candidates {
		if c == "" {
			continue
		}
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return ""
}
