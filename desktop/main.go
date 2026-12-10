package main

import (
	"context"
	_ "embed"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/egoist/mygo"

	"parallel/pkg/service"
)

//go:embed resources/tray.png
var trayIcon []byte

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	var mainWindow *mygo.Window

	if !mygo.App.RequestSingleInstanceLock() {
		log.Println("another Parallel desktop instance is already running")
		return
	}

	mygo.App.OnSecondInstance(func(_ []string, _ string) {
		if mainWindow != nil {
			mainWindow.Show()
			mainWindow.Focus()
		}
		mygo.App.Focus()
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	svc, err := service.Start(ctx, service.Options{
		ProxyPort:   7890,
		WebPort:     9090,
		DesktopMode: true,
		Logger:      logger,
	})
	if err != nil {
		log.Fatalf("start parallel service: %v", err)
	}

	var quitting atomic.Bool
	shutdownService := func() {
		quitting.Store(true)
		svc.Shutdown(5 * time.Second)
	}
	defer shutdownService()

	go func() {
		<-ctx.Done()
		mygo.App.Quit()
	}()

	mygo.App.OnBeforeQuit(func(_ *mygo.QuitEvent) {
		shutdownService()
	})

	// Keep the process alive in the system tray when windows are hidden.
	mygo.App.OnWindowAllClosed(func() {})

	mygo.App.OnActivate(func(hasVisibleWindows bool) {
		if !hasVisibleWindows && mainWindow != nil {
			mainWindow.Show()
			mainWindow.Focus()
		}
	})

	mygo.App.WhenReady(func() {
		mainWindow = mygo.NewWindow(mygo.WindowOptions{
			Title:          "Parallel · 单端口多节点并行代理",
			URL:            svc.WebURL(),
			Width:          1220,
			Height:         820,
			MinWidth:       960,
			MinHeight:      640,
			TitleBarStyle:  mygo.TitleBarHidden,
			TitleBarHeight: 44,
		})

		mainWindow.OnClose(func(e *mygo.CloseEvent) {
			if !quitting.Load() {
				e.PreventDefault()
				mainWindow.Hide()
			}
		})

		proxyAddr := svc.ProxyAddr()
		if _, err := mygo.NewTray(mygo.TrayOptions{
			ID:             "parallel-tray",
			Icon:           trayIcon,
			IconIsTemplate: true,
			ToolTip:        "Parallel · " + proxyAddr,
			Menu: mygo.NewMenu([]*mygo.MenuItem{
				{
					Label: "打开主窗口",
					Click: func(_ *mygo.MenuItem, _ *mygo.Window) {
						if mainWindow != nil {
							mainWindow.Show()
							mainWindow.Focus()
						}
						mygo.App.Focus()
					},
				},
				{
					Label:    "复制代理入口地址",
					Subtitle: proxyAddr,
					Click: func(_ *mygo.MenuItem, _ *mygo.Window) {
						mygo.Clipboard.WriteText(svc.ProxyAddr())
					},
				},
				mygo.Separator(),
				{
					Label: "全节点测延迟",
					Click: func(_ *mygo.MenuItem, _ *mygo.Window) {
						svc.TriggerLatencyTest()
					},
				},
				{
					Label: "重新平衡节点池",
					Click: func(_ *mygo.MenuItem, _ *mygo.Window) {
						svc.TriggerRebalance()
					},
				},
				mygo.Separator(),
				{
					Label: "退出 Parallel",
					Click: func(_ *mygo.MenuItem, _ *mygo.Window) {
						quitting.Store(true)
						mygo.App.Quit()
					},
				},
			}),
		}); err != nil {
			logger.Warn("failed to initialize system tray", "err", err)
		}
	})

	if err := mygo.App.Run(); err != nil {
		log.Fatalf("desktop app exited with error: %v", err)
	}
}
