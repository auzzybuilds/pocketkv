package main

import (
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/verkstaddev/pocketkv/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "TCP listen address")
	dataDir := flag.String("data-dir", "./data", "directory for snapshot and append-only file (empty string disables persistence)")
	appendOnly := flag.Bool("appendonly", true, "enable append-only file persistence")
	appendFsync := flag.String("appendfsync", "everysec", "AOF fsync policy: always, everysec or no")
	maxConns := flag.Int("max-conns", 1024, "maximum concurrent client connections")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	srv, err := server.New(server.Options{
		Addr:        *addr,
		DataDir:     *dataDir,
		AppendOnly:  *appendOnly,
		AppendFsync: *appendFsync,
		MaxConns:    *maxConns,
		Logger:      logger,
	})
	if err != nil {
		logger.Error("startup_failed", "error", err)
		os.Exit(1)
	}

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen_failed", "addr", *addr, "error", err)
		_ = srv.Close()
		os.Exit(1)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(listener)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("signal_received", "signal", sig.String())
		if closeErr := srv.Close(); closeErr != nil {
			logger.Error("shutdown_error", "error", closeErr)
		}
		if serveErr := <-errCh; serveErr != nil {
			logger.Error("serve_error", "error", serveErr)
		}
	case serveErr := <-errCh:
		if serveErr != nil {
			logger.Error("serve_error", "error", serveErr)
			_ = srv.Close()
			os.Exit(1)
		}
	}
}
