package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/codecasaurus/ambientweatherexporter/internal/weather"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	os.Exit(run())
}

func run() int {
	healthcheckFlag := flag.Bool("healthcheck", false, "Probe the local /healthz endpoint and exit")
	versionFlag := flag.Bool("version", false, "Show version information and exit")
	flag.Parse()

	if *versionFlag {
		fmt.Printf("ambientweatherexporter version %s (commit %s, built %s)\n", version, commit, date)
		return 0
	}

	port, err := parsePort(os.Getenv("PORT"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid PORT: %v\n", err)
		return 1
	}

	if *healthcheckFlag {
		if err := runHealthcheck(port); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			return 1
		}
		return 0
	}

	level, err := parseLogLevel(os.Getenv("LOG_LEVEL"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid LOG_LEVEL: %v\n", err)
		return 1
	}

	vmURL, err := weather.NormalizeVMURL(os.Getenv("VM_URL"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid VM_URL: %v\n", err)
		return 1
	}

	vmTimeout, err := parsePositiveDuration("VM_TIMEOUT", os.Getenv("VM_TIMEOUT"), 10*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid VM_TIMEOUT: %v\n", err)
		return 1
	}

	queueSize, err := parseQueueSize(os.Getenv("QUEUE_SIZE"), 1000)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid QUEUE_SIZE: %v\n", err)
		return 1
	}

	authToken, err := readSecretOrEnv("VM_AUTH_TOKEN", "VM_AUTH_TOKEN_FILE", true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid VM_AUTH_TOKEN_FILE: %v\n", err)
		return 1
	}

	vmPassword, err := readSecretOrEnv("VM_PASSWORD", "VM_PASSWORD_FILE", false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid VM_PASSWORD_FILE: %v\n", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	stationName := envWithFallback("STATION_NAME", "METRIC_NAME", "AmbientWeather")

	pusher, err := weather.NewPusher(weather.PusherConfig{
		Endpoint:  vmURL,
		AuthToken: authToken,
		Username:  strings.TrimSpace(os.Getenv("VM_USERNAME")),
		Password:  vmPassword,
		Timeout:   vmTimeout,
		QueueSize: queueSize,
	}, logger)
	if err != nil {
		logger.Error("failed to initialize VictoriaMetrics pusher", "error", err)
		return 1
	}

	mux := http.NewServeMux()
	mux.Handle("/data/report/", weather.NewHandler(stationName, pusher, logger))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	pusherCtx, cancelPusher := context.WithCancel(context.Background())
	pusherDone := make(chan struct{})
	go func() {
		defer close(pusherDone)
		pusher.Run(pusherCtx)
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	logger.Info("starting ambientweatherexporter",
		"version", version,
		"addr", srv.Addr,
		"station", stationName,
		"vm_url", pusher.Endpoint(),
		"queue_size", queueSize,
		"vm_timeout", vmTimeout.String(),
		"log_level", level.String(),
	)

	exitCode := 0
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			exitCode = 1
		}
		cancelPusher()
		<-pusherDone
	case <-ctx.Done():
		logger.Info("shutting down ambientweatherexporter", "signal", ctx.Err())
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful http shutdown failed", "error", err)
			exitCode = 1
		}
		shutdownCancel()

		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error after shutdown", "error", err)
			exitCode = 1
		}

		cancelPusher()
		<-pusherDone
	}

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := pusher.Flush(flushCtx); err != nil {
		logger.Warn("failed to flush queued weather reports on shutdown", "error", err)
	}
	flushCancel()

	stats := pusher.Stats()
	logger.Info("ambientweatherexporter stopped",
		"enqueued", stats.Enqueued,
		"pushed", stats.Pushed,
		"dropped", stats.Dropped,
		"failed_batches", stats.FailedBatches,
		"queue_len", stats.QueueLen,
	)
	return exitCode
}

func parsePort(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 8080, nil
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("%q must be an integer between 1 and 65535", raw)
	}
	return port, nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return slog.LevelInfo, nil
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(raw)); err != nil {
		return slog.LevelInfo, err
	}
	return level, nil
}

func parsePositiveDuration(name, raw string, defaultVal time.Duration) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultVal, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s %q must be a positive duration (e.g. 10s)", name, raw)
	}
	return d, nil
}

func parseQueueSize(raw string, defaultVal int) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultVal, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%q must be an integer >= 1", raw)
	}
	return n, nil
}

func envWithFallback(primary, fallback, defaultVal string) string {
	if v := strings.TrimSpace(os.Getenv(primary)); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(fallback)); v != "" {
		return v
	}
	return defaultVal
}

func readSecretOrEnv(envKey, fileEnvKey string, trimAll bool) (string, error) {
	if path := strings.TrimSpace(os.Getenv(fileEnvKey)); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read %s (%q): %w", fileEnvKey, path, err)
		}
		if trimAll {
			return strings.TrimSpace(string(data)), nil
		}
		return strings.TrimRight(string(data), "\r\n"), nil
	}
	val := os.Getenv(envKey)
	if trimAll {
		return strings.TrimSpace(val), nil
	}
	return val, nil
}

func runHealthcheck(port int) error {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", port))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}
