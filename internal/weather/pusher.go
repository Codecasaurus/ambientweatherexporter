package weather

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	defaultImportPath     = "/api/v1/import/prometheus"
	defaultQueueSize      = 1000
	defaultMaxBatchSize   = 50
	defaultPushTimeout    = 10 * time.Second
	defaultInitialBackoff = 1 * time.Second
	defaultMaxBackoff     = 30 * time.Second
)

// PusherConfig configures the VictoriaMetrics direct pusher and its retry queue.
type PusherConfig struct {
	Endpoint       string
	AuthToken      string
	Username       string
	Password       string
	Timeout        time.Duration
	QueueSize      int
	MaxBatchSize   int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	HTTPClient     *http.Client
}

// PusherStats reports a point-in-time snapshot of retry queue counters.
type PusherStats struct {
	QueueLen      int
	Enqueued      uint64
	Pushed        uint64
	Dropped       uint64
	FailedBatches uint64
}

type queuedItem struct {
	id      uint64
	payload []byte
}

// Pusher buffers formatted weather metric payloads in a bounded FIFO in-memory
// queue and delivers them to VictoriaMetrics with exponential backoff retries.
type Pusher struct {
	endpoint       string
	authToken      string
	username       string
	password       string
	timeout        time.Duration
	maxSize        int
	maxBatchSize   int
	initialBackoff time.Duration
	maxBackoff     time.Duration
	client         *http.Client
	logger         *slog.Logger

	notify chan struct{}

	mu            sync.Mutex
	items         []queuedItem
	nextID        uint64
	enqueued      uint64
	pushed        uint64
	dropped       uint64
	failedBatches uint64
}

// NormalizeVMURL validates a VictoriaMetrics ingestion endpoint URL and appends
// /api/v1/import/prometheus when no path is provided.
func NormalizeVMURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("VictoriaMetrics URL must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("parse VictoriaMetrics URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("unsupported URL scheme %q (expected http or https)", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("VictoriaMetrics URL must include a host")
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = defaultImportPath
	}
	return u.String(), nil
}

// NewPusher constructs a Pusher after validating configuration defaults.
func NewPusher(cfg PusherConfig, logger *slog.Logger) (*Pusher, error) {
	endpoint, err := NormalizeVMURL(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.QueueSize < 0 {
		return nil, fmt.Errorf("queue size %d must be >= 1", cfg.QueueSize)
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = defaultQueueSize
	}
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = defaultMaxBatchSize
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultPushTimeout
	}
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = defaultInitialBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		cfg.MaxBackoff = cfg.InitialBackoff
	}
	if logger == nil {
		logger = slog.Default()
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	}

	return &Pusher{
		endpoint:       endpoint,
		authToken:      cfg.AuthToken,
		username:       cfg.Username,
		password:       cfg.Password,
		timeout:        cfg.Timeout,
		maxSize:        cfg.QueueSize,
		maxBatchSize:   cfg.MaxBatchSize,
		initialBackoff: cfg.InitialBackoff,
		maxBackoff:     cfg.MaxBackoff,
		client:         client,
		logger:         logger,
		notify:         make(chan struct{}, 1),
	}, nil
}

// Endpoint returns the normalized VictoriaMetrics target URL.
func (p *Pusher) Endpoint() string {
	return p.endpoint
}

// MaxQueueSize returns the configured maximum number of buffered reports.
func (p *Pusher) MaxQueueSize() int {
	return p.maxSize
}

// QueueLen returns the current number of buffered reports waiting to be pushed.
func (p *Pusher) QueueLen() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.items)
}

// Stats returns a thread-safe snapshot of queue metrics.
func (p *Pusher) Stats() PusherStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return PusherStats{
		QueueLen:      len(p.items),
		Enqueued:      p.enqueued,
		Pushed:        p.pushed,
		Dropped:       p.dropped,
		FailedBatches: p.failedBatches,
	}
}

// Enqueue appends a Prometheus payload to the FIFO buffer, evicting the oldest
// item if the buffer is at capacity. Returns true if an older item was evicted.
func (p *Pusher) Enqueue(payload []byte) (evicted bool) {
	if len(payload) == 0 {
		return false
	}
	copied := bytes.Clone(payload)

	p.mu.Lock()
	if len(p.items) >= p.maxSize {
		copy(p.items, p.items[1:])
		p.items[len(p.items)-1] = queuedItem{}
		p.items = p.items[:len(p.items)-1]
		p.dropped++
		evicted = true
	}
	p.nextID++
	p.items = append(p.items, queuedItem{
		id:      p.nextID,
		payload: copied,
	})
	p.enqueued++
	p.mu.Unlock()

	select {
	case p.notify <- struct{}{}:
	default:
	}

	return evicted
}

func (p *Pusher) peekBatch(limit int) []queuedItem {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.items) == 0 {
		return nil
	}
	n := min(limit, len(p.items))
	batch := make([]queuedItem, n)
	copy(batch, p.items[:n])
	return batch
}

func (p *Pusher) ackUpTo(lastID uint64) {
	p.removeUpTo(lastID, true)
}

func (p *Pusher) dropUpTo(lastID uint64) {
	p.removeUpTo(lastID, false)
}

func (p *Pusher) removeUpTo(lastID uint64, asPushed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	cut := 0
	for cut < len(p.items) && p.items[cut].id <= lastID {
		p.items[cut].payload = nil
		cut++
	}
	if cut == 0 {
		return
	}

	remaining := len(p.items) - cut
	copy(p.items, p.items[cut:])
	for i := remaining; i < len(p.items); i++ {
		p.items[i] = queuedItem{}
	}
	p.items = p.items[:remaining]

	if asPushed {
		p.pushed += uint64(cut)
	} else {
		p.dropped += uint64(cut)
	}
}

func (p *Pusher) recordFailedBatch() {
	p.mu.Lock()
	p.failedBatches++
	p.mu.Unlock()
}

// Run drains the retry queue until ctx is canceled.
func (p *Pusher) Run(ctx context.Context) {
	backoff := p.initialBackoff
	consecutiveFailures := 0

	for {
		batch := p.peekBatch(p.maxBatchSize)
		if len(batch) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-p.notify:
				continue
			}
		}

		lastID := batch[len(batch)-1].id
		retryable, err := p.sendBatch(ctx, batch)
		if err == nil {
			p.ackUpTo(lastID)
			if consecutiveFailures > 0 {
				p.logger.Info("victoriametrics push recovered",
					"after_failures", consecutiveFailures,
					"batch_size", len(batch),
				)
			}
			backoff = p.initialBackoff
			consecutiveFailures = 0
			p.logger.Debug("pushed weather metrics batch",
				"batch_size", len(batch),
				"queue_len", p.QueueLen(),
			)
			continue
		}

		if !retryable {
			p.dropUpTo(lastID)
			p.logger.Error("dropping permanently rejected weather metrics batch",
				"batch_size", len(batch),
				"error", err,
			)
			continue
		}

		consecutiveFailures++
		p.recordFailedBatch()

		if ctx.Err() != nil {
			return
		}

		sleep := jitterDuration(backoff)
		p.logger.Warn("failed to push weather metrics, will retry",
			"error", err,
			"retry_in", sleep.Round(time.Millisecond),
			"queue_len", p.QueueLen(),
		)

		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > p.maxBackoff {
			backoff = p.maxBackoff
		}
	}
}

// Flush attempts to deliver all currently queued batches before returning, stopping
// immediately on the first retryable error or context cancellation.
func (p *Pusher) Flush(ctx context.Context) error {
	for {
		batch := p.peekBatch(p.maxBatchSize)
		if len(batch) == 0 {
			return nil
		}

		lastID := batch[len(batch)-1].id
		retryable, err := p.sendBatch(ctx, batch)
		if err == nil {
			p.ackUpTo(lastID)
			p.logger.Debug("flushed weather metrics batch",
				"batch_size", len(batch),
				"queue_len", p.QueueLen(),
			)
			continue
		}

		if !retryable {
			p.dropUpTo(lastID)
			p.logger.Error("dropping permanently rejected weather metrics batch during flush",
				"batch_size", len(batch),
				"error", err,
			)
			continue
		}

		p.recordFailedBatch()
		return err
	}
}

func (p *Pusher) sendBatch(ctx context.Context, items []queuedItem) (retryable bool, err error) {
	var body bytes.Buffer
	for _, item := range items {
		body.Write(item.payload)
	}

	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.endpoint, bytes.NewReader(body.Bytes()))
	if err != nil {
		return false, fmt.Errorf("build VictoriaMetrics request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if p.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+p.authToken)
	} else if p.username != "" {
		req.SetBasicAuth(p.username, p.password)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return true, err
	}
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}

	msg := strings.TrimSpace(string(snippet))
	if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity {
		return false, fmt.Errorf("victoriametrics rejected payload with status %d: %s", resp.StatusCode, msg)
	}
	return true, fmt.Errorf("victoriametrics returned status %d: %s", resp.StatusCode, msg)
}

func jitterDuration(d time.Duration) time.Duration {
	factor := 0.8 + rand.Float64()*0.4
	return time.Duration(float64(d) * factor)
}
