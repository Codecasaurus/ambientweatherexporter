package weather

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/gorilla/schema"
)

// Handler receives Ambient Weather HTTP observation pushes, converts them into
// Prometheus lines, and enqueues them for asynchronous delivery to VictoriaMetrics.
type Handler struct {
	stationName string
	decoder     *schema.Decoder
	pusher      *Pusher
	logger      *slog.Logger
	now         func() time.Time
}

// NewHandler creates an HTTP handler for /data/report/ requests backed by pusher.
func NewHandler(stationName string, pusher *Pusher, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		stationName: stationName,
		decoder:     newDecoder(),
		pusher:      pusher,
		logger:      logger,
		now:         time.Now,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	values, err := ExtractValues(r)
	if err != nil {
		h.logger.Warn("failed to extract weather report query",
			"path", r.URL.Path,
			"query", r.URL.RawQuery,
			"error", err,
		)
		http.Error(w, "invalid report query", http.StatusBadRequest)
		return
	}

	report, err := DecodeReport(h.decoder, values)
	if err != nil {
		h.logger.Warn("partially decoded weather report", "error", err)
	}

	payload := FormatPrometheus(h.stationName, report, h.now())
	if len(payload) > 0 {
		if evicted := h.pusher.Enqueue(payload); evicted {
			h.logger.Warn("retry queue full, evicted oldest weather report",
				"queue_size", h.pusher.MaxQueueSize(),
			)
		}
	}

	h.logger.Debug("queued weather report",
		"station", h.stationName,
		"bytes", len(payload),
		"queue_len", h.pusher.QueueLen(),
	)

	w.WriteHeader(http.StatusNoContent)
}
