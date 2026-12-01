package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/rmbarboza/go-telemetry-pipeline/internal/event"
)

const (
	// PublishTimeout bounds each publish attempt. The HTTP server's
	// WriteTimeout is derived from it (ADR 0003).
	PublishTimeout = 5 * time.Second
	// Retry-After header value in seconds when the publisher fails to publish an event.
	retryAfterSeconds = "5"
	// maxFutureSkew is the maximum amount of time in the future an event's timestamp can be (ADR 0002).
	maxFutureSkew = 5 * time.Minute
	// maxEventAge is the maximum age of an event's timestamp (ADR 0002).
	maxEventAge = 7 * 24 * time.Hour
)

// checkAdmissionWindow reports an error if ts falls outside the API's
// acceptance window around now; both bounds are inclusive (ADR 0002).
// It is an admission rule, not an event rule: it depends on when the
// event is received, so Event.Validate does not check it (ADR 0005).
func checkAdmissionWindow(ts uint64, now time.Time) error {
	maxTs := uint64(now.Add(maxFutureSkew).Unix())
	minTs := uint64(now.Add(-maxEventAge).Unix())

	if ts > maxTs {
		return fmt.Errorf("timestamp %d is after max allowed %d", ts, maxTs)
	}

	if ts < minTs {
		return fmt.Errorf("timestamp %d is before min allowed %d", ts, minTs)
	}

	return nil
}

func newMetricsHandler(p Publisher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		metric := event.Event{}
		if err := json.Unmarshal(body, &metric); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if err := metric.Validate(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if err := checkAdmissionWindow(*metric.Timestamp, time.Now()); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), PublishTimeout)
		defer cancel()

		if err := p.Publish(ctx, metric); err != nil {
			slog.Error("publish failed", "error", err)
			w.Header().Set("Retry-After", retryAfterSeconds)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	}
}

func NewMux(p Publisher) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /metrics", newMetricsHandler(p))

	return mux
}
