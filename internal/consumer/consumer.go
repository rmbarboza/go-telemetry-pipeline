package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rmbarboza/go-telemetry-pipeline/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

// retryDelay is how long ProcessBatch waits before retrying a store error.
const retryDelay = 100 * time.Millisecond

// EventStore persists events consumed from Kafka. InsertEvent reports
// inserted == false with a nil error when the event already exists;
// ProcessBatch treats that as processed (ADR 0004).
type EventStore interface {
	InsertEvent(ctx context.Context, e event.Event) (bool, error)
}

// ProcessBatch handles recs in order and returns the ones that were
// stored or skipped, so the caller commits only those (ADR 0004).
// Records the database rejects (SQLSTATE class 22 or 23) are skipped.
// On any other store error it returns the records processed before
// the failing one, together with the error.
func ProcessBatch(ctx context.Context, s EventStore, recs []*kgo.Record) ([]*kgo.Record, error) {
	processed := make([]*kgo.Record, 0, len(recs))
	for _, r := range recs {
		slog.Info("event consumed",
			"partition", r.Partition,
			"offset", r.Offset,
			"value", string(r.Value),
		)

		var e event.Event
		err := json.Unmarshal(r.Value, &e)
		if err != nil {
			slog.Error("skip invalid json in record value", "partition", r.Partition, "offset", r.Offset, "error", err)
			processed = append(processed, r)
			continue
		}

		err = e.Validate()
		if err != nil {
			slog.Error("skip invalid event", "partition", r.Partition, "offset", r.Offset, "id", e.ID, "error", err)
			processed = append(processed, r)
			continue
		}

		for {
			inserted, err := s.InsertEvent(ctx, e)
			if err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) {
					// ADR 0004: SQLSTATE class 22 (data exception) and 23 (integrity
					// constraint violation) reject the record itself, so a retry cannot
					// succeed.
					class := pgErr.Code[:2]
					if class == "22" || class == "23" {
						slog.Error("skip record the database rejects", "partition", r.Partition, "offset", r.Offset, "id", e.ID, "code", pgErr.Code, "error", err)
						processed = append(processed, r)
						break
					}
				}

				slog.Warn("store failed, retrying", "partition", r.Partition, "offset", r.Offset, "id", e.ID, "error", err)
				select {
				case <-ctx.Done():
					return processed, fmt.Errorf("store record partition %d offset %d: %w", r.Partition, r.Offset, err)
				case <-time.After(retryDelay):
					continue
				}
			}
			if !inserted {
				slog.Info("event already exists, skipping", "id", e.ID)
			}

			processed = append(processed, r)
			break
		}

	}
	return processed, nil
}
