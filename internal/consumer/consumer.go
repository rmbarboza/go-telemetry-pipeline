package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rmbarboza/go-telemetry-pipeline/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Backoff is a simple exponential backoff with a maximum wait time.
type Backoff struct {
	Initial time.Duration
	Max     time.Duration
}

// Wait returns Initial doubled failures-1 times, capped at Max.
func (b Backoff) Wait(failures int) time.Duration {
	shift := max(0, failures-1)

	if b.Initial > b.Max>>shift {
		return b.Max
	}

	return b.Initial << shift
}

// EventStore persists events consumed from Kafka. InsertEvent reports
// inserted == false with a nil error when the event already exists;
// ProcessBatch treats that as processed (ADR 0004).
type EventStore interface {
	InsertEvent(ctx context.Context, e event.Event) (bool, error)
}

// ProcessBatch handles recs in order and returns the ones that were
// stored or skipped, so the caller commits only those (ADR 0004).
// Records that do not decode or break the event rules are skipped
// (ADR 0005), and so are records the database rejects (SQLSTATE class
// 22 or 23). Any other store error is retried on the same record, with
// waits from b plus jitter, until the insert succeeds or ctx is done.
// When ctx is done, it returns the records processed before the failing
// one, together with the last store error (ADR 0006).
func ProcessBatch(ctx context.Context, s EventStore, b Backoff, recs []*kgo.Record) ([]*kgo.Record, error) {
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

		failures := 0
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
				failures++
				wait := b.Wait(failures)
				if half := wait / 2; half > 0 {
					wait = half + rand.N(half) // spread retries across consumers
				}
				select {
				case <-ctx.Done():
					return processed, fmt.Errorf("store record partition %d offset %d: %w", r.Partition, r.Offset, err)
				case <-time.After(wait):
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

// ProcessPartitions groups recs by topic and partition and runs
// ProcessBatch for each partition in its own goroutine, so a partition
// stuck retrying the store does not hold back the others. Records of the
// same partition are handled in order. It returns, for each partition,
// the records ProcessBatch returned, so the caller commits only those;
// records of different partitions come back in no particular order.
// The error joins the errors of the partitions that stopped early.
func ProcessPartitions(ctx context.Context, s EventStore, b Backoff, recs []*kgo.Record) ([]*kgo.Record, error) {
	type partitionKey struct {
		topic     string
		partition int32
	}
	partitions := make(map[partitionKey][]*kgo.Record)
	for _, r := range recs {
		key := partitionKey{topic: r.Topic, partition: r.Partition}
		partitions[key] = append(partitions[key], r)
	}

	type result struct {
		recs []*kgo.Record
		err  error
	}
	results := make([]result, len(partitions))

	var wg sync.WaitGroup
	i := 0
	for _, group := range partitions {
		slot := i // declared in the loop body: each closure gets its own copy
		wg.Go(func() {
			prefix, err := ProcessBatch(ctx, s, b, group)
			results[slot] = result{recs: prefix, err: err}
		})
		i++
	}

	wg.Wait()

	var processed []*kgo.Record
	var errs []error
	for _, r := range results {
		processed = append(processed, r.recs...)
		if r.err != nil {
			errs = append(errs, r.err)
		}
	}

	return processed, errors.Join(errs...)
}
