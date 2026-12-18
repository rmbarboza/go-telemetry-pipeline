package consumer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rmbarboza/go-telemetry-pipeline/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeStore struct {
	mu sync.Mutex // guards failures and calls: InsertEvent may be called concurrently

	// Set by the test: what the fake should do.
	inserted bool           // returned by calls that do not fail
	err      error          // returned by the failing call
	failures map[string]int // event ID -> how many times it fails before succeeding

	// Set by the fake: what happened.
	calls int // number of times InsertEvent was called
}

func (f *fakeStore) InsertEvent(ctx context.Context, e event.Event) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls++
	if f.failures[e.ID] > 0 {
		f.failures[e.ID]--
		return false, fmt.Errorf("InsertEvent %s: %w", e.ID, f.err)
	}
	return f.inserted, nil
}

// TestProcessBatch checks which records ProcessBatch returns for
// commit and how many times it calls the store.
func TestProcessBatch(t *testing.T) {
	recs := []*kgo.Record{
		{Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
		{Offset: 1, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd02", "timestamp": 124, "key": "input_traffic", "value": 200}`)},
		{Offset: 2, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd03", "timestamp": 125, "key": "input_traffic", "value": 300}`)},
	}

	recsWithBadJSON := []*kgo.Record{
		{Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
		{Offset: 1, Value: []byte(`not json`)},
		{Offset: 2, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd03", "timestamp": 125, "key": "input_traffic", "value": 300}`)},
	}

	recsWithInvalidEvent := []*kgo.Record{
		{Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
		{Offset: 1, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd02", "timestamp": 124, "key": "input_traffic"}`)},
		{Offset: 2, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd03", "timestamp": 125, "key": "input_traffic", "value": 300}`)},
	}

	type testCase struct {
		name           string
		recs           []*kgo.Record
		store          *fakeStore
		cancelled      bool
		want           []*kgo.Record
		wantStoreCalls int
		wantErr        bool
	}

	tests := []testCase{
		{
			name:           "all records inserted",
			recs:           recs,
			store:          &fakeStore{inserted: true},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "duplicate counts as processed",
			recs:           recs,
			store:          &fakeStore{inserted: false},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "non-database error is retried until the store accepts it",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 2}, err: errors.New("database unavailable")},
			want:           recs,
			wantStoreCalls: 5,
		},
		{
			name:           "skip record the database rejects (22001 string_data_right_truncation)",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 1}, err: &pgconn.PgError{Code: "22001"}},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "skip record the database rejects (22008 datetime_field_overflow)",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 1}, err: &pgconn.PgError{Code: "22008"}},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "skip record the database rejects (23502 not_null_violation)",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 1}, err: &pgconn.PgError{Code: "23502"}},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "skip record the database rejects (23514 check_violation)",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 1}, err: &pgconn.PgError{Code: "23514"}},
			want:           recs,
			wantStoreCalls: len(recs),
		},
		{
			name:           "skip record that does not decode",
			recs:           recsWithBadJSON,
			store:          &fakeStore{inserted: true},
			want:           recsWithBadJSON,
			wantStoreCalls: 2,
		},
		{
			name:           "skip record with invalid event",
			recs:           recsWithInvalidEvent,
			store:          &fakeStore{inserted: true},
			want:           recsWithInvalidEvent,
			wantStoreCalls: 2,
		},
		{
			name:           "transient error is retried until the store accepts it",
			recs:           recs,
			store:          &fakeStore{inserted: true, err: &pgconn.PgError{Code: "08006"}, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 2}},
			want:           recs,
			wantStoreCalls: 5,
		},
		{
			name:           "retry stops when the context is done",
			recs:           recs,
			store:          &fakeStore{inserted: true, failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": 1}, err: errors.New("database unavailable")},
			cancelled:      true,
			want:           recs[:1],
			wantStoreCalls: 2,
			wantErr:        true,
		},
	}

	b := Backoff{Initial: time.Millisecond, Max: 4 * time.Millisecond}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelled {
				cancel()
			}

			got, err := ProcessBatch(ctx, tc.store, b, tc.recs)

			if (err != nil) != tc.wantErr {
				t.Fatalf("ProcessBatch error = %v, wantErr %v", err, tc.wantErr)
			}

			if tc.wantErr && !errors.Is(err, tc.store.err) {
				t.Fatalf("ProcessBatch error = %v, want it to wrap %v", err, tc.store.err)
			}

			if len(got) != len(tc.want) {
				t.Fatalf("ProcessBatch returned %d records, want %d", len(got), len(tc.want))
			}

			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("record %d: got offset %d, want offset %d", i, got[i].Offset, tc.want[i].Offset)
				}
			}

			if tc.store.calls != tc.wantStoreCalls {
				t.Fatalf("InsertEvent was called %d times, want %d", tc.store.calls, tc.wantStoreCalls)
			}
		})
	}
}

// TestProcessBatchStopsDuringRetryWait checks that a context ending
// while ProcessBatch waits to retry stops the retry at once.
func TestProcessBatchStopsDuringRetryWait(t *testing.T) {
	recs := []*kgo.Record{
		{Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
		{Offset: 1, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd02", "timestamp": 124, "key": "input_traffic", "value": 200}`)},
	}
	store := &fakeStore{
		inserted: true,
		failures: map[string]int{"01890123-4567-7890-a123-456789abcd02": math.MaxInt},
		err:      errors.New("database unavailable"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	b := Backoff{Initial: time.Second, Max: time.Second}

	got, err := ProcessBatch(ctx, store, b, recs)
	if !errors.Is(err, store.err) {
		t.Fatalf("ProcessBatch error = %v, want it to wrap %v", err, store.err)
	}
	if len(got) != 1 || got[0] != recs[0] {
		t.Fatalf("ProcessBatch returned %d records, want only offset 0", len(got))
	}
	if store.calls != 2 {
		t.Fatalf("InsertEvent was called %d times, want 2", store.calls)
	}
}

func TestBackoffWait(t *testing.T) {
	b := Backoff{Initial: time.Second, Max: 16 * time.Second}

	type testCase struct {
		failures int
		want     time.Duration
	}

	tests := []testCase{
		{failures: 1, want: 1 * time.Second},
		{failures: 2, want: 2 * time.Second},
		{failures: 5, want: 16 * time.Second},   // reaches the cap
		{failures: 6, want: 16 * time.Second},   // would be 32s
		{failures: 35, want: 16 * time.Second},  // 2^34 s overflows int64
		{failures: 100, want: 16 * time.Second}, // long outage
	}

	for _, tc := range tests {
		if got := b.Wait(tc.failures); got != tc.want {
			t.Errorf("Wait(%d) = %v, want %v", tc.failures, got, tc.want)
		}
	}
}

func TestProcessBatchZeroBackoff(t *testing.T) {
	recs := []*kgo.Record{
		{Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
	}
	store := &fakeStore{
		inserted: true,
		failures: map[string]int{"01890123-4567-7890-a123-456789abcd01": 2},
		err:      errors.New("database unavailable"),
	}

	ctx := context.Background()

	b := Backoff{}

	got, err := ProcessBatch(ctx, store, b, recs)
	if err != nil {
		t.Fatalf("ProcessBatch error = %v, want nil", err)
	}
	if len(got) != 1 || got[0] != recs[0] {
		t.Fatalf("ProcessBatch returned %d records, want only offset 0", len(got))
	}
	if store.calls != 3 {
		t.Fatalf("InsertEvent was called %d times, want 3", store.calls)
	}
}

// TestProcessPartitionsDoesNotBlockOtherPartitions checks that a store
// failing on one partition does not keep the other partitions from
// being processed.
func TestProcessPartitionsDoesNotBlockOtherPartitions(t *testing.T) {
	recs := []*kgo.Record{
		{Partition: 0, Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd01", "timestamp": 123, "key": "input_traffic", "value": 100}`)},
		{Partition: 0, Offset: 1, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd02", "timestamp": 124, "key": "input_traffic", "value": 200}`)},
		{Partition: 1, Offset: 0, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd03", "timestamp": 125, "key": "input_traffic", "value": 300}`)},
		{Partition: 1, Offset: 1, Value: []byte(`{"id": "01890123-4567-7890-a123-456789abcd04", "timestamp": 126, "key": "input_traffic", "value": 400}`)},
	}
	store := &fakeStore{
		inserted: true,
		failures: map[string]int{
			"01890123-4567-7890-a123-456789abcd01": 1,           // fails once, then succeeds
			"01890123-4567-7890-a123-456789abcd02": math.MaxInt, // never succeeds
			"01890123-4567-7890-a123-456789abcd03": 1,
			"01890123-4567-7890-a123-456789abcd04": math.MaxInt,
		},
		err: errors.New("database unavailable"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	b := Backoff{Initial: time.Millisecond, Max: 4 * time.Millisecond}

	got, err := ProcessPartitions(ctx, store, b, recs)
	if !errors.Is(err, store.err) {
		t.Fatalf("ProcessPartitions error = %v, want it to wrap %v", err, store.err)
	}

	want := []*kgo.Record{recs[0], recs[2]}
	if len(got) != len(want) {
		t.Fatalf("ProcessPartitions returned %d records, want %d", len(got), len(want))
	}
	for _, r := range want {
		if !slices.Contains(got, r) {
			t.Errorf("partition %d offset %d was not returned", r.Partition, r.Offset)
		}
	}
}
