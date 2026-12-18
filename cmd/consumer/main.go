package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rmbarboza/go-telemetry-pipeline/internal/consumer"
	"github.com/rmbarboza/go-telemetry-pipeline/internal/store"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// consumerGroup names the group whose committed offsets Kafka keeps.
	// Renaming it makes the consumer start again from the earliest offset.
	consumerGroup = "telemetry-store"
	topic         = "events"
	// commitTimeout bounds each offset commit, including the one made
	// after a shutdown signal.
	commitTimeout = 5 * time.Second
	// storeRetryInitial and storeRetryMax bound the wait between retries
	// of a store error: it starts at storeRetryInitial and doubles up to
	// storeRetryMax.
	storeRetryInitial = 1 * time.Second
	storeRetryMax     = 16 * time.Second
	// shutdownGrace bounds how long the current batch keeps retrying after
	// a shutdown signal (ADR 0006). shutdownGrace + commitTimeout must fit
	// within the stop timeout of the environment (10 s by default in Docker).
	shutdownGrace = 4 * time.Second
)

func run() error {
	dsn := os.Getenv("TELEMETRY_DATABASE_URL")
	if dsn == "" {
		return errors.New("environment variable 'TELEMETRY_DATABASE_URL' is not set")
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		return fmt.Errorf("create pool: %w", err)
	}
	defer pool.Close()

	eventStore := store.New(pool)

	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(consumerGroup),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer client.CloseAllowingRebalance()

	ctxConsume, consumerCancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer consumerCancel()

	ctxBatch, cancelBatch := context.WithCancel(context.Background())
	defer cancelBatch()
	go func() {
		<-ctxConsume.Done()
		time.Sleep(shutdownGrace)
		cancelBatch()
	}()

	b := consumer.Backoff{Initial: storeRetryInitial, Max: storeRetryMax}
	for {
		fetches := client.PollFetches(ctxConsume)
		if err := fetches.Err0(); errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) {
			slog.Info("shutdown requested")
			break
		}

		fetches.EachError(func(t string, p int32, err error) {
			slog.Error("fetch failed", "topic", t, "partition", p, "error", err)
		})

		recs, errProcess := consumer.ProcessPartitions(ctxBatch, eventStore, b, fetches.Records())

		var errCommit error
		if len(recs) > 0 {
			ctxCommit, commitCancel := context.WithTimeout(context.Background(), commitTimeout)
			errCommit = client.CommitRecords(ctxCommit, recs...)
			commitCancel()
		}

		client.AllowRebalance()

		if errCommit != nil {
			return fmt.Errorf("commit: %w", errCommit)
		}

		if errProcess != nil {
			return fmt.Errorf("process batch: %w", errProcess)
		}
	}

	return nil
}

func main() {
	if err := run(); err != nil {
		slog.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}
