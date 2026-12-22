# 0007. Consumer dead-letter topic

## Status

Accepted. Refines ADR 0004 and ADR 0005.

## Context

The consumer logs and skips records that do not decode, break the event
rules or are rejected by the database. Their offsets are committed, so the
event is lost: the log says why it failed but does not keep it.

## Decision

- A skipped record is first published to the topic `events-dlq`. It counts
  as processed only after Kafka acknowledges that publish (`acks=all`), so
  its offset is never committed before.
- A failed publish is retried without limit, with the backoff and the
  shutdown grace period used for the store (ADR 0004, ADR 0006).
- The dead-letter record keeps the original key, value and headers unchanged
  and adds `dlq.source.topic`, `dlq.source.partition`, `dlq.source.offset`,
  `dlq.reason` (`invalid_json`, `invalid_event` or `database_rejected`) and
  `dlq.error` (the error text).
- `events-dlq` is provisioned explicitly (ADR 0003) and accepts larger
  messages than `events`, so the added headers cannot make a record too
  large to publish.

## Alternatives considered

- Skip after a limited number of publish attempts: with only `events-dlq`
  unavailable, every bad record is lost while the consumer looks healthy.
- Commit before publishing: a crash between the two loses the record.
- JSON envelope with the record and the error: a value that is not valid
  UTF-8 is altered or needs encoding, and reprocessing has to unwrap it.

## Consequences

- With `events-dlq` unavailable, one bad record blocks the consumer.
- A crash between the publish and the commit leaves copies in `events-dlq`;
  the source topic, partition and offset identify them.
- Nothing reads `events-dlq` yet: it needs an alert, and `retention.ms`
  bounds the time to act on a record.
