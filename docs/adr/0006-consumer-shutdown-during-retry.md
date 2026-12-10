# 0006. Consumer shutdown during a retry

## Status

Proposed. Refines ADR 0004.

## Context

ADR 0004 finishes the current batch on shutdown and blocks the consumer
while it retries a transient error. With the database down, finishing the
batch has no bound: the signal has no effect until the database returns or
the orchestrator kills the process (`SIGKILL` after its stop timeout, 10 s
by default in Docker and 30 s in Kubernetes). A killed consumer commits
nothing and does not leave the group, so its partitions wait for the
session timeout before another member takes them.

## Decision

- After the shutdown signal, the current batch keeps running, retries
  included, for a fixed grace period.
- If the grace period ends first, the consumer stops retrying, commits the
  records processed before the failing one and closes as in ADR 0004.
- The failing record is not committed; it is read again after a restart.
- The grace period plus the commit deadline fit within the stop timeout of
  the environment that runs the consumer.

## Alternatives considered

- Retry until the database returns: shutdown and deploys hang during an
  outage, and the orchestrator's `SIGKILL` leaves the partitions assigned
  until the session timeout.
- Cancel the batch on the signal: every normal shutdown also aborts healthy
  inserts and reprocesses the rest of the batch, against ADR 0004.

## Consequences

- A shutdown can take up to the grace period plus the commit deadline.
- An insert in flight when the grace period ends is cancelled; it may have
  succeeded in the database and is reprocessed as a duplicate (ADR 0002).
