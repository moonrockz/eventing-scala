# Proposal: Port `postgres-async-coordination` to `eventing-postgres`

## Why

Production PostgreSQL event sourcing requires three async coordination primitives beyond basic
append/read: (1) dedicated-connection `LISTEN`/`NOTIFY` wake-ups isolated from query pools, (2)
sequence-gap-aware catch-up watermark tracking (`SequenceGapTracker` + `GapAwareCatchUp`) that never
skips uncommitted out-of-order `BIGSERIAL` commits using `pg_snapshot_xmin`/`pg_snapshot_xmax`, and
(3) dedicated-session PostgreSQL advisory lock leader election (`PgLeaderCoordinator` /
`PgLeaderLease`).

## What Changes

- Implement pure `EventNotification.scala` (`EventNotification`, `EventNotificationError`, exact
  JSON serialization & parsing for `{"stream_id","stream_type","last_seq_id","event_count"}`).
- Implement pure `SequenceGapTracker.scala` (`PgXid8` unsigned 64-bit transaction IDs,
  `PgTxSnapshot`, `PgSnapshotError`, `PendingGap`, `SkippedGap`, `CatchUpStatus`, `GapStepResult`,
  `SequenceGapTracker` state machine).
- Implement `PgNotificationListener.scala` (`NotificationPollResult`: `Received | TimedOut | Closed`,
  `PgListenerError`, dedicated `PostgresConnection` outside `PgPool` executing `LISTEN "<channel>"`
  before `connect` returns, exposing `backendPid`, enforcing single-waiter `ConcurrentWait`, clean
  timeout via Kyo `Async.timeout`, concurrent `close`, and interruption cleanup).
- Implement `GapAwareCatchUp.scala` (`GapCatchUpSummary`, MVCC-consistent single-query
  `readAllWithSnapshot` fetching `pg_snapshot_xmin(pg_current_snapshot())::text` and
  `pg_snapshot_xmax(pg_current_snapshot())::text` alongside events, `catchUpOnce`, `catchUpAll`).
- Implement `PgLeaderCoordinator.scala` (`PgCoordinatorError`, `LeaseAcquisition`, `PgLeaderLease`
  with dedicated `PostgresConnection` outside `PgPool`, `backendPid`, `verifyHeld`, `release`,
  `close`, `isReleased`, `PgLeaderCoordinator.tryAcquire` / `tryAcquireForProjection`).

## Capabilities

### New Capabilities

- `postgres-async-coordination`: Dedicated `LISTEN`/`NOTIFY` listener, MVCC sequence-gap-aware
  catch-up watermark tracking, and dedicated-session advisory lock leader coordination.

## Impact

- Pure `EventNotification` and `SequenceGapTracker` unit + property-law suites run on all 3 targets
  without Docker; live PostgreSQL acceptance scenarios are verified in Change 5
  (`port-postgres-conformance-testing`).
