# Proposal: Port `postgres-async-coordination` to `eventing-postgres`

## Why

Porting `postgres-async-coordination` from `moonrockz/eventing` `v0.5.0`
(`1b9a565a75929469951b1a0e41ad7e5273023b37`) adds three production PostgreSQL async coordination
primitives on top of `eventing-postgres`: (1) dedicated-connection `LISTEN`/`NOTIFY` wake-ups
isolated from query pools, (2) sequence-gap-aware catch-up watermark tracking (`SequenceGapTracker`
and `GapAwareCatchUp`) that never skips uncommitted out-of-order `BIGSERIAL` commits even when
writer XID order is reversed relative to sequence order (using a fresh reader XID fence
`pg_current_xact_id()` compared against `pg_snapshot_xmin`), and (3) dedicated-session PostgreSQL
advisory lock leader election (`PgLeaderCoordinator` and `PgLeaderLease`).

## What Changes

- Implement pure `EventNotification.scala` (`EventNotification`, `EventNotificationError`, semantic
  4-field JSON serialization and strict RFC 8259 parsing for `stream_id`, optional/null
  `stream_type`, positive signed 64-bit `last_seq_id`, and positive signed 32-bit `event_count`,
  rejecting malformed leading-zero numbers such as `01`).
- Implement pure `SequenceGapTracker.scala` (`PgXid8` unsigned 64-bit transaction IDs,
  `PgTxSnapshot`, `PgSnapshotError`, `PendingGap`, `SkippedGap`, `CatchUpStatus`, `GapStepResult`,
  and pure immutable `SequenceGapTracker` state machine enforcing the fresh reader XID fence
  `pg_snapshot_xmin >= fenceXid`, `Long.MaxValue` guard, backwards elapsed-time clamping, and
  explicit `now` timestamps).
- Implement `PgNotificationListener.scala` (`NotificationPollResult`: `Received | TimedOut | Closed`,
  `PgListenerError`, dedicated `PostgresConnection` outside `PgPool` bracketed before `LISTEN`,
  exposing `backendPid`, background `conn.receive` pump publishing framed notifications and pump
  failures into a unified queue, single-waiter `ConcurrentWait`, timeout arbitrated off the wire
  reader, and concurrent uninterruptible `close`).
- Implement `GapAwareCatchUp.scala` (`GapCatchUpSummary`, MVCC-consistent single-query
  `readAllWithSnapshot`, fresh reader XID fence allocation via `SELECT pg_current_xact_id()::text`
  on gap detection, serialized `load -> read -> handle -> save -> tracker` execution, `catchUpOnce`,
  and `catchUpAll`).
- Implement `PgLeaderCoordinator.scala` (`PgCoordinatorError`, `LeaseAcquisition`, `PgLeaderLease`
  with dedicated `PostgresConnection` outside `PgPool`, parameter-bound or quoted signed 64-bit
  `bigint` advisory lock keys supporting `Long.MinValue`, `backendPid`, `verifyHeld`, explicit
  checked `release`, crash-simulating `close` interrupting stalled I/O, and `isReleased`).

## Out of Scope

- Schema DDL, pool lifecycle, and configuration types (covered in `port-postgres-schema-and-config`).
- Durable `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore` (covered in
  `port-postgres-event-store`).
- Transactional inline projection hooks and `PgTx` (covered in `port-postgres-inline-projections`).
- Docker-backed real-PostgreSQL acceptance suites (covered in `port-postgres-conformance-testing`).

## Capabilities

### New Capabilities

- `postgres-async-coordination`: Dedicated `LISTEN`/`NOTIFY` listener, MVCC sequence-gap-aware
  catch-up watermark tracking with reader XID fence proof, and dedicated-session advisory lock
  leader coordination.

## Impact

- Pure `EventNotification` and `SequenceGapTracker` unit and property-law suites run on JVM,
  Scala.js, and Scala Native without Docker; all 4 leader coordination and 5 listen/gap acceptance
  scenarios are verified against real PostgreSQL in Change 5 (`port-postgres-conformance-testing`).
- Zero changes to `eventing-core`.
