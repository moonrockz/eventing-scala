# postgres-async-coordination Specification

## Purpose

Defines the PostgreSQL async projection wake-up and coordination primitives: dedicated-connection
`LISTEN`/`NOTIFY` listening, sequence-gap-aware catch-up watermark tracking with reader XID fence
proof, and dedicated-session PostgreSQL advisory lock leader coordination. Ported from
`postgres-async-coordination` of `moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Dedicated-connection LISTEN and NOTIFY isolation
When a notification listener subscribes to a validated `PgChannelName`, the system SHALL open and own a dedicated PostgreSQL connection that is never shared with or multiplexed against regular query or pool connections, SHALL execute `LISTEN` before returning, and SHALL deliver transactional `pg_notify` wake-up hints emitted on committed appends as typed `EventNotification` values (paired with post-subscription catch-up and periodic reconciliation).

#### Scenario: Committed append wakes dedicated listener without losing frames
- **WHEN** a `PgNotificationListener` listens on a dedicated connection while concurrent queries execute on `PgPool` and an `append` commits on stream `"account-42"`
- **THEN** the listener's `backendPid` is distinct from pooled query connections and the listener receives the typed `EventNotification` carrying `streamId`, optional `streamType`, `lastGlobalPosition`, and `eventCount`

#### Scenario: Rolled-back append emits no notification
- **WHEN** an `append` transaction rolls back due to an optimistic concurrency conflict, failed inline projection, or rolled-back `withTransaction`
- **THEN** PostgreSQL discards the transactional `pg_notify` and the dedicated listener receives no notification

### Requirement: Clean cancellation and timeout on notification listening
When a caller awaits `nextNotification` with a timeout or closes or cancels the listener during shutdown, the listener SHALL terminate cleanly without hanging on the PostgreSQL socket, SHALL reject concurrent waiters with `PgListenerError.ConcurrentWait`, SHALL surface malformed payloads as typed `InvalidPayload` without breaking subsequent waits, and SHALL report outcomes via `Received`, `TimedOut`, or `Closed`.

#### Scenario: Idle listener returns TimedOut when no append occurs
- **WHEN** `nextNotification` waits with a finite `DurationMillis` timeout and no events are appended before the timeout expires
- **THEN** `nextNotification` returns `NotificationPollResult.TimedOut` cleanly without consuming a subsequent frame and leaves the dedicated connection usable for subsequent waits

#### Scenario: Closing or cancelling the listener exits promptly
- **WHEN** a caller closes or cancels an active `PgNotificationListener` while it awaits `nextNotification`
- **THEN** the wait unblocks promptly, returns `NotificationPollResult.Closed` (on close) or cancels cleanly, and releases the dedicated connection

### Requirement: Sequence-gap-aware catch-up watermark tracking
When an async checkpointed projection catches up over `readAll` and observes a gap in `BIGSERIAL` `seq_id` values, the system SHALL deliver only the contiguous prefix immediately and SHALL retain the checkpoint before the gap until either the missing `seq_id` commits or a later snapshot proves `pg_snapshot_xmin >= fenceXid` (where `fenceXid` is a fresh `pg_current_xact_id()` reserved after gap detection); a timer alone SHALL NOT skip an unresolved gap.

#### Scenario: Out-of-order concurrent commit is not skipped
- **WHEN** transaction B commits `seq_id = 11` before transaction A commits `seq_id = 10` (including when writer A has a higher XID than writer B), and `GapAwareCatchUp` reads while `10` is still uncommitted
- **THEN** the runner reserves a fresh reader `fenceXid`, holds the checkpoint at `9` while `pg_snapshot_xmin < fenceXid`, and once transaction A commits `seq_id = 10`, delivers `10` then `11` in strict `GlobalPosition` order and advances the checkpoint to `11`

#### Scenario: Slow writer exceeding stall warning threshold is still delivered in order
- **WHEN** transaction A holds an open transaction after allocating `seq_id = 10` for longer than `GapPolicy.stallWarningThreshold` while transaction B commits `seq_id = 11`
- **THEN** catch-up reports `CatchUpStatus.WaitingForActiveWriters`, continues holding the checkpoint at `9` while `pg_snapshot_xmin < fenceXid`, and delivers `10` then `11` in strict order once transaction A commits

#### Scenario: Permanent gap from rolled-back transaction advances after snapshot completion proof
- **WHEN** transaction A acquires an `xid8` and `seq_id = 10` and rolls back while transaction B commits `seq_id = 11`, and a subsequent snapshot proves `pg_snapshot_xmin >= fenceXid`
- **THEN** the runner confirms no older writer remains active, reports `CatchUpStatus.AdvancedPastPermanentGap`, delivers `11`, and advances the checkpoint to `11`

### Requirement: Dedicated-session advisory lock leader coordination
The system SHALL provide a PostgreSQL advisory lock leader coordinator (`PgLeaderCoordinator`) backed by a dedicated session connection (never returned to a query pool while held) using `pg_try_advisory_lock` and `pg_advisory_unlock` keyed by any signed 64-bit `AdvisoryLockKey` (including `Long.MinValue`), returning a typestate `PgLeaderLease` only to the active leader.

#### Scenario: Only one node acquires leadership for an AdvisoryLockKey
- **WHEN** two `PgLeaderCoordinator` instances attempt to acquire the same `AdvisoryLockKey` concurrently against PostgreSQL
- **THEN** exactly one receives `LeaseAcquisition.Acquired(lease)` on a dedicated `backendPid` and the other receives `LeaseAcquisition.AlreadyHeld`

#### Scenario: Standby acquires leadership after leader release or disconnect
- **WHEN** the active leader releases its `PgLeaderLease` (or its dedicated session closes or is terminated by `pg_terminate_backend`)
- **THEN** PostgreSQL releases the session advisory lock, `verifyHeld` reports `false`, repeated `release` fails with `PgCoordinatorError.LeaseAlreadyReleased`, and a standby coordinator acquires `LeaseAcquisition.Acquired` on first attempt after `release` or after bounded retry once PostgreSQL exits a disconnected backend
