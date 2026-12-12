# Design: `port-postgres-async-coordination`

## Architecture

### 1. `EventNotification` (`EventNotification.scala`)
- Immutable value carrying `streamId: StreamId`, `streamType: Maybe[StreamType]`,
  `lastGlobalPosition: GlobalPosition`, `eventCount: BatchSize`.
- Exact compact JSON format matching `append_events` PL/pgSQL `jsonb_build_object` and MoonBit
  `v0.5.0`: `{"stream_id":...,"stream_type":...,"last_seq_id":...,"event_count":...}`.
- Strict parser (`EventNotification.parseJson`) with exact 64-bit integer parsing and typed
  `EventNotificationError` variants (`InvalidJson`, `ExpectedJsonObject`, `MissingField`,
  `InvalidFieldType`, `InvalidStreamId`, `InvalidStreamType`, `InvalidGlobalPosition`,
  `InvalidEventCount`).

### 2. `SequenceGapTracker` & `GapAwareCatchUp` (`SequenceGapTracker.scala`, `GapAwareCatchUp.scala`)
- `PgXid8` (unsigned 64-bit `Long` compared with `java.lang.Long.compareUnsigned`, rejecting `0`,
  non-digits, signs, whitespace, and overflow past `2^64 - 1`).
- `PgTxSnapshot(xmin: PgXid8, xmax: PgXid8)` enforcing `xmin <= xmax` (unsigned), with
  `provesCompleted(observedXmax) = xmin >= observedXmax`.
- `SequenceGapTracker(clock, policy, lastCheckpoint)`: pure immutable state machine mirroring
  `moonrockz/eventing` `v0.5.0` `sql/gap_tracker.mbt`:
  - `advance(batch, snapshot)` inspects `now <- clock.now`, delivers any contiguous prefix starting
    at `expectedNext` immediately, tracks `PendingGap(missingFrom, observedAt, observedXmax)` when
    the first unread event jumps ahead of `expectedNext`, reports `HoldingGap` or
    `WaitingForActiveWriters` (once `now - observedAt >= stallWarningThreshold`) while
    `!snapshot.provesCompleted(pendingGap.observedXmax)`, and advances past a permanent gap ONLY
    once `snapshot.provesCompleted(pendingGap.observedXmax)` is true!
- `GapAwareCatchUp[E]`:
  - Executes the single MVCC-consistent CTE query (`WITH snap AS (SELECT pg_snapshot_xmin(pg_current_snapshot())::text, pg_snapshot_xmax(pg_current_snapshot())::text), batch AS (...) SELECT snap.*, b.* FROM snap LEFT JOIN batch b ON TRUE ORDER BY b.seq_id ASC`)
    so `snapshot` and `batch` come from the **exact same MVCC snapshot**!
  - Always queries across ALL streams unfiltered (so events from other stream types never look like
    false gaps!), filters by `streamType` only when decoding/delivering to `ProjectionHandler[E]`,
    and saves the resulting checkpoint watermark to `CheckpointStore`.
  - Uses Kyo `AtomicRef` for immutable tracker state inside `GapAwareCatchUp` (zero `var`).

### 3. Dedicated-Connection `PgNotificationListener` (`PgNotificationListener.scala`)
- Uses `kyo.internal.postgres.PostgresConnection.connect(...)` directly (public in
  `kyo-sql-postgres` `1.0.0-RC7` on JVM, Scala.js, and Scala Native) with
  `socketTimeout = Duration.Infinity`, zero pool slot consumption, and exact
  `backendPid: Int = conn.processId`!
- During `connect(connection, channel)`:
  1. Opens dedicated `PostgresConnection`.
  2. Executes `conn.simpleExecute(s"LISTEN ${channel.quoted}")` BEFORE returning (guaranteeing the
     channel subscription is active on PostgreSQL before any subsequent `append`!).
  3. Starts a supervised pump fiber reading `conn.receive` into a bounded Kyo `Channel` (draining
     any `NotificationResponse` messages buffered in `conn.notifications` during `LISTEN` first!),
     recording transport/server failure into `pumpCauseRef` and closing the channel on exit.
- `nextNotification(timeout: Maybe[DurationMillis] = Maybe.empty)`:
  - Guards single concurrent waiter via `AtomicBoolean.compareAndSet(false, true)` -> fails with
    `PgListenerError.ConcurrentWait` if a wait is already active.
  - Races `incoming.take` against `closeSignal.get` (and optional `Async.sleep(timeout)`), returning
    `NotificationPollResult.Received(eventNotification)`, `TimedOut`, or `Closed`.
  - Validates JSON payload via `EventNotification.parseJson`, failing with
    `PgListenerError.InvalidPayload` on malformed payloads.
- `close`: idempotent, uninterruptible, completes `closeSignal`, interrupts pump fiber, calls
  `conn.terminate` / `conn.close`, ensuring prompt socket teardown even while `nextNotification` is
  blocked.
- `scoped(connection, channel)`: `Scope.acquireRelease(connect(...))(_.close)`.

### 4. Dedicated-Session `PgLeaderCoordinator` & `PgLeaderLease` (`PgLeaderCoordinator.scala`)
- `PgLeaderCoordinator(connection)`:
  - `tryAcquire(lockKey)` / `tryAcquireForProjection(schema, projection)`: opens a dedicated
    `PostgresConnection.connect(...)` (never pooled!), executes
    `SELECT pg_try_advisory_lock($1::bigint)` (or `simpleQuery(s"SELECT pg_try_advisory_lock(${lockKey.toLong}::bigint)")`).
  - If PostgreSQL returns `false`, immediately terminates/closes the temporary connection and
    returns `LeaseAcquisition.AlreadyHeld`.
  - If PostgreSQL returns `true`, returns `LeaseAcquisition.Acquired(PgLeaderLease)` owning that
    dedicated connection with `backendPid = conn.processId` and `lockKey`.
- `PgLeaderLease`:
  - Serializes `verifyHeld`, `release`, and `close` via a strict `FifoGate` / atomic state flag
    (`releasedFlag: AtomicBoolean`).
  - `verifyHeld`: if already released returns `false`; otherwise probes the live dedicated session
    with `SELECT 1` (or checks `pg_locks` for `(pid = pg_backend_pid(), advisory, granted)`), and if
    the connection was terminated (e.g., `pg_terminate_backend`) marks `releasedFlag = true`, closes
    transport, and returns `false` (never raises!).
  - `release`: atomically claims release (`releasedFlag.compareAndSet(false, true)` -> fails with
    `PgCoordinatorError.LeaseAlreadyReleased` if already released), runs
    `SELECT pg_advisory_unlock(${lockKey.toLong}::bigint)` and `conn.terminate` / `conn.close`
    uninterruptibly.
  - `close`: idempotent, uninterruptible, marks `releasedFlag = true` and drops the dedicated
    transport (`conn.close`) WITHOUT sending `pg_advisory_unlock` so PostgreSQL automatically
    releases the session advisory lock.

## Decisions

- **Direct `PostgresConnection.connect` for dedicated listener & leader sessions (`Call`)**:
  Empirically verified public on `kyo-sql-postgres` `1.0.0-RC7` across JVM, Scala.js, and Scala
  Native. Gives exact `backendPid = conn.processId`, synchronous `LISTEN` completion before
  `connect` returns (zero startup race), raw socket drop (`conn.close`) vs graceful unlock +
  terminate, and zero pool slot usage.
- **Unsigned 64-bit `PgXid8` comparison (`Call`)**: Scala has no built-in unsigned `UInt64`, so
  `PgXid8` wraps `Long` (64-bit bit pattern) and uses `java.lang.Long.compareUnsigned` +
  `java.lang.Long.toUnsignedString` + custom overflow-checked decimal parser across JVM, Scala.js,
  and Scala Native.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Dedicated connection handle | `@moonpostgres.PgConn` | `kyo.internal.postgres.PostgresConnection` (`kyo-sql-postgres` `1.0.0-RC7`) | `Owner` (2026-12-11) — Kyo SQL driver across all 3 Scala targets |
| Unsigned 64-bit `xid8` | MoonBit `UInt64` | `PgXid8` opaque/private wrapper over `Long` using unsigned 64-bit comparisons (`java.lang.Long.compareUnsigned`) | `Call` — idiomatic Scala 3 cross-platform unsigned 64-bit arithmetic |
| Mutable tracker state in `GapAwareCatchUp` | Mutable struct fields | `kyo.AtomicRef` holding immutable `SequenceGapTracker` | `Call` — `CODING_STANDARDS.md` zero-`var` rule |
| Scoped lifecycle helpers | Manual `defer close()` | Both explicit `connect`/`close` and Kyo `Scope.acquireRelease` `scoped` constructors | `Call` — idiomatic Kyo resource safety |
