# Design: `port-postgres-async-coordination`

## Architecture

### 1. `EventNotification` (`EventNotification.scala`)
- Immutable value carrying `streamId: StreamId`, `streamType: Maybe[StreamType]`,
  `lastGlobalPosition: GlobalPosition`, and `eventCount: BatchSize`.
- Semantic 4-field JSON format matching `append_events` PL/pgSQL `jsonb_build_object` and MoonBit
  `v0.5.0`: `stream_id` (required string), `stream_type` (optional or `null` string),
  `last_seq_id` (positive signed 64-bit integer), `event_count` (positive signed 32-bit integer).
  Because PostgreSQL `jsonb::text` reorders keys and inserts spaces, parity is semantic on the 4
  fields rather than raw JSON string byte equality.
- Strict parser (`EventNotification.parseJson`) enforces strict RFC 8259 numeric syntax before
  decoding (rejecting leading zeros such as `01`, signs, decimals, and overflows past signed 64-bit
  or 32-bit bounds) and produces typed `EventNotificationError` variants (`InvalidJson`,
  `ExpectedJsonObject`, `MissingField`, `InvalidFieldType`, `InvalidStreamId`, `InvalidStreamType`,
  `InvalidGlobalPosition`, `InvalidEventCount`).
- Channel names reuse the validated, quoted, case-preserving `PgChannelName` (1..63 ASCII bytes).

### 2. `SequenceGapTracker` and `GapAwareCatchUp` (`SequenceGapTracker.scala`, `GapAwareCatchUp.scala`)
- `PgXid8` (unsigned 64-bit `Long` compared with `java.lang.Long.compareUnsigned`, rejecting `0`,
  non-digits, signs, whitespace, and overflow past `2^64 - 1`).
- `PgTxSnapshot(xmin: PgXid8, xmax: PgXid8)` enforcing `xmin <= xmax` (unsigned), with
  `provesCompleted(fenceXid: PgXid8): Boolean = xmin >= fenceXid` (unsigned).
- **Critical MVCC safety invariant (fresh reader XID fence)**:
  In PostgreSQL, `pg_snapshot_xmax(pg_current_snapshot())` returns `latestCompletedXid + 1`, NOT
  `nextXid`. If Writer B obtains XID 732, Writer A obtains XID 733 and allocates `seq_id = 1`, and
  Writer B then allocates and commits `seq_id = 2`, a reader observing `seq_id = 2` sees
  `xmin = 733, xmax = 733` while Writer A (XID 733) is STILL OPEN. Checking `xmin >= observedXmax`
  immediately evaluates `733 >= 733` (`true`) and permanently skips `seq_id = 1` before Writer A
  commits.
  To eliminate this data-loss race completely:
  1. Writers preserve `PERFORM pg_current_xact_id()` BEFORE `BIGSERIAL` (`CACHE 1`) sequence
     allocation inside `append_events`.
  2. When `GapAwareCatchUp` first observes a gap (seeing `seq_id > expectedNext`), it reserves a
     fresh reader fence XID `fenceXid = SELECT pg_current_xact_id()::text` AFTER observing the gap.
     Because any writer that already allocated the missing `seq_id` necessarily acquired its XID
     before allocating the sequence value, `writerXid < fenceXid` holds unconditionally (for
     example, `733 < 734`).
  3. `SequenceGapTracker` stores `PendingGap(missingFrom, observedAt, fenceXid)` and advances past
     the gap ONLY once a subsequent snapshot satisfies `snapshot.provesCompleted(fenceXid)`
     (`pg_snapshot_xmin >= fenceXid`), which proves every transaction with `xid < fenceXid` has
     committed or rolled back.
- `SequenceGapTracker` pure state machine rules matching `moonrockz/eventing` `v0.5.0`:
  - Tracks one pending gap and a durable checkpoint (`lastCheckpoint: Maybe[GlobalPosition]`).
  - `policy: GapPolicy` (`stallWarningThreshold` changes status to `WaitingForActiveWriters` only
    and never skips a gap; `maxGapSpan` caps fetched rows).
  - Takes explicit `now: Timestamp` input (never reads wall-clock internally).
  - Stops cleanly at `Long.MaxValue`, clamps backwards elapsed time (`now < observedAt`) to `0`,
    and ignores rows with `seq_id <= checkpoint`.
  - Pure `advance(batch, snapshot, fenceXidOpt, now)` delivers any contiguous prefix starting at
    `expectedNext` immediately, opens or holds `PendingGap`, or advances past a proven-permanent
    gap once `snapshot.provesCompleted(pendingGap.fenceXid)` is true.
- `GapAwareCatchUp[E]`:
  - Executes the single MVCC-consistent CTE query (`WITH snap AS (SELECT pg_snapshot_xmin(pg_current_snapshot())::text, pg_snapshot_xmax(pg_current_snapshot())::text), batch AS (...) SELECT snap.*, b.* FROM snap LEFT JOIN batch b ON TRUE ORDER BY b.seq_id ASC`)
    so `snapshot` and `batch` come from the exact same PostgreSQL snapshot.
  - Always queries across ALL streams unfiltered (so events from other stream types never look like
    false gaps) and filters by `streamType` only when decoding/delivering to `ProjectionHandler[E]`.
  - Serializes `load -> read -> (optional fence XID query) -> handle -> save -> tracker publication`
    via a `FifoGate` and Kyo `AtomicRef` holding immutable `SequenceGapTracker` (zero `var`).
  - Documents at-least-once semantics if `CheckpointStore.save` fails after handler execution
    (callers use idempotent handlers or commit handler effects and checkpoint atomically via `PgTx`).
  - Notification wake-up, polling fallback, and shutdown orchestration remain caller-driven on top
    of `PgNotificationListener` and `GapAwareCatchUp`.

### 3. Dedicated-Connection `PgNotificationListener` (`PgNotificationListener.scala`)
- Uses `kyo.internal.postgres.PostgresConnection.connect(...)` directly (public in
  `kyo-sql-postgres` `1.0.0-RC7` on JVM, Scala.js/Node.js, and Linux Scala Native) with
  `socketTimeout = Duration.Infinity`, zero pool slot consumption, and exact
  `backendPid: Int = conn.processId`.
- Raw `PostgresConnection` has no background reader fiber, and its internal statement-exchange
  notification queue caps at 128 frames (silently discarding overflow frames during `LISTEN`).
  Therefore:
  1. Notifications are defined as wake-up hints backed by a catch-up read after subscription and
     periodic reconciliation (matching PostgreSQL's `LISTEN`/`NOTIFY` operational contract).
  2. During `connect(connection, channel)`, socket acquisition is bracketed before `LISTEN` so
     external cancellation or `LISTEN` failure closes the socket cleanly before returning.
  3. After `conn.simpleExecute(s"LISTEN ${channel.quoted}")` succeeds, the listener drains any
     buffered frames from `conn.notifications` into an internal unbounded/backpressured event
     channel (`enum ListenerEvent { case Frame(payload: String); case Failed(err: PgListenerError); case Closed }`),
     then starts a supervised background pump fiber calling `conn.receive` in a loop.
  4. The pump maps raw `ErrorResponse` or transport failures into `ListenerEvent.Failed(err)`,
     publishes that event to the channel BEFORE terminating, and closes the socket on exit.
- `nextNotification(timeout: Maybe[DurationMillis] = Maybe.empty)`:
  - Guards single concurrent waiter via `AtomicBoolean.compareAndSet(false, true)` -> fails with
    `PgListenerError.ConcurrentWait` if a wait is already active.
  - Keeps timeout off the wire reader and arbitrates timeout and dequeue through a single
    non-consuming waiter race (checking a pending buffer or racing a fiber-cancelled dequeue so a
    losing waiter never consumes a frame and a pump `Failed` event wakes the waiter immediately
    instead of stalling under Kyo's first-success `Async.race`).
  - Validates JSON payload via `EventNotification.parseJson`, surfacing malformed payloads as typed
    `PgListenerError.InvalidPayload` while keeping the listener usable for subsequent waits.
- `close`: idempotent, uninterruptible, marks closed, publishes `ListenerEvent.Closed`, closes the
  raw socket (waking a blocked `conn.receive` on JVM, Node.js, and Linux Native), and awaits pump
  teardown.
- `scoped(connection, channel)`: `Scope.acquireRelease(connect(...))(_.close)`.

### 4. Dedicated-Session `PgLeaderCoordinator` and `PgLeaderLease` (`PgLeaderCoordinator.scala`)
- `PgLeaderCoordinator(connection)`:
  - `tryAcquire(lockKey)` / `tryAcquireForProjection(schema, projection)`: brackets dedicated
    `PostgresConnection.connect(...)` (never pooled) until lease ownership transfers, and executes
    `SELECT pg_try_advisory_lock('${lockKey.toLong}'::bigint)` (quoting the signed 64-bit decimal
    literal so `Long.MinValue` `-9223372036854775808` never triggers PostgreSQL `22003`).
  - If PostgreSQL returns `false`, terminates/closes the temporary connection and returns
    `LeaseAcquisition.AlreadyHeld`.
  - If PostgreSQL returns `true`, transfers ownership into `LeaseAcquisition.Acquired(PgLeaderLease)`
    with `backendPid = conn.processId` and `lockKey`.
- `PgLeaderLease`:
  - `verifyHeld`: if already released returns `false`; otherwise probes the live dedicated session
    with `SELECT 1` (and checks session liveness), returning `false` cleanly after marking released
    and closing transport if the backend was terminated (`pg_terminate_backend`).
  - `release`: atomically claims release (`releasedFlag.compareAndSet(false, true)` -> fails with
    `PgCoordinatorError.LeaseAlreadyReleased` if already released), runs
    `SELECT pg_advisory_unlock('${lockKey.toLong}'::bigint)`, verifies the returned Boolean is
    `true` (surfacing a typed error if unlock returned `false`), and calls `conn.terminate` /
    `conn.close` uninterruptibly (guaranteeing first-attempt handoff to a standby after `release`
    returns).
  - `close`: idempotent, uninterruptible, marks `releasedFlag = true`, interrupts any stalled lease
    I/O immediately (never waiting behind the lease gate), and drops the raw socket (`conn.close`)
    without sending `pg_advisory_unlock` so PostgreSQL tears down the dead session and frees the
    advisory lock (standby handoff after raw disconnect is bounded-retry until PostgreSQL exits the
    backend).

## Decisions

- **Fresh reader XID fence (`pg_current_xact_id()`) for permanent gap proof (`Call`)**: Fixes the
  empirically reproduced PostgreSQL MVCC bug in `moonrockz/eventing` `v0.5.0` where
  `xmin >= observedXmax` could permanently skip an uncommitted lower-sequence writer whose XID was
  higher than a faster committed writer.
- **Direct `PostgresConnection.connect` with unified pump event queue (`Call`)**: Empirically
  verified public on `kyo-sql-postgres` `1.0.0-RC7` across JVM, Node.js, and Linux Native (`epoll`;
  macOS Native blocked upstream by RC7 `KqueueBindingsImpl`). Publishing `Frame | Failed | Closed`
  onto one queue eliminates Kyo `Async.race` failure-hang hazards and keeps timeouts off the wire
  reader.
- **Quoted signed 64-bit `bigint` literals for advisory locks (`Call`)**: Avoids PostgreSQL `22003`
  on unquoted `-9223372036854775808::bigint`.
- **Unsigned 64-bit `PgXid8` comparison (`Call`)**: Wraps `Long` using
  `java.lang.Long.compareUnsigned` and `java.lang.Long.toUnsignedString` with overflow-checked
  decimal parsing across all three Scala targets.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Gap completion proof | `pg_snapshot_xmin >= observed_xmax` | Fresh reader fence `fenceXid = pg_current_xact_id()` reserved after gap detection; permanent skip requires `pg_snapshot_xmin >= fenceXid` | `Call` — fixes empirically reproduced reversed-XID permanent skip bug on PostgreSQL 16 and 18 |
| Dedicated connection handle | `@moonpostgres.PgConn` | `kyo.internal.postgres.PostgresConnection` (`kyo-sql-postgres` `1.0.0-RC7`; live TCP verified on JVM, Node.js, and Linux Native) | `Owner` (2026-12-11) — Kyo SQL driver across Scala targets |
| `LISTEN` overflow behavior | Assumes lossless buffering on `@moonpostgres` | Defines notifications as wake-up hints backed by post-`LISTEN` catch-up read and polling reconciliation | `Call` — RC7 `PostgresConnection` statement-exchange notification queue caps at 128 frames |
| Disconnect handoff timing | Tests immediate standby acquisition after close | First-attempt handoff guaranteed after checked `release`; raw disconnect handoff is bounded-retry until PostgreSQL exits the backend | `Call` — matches PostgreSQL TCP teardown scheduling |
| Unsigned 64-bit `xid8` | MoonBit `UInt64` | `PgXid8` wrapper over `Long` with unsigned 64-bit comparison | `Call` — idiomatic Scala 3 cross-platform unsigned arithmetic |
| Tracker state in `GapAwareCatchUp` | Mutable struct fields | `kyo.AtomicRef` + `FifoGate` holding immutable `SequenceGapTracker` | `Call` — `CODING_STANDARDS.md` zero-`var` rule |
