# Design: `port-indexeddb-event-store`

## Context

Builds directly on `port-indexeddb-schema-and-config` (`modules/indexeddb-core` and
`modules/indexeddb`) to deliver the full `EventStore`, `CheckpointStore`, and `SnapshotStore`
implementations over the pure synchronous `IdbTxStep[A]` transaction program, relying on Change 1's
fail-closed open-time keyPath and index structural validation (`by_stream_version`, `by_event_id`,
`by_stream_type_pos`).

## Architecture

### Pure Cross-Target Engine (`modules/indexeddb-core`)

`IndexedDbEngine[B <: IdbBackend]` (`IndexedDbEngine.scala`) coordinates:
- `IndexedDbEventStore[B] extends EventStore`
- `IndexedDbCheckpointStore[B] extends CheckpointStore`
- `IndexedDbSnapshotStore[B] extends SnapshotStore`
- Lifecycle delegation (`isClosed: Boolean < Sync`, `closeReason: Maybe[IndexedDbCloseReason] < Sync`,
  `close: Unit < Sync`).

#### `append` Transaction State Machine and Exact Precedence

1. **Closed check (first, before every fast path)**:
   - Verify `!backend.isClosed`; otherwise abort with
     `EventStoreError.StorageError("IndexedDB store is closed")`.
2. **Intra-batch duplicate `EventId` check**:
   - Verify all `events.map(_.eventId)` are distinct; otherwise abort with
     `EventStoreError.DuplicateEventId(streamId, dupId)` without opening a transaction or reading
     the clock.
3. **Single `IdbTxMode.ReadWrite(config.durability)` transaction over `appendTxStores`**:
   - **Step 1 (head + tail batch)**:
     - `ReadCursor(eventsStoreName, Present(byStreamVersionIndex), Bound((sid, min), (sid, max)), Prev, Present(1))`
     - `ReadCursor(eventsStoreName, Absent, All, Prev, Present(1))`
   - **Step 2 (precondition, positional retry, `StreamType`, and empty-batch precedence)**:
     - Decode `actualVersion: Maybe[StreamVersion]`, `lastStreamPosition: Maybe[GlobalPosition]`,
       `existingType: Maybe[StreamType]`, and `maxGlobalPosition: Long` (`0L` if store is empty).
     - **Case A — `!expectedVersion.matches(actualVersion)`**:
       - Only a **non-empty** batch with `ExpectedVersion.NoStream` (`start = 1L`) or
         `ExpectedVersion.Exact(v)` (`start = v.toLong + 1L` when `v.toLong < Long.MaxValue`) where
         `actualVersion` is `Present(av)` and `events.length.toLong <= av.toLong - start + 1L`
         enters positional retry lookup (`ReadCursor` on `by_stream_version` over
         `[(sid, start) .. (sid, start + events.length - 1)]`).
       - Positional retry compares the ordered `EventId` sequence in the stored slice against
         `events.map(_.eventId)` (changed payload, metadata, `eventType`, and `schemaVersion` are
         ignored, matching pinned MoonBit `v0.5.0` `pkgs/eventing-indexeddb/core/store.mbt:506`).
       - If the ordered `EventId` slice matches: check `resolveStreamType(streamId, actualVersion,
         existingType, streamType)` (`EventStoreError.InvalidStream` if supplied `StreamType`
         conflicts with `existingType`). If compatible, return `IdbTxStep.Complete(
         AppendOutcome.IdempotentRetry(AppendResult(slice.last.streamVersion,
         slice.last.globalPosition, slice)))` — skipping clock sampling, inline projections, and
         commit notifications.
       - If the slice does not match (or batch is empty, `ExpectedVersion.StreamExists`,
         `Exact(Long.MaxValue)`, or slice out of bounds): return
         `IdbTxStep.Abort(EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion))`.
     - **Case B — `expectedVersion.matches(actualVersion)`**:
       - Validate `resolveStreamType(streamId, actualVersion, existingType, streamType)`:
         - Absent stream: adopt `streamType`.
         - Existing stream + `Maybe.empty`: retain `existingType`.
         - Existing stream + `Present(supplied)`: must equal `existingType`, otherwise
           `IdbTxStep.Abort(EventStoreError.InvalidStream(...))`.
       - If `events.isEmpty`: return `IdbTxStep.Complete(AppendOutcome.EmptyBatch(actualVersion,
         lastStreamPosition))` without writing records or calling clock/projections/notifications.
       - Otherwise proceed to Step 3 (note: at the current tip under `Any`, `StreamExists`, or
         matching `Exact(v)`, duplicates follow normal Step 3 `by_event_id` rejection).
   - **Step 3 (global `EventId` uniqueness pre-check & coordinate bounds)**:
     - Issue `GetByIndex(eventsStoreName, byEventIdIndex, Str(ev.eventId.value))` for every event
       in `events`. If any returns `Present(_)`, return
       `IdbTxStep.Abort(EventStoreError.DuplicateEventId(streamId, id))`.
     - Perform checked `Long.MaxValue` arithmetic for both `nextStreamVersion` and
       `nextGlobalPosition` across the batch; on overflow return
       `IdbTxStep.Abort(EventStoreError.StorageError("coordinate overflow"))` BEFORE sampling the
       clock.
   - **Step 4 (admitted `SampleClock`, canonical record encode, insert-only `Add`)**:
     - Emit `IdbTxStep.SampleClock(config.clock, recordedAt => ...)`. The clock is sampled ONCE,
       ONLY AFTER the transaction admits a fresh non-empty append (never ticked on retries,
       conflicts, duplicate IDs, empty batches, or overflows). A panicking clock fails inside the
       transaction and aborts cleanly with `EventStoreError.StorageError`.
     - Encode each event via `IdbEventRecord.fromProposed` (using `IdbJsonCodec.encodeCanonicalJson`
       so the `StoredEvent[Payload]` returned in `AppendResult` uses the EXACT canonical
       `Structure.Value` produced by `readStream`, `readAll`, and positional retries — e.g.
       `BigNum(1)` -> `Integer(1L)`). On codec error, return
       `IdbTxStep.Abort(EventStoreError.CodecError(...))`.
     - Issue `IdbTxRequest.Add(eventsStoreName, Maybe.empty, IdbRecord.Event(rec))` (insert-only,
       NEVER `Put`) for each event. If a fallback `ConstraintError` occurs, `BrowserIdbBackend` and
       `InMemoryIdbBackend` classify it by `by_event_id` evidence (`DuplicateEventId` vs
       `StorageError`) and abort atomically.
     - On write completion, return `IdbTxStep.Complete(AppendOutcome.Committed(result,
       notification))` (extended in Change 3 to run sequential inline projections before `Complete`).

#### `readStream`, `readAll`, `streamVersion`, `CheckpointStore`, `SnapshotStore`

- **Closed-first invariant**: Every public store operation (`append`, `readStream`, `readAll`,
  `streamVersion`, `loadCheckpoint`, `saveCheckpoint`, `loadSnapshot`, `saveSnapshot`) checks
  `!backend.isClosed` BEFORE any fast path (including `readAll(afterPosition = Present(Long.MaxValue))`).
- `readStream`: single `ReadOnly` `ReadCursor` on `by_stream_version`:
  - `Forward`: validated `Bound((sid, fromVersion or min), (sid, max))`, `Next`, `limit = batchSize`.
  - `Backward`: validated `Bound((sid, min), (sid, fromVersion or max))`, `Prev`, `limit = batchSize`.
- `readAll`: after closed check, returns `Chunk.empty` if `afterPosition == Present(Long.MaxValue)`;
  otherwise single `ReadOnly` `ReadCursor`:
  - Untyped: primary store `eventsStoreName`, `All` or `LowerBound(Bin(key(after)), open = true)`,
    `Next`.
  - Typed (`Present(st)`): index `by_stream_type_pos`, `Bound((st, min), (st, max))` or
    `Bound((st, key(after)), (st, max), lowerOpen = true, upperOpen = false)`, `Next`. Because
    `BrowserIdbBackend` omits absent `stream_type` from the JS event object, W3C IndexedDB skips
    untyped events cleanly without `DataError`.
- `streamVersion`: single `ReadOnly` `ReadCursor` on `by_stream_version` (`Prev`, `limit = 1`).
- `IndexedDbCheckpointStore`: `Get`/`Put` on `eventing_checkpoints` keyed by `projectionName.value`.
- `IndexedDbSnapshotStore`: `Get`/`Put` on `eventing_snapshots` keyed by `streamId.value`,
  canonicalizing JSON payloads via `IdbJsonCodec` and copying binary bytes into standalone
  `Uint8Array` instances on JS.

### Lifecycle & Post-Submission Cancellation Semantics

- Closing (`Explicit`, `VersionChange`, `Abnormal`) is idempotent and preserves the **first**
  recorded `IndexedDbCloseReason`.
- Fiber cancellation after an `IDBTransaction` has already been submitted to the browser/engine is
  an **unknown-outcome boundary** (matching MoonBit's `add-indexeddb-event-store/design.md:85`):
  the browser may still commit the queued write after the caller stops awaiting. Callers recover
  deterministically by retrying the same `EventId` batch at the original `ExpectedVersion`
  (positional idempotent retry).

### Scala.js Browser Store Facade (`modules/indexeddb`)

- `IndexedDbStore`: wraps `IndexedDbEngine[BrowserIdbBackend]`, providing:
  - `IndexedDbStore.open(config, env = IdbEnvironment.global): IndexedDbStore < (Async & Abort[IndexedDbOpenError])`
  - `IndexedDbStore.scoped(config, env = IdbEnvironment.global): IndexedDbStore < (Async & Scope & Abort[IndexedDbOpenError])`
  - `config`, `isClosed`, `closeReason`, `close` (idempotent)
  - `eventStore: IndexedDbEventStore`, `checkpointStore: IndexedDbCheckpointStore`,
    `snapshotStore: IndexedDbSnapshotStore`.

## Differences from the Source

| Area | MoonBit `v0.5.0` (`1b9a565a`) | Scala 3 + Kyo (`eventing-scala`) | Label |
| --- | --- | --- | --- |
| `EventClock.now` sampling inside `append` | Synchronous `clock.now()` inside `IdbTxStep` after admission | `IdbTxStep.SampleClock` sampled ONLY after admission (after version, type, empty, `by_event_id`, and overflow checks); `InMemoryIdbBackend` runs in pure Kyo `Sync`, `BrowserIdbBackend` restores `Clock.get` via `Clock.let` at the single private JS callback boundary so `EventClock.fromKyoClock` honors scoped `Clock.let` and timestamps match commit order | `Call` — preserves 100% MoonBit clock admission/ordering/failure parity while supporting Kyo `EventClock` |
| Event writes & constraint classification | `IdbTxRequest.Put` + exception-text matching for `DuplicateEventId` | Insert-only `IdbTxRequest.Add` + `event.preventDefault()` in-transaction `by_event_id` probe distinguishing `DuplicateEventId` from primary-key / `by_stream_version` `StorageError` | `Call` — prevents silent overwrite on primary-key collision and eliminates engine-dependent message parsing |
| Canonical committed `AppendResult` | `@json.Json` round-trips directly | `IdbEventRecord.fromProposed` returns canonical `Payload.Json` (e.g. `BigNum(1)` -> `Integer(1L)`) matching `SqliteRowCodec` so first append, reads, and positional retry agree identically | `Call` — matches Waves C–D canonical `Structure.Value` policy |
| Lifecycle inspection effects | Synchronous `is_closed() -> Bool`, `close_reason() -> Option`, `close() -> Unit` | Kyo `Sync`-effectful `isClosed: Boolean < Sync`, `closeReason: Maybe[IndexedDbCloseReason] < Sync`, `close: Unit < Sync` preserving first close reason and checked before all fast paths | `Call` — matches Waves C–D (`JsonlEventStore`, `SqliteDatabase`, `PgPool`) effectful lifecycle convention |
| Scoped resource helper | Only `IndexedDbStore::open` + manual `close()` | Adds `IndexedDbStore.scoped(config, env)` returning `IndexedDbStore < (Async & Scope & Abort[IndexedDbOpenError])` alongside `open` | `Call` — idiomatic Kyo `Scope` resource management matching `PgPool.scoped` / `SqliteDatabase.scoped` |

## Risks & Mitigations

- **Concurrent `InMemoryIdbBackend` writes & disjoint store scopes**: `InMemoryIdbBackend` holds a
  single database-wide `Meter.initMutexUnscoped` gate from state read through state commit,
  preventing lost updates across overlapping appends, disjoint event/checkpoint writers, and
  read-after-write overlaps, and cleanly releasing the gate if a waiting fiber is cancelled.
- **Cross-runtime reopen interoperability**: Bidirectional MoonBit ↔ Scala on-disk fixture checks
  (valid MoonBit v0.5.0 schema-format-1 database opened by Scala, and Scala-written database layout
  verified against MoonBit v0.5.0 contract) are verified in Change 3's Chromium gate before Wave E
  claims parity.
