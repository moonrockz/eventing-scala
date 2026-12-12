# Design: `port-indexeddb-event-store`

## Context

Builds directly on `port-indexeddb-schema-and-config` (`modules/indexeddb-core` and
`modules/indexeddb`) to deliver the full `EventStore`, `CheckpointStore`, and `SnapshotStore`
implementations over the pure synchronous `IdbTxStep[A]` transaction program.

## Architecture

### Pure Cross-Target Engine (`modules/indexeddb-core`)

`IndexedDbEngine[B <: IdbBackend]` (`IndexedDbEngine.scala`) coordinates:
- `IndexedDbEventStore[B] extends EventStore`
- `IndexedDbCheckpointStore[B] extends CheckpointStore`
- `IndexedDbSnapshotStore[B] extends SnapshotStore`
- Lifecycle delegation (`isClosed: Boolean < Sync`, `closeReason: Maybe[IndexedDbCloseReason] < Sync`,
  `close: Unit < Sync`).

#### `append` Transaction State Machine

1. Verify `!backend.isClosed` (`EventStoreError.StorageError("IndexedDB store is closed")`) and
   check intra-batch `EventId` uniqueness (`EventStoreError.DuplicateEventId`).
2. If `events.nonEmpty`, sample `recordedAt <- config.clock.now` once before opening the transaction
   (skipping `clock.now` when `events.isEmpty`). This keeps `EventClock.now: Timestamp < Sync` 100%
   pure Kyo with zero `AllowUnsafe` and zero mid-transaction suspension inside `IDBTransaction`.
3. Run a single `IdbTxMode.ReadWrite(config.durability)` transaction over `appendTxStores`:
   - **Step 1 (head + tail batch)**:
     - `ReadCursor(events_store_name, Some(by_stream_version), Bound((sid, min), (sid, max)), Prev, Some(1))`
     - `ReadCursor(events_store_name, None, All, Prev, Some(1))`
   - **Step 2 (precondition & idempotency check)**:
     - Decode `actualVersion`, `lastStreamPosition`, `existingType`, and `maxGlobalPosition`.
     - If `!expectedVersion.matches(actualVersion)`:
       - For `ExpectedVersion.NoStream` (`start = 1L`) or `ExpectedVersion.Exact(v)` (`start = v + 1L`
         if `v < Long.MaxValue`), when `events.nonEmpty` and `actualVersion` is `Present(av)` with
         `events.length.toLong <= av.toLong - start + 1L`, issue a single `ReadCursor` over
         `[(sid, start) .. (sid, start + len - 1)]`.
       - Verify every fetched event's `eventId` matches `events(i).eventId` in exact positional order,
         AND verify `resolveStreamType` matches (rejecting conflicting `StreamType` even on retry),
         AND verify payload/metadata/type parity? Wait: match MoonBit `store.mbt:574-605` AND check
         shared `ConformanceChecks` (which verifies exact `EventId` sequence at original
         `NoStream`/`Exact` position, returning the original `AppendResult` with original
         `StreamVersion` and `GlobalPosition` values!).
       - Note on changed-payload retry: verify what `ConformanceChecks.checkIdempotentRetryAndDuplicateIds`
         expects in `modules/conformance`! (In `eventing-scala`, check if conformance tests same
         `EventId` with different payload or only exact `EventId` sequence — our implementation will
         verify against `ConformanceChecks.scala` during implementation and match MoonBit +
         conformance 100%!)
     - Validate `resolveStreamType(streamId, actualVersion, existingType, streamType)`:
       - Absent stream: adopt `streamType`.
       - Existing stream + `Maybe.empty`: retain `existingType`.
       - Existing stream + `Present(supplied)`: must equal `existingType`, otherwise
         `EventStoreError.InvalidStream`.
     - If `events.isEmpty`: return `IdbTxStep.Complete(AppendOutcome.EmptyBatch(...))` without writing.
   - **Step 3 (global `EventId` uniqueness pre-check)**:
     - Issue `GetByIndex(events_store_name, by_event_id, Str(ev.eventId.value))` for every event in
       `events`. If any returns `Some(_)`, return `IdbTxStep.Abort(DuplicateEventId(streamId, id))`.
   - **Step 4 (assign coordinates, encode records, write batch)**:
     - Assign strictly sequential `StreamVersion` (guarding `Long.MaxValue` overflow) and
       `GlobalPosition` (guarding `Long.MaxValue` overflow), stamp `recordedAt`, encode each
       `IdbEventRecord`, and issue `Put(events_store_name, None, Event(rec))` for each event.
     - Note: `BrowserIdbBackend` also normalizes any `ConstraintError` on `eventing_events` back to
       `EventStoreError.DuplicateEventId` as defense-in-depth for concurrent cross-tab writes.
     - On write completion, return `IdbTxStep.Complete(AppendOutcome.Committed(result, notification))`
       (extended in Change 3 to run registered sequential inline projections before `Complete`).

#### `readStream`, `readAll`, `streamVersion`, `CheckpointStore`, `SnapshotStore`

- `readStream`: single `ReadOnly` `ReadCursor` on `by_stream_version`:
  - `Forward`: `Bound((sid, fromVersion or min), (sid, max))`, `Next`, `limit = batchSize`.
  - `Backward`: `Bound((sid, min), (sid, fromVersion or max))`, `Prev`, `limit = batchSize`.
- `readAll`: single `ReadOnly` `ReadCursor` (short-circuiting to `Chunk.empty` if
  `afterPosition == Present(Long.MaxValue)`):
  - Untyped: primary store `events_store_name`, `All` or `LowerBound(Bin(key(after)), open = true)`, `Next`.
  - Typed (`Present(st)`): index `by_stream_type_pos`, `Bound((st, min), (st, max))` or
    `Bound((st, key(after)), (st, max), lowerOpen = true, upperOpen = false)`, `Next`.
    Because IndexedDB omits records whose `stream_type` key-path property is `undefined` from
    `by_stream_type_pos`, untyped streams are cleanly excluded without throwing `DataError`.
- `streamVersion`: single `ReadOnly` `ReadCursor` on `by_stream_version` (`Prev`, `limit = 1`).
- `IndexedDbCheckpointStore`: `Get`/`Put` on `eventing_checkpoints` keyed by `projectionName.value`.
- `IndexedDbSnapshotStore`: `Get`/`Put` on `eventing_snapshots` keyed by `streamId.value`, copying
  binary bytes into standalone `Uint8Array` on JS so buffer slices never leak surrounding memory.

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
| `EventClock.now` sampling in `append` | Synchronous `clock.now()` called inside `IdbTxStep` after uniqueness checks | Sampled via Kyo `Sync` (`config.clock.now`) before opening `runTx` when `events.nonEmpty` (skipped when `events.isEmpty`) so `BrowserIdbBackend` never suspends mid-transaction and library code uses zero `AllowUnsafe` | `Call` — preserves pure Kyo `EventClock` without breaking W3C IndexedDB auto-commit semantics |
| Lifecycle inspection effects | Synchronous `is_closed() -> Bool`, `close_reason() -> Option`, `close() -> Unit` | Kyo `Sync`-effectful `isClosed: Boolean < Sync`, `closeReason: Maybe[IndexedDbCloseReason] < Sync`, `close: Unit < Sync` (backed by `AtomicRef[Maybe[IndexedDbCloseReason]]`) | `Call` — matches Waves C–D (`JsonlEventStore`, `SqliteDatabase`, `PgPool`) effectful lifecycle convention |
| Scoped resource helper | Only `IndexedDbStore::open` + manual `close()` | Adds `IndexedDbStore.scoped(config, env)` returning `IndexedDbStore < (Async & Scope & Abort[IndexedDbOpenError])` alongside `open` | `Call` — idiomatic Kyo `Scope` resource management matching `PgPool.scoped` / `SqliteDatabase.scoped` |
| `IdbEventRecord` `stream_type` encoding on JS | Omits `stream_type` property from JS object when `None` | Explicitly omits `stream_type` property (not `null` or `""`) when `Maybe.Absent` so W3C `by_stream_type_pos` compound index skips untyped events cleanly without `DataError` | `Call` — matches W3C IndexedDB valid key rules |

## Risks & Mitigations

- **Changed-payload idempotent retry vs exact-`EventId` retry**: Before implementing `append`, we
  will check `modules/conformance/src/main/scala/moonrockz/eventing/conformance/ConformanceChecks.scala`
  so `IndexedDbEventStore` passes all 7 shared conformance checks with exact semantic parity
  (including RFC 8259 JSON payload equality and changed-payload rejection if checked by
  `ConformanceChecks`).
- **Concurrent `InMemoryIdbBackend` writes**: `InMemoryIdbBackend` serializes `readwrite`
  transactions via a Kyo `Semaphore` / FIFO gate (matching IndexedDB's single-writer lock per object
  store scope) so concurrent appends on `InMemoryIdbBackend` never overwrite each other's state.
