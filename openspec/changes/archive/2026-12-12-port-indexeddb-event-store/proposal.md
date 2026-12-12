# Proposal: Port `indexeddb-event-store` to `eventing-indexeddb-core` and `eventing-indexeddb`

## Why

With the pure IndexedDB schema, strict RFC 8259 JSON codec, `IdbTxStep[A]` transaction program
(insert-only `Add`, upsert `Put`, sequential `Batch`, admitted `SampleClock`), serialized
`InMemoryIdbBackend`, and fail-closed `BrowserIdbBackend` foundation defined by
`port-indexeddb-schema-and-config`, Wave E needs the transactional `IndexedDbEngine[B]`,
`IndexedDbEventStore[B]`, `IndexedDbCheckpointStore[B]`, and `IndexedDbSnapshotStore[B]` in
`modules/indexeddb-core` plus the concrete Scala.js `IndexedDbStore` facade in `modules/indexeddb`,
verified against all 7 shared Phase 1 `EventStore` conformance checks on both `InMemoryIdbBackend`
(JVM, Scala.js, Scala Native) and `fake-indexeddb` (Scala.js).

## What Changes

- Port all 5 source requirements of `indexeddb-event-store` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`):
  1. Atomic single-transaction `append`, durability (`IdbDurability`), `ExpectedVersion` (`Any`,
     `NoStream`, `StreamExists`, `Exact(v)`), immutable `StreamType` consistency, admitted-only
     `SampleClock` execution (skipping clock on retries, conflicts, duplicate IDs, and empty
     batches; preserving `EventClock.fromKyoClock`'s scoped `kyo.Clock`), canonical committed
     `AppendResult`, checked `Long.MaxValue` arithmetic, and empty-batch validation without
     creating absent streams.
  2. Global `EventId` uniqueness across all streams via insert-only `IdbTxRequest.Add` +
     `by_event_id` unique index lookup (with evidence-based `ConstraintError` classification
     distinguishing `DuplicateEventId` from coordinate `StorageError`), intra-batch duplicate
     rejection, and exact positional `EventId` idempotent retry at the original `NoStream` or
     `Exact(v)` position (ignoring changed payload/metadata/eventType/schemaVersion while still
     enforcing `StreamType` consistency, matching pinned MoonBit `v0.5.0`).
  3. Stream reads (`readStream` Forward and Backward via reverse cursor, inclusive `fromVersion`,
     `BatchSize`), global reads (`readAll` ascending `GlobalPosition`, exclusive `afterPosition`
     with closed-check-before-`Long.MaxValue` guard, optional `StreamType` filter cleanly skipping
     untyped streams, `BatchSize`), `streamVersion`, and all 7 shared Phase 1 `ConformanceChecks`
     on both `InMemoryIdbBackend` (JVM/JS/Native) and `fake-indexeddb` (JS).
  4. `CheckpointStore` (`eventing_checkpoints`) and `SnapshotStore` (`eventing_snapshots`, copying
     binary slices into standalone `Uint8Array` instances on JS) persisting across close and reopen.
  5. Close lifecycle, first-reason-preserving `IndexedDbCloseReason` (`Explicit`, `VersionChange`,
     `Abnormal`), idempotent `close`, post-close rejection with `EventStoreError.StorageError`
     before every fast path, and documented post-submission cancellation recovery via positional
     retry.
- Keep `modules/core` (`eventing-core`) completely untouched.

## Capabilities

### New Capabilities

- `indexeddb-event-store`: Transactional `IndexedDbEngine`, `IndexedDbEventStore`,
  `IndexedDbCheckpointStore`, `IndexedDbSnapshotStore`, and Scala.js `IndexedDbStore` with
  optimistic concurrency, admitted clock sampling, insert-only append, global `EventId` uniqueness,
  settled positional idempotent retry, canonical `AppendResult`, stream/global reads,
  checkpoint/snapshot persistence across reopen, close/cancellation lifecycle, and shared Phase 1
  conformance.

### Modified Capabilities

None.

## Out of Scope

- Sequential inline projection execution hooks (`withInlineProjection` / `readProjection`) during
  `append`, `BroadcastChannel` pub/sub notifications, and real Chromium Playwright E2E +
  bidirectional MoonBit/Scala reopen fixture verification (owned by
  `port-indexeddb-inline-projections-and-sync`).

## Impact

- Adds `IndexedDbEngine.scala` (with `IndexedDbEventStore[B]`, `IndexedDbCheckpointStore[B]`,
  `IndexedDbSnapshotStore[B]`) to `modules/indexeddb-core`.
- Adds `IndexedDbStore.scala` (with concrete `IndexedDbEventStore`, `IndexedDbCheckpointStore`,
  `IndexedDbSnapshotStore`) to `modules/indexeddb` (Scala.js).
- Adds `InMemoryIdbConformanceTest.scala` (JVM, JS, Native) and `FakeIdbConformanceTest.scala`
  (JS with `fake-indexeddb`).
- Updates `PORTING.md` for `indexeddb-event-store`.
