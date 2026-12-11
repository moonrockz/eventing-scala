# Design

## Context

`port-jsonl-event-store` ports `moonrockz/eventing` `openspec/specs/jsonl-event-store` at pinned
commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `modules/jsonl`
(`eventing-jsonl`, package `moonrockz.eventing.jsonl`). It layers the pure immutable byte-offset
`LogIndex` and Kyo-effectful `JsonlStore[FS]` engine directly on top of `JsonlCodec`, `LogScanner`,
and `JsonlFileSystem` from `port-jsonl-format-and-config`.

## Goals / Non-Goals

**Goals:**

- Keep all index bookkeeping, staging, invariant checks, version/position planning, and read-slice
  selection in pure immutable data structures (`LogIndex`, `StreamIndex`, `IndexedRecord`) with
  zero `var` and zero mutable collections.
- Hold `LogIndex` in Kyo `AtomicRef[LogIndex]` and close state in `AtomicBoolean`, serialized by
  `JsonlFileSystem.withLock` / `withInProcessGate`.
- Preserve exact `event-store-contract` and `InMemoryEventStore` validation order, 64-bit bounds
  checks before `Int` narrowing, overflow preflight before `EventClock.now`, and `Payload`
  isolation on returned `AppendResult` and read records.
- Stage AND validate the complete candidate `LogIndex` across all scanned files BEFORE invoking
  any `repairPrefix` on disk, and publish `indexRef` ONLY after all repairs succeed, so cross-file
  corruption never mutates disk or leaves partial index state.
- Track `FileStat` (`size`, `identity`, `lastModifiedMs`) in watermarks and verify decoded record
  identity on every lazy read so file shrink, disappearance, or equal-size/larger replacement never
  silently serves stale or mismatched records.
- Pass all 7 shared `EventStoreConformanceSuite` areas (with explicit `store.close` fixture
  cleanup) in both `SingleLog` and `PerStream` modes over `InMemoryFileSystem` across JVM,
  Scala.js, and Scala Native.

**Non-Goals:**

- Implementing `OsFileSystem` (done in `port-jsonl-runtime-and-recovery`).

## Domain Types (ADTs) and Workflow Signatures

### Pure Immutable Index (package-private, `LogIndex.scala`)

```scala
private[jsonl] final case class IndexedRecord(
  globalPosition: GlobalPosition,
  streamId: StreamId,
  streamType: Maybe[StreamType],
  streamVersion: StreamVersion,
  eventId: EventId,
  filePath: FsPath,
  byteOffset: ByteOffset,
  byteLength: ByteLength
)

private[jsonl] final case class StreamIndex(
  streamType: Maybe[StreamType],
  records: Vector[IndexedRecord]
)

private[jsonl] final case class LogIndex(
  watermarks: Map[FsPath, FileStat],
  streams: Map[StreamId, StreamIndex],
  knownEventIds: Set[EventId],
  knownPositions: Set[GlobalPosition],
  globalRecords: Vector[IndexedRecord],
  maxGlobalPosition: Maybe[GlobalPosition]
)
```

Pure workflows on `LogIndex`:
- `insertRecord(rec: IndexedRecord, layout: JsonlLayout, expectedStreamPath: FsPath): Either[String, LogIndex]`
  (checks duplicate `EventId`, duplicate `GlobalPosition`, immutable `StreamType`, contiguous
  `StreamVersion == len + 1`, **strictly ascending `GlobalPosition` in `SingleLog` scan order**,
  and **canonical `streams/<SafeFileStem>.jsonl` path binding in `PerStream` mode** (P1-5);
  never mutates in place so failures automatically leave the prior `LogIndex` untouched).
- `applyStagedUpdates(updates: Chunk[StagedFileUpdate], fullRebuild: Boolean, layout: JsonlLayout, rootDir: FsPath): Either[(FsPath, String), LogIndex]`
  (applies and validates ALL staged file updates purely BEFORE any disk repair runs, sorts
  `globalRecords` by `globalPosition` in `PerStream` mode, and returns either the exact failing
  `(path, reason)` or the new complete `LogIndex`).
- `streamHead(streamId): (Maybe[StreamVersion], Maybe[GlobalPosition], Maybe[StreamType])`.
- `matchIdempotentRetryIndices(streamId, expectedVersion, events): Option[Vector[IndexedRecord]]`
  (64-bit bounds checked in `Long` before narrowing to `Int`, returns exact indexed pointers without
  loading payloads until matched).
- `selectStreamSlice(streamId, options): Vector[IndexedRecord]` (`Forward` / `Backward`, 64-bit
  `fromVersion` bounds, `BatchSize`).
- `selectGlobalSlice(options): Vector[IndexedRecord]` (exclusive `afterPosition`, `StreamType`
  filter applied BEFORE `BatchSize`).

### Public Store Types (`JsonlStore.scala`)

```scala
final class JsonlStore[FS <: JsonlFileSystem] private (
  private val fs: FS,
  val config: JsonlConfig,
  private val indexRef: AtomicRef[LogIndex],
  private val closedRef: AtomicBoolean
):
  def isClosed: Boolean < Sync
  def close: Unit < (Async & Abort[EventStoreError])
  def eventStore: JsonlEventStore[FS]
  def checkpointStore: JsonlCheckpointStore[FS]
  def snapshotStore: JsonlSnapshotStore[FS]

object JsonlStore:
  def open[FS <: JsonlFileSystem](
    fs: FS,
    config: JsonlConfig
  ): JsonlStore[FS] < (Async & Abort[JsonlOpenError])

final class JsonlEventStore[FS <: JsonlFileSystem] private[jsonl] (
  private val store: JsonlStore[FS]
) extends EventStore

final class JsonlCheckpointStore[FS <: JsonlFileSystem] private[jsonl] (
  private val store: JsonlStore[FS]
) extends CheckpointStore

final class JsonlSnapshotStore[FS <: JsonlFileSystem] private[jsonl] (
  private val store: JsonlStore[FS]
) extends SnapshotStore
```

## Decisions

### JSONL-STORE-1. Validate full candidate `LogIndex` BEFORE any disk repair and verify record identity on read (Call)

In MoonBit, `LogIndex` mutates in place and `sync_index_locked` calls `repair_prefix` on file A
before inserting records from file B (P1-2). In Scala:
1. `LogIndex` is completely immutable and stored in `AtomicRef[LogIndex]`.
2. During `syncIndexLocked`:
   - Compare each tracked file's `FileStat(size, identity, lastModifiedMs)` against `watermarks`.
     If any tracked file disappeared, shrank (`size < prev.size`), changed `identity`, or changed
     `lastModifiedMs` while `size == prev.size`, trigger a full rebuild from offset `0` across all
     files (P1-3). (If external deletion/shrink removes the previous highest committed position,
     the rebuilt index reflects the surviving on-disk log; downstream checkpoints are never
     rewound automatically.)
   - Scan all changed/new files cleanly via `LogScanner.scanLogBytes`. Any `MidFileCorruption`
     (including a complete `\n`-terminated `UnsupportedRecordVersion` record at EOF — P1-6) or
     `OffsetOverflow` aborts immediately with zero `repairPrefix` calls and untouched `indexRef`.
   - Build and validate the **complete candidate `LogIndex`** across ALL scanned files via
     `LogIndex.applyStagedUpdates` (including canonical `SingleLog` ascending-position and
     `PerStream` stream-path-binding checks — P1-5) **BEFORE calling `repairPrefix` on ANY file**
     (P1-2).
   - Only if the candidate `LogIndex` is valid and `allowRepair == true`, execute the planned
     `repairPrefix` calls sequentially (updating each repaired file's post-repair `FileStat`
     watermark); if any repair fails mid-way, do **not** publish the candidate `LogIndex` so the
     next sync re-derives ground truth from actual disk files.
   - Publish `indexRef.set(candidate)` ONLY after all repairs succeed.
3. On every lazy `readIndexedRecord`, verify that the decoded record's
   `(eventId, streamId, streamVersion, globalPosition)` matches the `IndexedRecord` pointer; any
   mismatch aborts with `EventStoreError.StorageError` so an equal-size in-place replacement can
   never silently return a different event (P1-3).
4. Manifest decoding (`open`) checks `format_version > currentFormatVersion` BEFORE parsing
   version-specific `layout` fields, so a future manifest with an unknown layout token returns
   `JsonlOpenError.UnsupportedFormatVersion` without touching disk (P2-4).
5. `SafeFileStem` collisions on occupied `PerStream`, checkpoint, or snapshot paths are detected by
   verifying the full decoded `StreamId` / `ProjectionName` identity before reading, appending, or
   overwriting (aborting with `EventStoreError.StorageError` rather than mixing streams or
   projections).

### JSONL-STORE-2. Reliable uninterruptible `close` draining the Tier 1 gate (Call)

`JsonlStore.close` runs inside `Async.uninterruptible`: if `closedRef.get` is already `true`, it
returns immediately; otherwise it acquires the exact same Tier 1 gate via `fs.withInProcessGate`
(no cross-process lock, no `LockTimeout`, untimed blocking wait via `Meter.run`) and sets
`closedRef.set(true)` **only inside the acquired gate** (P2-2). Because the Tier 1 gate is an
unscoped never-closed mutex in `InMemoryFileSystem` and `OsFileSystem`, normal `close` always
drains active operations cleanly; if a custom `JsonlFileSystem` aborts `withInProcessGate`,
`close` does not falsely set `closedRef = true` before the active holder exits (propagating the
failure or leaving open state intact per `close: Unit < (Async & Abort[EventStoreError])` — or
keeping `close: Unit < Async` with `JsonlFileSystem.withInProcessGate` guaranteeing non-failing
drain on built-in backends and only marking closed inside the gate). Specifically, we keep
`close: Unit < (Async & Abort[EventStoreError])`? Wait — checking parity: `JsonlStore.close` in
`JsonlStore` can return `Unit < (Async & Abort[EventStoreError])` so a failing custom gate aborts
with `StorageError` instead of falsely reporting a completed drain, while `InMemoryFileSystem` and
`OsFileSystem` never fail `withInProcessGate`! Subsequent calls on `eventStore`, `checkpointStore`,
or `snapshotStore` check `closedRef` both before and after acquiring the lock and abort with
`EventStoreError.StorageError("JSONL store is closed")`.

### JSONL-STORE-3. Append commit point, validation order, pre-write checks, and error precedence (Call)

`JsonlEventStore.append` preserves the exact step order of `event-store-contract` and defines clear
pre-write vs. indeterminate I/O failure outcomes (P1-1, P1-4, P2-3):
1. Before acquiring the lock: check `ensureOpen`, validate scalar-valid `streamId` (`SafeFileStem`
   derivation), validate intra-batch `EventId` uniqueness, and validate persistable RFC 8259
   `Payload.Json` on every proposed event (rejecting `Bytes`, `MapEntries`, `VariantCase`,
   `Instant`, `Duration`, non-finite `Decimal`, and lone UTF-16 surrogates with
   `EventStoreError.CodecError` — zero disk writes).
2. Acquire `Exclusive` lock (capturing the body `Result[EventStoreError, A]` inside `withLock`
   before releasing so a lock-release failure NEVER masks a body `EventStoreError` or
   `Result.Panic` — P2-1), re-check `ensureOpen`, and run `syncIndexLocked(allowRepair = true)`.
   - Note (P2-3): under `RecoveryPolicy.RepairTornTail`, `syncIndexLocked` may repair a
     **pre-existing uncommitted EOF torn tail** before evaluating the append request. All
     "zero batch bytes written" guarantees on conflict, retry, empty batch, or pre-write failure
     mean `appendBytes` is never invoked and `EventClock.now` is never read.
3. Check `expectedVersion.matches(actualVersion)`:
   - On mismatch: try `matchIdempotentRetryIndices` (64-bit bounds; `NoStream` / `Exact(v)` only).
     If matched, verify `StreamType` consistency (`InvalidStream` on conflict), lazily read,
     verify record identity, and decode the matched records via `readRange`, returning the
     reconstructed `AppendResult` with zero batch bytes written and zero `EventClock` reads.
     Otherwise abort with `ConcurrencyConflict`.
4. Check `StreamType` consistency on existing stream (`InvalidStream` on mismatch).
5. If `events.isEmpty`, return `AppendResult(streamId, actualVersion, lastStreamPosition, Chunk.empty)`
   with zero batch bytes written and zero `EventClock` reads.
6. Check global `knownEventIds` (`DuplicateEventId` on collision).
7. Preflight consecutive `StreamVersion` and `GlobalPosition` overflow BEFORE calling
   `config.clock.now` (zero clock reads on overflow).
8. Read `recordedAt <- config.clock.now`, build `StoredEvent[Payload]` records, encode the entire
   batch via `JsonlCodec.encodeEventBatch`, compute exact checked `(byteOffset, byteLength)` for
   every `\n`-terminated line (checking `startOffset + batchBytes.size <= Long.MaxValue` BEFORE
   writing so offset overflow writes zero bytes!), and pre-build the complete candidate `LogIndex`
   via `insertRecord` **BEFORE calling `fs.appendBytes`** (P1-1).
9. Persist via a single `fs.appendBytes` call (the commit point):
   - If `appendBytes` or post-write `sync` fails (or is cancelled mid-write), the on-disk outcome
     is **indeterminate** (either zero bytes, a partial torn batch, or a fully written batch whose
     flush failed). The store does **NOT** publish the candidate `LogIndex` and aborts with
     `EventStoreError.StorageError`. On the next operation or reopen, `syncIndexLocked` re-reads
     the true disk state: partial writes are handled by `RecoveryPolicy` (`RepairTornTail` restores
     the intact prefix; `Strict` reports corruption), and a fully written batch is discovered and
     resolved cleanly by a positional idempotent retry (`NoStream` / `Exact(v)`).
   - If `appendBytes` succeeds, refresh the target file's `FileStat` watermark (or update
     `size = newEndOffset` preserving `identity`), publish the pre-validated candidate `LogIndex`
     atomically into `indexRef`, and return `AppendResult` with isolated `recordedEvents`.

`JsonlSnapshotStore.save` likewise validates persistable RFC 8259 `Payload.Json` and scalar-valid
`StreamId` (aborting with `EventStoreError.CodecError`) BEFORE acquiring the lock or writing bytes
(P1-4).

### JSONL-STORE-4. `Shared` -> `Exclusive` upgrade on external torn tail during reads (Call)

`withSyncedRead` runs under `LockMode.Shared` with `allowRepair = false`. If `syncIndexLocked`
discovers an uncommitted EOF torn tail while `RecoveryPolicy.RepairTornTail` is active, it returns
`SyncResult.NeedsExclusiveRepair` without mutating disk or `indexRef`; `withSyncedRead` releases
the `Shared` lock, acquires `LockMode.Exclusive`, re-checks `ensureOpen`, runs a fresh
`syncIndexLocked(allowRepair = true)` to validate and repair the prefix atomically, and executes
the read action.

### JSONL-STORE-5. `isClosed` returns `Boolean < Sync` and body-first lock error precedence (Call)

- Because closed state lives in Kyo `AtomicBoolean` (no `var` or hidden mutable state), `isClosed`
  has signature `Boolean < Sync`.
- Both `withStoreLock` (post-open) and `open` capture the body `Result` inside `fs.withLock` before
  lock release runs; if both body and lock release fail, the body `EventStoreError`,
  `JsonlOpenError`, or `Result.Panic` is preserved as primary (P2-1).

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Mutable `LogIndex` (`Map` / `Array` / `mut max_global_position`) and `mut closed: Bool` | Immutable `LogIndex` in `AtomicRef[LogIndex]` and `AtomicBoolean` (`isClosed: Boolean < Sync`) | Functional Scala + Kyo explicit effects, zero `var` (JSONL-STORE-1, JSONL-STORE-5) | Call |
| `sync_index_locked` repairs file A before validating file B's index invariants (`store.mbt:629`) | Validates full candidate `LogIndex` across all scanned files BEFORE invoking any `repairPrefix`, and publishes `indexRef` only after repairs succeed | Prevents mutating disk when another file has duplicate ID/position or noncontiguous version (P1-2) | Call |
| Size-only watermarks (`store.mbt:551`), no `SingleLog` ascending-position or `PerStream` path-binding checks | `FileStat(size, identity, lastModifiedMs)` watermarks + decoded record identity check on read + canonical `SingleLog`/`PerStream` layout invariants in `LogIndex` | Detects equal-size/larger file replacement and rejects out-of-order or misfiled log records (P1-3, P1-5) | Call |
| `decode_manifest` validates `layout` before checking `format_version > current` (`codec.mbt:697`) | Checks `format_version > current` BEFORE parsing version-specific `layout` | Ensures future manifests with unknown layouts fail with `UnsupportedFormatVersion` (P2-4) | Call |
| `with_fs_lock` shuttling `R?` through `let mut` | Direct generic `fs.withLock[R]` capturing body `Result` so body errors/panics take precedence over lock-release errors | Eliminates mutable cells and preserves primary failure identity (JSONL-FMT-4, P2-1) | Call |
| `clock.now()` called before overflow/index preflight in `append_impl` | Preflights persistable payload, scalar ID, `StreamVersion`/`GlobalPosition` overflow, checked byte offsets, and candidate `LogIndex` before `appendBytes` (and before `clock.now` for validation/overflow) | Matches Wave B zero-clock-read guarantee and guarantees zero bytes written on any pre-write rejection (JSONL-STORE-3, P1-1, P1-4) | Call |
| `JsonlStore::close` (`store.mbt:430`) has no explicit `protect_from_cancel` and marks closed on gate error | `Async.uninterruptible` around `withInProcessGate`, marking closed only inside the acquired gate and returning `Unit < (Async & Abort[EventStoreError])` | Guarantees reliable draining without falsely reporting success if a custom gate fails (JSONL-STORE-2, P2-2) | Call |

## Test Mapping

| Source test suite | Scala test suite (`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`) |
| --- | --- |
| `pkgs/eventing-jsonl/core/store_test.mbt` | `JsonlStoreTest.scala` |
| `tests/jsonl-conformance/in_memory_conformance_test.mbt` | `JsonlInMemoryConformanceTest.scala` (both `SingleLog` and `PerStream`, asserting 14 checks and 14 fixture closes) |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `PerStream` cross-handle sync discovering a new stream file whose events have `GlobalPosition` interleaved with already-indexed streams | `LogIndex.applyStagedUpdates` sorts `globalRecords` by `globalPosition` in `PerStream` mode whenever new records are inserted |
| `JsonlEventStore.readStream` / `readAll` reading full files instead of lazy byte ranges | Dedicated warm-index test in `JsonlStoreTest` asserts `InMemoryFileSystem.readRangeCalls` equals the exact requested `BatchSize` slice (separate from cold-sync reads) |
| Error propagation across `JsonlFileSystem.withLock` when both `body` and lock release fail | Capture `Abort.run[EventStoreError]` inside a `Ref` / `AtomicRef` or inner result BEFORE lock release runs, re-raising body failure/panic as primary over release `JsonlFsError` (P2-1) |
