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
- Stage all multi-file scans and disk repairs before committing any index update so corruption
  or `NeedsExclusiveRepair` never leaves partial index state.
- Pass all 7 shared `EventStoreConformanceSuite` areas in both `SingleLog` and `PerStream` modes
  over `InMemoryFileSystem` across JVM, Scala.js, and Scala Native.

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
  watermarks: Map[FsPath, ByteOffset],
  streams: Map[StreamId, StreamIndex],
  knownEventIds: Set[EventId],
  knownPositions: Set[GlobalPosition],
  globalRecords: Vector[IndexedRecord],
  maxGlobalPosition: Maybe[GlobalPosition]
)
```

Pure workflows on `LogIndex`:
- `insertRecord(rec: IndexedRecord): Either[String, LogIndex]` (checks duplicate `EventId`,
  duplicate `GlobalPosition`, immutable `StreamType`, and contiguous `StreamVersion == len + 1`;
  never mutates in place so failures automatically leave the prior `LogIndex` untouched).
- `applyStagedUpdates(updates: Chunk[StagedFileUpdate], fullRebuild: Boolean, layout: JsonlLayout): Either[(FsPath, String), LogIndex]`
  (applies all staged file updates purely, sorts `globalRecords` by `globalPosition` in `PerStream`
  mode, and returns either the exact failing `(path, reason)` or the new complete `LogIndex`).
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
  def close: Unit < Async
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

### JSONL-STORE-1. Pure transactional `LogIndex` swap eliminates partial-index corruption (Call)

In MoonBit, `LogIndex` mutates `Map` and `Array` in place and calls `self.index.clear()` on error.
In Scala, `LogIndex` is completely immutable and stored in `AtomicRef[LogIndex]`. All scanned
records across all files are staged and validated purely via `applyStagedUpdates` BEFORE swapping
`indexRef`. If any file has a corrupt record, duplicate `EventId`/`GlobalPosition`, or
non-contiguous `StreamVersion`, `indexRef` is never modified to a broken state (and if an earlier
disk repair ran only after all files scanned cleanly without mid-file corruption, disk and index
remain completely coherent).

### JSONL-STORE-2. Uninterruptible `close` draining only the in-process gate (Call)

`JsonlStore.close` runs inside `Async.uninterruptible`: if `closedRef.get` is already `true`, it
returns immediately; otherwise it acquires `fs.withInProcessGate` (no cross-process lock, no
`LockTimeout`) and sets `closedRef.set(true)` (marking `closedRef` `true` even if the gate aborts,
matching `store.mbt:443-445`). Subsequent calls on `eventStore`, `checkpointStore`, or
`snapshotStore` check `closedRef` both before and after acquiring the lock and abort with
`EventStoreError.StorageError("JSONL store is closed")`.

### JSONL-STORE-3. Append validation order, overflow preflight before `EventClock.now`, and `Payload` isolation (Call)

`JsonlEventStore.append` preserves the exact step order of `event-store-contract`:
1. Check `ensureOpen` and intra-batch `EventId` uniqueness before acquiring the lock.
2. Acquire `Exclusive` lock, re-check `ensureOpen`, and run `syncIndexLocked(allowRepair = true)`.
3. Check `expectedVersion.matches(actualVersion)`:
   - On mismatch: try `matchIdempotentRetryIndices` (64-bit bounds; `NoStream` / `Exact(v)` only).
     If matched, verify `StreamType` consistency (`InvalidStream` on conflict), lazily read and
     decode the matched records via `readRange`, and return the reconstructed `AppendResult` with
     zero bytes written and zero `EventClock` reads. Otherwise abort with `ConcurrencyConflict`.
4. Check `StreamType` consistency on existing stream (`InvalidStream` on mismatch).
5. If `events.isEmpty`, return `AppendResult(streamId, actualVersion, lastStreamPosition, Chunk.empty)`
   with zero disk writes and zero `EventClock` reads.
6. Check global `knownEventIds` (`DuplicateEventId` on collision).
7. Preflight consecutive `StreamVersion` and `GlobalPosition` overflow BEFORE calling
   `config.clock.now` (zero clock reads on overflow).
8. Read `recordedAt <- config.clock.now`, build `StoredEvent[Payload]` records (isolating
   `Payload` `Structure.Value.Bytes` if present), encode the entire batch via
   `JsonlCodec.encodeEventBatch`, persist via a single `fs.appendBytes` call, compute exact
   `(byteOffset, byteLength)` for every `\n`-terminated line in `batchBytes`, update `indexRef`,
   and return `AppendResult` with isolated `recordedEvents`.
   - Note: `appendBytes` writes to the file at its current `startOffset` watermark; if `appendBytes`
     succeeds and the subsequent in-memory index update ever fails an invariant, clear/mark dirty
     so the next sync re-reads from disk.

### JSONL-STORE-4. `Shared` -> `Exclusive` upgrade on external torn tail during reads (Call)

`withSyncedRead` runs under `LockMode.Shared` with `allowRepair = false`. If `syncIndexLocked`
discovers an uncommitted EOF torn tail while `RecoveryPolicy.RepairTornTail` is active, it returns
`SyncResult.NeedsExclusiveRepair` without mutating disk or `indexRef`; `withSyncedRead` releases
the `Shared` lock, acquires `LockMode.Exclusive`, runs `syncIndexLocked(allowRepair = true)` to
repair the prefix atomically, and executes the read action.

### JSONL-STORE-5. `isClosed` returns `Boolean < Sync` (Call)

Because closed state lives in Kyo `AtomicBoolean` (no `var` or hidden mutable state), `isClosed`
has signature `Boolean < Sync`.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Mutable `LogIndex` (`Map` / `Array` / `mut max_global_position`) and `mut closed: Bool` | Immutable `LogIndex` in `AtomicRef[LogIndex]` and `AtomicBoolean` (`isClosed: Boolean < Sync`) | Functional Scala + Kyo explicit effects, zero `var` (JSONL-STORE-1, JSONL-STORE-5) | Call |
| `with_fs_lock` shuttling `R?` through `let mut` | Direct generic `fs.withLock[R]` returning `R < (Async & Abort[EventStoreError])` via typed error translation | Eliminates mutable cells cleanly (JSONL-FMT-4) | Call |
| `clock.now()` called before `StreamVersion`/`GlobalPosition` overflow check in `append_impl` | Preflight `StreamVersion`/`GlobalPosition` overflow before `clock.now` | Matches Wave B `InMemoryEventStore` zero-clock-read-on-overflow guarantee (JSONL-STORE-3) | Call |
| `JsonlStore::close` uses `@async.protect_from_cancel` | `Async.uninterruptible` around `withInProcessGate` | Idiomatic Kyo RC7 uninterruptible finalization (JSONL-STORE-2) | Call |

## Test Mapping

| Source test suite | Scala test suite (`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`) |
| --- | --- |
| `pkgs/eventing-jsonl/core/store_test.mbt` | `JsonlStoreTest.scala` |
| `tests/jsonl-conformance/in_memory_conformance_test.mbt` | `JsonlInMemoryConformanceTest.scala` (both `SingleLog` and `PerStream`) |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `PerStream` cross-handle sync discovering a new stream file whose events have `GlobalPosition` interleaved with already-indexed streams | `LogIndex.applyStagedUpdates` sorts `globalRecords` by `globalPosition` in `PerStream` mode whenever new records are inserted |
| `JsonlEventStore.readStream` / `readAll` reading full files instead of lazy byte ranges | Unit test in `JsonlStoreTest` asserts `InMemoryFileSystem.readRangeCalls` equals the exact requested `BatchSize` slice (not total event count) |
| Error propagation across `JsonlFileSystem.withLock` when `body` aborts with `EventStoreError` vs lock aborts with `JsonlFsError` | Run `Abort.run[EventStoreError]` inside `withLock` (preserving `Result.Failure` and `Result.Panic` intact) and map only outer `JsonlFsError` to `EventStoreError.StorageError` / `JsonlOpenError` |
