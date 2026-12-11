# Design

## Context

`port-in-memory-event-store` ports `moonrockz/eventing` `openspec/specs/in-memory-event-store` at
pinned commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `modules/memory`
(`eventing-memory`). It also wires `InMemoryEventStore` to the shared `eventing-conformance` suite,
ports `runners_and_projections.feature` acceptance scenarios, and completes the deferred Wave A
in-memory codec-store scenario (`CODEC-4` on bead `eventing-scala-9gj.2`).

## Goals / Non-Goals

**Goals:**

- Separate all append, concurrency, idempotency, stream-type, and read-pagination logic into a pure
  immutable state transition engine (`InMemoryEventStoreState`).
- Wrap state in Kyo `AtomicRef` so concurrent appends are atomic via compare-and-swap (CAS) without
  mutable collections (`Array`, `mutable.Map`) or hidden side effects.
- Isolate stored payloads against caller-retained `Span[Byte]` backing-array mutations inside
  `Structure.Value.Bytes` leaves on both write and read boundaries.
- Preserve exact source validation ordering, 64-bit bounds safety before `Int` indexing, and
  zero-clock-read preflight on invalid, empty, idempotent-retry, or overflowing appends (while
  documenting the concurrent CAS-loser speculative read trade-off).
- Verify all 7 conformance areas (both individually and through `runAllConformanceChecks` with
  7 creations and 7 cleanups), all 9 runner/projection acceptance scenarios, and the deferred Wave
  A codec-store scenario on JVM, Scala.js, and Scala Native.

**Non-Goals:**

- Durable file or database storage (Waves C and D).
- Unbounded live subscription streams.

## Domain Types (ADTs) and Workflow Signatures

All public types live in package `moonrockz.eventing.memory` under
`modules/memory/src/main/scala/moonrockz/eventing/memory/`.

### Pure Core State (package-private)

```scala
private[memory] final case class InMemoryEventStoreState(
  streams: Map[StreamId, Vector[StoredEvent[Payload]]],
  streamTypes: Map[StreamId, Maybe[StreamType]],
  globalLog: Vector[StoredEvent[Payload]],
  knownEventIds: Set[EventId]
)
```

Pure workflows on `InMemoryEventStoreState`:
- `validateAndPrepareAppend(streamId, expectedVersion, events, streamType): Either[EventStoreError, AppendPlan]`
  (preflights intra-batch uniqueness, `ExpectedVersion` / idempotent retry, `StreamType`
  consistency, empty batch, global `EventId` uniqueness, AND `StreamVersion` / `GlobalPosition`
  64-bit overflow before the shell reads `clock.now`), where `enum AppendPlan` is:
  - `case AlreadyDone(result: AppendResult)` (empty batch or matched idempotent retry)
  - `case Commit(actual: Maybe[StreamVersion], effectiveStreamType: Maybe[StreamType], plannedVersions: Chunk[StreamVersion], plannedPositions: Chunk[GlobalPosition])`
- `commitAppend(streamId, plan: AppendPlan.Commit, events, recordedAt): (InMemoryEventStoreState, AppendResult)`
  (total after `validateAndPrepareAppend` preflight; isolates `Structure.Value.Bytes` leaves)
- `readStream(streamId, options): Chunk[StoredEvent[Payload]]` (checks all `StreamVersion` bounds
  in `Long` before converting to `Int`; isolates `Structure.Value.Bytes` leaves)
- `readAll(options): Chunk[StoredEvent[Payload]]` (checks `GlobalPosition` bounds in `Long` before
  converting to `Int`; applies `BatchSize` after `StreamType` filtering; isolates
  `Structure.Value.Bytes` leaves)
- `streamVersion(streamId): Maybe[StreamVersion]`

### Public Kyo Shell Types

```scala
final class InMemoryEventStore private (
  private val clock: EventClock,
  private val stateRef: AtomicRef[InMemoryEventStoreState]
) extends EventStore:
  def appendSync(
    streamId: StreamId,
    expectedVersion: ExpectedVersion,
    events: Chunk[ProposedEvent],
    streamType: Maybe[StreamType] = Maybe.Absent
  ): AppendResult < (Sync & Abort[EventStoreError])

  def readStreamSync(
    streamId: StreamId,
    options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < Sync

  def readAllSync(
    options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < Sync

  def streamVersionSync(streamId: StreamId): Maybe[StreamVersion] < Sync

  // EventStore overrides delegate directly to *Sync (Sync is a sub-effect of Async in Kyo)

object InMemoryEventStore:
  def init(clock: EventClock): InMemoryEventStore < Sync

final class InMemoryCheckpointStore private (
  private val stateRef: AtomicRef[Map[ProjectionName, GlobalPosition]]
) extends CheckpointStore:
  def loadSync(projection: ProjectionName): Maybe[GlobalPosition] < Sync
  def saveSync(projection: ProjectionName, position: GlobalPosition): Unit < Sync

object InMemoryCheckpointStore:
  def init: InMemoryCheckpointStore < Sync

final class InMemorySnapshotStore private (
  private val stateRef: AtomicRef[Map[StreamId, Snapshot]]
) extends SnapshotStore:
  def loadSync(streamId: StreamId): Maybe[Snapshot] < Sync
  def saveSync(snapshot: Snapshot): Unit < Sync

object InMemorySnapshotStore:
  def init: InMemorySnapshotStore < Sync
```

## Decisions

### MEM-1. Pure immutable `InMemoryEventStoreState` + Kyo `AtomicRef` CAS loop (Call)

In MoonBit, `InMemoryEventStore` mutates `Map` and `Array` fields in place inside `append_sync`.
In Scala, `InMemoryEventStoreState` uses immutable `Map`, `Vector`, and `Set`, and all validation
and state transitions are pure functions returning `Either[EventStoreError, ...]`.
`InMemoryEventStore` updates `AtomicRef[InMemoryEventStoreState]` via a recursive Kyo CAS loop:

1. Read `current <- stateRef.get`.
2. Run pure `current.validateAndPrepareAppend(...)`:
   - `Left(err)` -> `Abort.fail(err)` immediately (zero `clock.now` calls, including on version or
     position overflow because both coordinates are preflighted in step 2).
   - `Right(AppendPlan.AlreadyDone(result))` -> return `result` immediately (zero `clock.now` calls
     and no `stateRef` update).
   - `Right(commit: AppendPlan.Commit)` -> read `recordedAt <- clock.now` once (reusing that
     cached `recordedAt` across CAS retries within the same invocation), compute
     `(nextState, result) = current.commitAppend(streamId, commit, events, recordedAt)`, and
     attempt `stateRef.compareAndSet(current, nextState)`. If CAS returns `true`, return `result`;
     if `false`, recurse with the latest `stateRef.get` (carrying the cached `recordedAt` so at
     most one clock read ever occurs per invocation).

Because CAS is non-blocking, if two concurrent invocations both pass validation on the same state
and sample `clock.now`, the losing invocation still consumes at most one speculative `clock.now`
read before observing conflict or idempotent retry on its next iteration. Sequential conflicts,
empty batches, idempotent retries, invalid stream types, duplicate IDs, and overflows consume zero
clock reads. This concurrency trade-off is documented in the differences table below.

### MEM-1b. Deep isolation of `Structure.Value.Bytes` leaves (Call)

While `Payload.Binary(Chunk[Byte], ContentType)` and `Vector` are immutable, `Payload.Json` holds
`kyo.Structure.Value`, whose `Structure.Value.Bytes(Span[Byte])` leaf can wrap a caller-retained
`Array[Byte]` (`Span.fromUnsafe`) or expose its backing array (`toArrayUnsafe`). To preserve
complete history isolation, `InMemoryEventStore` and `InMemorySnapshotStore` copy `Bytes` leaves
into freshly allocated `Span.from(span.toArrayUnsafe.clone())` recursively across `Record`,
`Sequence`, `MapEntries`, and `VariantCase` both when storing a payload and when returning a
payload in append results, idempotent retry receipts, reads, and snapshots.

### MEM-2. Exact MoonBit validation order, 64-bit bounds safety, and idempotent retry semantics (Call)

`validateAndPrepareAppend` preserves the exact step order of `in_memory_event_store.mbt`:

1. **Intra-batch uniqueness:** reject duplicate `EventId` within `events` with
   `EventStoreError.DuplicateEventId(streamId, id)` (even before checking `expectedVersion`).
2. **ExpectedVersion check & idempotent retry:**
   - If `!expectedVersion.matches(actual)`:
     - Check idempotent retry on existing stream events using 64-bit bounds BEFORE narrowing to
       `Int`:
       - `ExpectedVersion.NoStream` maps to `start64 = 0L`; `ExpectedVersion.Exact(v)` maps to
         `start64 = v.value`; `Any` and `StreamExists` never match idempotent retry (they proceed
         through normal version matching and global `DuplicateEventId` checks).
       - Require `events.nonEmpty`, `start64 >= 0L`, `start64 <= existing.length.toLong`, and
         `events.length.toLong <= existing.length.toLong - start64` BEFORE converting `start64` to
         `Int` (preventing 32-bit truncation bugs for values like `2^32` or `Long.MaxValue`).
       - Matching checks the contiguous `EventId` slice `[start, start + len)` (even if newer
         events were appended afterward, or if the slice spans events originally committed in
         separate batches, matching `in_memory_event_store.mbt:110`), then verifies
         `resolveExistingStreamType(streamId, existingType, suppliedType)` (failing with
         `InvalidStream` on mismatched `StreamType`).
       - Reconstruct `AppendResult` from that stored slice (`nextExpectedVersion = last.streamVersion`,
         `lastGlobalPosition = last.globalPosition`, isolated `recordedEvents = slice`) and return
         `AppendPlan.AlreadyDone(result)`.
     - Otherwise fail with `EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actual)`.
3. **StreamType consistency on existing stream:**
   - Omitting `streamType` (`Maybe.Absent`) preserves the stream's existing `StreamType`.
   - Supplying `Present(s)` when the stream already has `Present(e)` succeeds iff `s == e`, else
     `EventStoreError.InvalidStream`.
   - Supplying `Present(_)` when the stream already exists with `Absent` fails with
     `EventStoreError.InvalidStream`.
4. **Empty batch check:** if `events.isEmpty`, return `AppendPlan.AlreadyDone` carrying
   `nextExpectedVersion = actual`, `lastGlobalPosition = streamLastGlobalPosition`, and
   `recordedEvents = Chunk.empty`.
5. **Global `EventId` uniqueness:** if any event's `EventId` is in `knownEventIds`, fail with
   `EventStoreError.DuplicateEventId(streamId, id)`.
6. **Version and position preflight:** compute consecutive `StreamVersion` (overflow ->
   `StorageError("stream version overflow")`) and strictly increasing `GlobalPosition` (overflow ->
   `StorageError("global position overflow")`) in pure code BEFORE reading `clock.now`.

`readStream` and `readAll` apply the same 64-bit bounds discipline (`fromVersion.value` /
`afterPosition.value` compared against `length.toLong` in `Long` before converting to `Int`), and
`readAll` applies `BatchSize` AFTER filtering by `StreamType`.

### MEM-3. `Sync` methods satisfy both zero-event-loop tests and `Async` trait contract (Call)

Because Kyo's `Sync` is a sub-effect of `Async`, `InMemoryEventStore`'s `appendSync`,
`readStreamSync`, `readAllSync`, and `streamVersionSync` require only `Sync` (no fiber scheduler or
async runtime), and `EventStore`'s `append`, `readStream`, `readAll`, and `streamVersion` simply
delegate to them. The same holds for `InMemoryCheckpointStore` and `InMemorySnapshotStore`.
Callers never run a side effect outside Kyo's effect row (obeying `CODING_STANDARDS.md` section 1).

### MEM-4. Deferred Wave A codec-store acceptance scenario (`CODEC-4`) (Call)

Wave A's `EventCodecUpcastingAcceptance` tested decoding a historical v1 `StoredEvent` value in
isolation because `InMemoryEventStore` did not exist yet. `port-in-memory-event-store` adds the
full store-backed check in `modules/memory/src/test/scala/moonrockz/eventing/memory/` proving that
loading and decoding a v1 deposit from `InMemoryEventStore` with an upcaster produces the current
v2 domain event while a raw `readStream` still observes `account.deposited.v1` and amount `500`.

## Laws

Verified in `InMemoryStoreLaws` (`modules/memory/src/test/scala/moonrockz/eventing/memory/`):

1. **Pure state transition determinism:** applying the same sequence of `(streamId, expectedVersion,
   events, streamType, recordedAt)` transitions to two empty `InMemoryEventStoreState` values
   produces identical states and `AppendResult`s.
2. **Sync/Async equivalence:** interleaving `appendSync`/`readStreamSync`/`readAllSync` with
   `EventStore` trait calls observes identical versions, positions, and events.
3. **Snapshot isolation:** reading a stream returns a `Chunk` that never changes after subsequent
   appends to the same stream.
4. **Pagination completeness:** concatenating forward `readStream` pages of any `BatchSize` equals
   an unbounded `readStream`, and reversing backward pages equals forward order; concatenating
   `readAll` pages of any `BatchSize` equals an unbounded `readAll`.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Mutable `Map` / `Array` fields in `InMemoryEventStore` with un-effected `*_sync` methods | Immutable `InMemoryEventStoreState` inside Kyo `AtomicRef` with `*Sync` methods returning `A < Sync` / `A < (Sync & Abort[EventStoreError])` | Functional Scala + Kyo explicit effects, no hidden mutation, fiber-safe CAS commits (MEM-1, MEM-3) | Call |
| `InMemoryEventStore(clock~)` direct constructor | `InMemoryEventStore.init(clock): InMemoryEventStore < Sync` (and `.init` for checkpoint/snapshot stores) | Allocating an `AtomicRef` is a `Sync` effect in Kyo | Call |
| `Payload::clone()` on every read and append | Recursive copy of `Structure.Value.Bytes(Span[Byte])` leaves on store write and read | `Chunk[Byte]` and `Vector` are immutable, but `kyo.Span` can alias a mutable backing `Array[Byte]` via `fromUnsafe`/`toArrayUnsafe` (MEM-1b) | Call |
| Single-threaded sequential append (`clock.now()` before overflow check) | Non-blocking `AtomicRef` CAS loop with overflow preflighted before `clock.now` | Sequential invalid/empty/retry/overflow appends consume 0 clock reads; a concurrent CAS-losing contender that reached commit consumes at most 1 speculative clock read before observing conflict or retry (MEM-1) | Call |
| `ReadOnlyArray[T]` and `T?` | `Chunk[T]` and `Maybe[T]` | Standard Kyo immutable data types | Owner |
| Four targets (`wasm`, `wasm-gc`, `js`, `native`) | Three targets (`jvm`, `js`, `native`) | Scala cross-platform targets (Owner decision, 2026-12-10) | Owner |

## Test Mapping

| Source test suite | Scala test suite (`modules/memory/src/test/scala/moonrockz/eventing/memory/`) |
| --- | --- |
| `pkgs/eventing/memory/in_memory_event_store_test.mbt` + `in_memory_stores_test.mbt` | `InMemoryEventStoreTest.scala`, `InMemoryStoresTest.scala`, `InMemoryStoreLaws.scala` |
| `tests/event-store-conformance/in_memory_conformance_test.mbt` (all 7 checks) | `InMemoryEventStoreConformanceTest.scala` |
| `tests/core-acceptance/runners_and_projections_acceptance_test.mbt` (`runners_and_projections.feature`, 9 scenarios) | `RunnersAndProjectionsAcceptance.scala` |
| `tests/core-acceptance/event_codec_upcasting_acceptance_test.mbt` (scenario 9 store check, deferred `CODEC-4`) | `EventCodecUpcastingStoreAcceptance.scala` |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| CAS retry on concurrent appends could call `clock.now` twice for one append | Cache the `recordedAt` timestamp on the first `Commit` attempt within `appendSync` so `clock.now` is called at most once per committed append and zero times on failure/empty/idempotent retry |
| `Vector` slicing for `Backward` reads or `fromVersion` bounds could have off-by-one errors | Pure `InMemoryEventStoreState` tests + property-based pagination laws + full conformance check 2 and check 4 |
| Scala Native link memory with four modules | `.jvmopts` already gives sbt `-Xmx4G`; verify `mise run check` across all four modules (`core`, `testkit`, `conformance`, `memory`) |
