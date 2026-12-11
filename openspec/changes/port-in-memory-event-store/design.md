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
- Preserve exact source validation ordering and clock-read discipline (do not read `clock.now` on
  empty append, conflict, duplicate ID, invalid stream type, or idempotent retry).
- Verify all 7 conformance areas, all 9 runner/projection acceptance scenarios, and the deferred
  Wave A codec-store scenario on JVM, Scala.js, and Scala Native.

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
  where `enum AppendPlan` is:
  - `case AlreadyDone(result: AppendResult)` (empty batch or matched idempotent retry)
  - `case Commit(actual: Maybe[StreamVersion], effectiveStreamType: Maybe[StreamType])`
- `commitAppend(streamId, plan: AppendPlan.Commit, events, recordedAt): Either[EventStoreError, (InMemoryEventStoreState, AppendResult)]`
- `readStream(streamId, options): Chunk[StoredEvent[Payload]]`
- `readAll(options): Chunk[StoredEvent[Payload]]`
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
   - `Left(err)` -> `Abort.fail(err)` immediately (without calling `clock.now`).
   - `Right(AppendPlan.AlreadyDone(result))` -> return `result` immediately (without calling
     `clock.now` or updating `stateRef`).
   - `Right(commit: AppendPlan.Commit)` -> read `recordedAt <- clock.now` (or reuse `recordedAt`
     if a CAS retry occurs so a counting clock is read at most once per committed append!), compute
     `current.commitAppend(streamId, commit, events, recordedAt)` -> `Left(err)` aborts,
     `Right((nextState, result))` attempts `stateRef.compareAndSet(current, nextState)`. If CAS
     returns `true`, return `result`; if `false`, recurse with the latest `stateRef.get`.

This guarantees atomic multi-event commits, zero mutable aliasing, fiber-safe concurrency on JVM,
Scala.js, and Scala Native, and zero spurious clock ticks on rejected, empty, or idempotent-retry
appends.

### MEM-2. Exact MoonBit validation order and idempotent retry semantics (Call)

`validateAndPrepareAppend` preserves the exact step order of `in_memory_event_store.mbt`:

1. **Intra-batch uniqueness:** reject duplicate `EventId` within `events` with
   `EventStoreError.DuplicateEventId(streamId, id)` (even before checking `expectedVersion`).
2. **ExpectedVersion check & idempotent retry:**
   - If `!expectedVersion.matches(actual)`:
     - Check idempotent retry on existing stream events:
       - `ExpectedVersion.NoStream` maps to start index `0L`; `ExpectedVersion.Exact(v)` maps to
         start index `v.value`; `Any` and `StreamExists` never match idempotent retry.
       - Non-empty `events` whose `EventId` sequence equals `existing.slice(start, start + len)`
         matches even if newer events were appended afterward.
       - Verify `resolveExistingStreamType(streamId, existingType, suppliedType)` (failing with
         `InvalidStream` if a mismatched `StreamType` is supplied on retry).
       - Return `AppendPlan.AlreadyDone(originalAppendResult)`.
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
6. **Version and position assignment:** assign consecutive `StreamVersion` (overflow ->
   `StorageError("stream version overflow")`) and strictly increasing `GlobalPosition` (overflow ->
   `StorageError("global position overflow")`), stamping every event in the batch with `recordedAt`.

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
| `Payload::clone()` on every read and append | No `clone()` needed | `Payload` (`kyo.Structure.Value` / `Chunk[Byte]`) and `Chunk` are deeply immutable | Call |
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
