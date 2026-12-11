# Design

## Context

`port-event-store-contract` ports `moonrockz/eventing` `openspec/specs/event-store-contract` at
pinned commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `eventing-core`, together
with the explicit `EventClock` and `IdGenerator` shell service ports deferred from Wave A (`PRIM-8`
on bead `eventing-scala-9gj.2`).

Under the 2026-12-11 Owner decision, `eventing-core` keeps pure domain primitives pure while
hosting the Kyo-effectful `EventStore`, `CheckpointStore`, and `SnapshotStore` contracts,
`DeciderRunner`, and Live and Checkpointed catch-up projection runners using `kyo("kyo-core")`.

## Goals / Non-Goals

**Goals:**

- Model every contract error, option, outcome, policy, and snapshot as immutable Scala 3 ADTs with
  smart constructors and exhaustive pattern matching.
- Give every effectful contract and runner operation a precise Kyo effect row:
  `A < (Async & Abort[EventStoreError])` for stores and runners, and `A < Sync` for `EventClock`
  and `IdGenerator`.
- Keep `SnapshotCodec[S]` a pure type class (`Either[CodecError, ...]`), matching `EventCodec[E]`.
- Implement `DeciderRunner`, `Projections.projectStream`, and `CatchUpRunner` with pure Kyo
  recursion (no `var`, no `while`, no `throw`, no `.eval`).

**Non-Goals:**

- In-memory or persistent store implementations (covered by `port-in-memory-event-store` and Waves
  C–D).
- Shared conformance harness and BDD test kit (covered by `port-testing-kits`).
- Live push subscription streams.

## Domain Types (ADTs) and Workflow Signatures

All public types live in package `moonrockz.eventing` under `modules/core/src/main/scala/moonrockz/eventing/`.

### Simple Types (`opaque type`)

```scala
enum RetryPolicyError:
  case NonPositiveMaxAttempts(maxAttempts: Int)

opaque type RetryPolicy = Int
object RetryPolicy:
  def parse(maxAttempts: Int): Either[RetryPolicyError, RetryPolicy]
  val noRetry: RetryPolicy // 1
  val default: RetryPolicy // 3
  given Ordering[RetryPolicy]
  extension (policy: RetryPolicy) def maxAttempts: Int
```

### Sum Types (`enum`)

```scala
enum EventStoreError:
  case ConcurrencyConflict(
    streamId: StreamId,
    expected: ExpectedVersion,
    actual: Maybe[StreamVersion]
  )
  case DuplicateEventId(streamId: StreamId, eventId: EventId)
  case CodecError(error: moonrockz.eventing.CodecError)
  case InvalidStream(streamId: StreamId, reason: String)
  case StorageError(reason: String)

enum ReadDirection:
  case Forward
  case Backward

enum SnapshotPolicyError:
  case NonPositiveInterval(interval: Int)

enum CommandOutcome[+S, +E, +R]:
  case Accepted(state: S, events: Chunk[StoredEvent[E]])
  case NoOp(state: S)
  case Rejected(rejection: R)

enum SnapshotWriteMode:
  case ReadOnly
  case ReadWrite(clock: EventClock, policy: SnapshotPolicy)
```

Extension methods on `CommandOutcome[S, E, R]` (functions over ADTs, no case overrides):
`isAccepted: Boolean`, `isNoOp: Boolean`, `isRejected: Boolean`, `state: Maybe[S]`,
`events: Chunk[StoredEvent[E]]`, `rejection: Maybe[R]`.

### Product Types (`final case class`)

```scala
final case class AppendResult(
  streamId: StreamId,
  nextExpectedVersion: Maybe[StreamVersion],
  lastGlobalPosition: Maybe[GlobalPosition],
  recordedEvents: Chunk[StoredEvent[Payload]]
)

final case class ReadStreamOptions(
  fromVersion: Maybe[StreamVersion] = Maybe.Absent,
  direction: ReadDirection = ReadDirection.Forward,
  batchSize: Maybe[BatchSize] = Maybe.Absent
)

final case class ReadAllOptions(
  afterPosition: Maybe[GlobalPosition] = Maybe.Absent,
  streamType: Maybe[StreamType] = Maybe.Absent,
  batchSize: Maybe[BatchSize] = Maybe.Absent
)

final case class Snapshot(
  streamId: StreamId,
  streamVersion: StreamVersion,
  schemaVersion: SchemaVersion = SchemaVersion.first,
  payload: Payload,
  recordedAt: Timestamp
)

final case class SnapshotPolicy private (interval: Maybe[Int])
object SnapshotPolicy:
  val never: SnapshotPolicy
  val always: SnapshotPolicy // interval = Present(1)
  def every(interval: Int): Either[SnapshotPolicyError, SnapshotPolicy]
  extension (policy: SnapshotPolicy)
    def shouldSnapshot(
      previousSnapshotVersion: Maybe[StreamVersion],
      newVersion: StreamVersion
    ): Boolean

final case class CatchUpSummary(
  eventsProcessed: Int,
  lastPosition: Maybe[GlobalPosition]
)
```

`ReadStreamOptions` exposes `default`, `withFromVersion`, `withDirection`, and `withBatchSize`.
`ReadAllOptions` exposes `default`, `withAfterPosition`, `withStreamType`, and `withBatchSize`.

### Ports and Type Classes (`trait`)

```scala
trait EventClock:
  def now: Timestamp < Sync

object EventClock:
  def apply(nowFn: => Timestamp < Sync): EventClock
  def fixed(timestamp: Timestamp): EventClock
  val fromKyoClock: EventClock

trait IdGenerator:
  def next: EventId < Sync

object IdGenerator:
  def apply(nextFn: => EventId < Sync): IdGenerator
  def fixed(eventId: EventId): IdGenerator

trait EventStore:
  def append(
    streamId: StreamId,
    expectedVersion: ExpectedVersion,
    events: Chunk[ProposedEvent],
    streamType: Maybe[StreamType] = Maybe.Absent
  ): AppendResult < (Async & Abort[EventStoreError])

  def readStream(
    streamId: StreamId,
    options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError])

  def readAll(
    options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError])

  def streamVersion(
    streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError])

trait CheckpointStore:
  def load(projection: ProjectionName): Maybe[GlobalPosition] < (Async & Abort[EventStoreError])
  def save(projection: ProjectionName, position: GlobalPosition): Unit < (Async & Abort[EventStoreError])

trait SnapshotStore:
  def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError])
  def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError])

trait SnapshotCodec[S]:
  def schemaVersion: SchemaVersion = SchemaVersion.first
  def encode(state: S): Either[CodecError, Payload]
  def decode(payload: Payload): Either[CodecError, S]

trait ProjectionHandler[E]:
  def handle(batch: Chunk[StoredEvent[E]]): Unit < (Async & Abort[EventStoreError])
```

`SnapshotCodec` provides `SnapshotCodec.apply[S](using codec: SnapshotCodec[S])` (summoner),
`SnapshotCodec.instance[S](schemaVersion = SchemaVersion.first)(encode = ..., decode = ...)`
(matching `EventCodec`), and pure extension workflows:
- `encodeSnapshot(streamId, streamVersion, state, recordedAt): Either[CodecError, Snapshot]`
- `decodeSnapshot(snapshot): Either[CodecError, Maybe[S]]` (returns `Right(Maybe.Absent)` on
  `schemaVersion` mismatch; `Left(err)` on matching `schemaVersion` with malformed payload).

### Runner Workflows

```scala
final case class SnapshotSource[S] private (store: SnapshotStore, codec: SnapshotCodec[S])
object SnapshotSource:
  def apply[S](store: SnapshotStore)(using codec: SnapshotCodec[S]): SnapshotSource[S] =
    new SnapshotSource(store, codec)

final case class SnapshotConfig[S] private (
  source: SnapshotSource[S],
  writeMode: SnapshotWriteMode
)
object SnapshotConfig:
  def apply[S](
    store: SnapshotStore,
    clock: EventClock,
    policy: SnapshotPolicy = SnapshotPolicy.never
  )(using codec: SnapshotCodec[S]): SnapshotConfig[S]
  def readOnly[S](store: SnapshotStore)(using codec: SnapshotCodec[S]): SnapshotConfig[S]

final case class DeciderRunner[C, S, E, R] private (
  store: EventStore,
  decider: Decider[C, S, E, R],
  codec: EventCodec[E],
  idGenerator: IdGenerator,
  streamType: Maybe[StreamType],
  readBatchSize: Maybe[BatchSize],
  retryPolicy: RetryPolicy,
  snapshots: Maybe[SnapshotConfig[S]]
):
  def execute(
    streamId: StreamId,
    command: C,
    metadata: EventMetadata = EventMetadata.empty
  ): CommandOutcome[S, E, R] < (Async & Abort[EventStoreError])

object Projections:
  def projectStream[S, E](
    store: EventStore,
    streamId: StreamId,
    view: View[S, E],
    upcaster: Maybe[Upcaster] = Maybe.Absent,
    batchSize: Maybe[BatchSize] = Maybe.Absent,
    snapshots: Maybe[SnapshotSource[S]] = Maybe.Absent
  )(using codec: EventCodec[E]): S < (Async & Abort[EventStoreError])

final case class CatchUpRunner[E] private (
  store: EventStore,
  checkpoints: CheckpointStore,
  projectionName: ProjectionName,
  batchSize: BatchSize,
  codec: EventCodec[E],
  handler: ProjectionHandler[E],
  streamType: Maybe[StreamType]
):
  def catchUpOnce: CatchUpSummary < (Async & Abort[EventStoreError])
  def catchUpAll: CatchUpSummary < (Async & Abort[EventStoreError])
```

Factory constructors `DeciderRunner.apply` and `CatchUpRunner.apply` accept optional
`upcaster: Maybe[Upcaster] = Maybe.Absent` and `(using codec: EventCodec[E])`, applying
`codec.withUpcaster(u)` once so read-time upcasting runs before decode while `codec.encode` stays
unchanged.

## Decisions

### STORE-1. Kyo effect rows for store contracts and runners (Owner)

Every store contract (`EventStore`, `CheckpointStore`, `SnapshotStore`) and runner
(`DeciderRunner.execute`, `Projections.projectStream`, `CatchUpRunner.catchUpOnce`,
`CatchUpRunner.catchUpAll`, `ProjectionHandler.handle`) returns `A < (Async & Abort[EventStoreError])`.
This matches the 2026-12-11 Owner decision and keeps failures strictly typed in `Abort[EventStoreError]`
without `Throwable` or exceptions.

### STORE-2. `EventClock` name and total Kyo clock conversion (Call)

The explicit clock port is named `EventClock` instead of `Clock` because `import kyo.*` brings
`kyo.Clock` into scope. `EventClock.now` returns `Timestamp < Sync`.

`EventClock.fromKyoClock` converts `kyo.Clock.now` (`kyo.Instant`) totally without panicking on
extreme instants (`Instant.Min`, `Instant.Max`):
- Compare `instant` BEFORE converting to milliseconds:
  - if `instant <= kyo.Instant.Epoch`, return `Timestamp.zero`;
  - if `instant >= maxRepresentableInstant` (where `maxRepresentableInstant` is
    `kyo.Instant.fromJava(java.time.Instant.ofEpochMilli(Long.MaxValue))`), clamp to
    `Timestamp(Long.MaxValue)`;
  - otherwise convert `instant.toJava.toEpochMilli` (guaranteed within `0L..Long.MaxValue` without
    nanosecond `kyo.Duration` saturation past year 2262) into `Timestamp`.

### STORE-3. `SnapshotWriteMode` sum type and single `SnapshotSource.apply` (Call)

In MoonBit, `SnapshotConfig` holds both a `policy: SnapshotPolicy` and an optional `writer`. In
Scala, `SnapshotConfig` holds `writeMode: SnapshotWriteMode` (`ReadOnly` vs
`ReadWrite(clock, policy)`), so a read-only snapshot configuration can never pair with a non-`Never`
policy or a missing clock. `.policy` returns `SnapshotPolicy.never` for `ReadOnly` and `policy` for
`ReadWrite`.

`SnapshotSource` uses a `private` primary constructor and exposes a single companion
`SnapshotSource.apply[S](store: SnapshotStore)(using codec: SnapshotCodec[S])` so there is no
erasure collision (`E120`) while supporting both inferred `SnapshotSource(store)` and explicit
`SnapshotSource(store)(using codec)`.

### STORE-4. `SnapshotCodec[S]` as a type class alongside `EventCodec[E]` (Call)

`SnapshotCodec[S]` is a `trait` type class asked via `using` in `SnapshotSource.apply` and
`SnapshotConfig.apply` / `readOnly`, consistent with `EventCodec[E]` in Wave A. `SnapshotSource`
and `SnapshotConfig` also allow explicit passing via `using`.

### STORE-5. Snapshot restore fallback, terminal version pagination, and replay-consistent post-append decoding (Call)

Matching `snapshot_support.mbt:196-213`, `SnapshotSource.tryRestore` returns `Maybe.Absent` when:
- no snapshot exists for `streamId`,
- the loaded snapshot carries a different `streamId`,
- `codec.decodeSnapshot` returns `Right(Maybe.Absent)` (schema version mismatch), or
- `codec.decodeSnapshot` returns `Left(_)` (corrupt/unreadable snapshot payload).

Only `SnapshotStore.load` storage failures abort with `EventStoreError`.

**Terminal `StreamVersion` (`Long.MaxValue`) pagination rules (`decider_runner.mbt:140-198`):**
- When `tryRestore` loads a snapshot at `StreamVersion(Long.MaxValue)`, `snapVersion.next` returns
  `Left(OverflowError)` and `foldStreamWithStore` skips `readStream` completely (zero tail reads),
  returning the restored snapshot state and version.
- During paginated `readStream`, when a full page ends at `StreamVersion(Long.MaxValue)`,
  `pageLast.next` returns `Left(OverflowError)` and pagination terminates cleanly after folding
  that page without issuing another read.

**Post-append replay consistency (improvement over MoonBit `decider_runner.mbt:348-355`):**
After `store.append` succeeds, `DeciderRunner.execute` ALWAYS decodes `appendResult.recordedEvents`
through `effectiveCodec.decodeStored` and computes `newState = decider.foldFrom(currentState,
decodedEvents.map(_.data))` (instead of optimistically substituting `emitted` when lengths match).
If an idempotent retry returned a competing commit's stored event for the same `EventId`, both
`CommandOutcome.Accepted(newState, decodedEvents)` and any persisted `Snapshot` agree with the
committed event log. When `SnapshotConfig` writes a snapshot after a successful append, encode or
`SnapshotStore.save` failures abort with `EventStoreError` without rolling back the
already-committed events.

### STORE-6. Pure Kyo recursion and panic-preserving `Abort.run` retry handling (Call)

- Stream pagination (`foldStreamWithStore`), `DeciderRunner.execute` retry attempts, and
  `CatchUpRunner.catchUpAll` batch loops use recursive Kyo helper functions rather than `var`,
  `while`, or `for ;;` loops.
- `DeciderRunner.execute` handles `EventStoreError.ConcurrencyConflict` via `Abort.run[EventStoreError]`
  on `store.append`, matching ALL THREE `Result` cases explicitly so adapter panics are never
  swallowed or turned into `MatchError`:
  - `case Result.Success(appendResult) => ...`
  - `case Result.Failure(conflict: EventStoreError.ConcurrencyConflict) if attempt < maxAttempts => loop(attempt + 1)`
  - `case Result.Failure(err) => Abort.fail(err)`
  - `case Result.Panic(cause) => Abort.panic(cause)`
- Batch decoding (`decodeEventBatch`) folds over `Chunk[StoredEvent[Payload]]` purely via
  `Either`, lifting the first `Left(codecErr)` into `Abort.fail(EventStoreError.CodecError(codecErr))`.
- Event encoding in `DeciderRunner.execute` maps `emitted` via `Kyo.foreach`, lifting `CodecError`
  into `Abort.fail(EventStoreError.CodecError(err))` and reading `idGenerator.next` under `Sync`.

### STORE-7. `CommandOutcome.Accepted` constructor vs runner guarantee (Call)

Matching MoonBit's `pub(all) enum CommandOutcome[S, E, R]`, `CommandOutcome` is a public `enum`
whose `Accepted(state, events)` case accepts any `Chunk[StoredEvent[E]]` for ergonomic pattern
matching and test construction, while `DeciderRunner.execute` guarantees that `NoOp` is returned
when `emitted.isEmpty` and `Accepted` is returned only for non-empty committed event batches.

## Laws

Verified in `EventStoreContractLaws` (`modules/core/src/test/scala/moonrockz/eventing/`):

1. **`RetryPolicy` parse & order laws:** positive `Int` values (`>= 1`) round-trip through
   `RetryPolicy.parse` and preserve `Ordering`; non-positive values (`<= 0`) fail with
   `RetryPolicyError.NonPositiveMaxAttempts`.
2. **`SnapshotPolicy` parse & threshold laws:** `SnapshotPolicy.every(n)` accepts `n >= 1` and
   rejects `n <= 0` with `SnapshotPolicyError.NonPositiveInterval`; `never.shouldSnapshot` is
   always `false`; `always.shouldSnapshot(prev, next)` is `true` iff `next > prev` (or `prev` is
   `Absent`); `every(k).shouldSnapshot(prev, next)` is `true` iff `next - prevBase >= k`.
3. **`SnapshotCodec` round-trip and schema mismatch laws:** `decodeSnapshot(encodeSnapshot(s))`
   returns `Right(Maybe.Present(s))` for matching `SchemaVersion`, and `Right(Maybe.Absent)` for
   any differing `SchemaVersion`.
4. **`ReadStreamOptions` / `ReadAllOptions` immutability laws:** `with*` updaters replace only the
   targeted field and leave the original value unchanged.
5. **`CommandOutcome` accessor laws:** `isAccepted`, `isNoOp`, `isRejected` partition the sum type
   exhaustively; `state` is `Present` iff not `Rejected`; `events` returns the carried `Chunk` for
   `Accepted` and `Chunk.empty` for `NoOp`/`Rejected`; `rejection` is `Present` iff `Rejected`;
   and every `CommandOutcome.Accepted` returned by `DeciderRunner.execute` carries non-empty
   `events`.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| `async fn ... raise EventStoreError` (MoonBit core async) | `A < (Async & Abort[EventStoreError])` (`kyo-core`) | Standard Kyo effect system for store contracts and runners (Owner decision, 2026-12-11) | Owner |
| `Clock(() -> Timestamp)` and `IdGenerator(() -> EventId)` | `trait EventClock { def now: Timestamp < Sync }` and `trait IdGenerator { def next: EventId < Sync }` | Explicit `Sync` effect prevents hidden side effects; `EventClock` avoids name collision with `kyo.Clock`; `EventClock.fromKyoClock` bridges `kyo.Clock` | Call |
| `SnapshotCodec[S]` passed as explicit parameter | `trait SnapshotCodec[S]` type class (`using`) | Consistent with `EventCodec[E]` and `CODING_STANDARDS.md` type-class rule | Call |
| `SnapshotConfig` with `policy` + `writer?` | `SnapshotConfig` with `writeMode: SnapshotWriteMode` (`ReadOnly` / `ReadWrite`) | Makes invalid read-only + active-policy states unrepresentable | Call |
| `ReadOnlyArray[T]` and `T?` | `Chunk[T]` and `Maybe[T]` (`kyo-data`) | Standard Kyo immutable data types | Owner |
| `Payload::clone()` in `AppendResult`, `Snapshot`, `SnapshotCodec` | No `clone()` needed | `Payload` (`kyo.Structure.Value` / `Chunk[Byte]`) is deeply immutable in Scala | Call |
| `suberror EventStoreError` / `RetryPolicyError` / `SnapshotPolicyError` | Closed `enum` types | Idiomatic Scala 3 sum types with exhaustive matching under `-Werror` | Call |
| `for ;;` / `let mut` loops in `DeciderRunner` and `CatchUpRunner` | Pure Kyo recursive helpers and `Either` folds | Functional Scala rule (no `var`, no `while`) | Call |
| `DeciderRunner` optimistic substitution of `emitted` when `recorded.length == emitted.length` | Always decodes `appendResult.recordedEvents` and folds decoded events into `newState` and snapshots | Prevents snapshot/state divergence if an idempotent append retry returns a competing commit's event for the same `EventId` (STORE-5) | Call |
| Four targets (`wasm`, `wasm-gc`, `js`, `native`) | Three targets (`jvm`, `js`, `native`) | Scala cross-platform targets (Owner decision, 2026-12-10) | Owner |

## Test Mapping

| Source test suite | Scala test suite (`modules/core/src/test/scala/moonrockz/eventing/`) |
| --- | --- |
| `pkgs/eventing/event_store_test.mbt` | `EventStoreContractTest.scala` |
| `pkgs/eventing/snapshot_support_test.mbt` | `SnapshotSupportTest.scala` |
| `pkgs/eventing/decider_runner_test.mbt` | `DeciderRunnerTest.scala` (using a minimal local stub `EventStore`/`SnapshotStore`) |
| `pkgs/eventing/projections_test.mbt` | `ProjectionsTest.scala` (using minimal local stub stores) |
| Contract laws (`RetryPolicy`, `SnapshotPolicy`, `SnapshotCodec`, options, `CommandOutcome`) | `EventStoreContractLaws.scala` |

End-to-end acceptance scenarios (`runners_and_projections.feature`) run against `InMemoryEventStore`
in `eventing-memory` under `port-in-memory-event-store`.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `kyo-core` pulls JMH transitively on JVM | Added via `kyo("kyo-core")` in `build.sbt` and verified by `checkKyoDependencies` in `mise run lint` |
| `EventStoreError.CodecError` shares a short name with `moonrockz.eventing.CodecError` | Qualify the wrapped field type as `moonrockz.eventing.CodecError`; verified with `-Werror` |
| Deep pagination in `foldStreamWithStore` or `CatchUpRunner.catchUpAll` could blow the stack if implemented naively | Kyo trampolines `flatMap` chains across heap frames, so Kyo recursion is stack-safe for arbitrary page counts; add a multi-page pagination test |
