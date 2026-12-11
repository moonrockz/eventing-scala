# Design

## Context

`port-testing-kits` ports `moonrockz/eventing` `openspec/specs/testing-kits` at pinned commit
`1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into two cross-platform modules:
`eventing-testkit` (`modules/testkit`) and `eventing-conformance` (`modules/conformance`). It also
ports the deferred Wave A determinism law (`PRIM-8` on bead `eventing-scala-9gj.2`).

## Goals / Non-Goals

**Goals:**

- Keep the BDD Given-When-Then `Decider` specification kit 100% pure (no Kyo effects, no `Unit`,
  no `throw`) with zero backtick syntax in Scala 3.
- Model `FakeClock` and `SequentialIdGenerator` with Kyo `AtomicRef` / `AtomicLong` so mutable test
  double state is explicit in the `Sync` effect row and fiber-safe across targets.
- Model `ConformanceHarness` with Kyo `Scope.acquireRelease` so fixture cleanup runs reliably on
  success, failure, and interruption.
- Port all seven shared conformance areas from `tests/event-store-conformance/checks.mbt` so every
  adapter (`eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`) executes
  the exact same contract checks on JVM, Scala.js, and Scala Native.

**Non-Goals:**

- Implementing `InMemoryEventStore` or running the conformance suite against it (done in
  `port-in-memory-event-store`).
- Porting MoonBit's `run_async_now` / `AsyncRunError` (`kyo-test` executes `Async` tests natively).

## Domain Types (ADTs) and Workflow Signatures

### `eventing-testkit` (`package moonrockz.eventing.testing`)

#### Sum Types (`enum`)

```scala
enum BddAssertionError:
  case EventsMismatch(expected: String, actual: String)
  case UnexpectedEvents(actual: String)
  case UnexpectedRejection(expected: String, actual: String)
  case ExpectedRejection(expected: String, actual: String)
  case RejectionMismatch(expected: String, actual: String)

enum FakeClockError:
  case NegativeDelta(millis: Long)
  case Overflow(baseMillis: Long, deltaMillis: Long)

enum SequentialIdGeneratorError:
  case EmptyPrefix(input: String)
  case SurroundingWhitespace(input: String)
  case ControlCharacter(input: String)
  case PrefixTooLong(input: String, maxLength: Int, actualLength: Int)
```

#### Pure BDD Specification Kit (`DeciderSpec.scala`)

```scala
final case class GivenContext[C, S, E, R] private (
  private val decider: Decider[C, S, E, R],
  history: Chunk[E],
  state: S
):
  def when(command: C): WhenResult[S, E, R]

object Given:
  def apply[C, S, E, R](
    decider: Decider[C, S, E, R],
    history: Chunk[E]
  ): GivenContext[C, S, E, R]

final case class WhenResult[S, E, R] private (
  stateBefore: S,
  stateAfter: S,
  outcome: Either[R, Chunk[E]],
  isTerminal: Boolean
):
  def emittedEvents: Maybe[Chunk[E]]
  def rejection: Maybe[R]
  def thenEvents(expected: Chunk[E]): Either[BddAssertionError, WhenResult[S, E, R]]
  def thenNoEvents: Either[BddAssertionError, WhenResult[S, E, R]]
  def thenRejected(expected: R): Either[BddAssertionError, WhenResult[S, E, R]]
```

Note: `thenEvents`, `thenNoEvents`, and `thenRejected` return `Either[BddAssertionError, WhenResult[S, E, R]]`
rather than `Unit` so pure BDD assertions obey `CODING_STANDARDS.md` ("No `Unit` in the core") and
allow chaining inspection on the returned `WhenResult`.

#### Deterministic Test Doubles (`FakeClock.scala`, `SequentialIdGenerator.scala`)

```scala
final case class FakeClock private (private val ref: AtomicRef[Timestamp]):
  def now: Timestamp < Sync
  def advance(millis: Long): Timestamp < (Sync & Abort[FakeClockError])
  def clock: EventClock

object FakeClock:
  def init(initial: Timestamp): FakeClock < Sync

final case class SequentialIdGenerator private (
  prefix: String,
  private val counter: AtomicLong
):
  def generatedCount: Long < Sync
  def next: EventId < Sync
  def idGenerator: IdGenerator

object SequentialIdGenerator:
  val maxPrefixLength: Int = 236
  def parsePrefix(prefix: String): Either[SequentialIdGeneratorError, String]
  def init(prefix: String = "evt"): SequentialIdGenerator < (Sync & Abort[SequentialIdGeneratorError])
  def default: SequentialIdGenerator < Sync
```

`parsePrefix` applies the exact same rule order and full source whitespace set as `Identifiers` in
`eventing-core` (empty/whitespace-only -> surrounding whitespace -> ASCII control character ->
`length > 236` UTF-16 code units, reserving 20 code units for `"-"` plus max 64-bit positive `Long`
so every generated `EventId` is valid by construction).

### `eventing-conformance` (`package moonrockz.eventing.conformance`)

```scala
final case class ConformanceFixture[
  ES <: EventStore,
  CS <: CheckpointStore,
  SS <: SnapshotStore
](
  eventStore: ES,
  checkpointStore: CS,
  snapshotStore: SS,
  clock: FakeClock,
  cleanup: Unit < Async = ()
)

final case class ConformanceHarness[
  ES <: EventStore,
  CS <: CheckpointStore,
  SS <: SnapshotStore
](
  createFixture: ConformanceFixture[ES, CS, SS] < (Async & Abort[EventStoreError])
)

object ConformanceChecks:
  def checkOptimisticConcurrency[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkStreamOrderingAndPagination[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkIdempotentRetryAndDuplicateIds[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkReadAllOrderingAndFiltering[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkReadTimeUpcasting[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkCheckpointAndCatchUp[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def checkSnapshotAndReloadEquivalence[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])

  def runAllConformanceChecks[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using AssertScope): Unit < (Async & Abort[EventStoreError])
```

And a thin reusable `EventStoreConformanceSuite` helper (`registerConformanceChecks`) allows any
backend `kyo.test.Test[Any]` suite to register all 7 checks as 7 named `kyo-test` leaves with one
call.

Internally, `withFixture` acquires the fixture via `Scope.run` + `Scope.acquireRelease` so
`fixture.cleanup` is guaranteed to execute on success, `Abort` failure, or fiber interruption.

## Decisions

### KIT-1. `Given` entry point avoids Scala 3 `given` keyword (Call)

In Scala 3, `given` is a reserved keyword. Naming the entry object `Given` (`Given(decider, history).when(command).thenEvents(expected)`)
avoids backtick identifiers (`` `given` ``) while preserving natural BDD readability.

### KIT-2. `WhenResult.then*` returns `Either[BddAssertionError, WhenResult[S, E, R]]` (Call)

Returning `Either[BddAssertionError, WhenResult[S, E, R]]` instead of raising an exception or
returning `Unit` keeps the BDD kit 100% pure, obeys `CODING_STANDARDS.md` ("No `Unit` in the core",
"Errors are values"), and composes cleanly with `kyo-test` `assert`.

### KIT-3. `FakeClock` and `SequentialIdGenerator` use Kyo `AtomicRef` / `AtomicLong` under `Sync` (Call)

MoonBit's `FakeClock` and `SequentialIdGenerator` use `priv mut` struct fields. In functional
Scala + Kyo, mutable test-double state lives in Kyo `AtomicRef[Timestamp]` and `AtomicLong`,
exposing `Sync` in the effect row so there is no hidden mutation and every operation is fiber-safe.
`FakeClock.advance` returns the updated `Timestamp < (Sync & Abort[FakeClockError])`.

### KIT-4. Omit `run_async_now` and `AsyncRunError` (Call)

MoonBit needed `run_async_now` to drive `async fn` calls synchronously in unit tests without an
event loop. In Scala, `kyo-test` executes `A < (Async & Abort[Any] & Scope)` test leaves natively
on JVM, Scala.js, and Scala Native, so `run_async_now` is unnecessary.

### KIT-5. Separate `eventing-conformance` module depending on `kyo-test-api` (Call)

`eventing-conformance` lives in `modules/conformance` (per `PORTING.md`) and depends on `core`,
`testkit`, and `kyo("kyo-test-api")`. Backend modules (`eventing-memory`, `eventing-jsonl`,
`eventing-sqlite`, `eventing-postgres`) depend on `conformance % Test` so `kyo-test-api` never
leaks into any adapter's runtime classpath. `modules/conformance` includes `ConformanceHarnessTest`
so `conformanceJVM/testFull`, `conformanceJS/testFull`, and `conformanceNative/testFull` each
execute non-zero tests under `Strict`.

### KIT-6. `SequentialIdGenerator.next` overflow guard (Call)

In `SequentialIdGenerator.next`, `counter.incrementAndGet` produces `1L, 2L, ...`. Because
`parsePrefix` bounds `prefix.length <= 236` and `Long.MaxValue.toString.length == 19`,
`s"$prefix-$n"` is at most `256` UTF-16 code units and guaranteed to parse as a valid `EventId`
without partial `.get` (using `EventId.parse(...).fold(_ => ..., identity)` with an `assert` only
for the unreachable invariant breach).

## Laws

Verified in `TestDoublesLaws` (`modules/testkit/src/test/scala/moonrockz/eventing/testing/`):

1. **Deterministic `EventClock` and `IdGenerator` sequences (deferred from Wave A `PRIM-8`):**
   Two independent runs initialized with the same starting `Timestamp`, step delta, and prefix
   produce identical `(Timestamp, EventId)` sequences on JVM, Scala.js, and Scala Native.
2. **`FakeClock` monotonicity and negative-delta rejection:** reading without advancing returns
   identical timestamps; advancing by `d >= 0` (within `Long.MaxValue`) increases `now` by `d`;
   advancing by `d < 0` aborts with `FakeClockError.NegativeDelta`.
3. **`SequentialIdGenerator` prefix parsing & uniqueness:** valid prefixes (`1..236` code units)
   produce strictly distinct `EventId` values `<prefix>-1`, `<prefix>-2`, ...; invalid prefixes
   (empty, surrounding whitespace including full source whitespace set, control chars, length > 236)
   abort with the exact first broken `SequentialIdGeneratorError` rule.
4. **Pure BDD kit equivalence law:** for any `Decider`, history, and command, `Given(d, h).when(c).outcome`
   equals `d.decideFrom(h, c)`, `stateBefore == d.fold(h)`, and `stateAfter` equals `d.foldFrom(stateBefore, emitted)`
   on acceptance or `stateBefore` on rejection.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| `given(decider, history)` | `Given(decider, history)` | `given` is a reserved keyword in Scala 3 (KIT-1) | Call |
| `then_events(...) -> Unit raise BddAssertionError` | `thenEvents(...): Either[BddAssertionError, WhenResult[S, E, R]]` | Pure core returns typed values with no `Unit` and no exceptions (KIT-2) | Call |
| `FakeClock` / `SequentialIdGenerator` with `priv mut` fields | `AtomicRef[Timestamp]` / `AtomicLong` returning `A < Sync` (and `Abort[FakeClockError]` / `Abort[SequentialIdGeneratorError]`) | Functional Scala + Kyo explicit effects, fiber-safe across targets (KIT-3) | Call |
| `run_async_now` and `AsyncRunError` | Omitted | `kyo-test` executes `Async & Abort[Any] & Scope` leaves natively on all three targets (KIT-4) | Call |
| `tests/event-store-conformance` MoonBit test package | `modules/conformance` (`eventing-conformance`) cross-project module with `Scope`-managed cleanup and `kyo-test-api` | Reusable across sbt adapter modules in Waves B–D without duplicating conformance code (KIT-5) | Call |
| `Payload::Json(@json.Json)` in conformance check 2 & 5 | `Payload.Json(kyo.Structure.Value)` | Follows `event-primitives` `kyo-schema` Owner decision (PR #6) | Owner |
| Four targets (`wasm`, `wasm-gc`, `js`, `native`) | Three targets (`jvm`, `js`, `native`) | Scala cross-platform targets (Owner decision, 2026-12-10) | Owner |

## Test Mapping

| Source test suite | Scala test suite |
| --- | --- |
| `pkgs/eventing/testing/bdd_test.mbt` | `modules/testkit/.../DeciderSpecTest.scala` |
| `pkgs/eventing/testing/fake_clock_test.mbt` | `modules/testkit/.../FakeClockTest.scala` |
| `pkgs/eventing/testing/sequential_id_generator_test.mbt` | `modules/testkit/.../SequentialIdGeneratorTest.scala` |
| `tests/core-acceptance/testing_kit_acceptance_test.mbt` (`testing_kit.feature`, 6 scenarios) | `modules/testkit/.../TestingKitAcceptance.scala` |
| `tests/core-laws/primitives_laws_test.mbt` (Clock/IdGenerator law) + testkit laws | `modules/testkit/.../TestDoublesLaws.scala` |
| `tests/event-store-conformance/harness.mbt` + `checks.mbt` (7 areas) | `modules/conformance/src/main/scala/moonrockz/eventing/conformance/{ConformanceHarness,ConformanceChecks,EventStoreConformanceSuite}.scala` + `ConformanceHarnessTest.scala` |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `eventing-conformance` has no backend of its own, so `conformance*/testFull` could run 0 tests | Add `ConformanceHarnessTest` testing `ConformanceFixture` and `Scope` cleanup on success and failure across JVM, Scala.js, and Scala Native |
| Adding new cross-projects could drift from `.config/mise/config.toml` per-target test tasks | Task 1.1 explicitly updates `root.aggregate`, `test:jvm`, `test:js`, and `test:native` |
| `kyo-test-api` could pull JMH transitively | Added via `kyo("kyo-test-api")` and verified by `checkKyoDependencies` |
