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
- Model `FakeClock` and `SequentialIdGenerator` with Kyo `AtomicLong` so mutable test
  double state is explicit in the `Sync` effect row, unboxed (avoiding `AtomicRef` reference-equality
  boxing hazards on opaque `Long` values), and fiber-safe across targets.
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
  case CounterExhausted(prefix: String)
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
final case class FakeClock private (private val millisRef: AtomicLong):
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
  def nextChecked: EventId < (Sync & Abort[SequentialIdGeneratorError])
  def next: EventId < Sync
  def idGenerator: IdGenerator

object SequentialIdGenerator:
  val maxPrefixLength: Int = 236
  def parsePrefix(prefix: String): Either[SequentialIdGeneratorError, String]
  def init(prefix: String = "evt"): SequentialIdGenerator < (Sync & Abort[SequentialIdGeneratorError])
  def default: SequentialIdGenerator < Sync
  private[testing] def initAt(
    prefix: String,
    startCount: Long
  ): SequentialIdGenerator < (Sync & Abort[SequentialIdGeneratorError])
```

`parsePrefix` applies the exact same rule order and full source whitespace set as `Identifiers` in
`eventing-core` (empty/whitespace-only -> surrounding whitespace -> ASCII control character ->
`length > 236` UTF-16 code units, reserving 20 code units for `"-"` plus max 64-bit positive `Long`
so every generated `EventId` is valid by construction).

### `eventing-conformance` (`package moonrockz.eventing.conformance`)

```scala
trait ConformanceAssert:
  def check(condition: Boolean, message: => String): Unit

final case class ConformanceFixture[
  ES <: EventStore,
  CS <: CheckpointStore,
  SS <: SnapshotStore
](
  eventStore: ES,
  checkpointStore: CS,
  snapshotStore: SS,
  clock: FakeClock,
  cleanup: Unit < (Async & Abort[EventStoreError]) = ()
)

final case class ConformanceHarness[
  ES <: EventStore,
  CS <: CheckpointStore,
  SS <: SnapshotStore
](
  createFixture: ConformanceFixture[ES, CS, SS] < (Async & Scope & Abort[EventStoreError])
)

object ConformanceChecks:
  def checkOptimisticConcurrency[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkStreamOrderingAndPagination[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkIdempotentRetryAndDuplicateIds[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkReadAllOrderingAndFiltering[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkReadTimeUpcasting[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkCheckpointAndCatchUp[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def checkSnapshotAndReloadEquivalence[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])

  def runAllConformanceChecks[ES <: EventStore, CS <: CheckpointStore, SS <: SnapshotStore](
    harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError])
```

And a reusable `abstract class EventStoreConformanceSuite extends kyo.test.Test[Any]` bridges the protected
`kyo-test` `assert` into `ConformanceAssert` (counting every check as a real `kyo-test` assertion)
and provides `registerConformanceChecks(suiteName, harness)` to register all 7 checks as 7 named
`kyo-test` leaves (plus optional aggregate `runAllConformanceChecks` verification).

Internally, `withFixture` runs inside `Scope.run`:
1. `createFixture` runs inside the harness-owned `Scope`, so any adapter that acquires multiple
   resources registers each release via `Scope.acquireRelease` at acquisition time. If opening a
   second resource aborts or interrupts before `ConformanceFixture` returns, the first resource is
   still released by `Scope`.
2. `body(fixture)` executes under `Abort.run[EventStoreError]`, followed by `fixture.cleanup`
   under `Abort.run[EventStoreError]` (and `Scope` finalizers run unconditionally on scope exit,
   including on fiber interruption).
3. Cleanup error precedence matches `tests/event-store-conformance/harness.mbt:90-99`: if `body`
   failed, the body error propagates as primary even if `cleanup` also failed; if `body` succeeded
   and `cleanup` failed, the cleanup error aborts the check so a cleanup-only failure never leaves
   a conformance leaf green.

## Decisions

### KIT-1. `Given` entry point avoids Scala 3 `given` keyword (Call)

In Scala 3, `given` is a reserved keyword. Naming the entry object `Given` (`Given(decider, history).when(command).thenEvents(expected)`)
avoids backtick identifiers (`` `given` ``) while preserving natural BDD readability.

### KIT-2. `WhenResult.then*` returns `Either[BddAssertionError, WhenResult[S, E, R]]` (Call)

Returning `Either[BddAssertionError, WhenResult[S, E, R]]` instead of raising an exception or
returning `Unit` keeps the BDD kit 100% pure, obeys `CODING_STANDARDS.md` ("No `Unit` in the core",
"Errors are values"), and composes cleanly with `kyo-test` `assert`.

### KIT-3. `FakeClock` and `SequentialIdGenerator` use Kyo `AtomicLong` under `Sync` (Call)

MoonBit's `FakeClock` and `SequentialIdGenerator` use `priv mut` struct fields. In functional
Scala + Kyo, mutable test-double state lives in Kyo `AtomicLong`, exposing `Sync` in the effect row
so there is no hidden mutation and every operation is fiber-safe (using `AtomicLong` rather than
`AtomicRef[Timestamp]` avoids `java.lang.Long` boxing identity mismatches on opaque `Timestamp` CAS).
`FakeClock.advance` returns the updated `Timestamp < (Sync & Abort[FakeClockError])`.

### KIT-4. Omit `run_async_now` and `AsyncRunError` (Call)

MoonBit needed `run_async_now` to drive `async fn` calls synchronously in unit tests without an
event loop. In Scala, `kyo-test` executes `A < (Async & Abort[Any] & Scope)` test leaves natively
on JVM, Scala.js, and Scala Native, so `run_async_now` is unnecessary.

### KIT-5. Separate `eventing-conformance` module with `ConformanceAssert` bridge (Call)

`eventing-conformance` lives in `modules/conformance` (per `PORTING.md`) and depends on `core`,
`testkit`, and `kyo("kyo-test-api")`. Backend modules (`eventing-memory`, `eventing-jsonl`,
`eventing-sqlite`, `eventing-postgres`) depend on `conformance % Test` so `kyo-test-api` never
leaks into any adapter's runtime classpath. Because `kyo.test.Test`'s `assert` is `protected`,
standalone `ConformanceChecks` take `using ConformanceAssert` and `EventStoreConformanceSuite`
extends `kyo.test.Test[Any]` to bridge protected `assert` into `ConformanceAssert` so every
assertion registers with `kyo-test`. `modules/conformance` includes `ConformanceHarnessTest` so
`conformanceJVM/testFull`, `conformanceJS/testFull`, and `conformanceNative/testFull` each
execute non-zero tests under `Strict`.

### KIT-6. `SequentialIdGenerator` non-wrapping CAS counter and exhaustion contract (Call)

In `SequentialIdGenerator`, incrementing uses a non-wrapping CAS loop on `AtomicLong`:
- If `current == Long.MaxValue`, the counter does NOT wrap and does NOT mutate `counter` (so
  concurrent callers also never wrap or issue duplicate IDs).
- `nextChecked` aborts with `SequentialIdGeneratorError.CounterExhausted(prefix)`.
- `next` and `idGenerator` (which satisfy the `IdGenerator` port `EventId < Sync`) treat
  exhaustion after `Long.MaxValue` generated IDs as an unrecoverable test-double invariant failure
  via `Sync.defer(assert(false, s"SequentialIdGenerator counter exhausted for prefix '$prefix'"))`
  (tested deterministically via package-private `initAt(prefix, Long.MaxValue - 1)`).
- For every valid counter `1L..Long.MaxValue` and validated `prefix.length <= 236`, `s"$prefix-$n"`
  is at most `256` UTF-16 code units and guaranteed to parse as a valid `EventId`.

### KIT-7. Scala 3.9.0 `-Werror` interaction with Kyo `1.0.0-RC7` inline `@nowarn` (Call)

Adversarial testing on Scala `3.9.0` with Kyo `1.0.0-RC7` showed that Kyo's inline effect
expansions (`AtomicLong`, `AtomicRef`, `Abort.fail`) emit an internal `@nowarn` annotation that
Scala `3.9.0` reports as `@nowarn annotation does not suppress any warnings` under `-Werror`.
Task 1.1 verifies the exact minimal `commonScalacOptions` adjustment (such as
`-Wconf:msg=@nowarn annotation does not suppress any warnings:s` documented with the pinned Kyo
`1.0.0-RC7` + Scala `3.9.0` removal condition) so all other `-Werror` and `-Wunused:all` checks
stay strictly enforced across JVM, Scala.js, and Scala Native.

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
| `then_events(...) -> Unit raise BddAssertionError` (`E : Eq + Debug`, `R : Debug`) | `thenEvents(...): Either[BddAssertionError, WhenResult[S, E, R]]` using Scala structural `==` and `.toString` | Pure core returns typed values with no `Unit` and no exceptions; Scala ADTs (`enum` / `final case class`) provide structural `equals` and readable `toString` without extra type-class bounds (KIT-2) | Call |
| `ConformanceFixture` with `cleanup? : async () -> Unit` and body-first error precedence | `createFixture` runs in harness `Scope` (partial-acquisition release) + explicit `cleanup: Unit < (Async & Abort[EventStoreError])` preserving body-first error precedence | Prevents partial-acquisition leaks on failure/interruption while keeping MoonBit's rule that cleanup-only failures fail the check (KIT-5) | Call |
| `FakeClock` / `SequentialIdGenerator` with `priv mut` fields | `AtomicLong` returning `A < Sync` (and `Abort[FakeClockError]` / `Abort[SequentialIdGeneratorError]`) | Functional Scala + Kyo explicit effects, unboxed CAS, fiber-safe across targets (KIT-3) | Call |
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
| `tests/event-store-conformance/harness.mbt` + `checks.mbt` (7 areas) | `modules/conformance/src/main/scala/moonrockz/eventing/conformance/{ConformanceHarness,ConformanceChecks}.scala` + `ConformanceHarnessTest.scala` |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `eventing-conformance` has no backend of its own, so `conformance*/testFull` could run 0 tests | Add `ConformanceHarnessTest` testing `ConformanceFixture` and `Scope` cleanup on success and failure across JVM, Scala.js, and Scala Native |
| Adding new cross-projects could drift from `.config/mise/config.toml` per-target test tasks | Task 1.1 explicitly updates `root.aggregate`, `test:jvm`, `test:js`, and `test:native` |
| `kyo-test-api` could pull JMH transitively | Added via `kyo("kyo-test-api")` and verified by `checkKyoDependencies` |
