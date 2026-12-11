# Tasks

Bead: `eventing-scala-9gj.2.2`

## 1. Tracer bullet: build wiring and pure BDD specification kit

- [x] 1.1 Add `testkit` (`modules/testkit`, `eventing-testkit`) and `conformance`
  (`modules/conformance`, `eventing-conformance`) cross-projects to `build.sbt` (using `kyo(...)`
  for every Kyo dependency and aggregating all targets in `root`), add `testkit*` and
  `conformance*` to `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`, and
  verify that Kyo `1.0.0-RC7` `AtomicRef`, `AtomicLong`, and `Abort.fail` compile cleanly on
  Scala `3.9.0` across JVM, Scala.js, and Scala Native (documenting any narrowly scoped `-Wconf`
  suppression for Kyo's unused `@nowarn` diagnostic in `build.sbt` while keeping `-Werror` and
  `-Wunused:all` intact).
- [x] 1.2 Implement `BddAssertionError`, `Given`, `GivenContext[C, S, E, R]`, and
  `WhenResult[S, E, R]` in `modules/testkit/src/main/scala/moonrockz/eventing/testing/DeciderSpec.scala`.
- [x] 1.3 Add `DeciderSpecTest.scala` verifying `thenEvents`, `thenNoEvents`, `thenRejected`, all
  five `BddAssertionError` cases, structural equality on separately constructed values, failure on
  reordered events, expected/actual diagnostic text in mismatches, and
  `stateBefore`/`stateAfter`/`isTerminal`/`emittedEvents`/`rejection` accessors on JVM, Scala.js,
  and Scala Native.

## 2. Deterministic test doubles and testkit laws/acceptance

- [x] 2.1 Implement `FakeClockError` and `FakeClock` in
  `modules/testkit/src/main/scala/moonrockz/eventing/testing/FakeClock.scala`, and
  `SequentialIdGeneratorError` (including `CounterExhausted`) and non-wrapping CAS
  `SequentialIdGenerator` (`nextChecked`, `next`, `idGenerator`, package-private `initAt`) in
  `modules/testkit/src/main/scala/moonrockz/eventing/testing/SequentialIdGenerator.scala`.
- [x] 2.2 Add `FakeClockTest.scala`, `SequentialIdGeneratorTest.scala` (including seeded
  `Long.MaxValue - 1` exhaustion tests verifying the last valid ID emits, the next call fails with
  `CounterExhausted` without wrapping, and concurrent exhausted calls never wrap or duplicate),
  `TestingKitAcceptance.scala` (all 6 scenarios from `testing_kit.feature`), and
  `TestDoublesLaws.scala` (including the deferred Wave A `EventClock`/`IdGenerator` determinism
  law).

## 3. Shared backend-agnostic EventStore Conformance Suite

- [x] 3.1 Implement `ConformanceAssert`, `ConformanceFixture`, `ConformanceHarness` (`Scope`-owned
  `createFixture` for partial-acquisition release plus explicit `cleanup` preserving body-first
  error precedence), and `EventStoreConformanceSuite` (bridging protected `kyo-test` `assert`) in
  `modules/conformance/src/main/scala/moonrockz/eventing/conformance/ConformanceHarness.scala`.
- [x] 3.2 Implement all seven conformance checks (`checkOptimisticConcurrency`,
  `checkStreamOrderingAndPagination`, `checkIdempotentRetryAndDuplicateIds` — including strict
  prefix retry, slice spanning two commits, stale-version + intra-batch duplicate precedence, and
  repeated calls with `Any`/`StreamExists`, `checkReadAllOrderingAndFiltering`,
  `checkReadTimeUpcasting`, `checkCheckpointAndCatchUp`, `checkSnapshotAndReloadEquivalence`) and
  `runAllConformanceChecks` in
  `modules/conformance/src/main/scala/moonrockz/eventing/conformance/ConformanceChecks.scala`.
- [x] 3.3 Add `ConformanceHarnessTest.scala` in `modules/conformance/src/test/scala/` verifying:
  (a) `Scope` releases already-acquired resources when `createFixture` aborts or interrupts before
  returning a fixture, (b) cleanup-only failure fails the leaf, (c) simultaneous body + cleanup
  failure preserves body failure as primary, (d) registered checks via `EventStoreConformanceSuite`
  count as real `kyo-test` assertions and fail on failing observations, and (e) a stub rejecting
  empty `NoStream` appends fails `checkOptimisticConcurrency`, on JVM, Scala.js, and Scala Native.

## 4. Verification and review

- [x] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for `core`, `testkit`, and `conformance`.
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-testing-kits`, and
  fix all confirmed findings before merging into the Wave B integration branch.
