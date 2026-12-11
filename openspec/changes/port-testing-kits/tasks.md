# Tasks

Bead: `eventing-scala-9gj.2.2`

## 1. Tracer bullet: build wiring and pure BDD specification kit

- [ ] 1.1 Add `testkit` (`modules/testkit`, `eventing-testkit`) and `conformance`
  (`modules/conformance`, `eventing-conformance`) cross-projects to `build.sbt` (using `kyo(...)`
  for every Kyo dependency and aggregating all targets in `root`), and add `testkit*` and
  `conformance*` to `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- [ ] 1.2 Implement `BddAssertionError`, `Given`, `GivenContext[C, S, E, R]`, and
  `WhenResult[S, E, R]` in `modules/testkit/src/main/scala/moonrockz/eventing/testing/DeciderSpec.scala`.
- [ ] 1.3 Add `DeciderSpecTest.scala` verifying `thenEvents`, `thenNoEvents`, `thenRejected`, all
  five `BddAssertionError` cases, and `stateBefore`/`stateAfter`/`isTerminal`/`emittedEvents`/`rejection`
  accessors on JVM, Scala.js, and Scala Native.

## 2. Deterministic test doubles and testkit laws/acceptance

- [ ] 2.1 Implement `FakeClockError` and `FakeClock` in
  `modules/testkit/src/main/scala/moonrockz/eventing/testing/FakeClock.scala`, and
  `SequentialIdGeneratorError` and `SequentialIdGenerator` in
  `modules/testkit/src/main/scala/moonrockz/eventing/testing/SequentialIdGenerator.scala`.
- [ ] 2.2 Add `FakeClockTest.scala`, `SequentialIdGeneratorTest.scala`, `TestingKitAcceptance.scala`
  (all 6 scenarios from `testing_kit.feature`), and `TestDoublesLaws.scala` (including the deferred
  Wave A `EventClock`/`IdGenerator` determinism law).

## 3. Shared backend-agnostic EventStore Conformance Suite

- [ ] 3.1 Implement `ConformanceFixture`, `ConformanceHarness` (with `Scope.acquireRelease`
  cleanup guarantee), and `EventStoreConformanceSuite` in
  `modules/conformance/src/main/scala/moonrockz/eventing/conformance/ConformanceHarness.scala`.
- [ ] 3.2 Implement all seven conformance checks (`checkOptimisticConcurrency`,
  `checkStreamOrderingAndPagination`, `checkIdempotentRetryAndDuplicateIds`,
  `checkReadAllOrderingAndFiltering`, `checkReadTimeUpcasting`, `checkCheckpointAndCatchUp`,
  `checkSnapshotAndReloadEquivalence`) and `runAllConformanceChecks` in
  `modules/conformance/src/main/scala/moonrockz/eventing/conformance/ConformanceChecks.scala`.
- [ ] 3.3 Add `ConformanceHarnessTest.scala` in `modules/conformance/src/test/scala/` verifying
  cleanup runs on both passing and aborting checks so all three target legs run non-zero tests.

## 4. Verification and review

- [ ] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for `core`, `testkit`, and `conformance`.
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-testing-kits`, and
  fix all confirmed findings before merging into the Wave B integration branch.
