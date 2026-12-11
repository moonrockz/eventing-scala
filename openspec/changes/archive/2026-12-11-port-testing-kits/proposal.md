# Proposal

## Why

Pure `Decider` domain tests need a zero-ceremony BDD Given-When-Then specification kit, and every
`EventStore`, `CheckpointStore`, and `SnapshotStore` backend (`eventing-memory` in Wave B,
`eventing-jsonl` in Wave C, and `eventing-sqlite`/`eventing-postgres` in Wave D) needs the same
deterministic `FakeClock`, `SequentialIdGenerator`, and shared 7-area `EventStore` Conformance
Suite so contract behavior stays identical across adapters and targets.

This change also incorporates the deferred Wave A determinism law (`PRIM-8` on bead
`eventing-scala-9gj.2`) verifying that injected `EventClock` and `IdGenerator` doubles produce
identical sequences on JVM, Scala.js, and Scala Native.

## What Changes

- Add two new cross-project sbt modules (`JVMPlatform`, `JSPlatform`, `NativePlatform`,
  `CrossType.Pure`) to `build.sbt` and `.config/mise/config.toml` (`test:jvm`, `test:js`,
  `test:native`):
  - `modules/testkit` (`eventing-testkit`), depending on `core`.
  - `modules/conformance` (`eventing-conformance`), depending on `core`, `testkit`, and
    `kyo("kyo-test-api")`.
- Port the `testing-kits` capability from `moonrockz/eventing` `openspec/specs/testing-kits` at
  pinned revision `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`):
  - In `eventing-testkit` (package `moonrockz.eventing.testing`):
    - Pure BDD Given-When-Then kit: `Given`, `GivenContext[C, S, E, R]`, `WhenResult[S, E, R]`,
      `BddAssertionError` (`thenEvents`, `thenNoEvents`, `thenRejected`, plus pure state/outcome
      accessors).
    - Deterministic Kyo-backed test doubles: `FakeClock`, `FakeClockError`,
      `SequentialIdGenerator`, and `SequentialIdGeneratorError`.
    - Unit tests, `TestingKitAcceptance` (all 6 scenarios from `testing_kit.feature`), and
      `TestDoublesLaws` (including the deferred Wave A `EventClock`/`IdGenerator` determinism law).
  - In `eventing-conformance` (package `moonrockz.eventing.conformance`):
    - `ConformanceFixture[ES, CS, SS]` and `ConformanceHarness[ES, CS, SS]` backed by Kyo `Scope`
      so cleanup runs on success, failure, and interruption.
    - All 7 shared backend-agnostic conformance check workflows (`checkOptimisticConcurrency`,
      `checkStreamOrderingAndPagination`, `checkIdempotentRetryAndDuplicateIds`,
      `checkReadAllOrderingAndFiltering`, `checkReadTimeUpcasting`, `checkCheckpointAndCatchUp`,
      `checkSnapshotAndReloadEquivalence`), `runAllConformanceChecks`, and a reusable
      `EventStoreConformanceSuite` helper for `kyo-test`.
    - `ConformanceHarnessTest` in `modules/conformance/src/test/scala/` verifying cleanup
      guarantees and non-zero test execution on all three targets.

## Capabilities

### New Capabilities

- `testing-kits`: Pure BDD Given-When-Then `Decider` specification kit, deterministic `FakeClock`
  and `SequentialIdGenerator` test doubles, and the shared 7-area backend-agnostic `EventStore`
  Conformance Suite.

### Modified Capabilities

None.

## Out of Scope

- Concrete `EventStore`, `CheckpointStore`, and `SnapshotStore` implementations (belong to
  `port-in-memory-event-store` and Waves C–D).
- Running the conformance suite against `InMemoryEventStore` (wired in `port-in-memory-event-store`
  so `eventing-conformance` stays independent of any backend).
- MoonBit's `run_async_now` helper (`kyo-test` executes `Async & Abort[Any] & Scope` leaves
  natively on all three targets).

## Tracking

- Wave epic: `eventing-scala-9gj.2`
- Bead: `eventing-scala-9gj.2.2` (depends on `eventing-scala-9gj.2.1`)

## Impact

- Modules: `eventing-testkit` (`modules/testkit`) and `eventing-conformance`
  (`modules/conformance`), cross-built and tested on JVM, Scala.js, and Scala Native.
- Pure domain unit: the BDD Given-When-Then kit (`Given`, `GivenContext`, `WhenResult`,
  `BddAssertionError`) is 100% pure with no Kyo effects and no side effects.
- Dependencies: `eventing-testkit` depends only on `eventing-core`; `eventing-conformance` adds
  only `kyo("kyo-test-api")` (JMH excluded and verified by `checkKyoDependencies`).
- `.config/mise/config.toml` updated to include `testkit*` and `conformance*` in `test:jvm`,
  `test:js`, and `test:native`.
