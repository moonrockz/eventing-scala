# Tasks

Bead: `eventing-scala-9gj.2.3`

## 1. Tracer bullet: build wiring and pure state engine

- [ ] 1.1 Add `memory` (`modules/memory`, `eventing-memory`) cross-project to `build.sbt`
  (depending on `core`; test scope depending on `testkit`, `conformance`, and
  `kyo("kyo-schema-json")`, aggregated in `root`) and add `memoryJVM`, `memoryJS`, and
  `memoryNative` to `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- [ ] 1.2 Implement pure immutable `InMemoryEventStoreState` (validation order, 64-bit bounds
  checks before `Int` indexing, optimistic concurrency, idempotent `EventId` retry reconstructed
  from the stored slice, `StreamType` consistency, global `EventId` uniqueness, overflow preflight
  before clock read, `Structure.Value.Bytes` deep-copy isolation, and forward/backward/global
  reads with post-filter `BatchSize`) in
  `modules/memory/src/main/scala/moonrockz/eventing/memory/InMemoryEventStoreState.scala`.
- [ ] 1.3 Implement `InMemoryEventStore`, `InMemoryCheckpointStore`, and `InMemorySnapshotStore`
  backed by Kyo `AtomicRef` in
  `modules/memory/src/main/scala/moonrockz/eventing/memory/{InMemoryEventStore,InMemoryCheckpointStore,InMemorySnapshotStore}.scala`.

## 2. Unit tests and laws

- [ ] 2.1 Add `InMemoryEventStoreTest.scala`, `InMemoryStoresTest.scala`, and
  `InMemoryStoreLaws.scala` covering sync/async parity, deterministic `EventClock` timestamping
  with independently initialized clocks (zero ticks on sequential conflict/empty/retry/overflow,
  plus forced-interleaving CAS test asserting at most 1 speculative clock read on a losing
  contender and only the winning batch stored), `StreamType` consistency, idempotent retries
  (including slices spanning separate appends and `Any`/`StreamExists` duplicate-ID paths),
  64-bit boundary tests (`2^32` and `Long.MaxValue` for retry, forward/backward/global reads, and
  pure overflow fixtures), `Structure.Value.Bytes` input/output `Span` mutation isolation across
  all three targets, post-filter `BatchSize` on `readAll`, checkpoint/snapshot key isolation, and
  pagination laws.

## 3. Conformance and acceptance suites

- [ ] 3.1 Add `InMemoryEventStoreConformanceTest.scala` executing all seven shared conformance
  checks from `eventing-conformance` individually AND via `runAllConformanceChecks` (asserting 7
  fixture creations and 7 cleanups) against `InMemoryEventStore`, `InMemoryCheckpointStore`, and
  `InMemorySnapshotStore` on JVM, Scala.js, and Scala Native.
- [ ] 3.2 Add `RunnersAndProjectionsAcceptance.scala` porting all 9 scenarios from
  `runners_and_projections.feature` and `EventCodecUpcastingStoreAcceptance.scala` completing the
  deferred Wave A in-memory store check (`CODEC-4`).

## 4. Verification and review

- [ ] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all four modules (`core`, `testkit`, `conformance`, `memory`).
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-in-memory-event-store`, and fix all confirmed findings before merging into the Wave B
  integration branch.
