# Tasks

Bead: `eventing-scala-9gj.2.1`

## 1. Tracer bullet: build wiring, core store contract types, and service ports

- [ ] 1.1 Add `kyo("kyo-core")` to `core` in `build.sbt` and verify `mise run lint`
  (`checkKyoDependencies`) passes with no JMH on classpaths or POMs.
- [ ] 1.2 Implement `EventClock` (including `fixed` and `fromKyoClock`) and `IdGenerator`
  (including `fixed`) in `modules/core/src/main/scala/moonrockz/eventing/Services.scala`.
- [ ] 1.3 Implement `EventStoreError`, `AppendResult`, `ReadDirection`, `ReadStreamOptions`,
  `ReadAllOptions`, `Snapshot`, `EventStore`, `CheckpointStore`, and `SnapshotStore` in
  `modules/core/src/main/scala/moonrockz/eventing/EventStore.scala`.
- [ ] 1.4 Add `EventStoreContractTest.scala` covering option defaults/immutability, `AppendResult`,
  `Snapshot`, `EventClock`/`IdGenerator`, and polymorphic `EventStore`/`CheckpointStore`/`SnapshotStore`
  execution on JVM, Scala.js, and Scala Native.

## 2. Snapshot support

- [ ] 2.1 Implement `SnapshotPolicyError`, `SnapshotPolicy`, `SnapshotCodec[S]`,
  `SnapshotWriteMode`, `SnapshotSource[S]`, and `SnapshotConfig[S]` in
  `modules/core/src/main/scala/moonrockz/eventing/SnapshotSupport.scala`.
- [ ] 2.2 Add `SnapshotSupportTest.scala` covering `SnapshotPolicy` boundaries and `shouldSnapshot`,
  `SnapshotCodec` round-trips and `SchemaVersion` mismatch fallback, `SnapshotSource.tryRestore`
  fallback on mismatch/corrupt payloads, and `SnapshotConfig` read-only vs read-write modes.

## 3. DeciderRunner and projection runners

- [ ] 3.1 Implement `RetryPolicyError`, `RetryPolicy`, `CommandOutcome[S, E, R]`, shared
  `foldStreamWithStore`, and `DeciderRunner[C, S, E, R]` in
  `modules/core/src/main/scala/moonrockz/eventing/DeciderRunner.scala`.
- [ ] 3.2 Implement `Projections.projectStream`, `ProjectionHandler[E]`, `CatchUpSummary`, and
  `CatchUpRunner[E]` in `modules/core/src/main/scala/moonrockz/eventing/Projections.scala`.
- [ ] 3.3 Add `DeciderRunnerTest.scala`, `ProjectionsTest.scala`, and `EventStoreContractLaws.scala`
  covering all unit scenarios (no-op, rejection, conflict retries, retry exhaustion, non-conflict
  immediate propagation, snapshot tail fold, snapshot write failure after commit, Live projection
  with/without snapshots, CatchUpRunner `catchUpOnce`/`catchUpAll`, stream-type filter, failed
  batch checkpoint preservation, and multi-page pagination) and property laws.

## 4. Verification and review

- [ ] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native.
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-event-store-contract`,
  and fix all confirmed findings before merging into the Wave B integration branch.
