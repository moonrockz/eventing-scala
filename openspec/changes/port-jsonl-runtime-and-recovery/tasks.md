# Tasks

Bead: `eventing-scala-9gj.3.3`

## 1. Tracer bullet: three-target `OsFileSystem` on `kyo-system`

- [ ] 1.1 Implement `OsFileSystem` over `kyo.FileSystem.host` (`kyo-system`) and a bounded
  capacity-1 `Channel[Unit]` Tier 1 gate in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/OsFileSystem.scala` (supporting `mkdirAll`,
  `fileSize`, streaming 64 KiB `readRange`, `appendBytes`, streaming 64 KiB atomic `repairPrefix`
  with channel-close-before-move and `Scope.ensure` temp cleanup, `writeAtomic`, sorted non-hidden
  `listFiles`, two-tier `withLock` bounding only acquisition wait by `LockTimeout`, and
  `withInProcessGate`), plus `JsonlStore.openOs(config)`.
- [ ] 1.2 Add `OsFileSystemTest.scala` verifying direct OS filesystem primitives across JVM,
  Scala.js (Node.js), and Scala Native, including >64 KiB chunked `readRange` and `repairPrefix`,
  all three `SyncPolicy` variants (`Data`, `Full`, `NoSync`), non-hidden sorted `listFiles`,
  `LockTimeout` contention (0 ms immediate and 50 ms bounded wait without timing out `body`),
  `<root>/store.lock` preservation on JVM/Native, and `close` draining an active in-process
  operation.

## 2. Real-disk conformance and Gherkin acceptance suites

- [ ] 2.1 Add `JsonlDiskConformanceTest.scala` extending `EventStoreConformanceSuite` and
  executing all 7 shared conformance checks on real temporary directories for BOTH
  `JsonlLayout.SingleLog` and `JsonlLayout.PerStream` across JVM, Scala.js (Node.js), and Scala
  Native.
- [ ] 2.2 Add `JsonlDurabilityAndRecoveryAcceptance.scala` porting all 7 Gherkin scenarios from
  `tests/jsonl-acceptance/features/jsonl_durability_and_recovery.feature` (SingleLog reopen,
  PerStream unsafe & case-distinct isolation, manifest guards, torn-tail `RepairTornTail` vs
  `Strict`, mid-file corruption preservation, concurrent open-handle sync & optimistic concurrency,
  and contended exclusive lock failing within 50 ms `LockTimeout`) across JVM, Scala.js (Node.js),
  and Scala Native.

## 3. Verification and review

- [ ] 3.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native across all five modules (`core`, `testkit`, `conformance`, `memory`, `jsonl`).
- [ ] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-jsonl-runtime-and-recovery`, and fix all confirmed findings before merging into
  `campaign/wave-c`.
