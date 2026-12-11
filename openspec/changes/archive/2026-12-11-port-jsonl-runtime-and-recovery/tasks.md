# Tasks

Bead: `eventing-scala-9gj.3.3`

## 1. Tracer bullet: three-target `OsFileSystem` on `kyo-system` + `PlatformLock`

- [x] 1.1 Wire platform-specific `scala-jvm`, `scala-js`, and `scala-native` source directories for
  `jsonl` in `build.sbt`, and implement `OsFileSystem` over `kyo.FileSystem.host: FileSystem.Write[Sync]`
  and `Meter.initMutexUnscoped` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/OsFileSystem.scala` (supporting `mkdirAll`,
  `fileStat` via `hostFs.stat` + symlink-following `PlatformLock.fileIdentity`, `fileSize`, 64 KiB chunked `readRange`,
  `appendBytes`, streaming 64 KiB `WriteOpen.CreateNew` atomic `repairPrefix` verifying
  `copied == validLength` with channel-close-before-move and post-creation `Scope.ensure` cleanup,
  `WriteOpen.CreateNew` `writeAtomic`, sorted non-hidden `listFiles`, permit-safe single-deadline
  two-tier `withLock` with canonical path resolution via `realPathPrefix`, and untimed `Meter.run`
  `withInProcessGate`), target-specific `PlatformLock` (`scala-jvm`, `scala-js`, `scala-native`
  pure POSIX `fcntl` with `F_RDLCK`/`F_WRLCK` + process-wide registry + cross-family write guard),
  plus `JsonlStore.openOs(config)`.
- [x] 1.2 Add `OsFileSystemTest.scala` verifying direct OS filesystem primitives across JVM,
  Scala.js (Node.js), and Scala Native: >64 KiB chunked `readRange` and `repairPrefix`, pre-seeded
  longer colliding temp files on `repairPrefix` (including zero-length prefix) and `writeAtomic`,
  all three `SyncPolicy` variants (`Data`, `Full`, `NoSync`), non-hidden sorted `listFiles`,
  `fileStat` detection of equal-size and larger atomic replacements on an open handle, Tier 1
  permit-preservation stress test (timeout while occupied, interruption during body, body exceeding
  wait budget, `close` draining, single-deadline non-extension), APFS case-alias lock canonicalization,
  `<root>/store.lock` preservation on JVM/Native (and distinctness from Kyo's default `.kyo-lock`
  suffix), Node dead-PID reclaim + aged live owner / legacy MoonBit claim timeout / deleted-claim
  ownership loss, and independent cross-process lock regressions (including Native two-process
  `Shared`/`Shared` + `Exclusive` conflict/deadline/release + mixed-family write rejection).

## 2. Real-disk conformance and Gherkin acceptance suites

- [x] 2.1 Add `JsonlDiskConformanceTest.scala` extending `EventStoreConformanceSuite`, wiring
  `store.close` into fixture cleanup, and executing all 7 shared conformance checks with 7 verified
  closes on real temporary directories for BOTH `JsonlLayout.SingleLog` and `JsonlLayout.PerStream`
  (14 checks, 14 closes per target) across JVM, Scala.js (Node.js), and Scala Native.
- [x] 2.2 Add `JsonlDurabilityAndRecoveryAcceptance.scala` porting all 7 Gherkin scenarios from
  `tests/jsonl-acceptance/features/jsonl_durability_and_recovery.feature` (SingleLog reopen,
  PerStream unsafe & case-distinct isolation, manifest guards, torn-tail `RepairTornTail` vs
  `Strict`, mid-file corruption preservation, concurrent open-handle sync & optimistic concurrency,
  and contended exclusive lock failing within 50 ms `LockTimeout`) across JVM, Scala.js (Node.js),
  and Scala Native.

## 3. Verification and review

- [x] 3.1 Confirm `jsonlJVM`, `jsonlJS`, and `jsonlNative` are wired into `test:jvm`, `test:js`,
  and `test:native` in `.config/mise/config.toml`, run `mise run check` (`Strict`), and confirm
  non-zero `kyo-test` counts on JVM, Scala.js, and Scala Native across all five modules (`core`,
  `testkit`, `conformance`, `memory`, `jsonl`).
- [x] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-jsonl-runtime-and-recovery`, and fix all confirmed findings before merging into
  `campaign/wave-c`.
