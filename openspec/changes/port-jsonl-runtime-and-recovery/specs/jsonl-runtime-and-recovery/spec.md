# Spec Delta

## Purpose

Defines the cross-platform OS filesystem runtime (JVM, Scala.js on Node.js, and Scala Native)
backed by `kyo-system` with zero C stubs, two-tier in-process and cross-process locking,
cross-handle incremental tail synchronization, streaming torn-tail crash recovery, and shared
conformance, law, and acceptance test coverage. Ported from `jsonl-runtime-and-recovery` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Target-gated OS filesystem runtime without C stubs
The `eventing-jsonl` module SHALL support JVM, Scala.js (Node.js), and Scala Native with zero C native stubs and zero custom JavaScript FFI by implementing `OsFileSystem` over `kyo-system` (`kyo.FileSystem.host` / `kyo.Path`), while keeping `eventing-core` free of filesystem dependencies.

#### Scenario: JVM and Scala Native targets persist on disk via kyo-system NIO channels without C stubs
- **WHEN** `eventing-jsonl` compiles and executes tests on JVM and Scala Native
- **THEN** all filesystem operations execute through `kyo-system` with zero `.c` native stubs and pass without Docker or database servers

#### Scenario: Scala.js target runs real disk persistence under Node.js via kyo-system
- **WHEN** `eventing-jsonl` compiles and executes tests on Scala.js under Node.js
- **THEN** `JsonlStore.openOs` persists and reloads events, checkpoints, and snapshots on the local filesystem through `kyo-system`'s Node.js backend

### Requirement: Two-tier in-process and cross-process locking
The OS filesystem runtime SHALL serialize concurrent async fibers within one process via an exclusive in-process `kyo.Meter` mutex gate and SHALL coordinate concurrent processes across a root directory using bounded `LockTimeout` waits via `kyo-system` `lock` (OS advisory `FileLock` on a persistent never-unlinked `<root>/store.lock` file on JVM and Scala Native, and atomic ownership-verified lockfiles with dead-PID reclaim on Scala.js).

#### Scenario: JVM and Scala Native handles serialize via OS advisory locking without unlinking store.lock
- **WHEN** concurrent store handles or processes append to the same root directory on JVM or Scala Native
- **THEN** writes serialize cleanly via OS advisory exclusive locking on `<root>/store.lock` without corrupting lines or assigning duplicate `GlobalPosition` values, and the lockfile is never unlinked

#### Scenario: Scala.js Node.js handles serialize via atomic lockfile and reclaim dead-PID locks
- **WHEN** Scala.js handles coordinate through `OsFileSystem` and encounter a lockfile owned by a dead process
- **THEN** the runtime reclaims the dead lockfile cleanly and completes its operation instead of deadlocking permanently

#### Scenario: Lock contention past LockTimeout aborts with typed lock failure
- **WHEN** an open or store operation cannot acquire the in-process gate or cross-process lock within the configured `LockTimeout`
- **THEN** opening aborts with `JsonlOpenError.LockTimeoutExceeded`, post-open operations abort with `EventStoreError.StorageError`, and no store files are modified

### Requirement: Cross-process incremental tail synchronization
When an already-open `JsonlStore` acquires the lock for a read or write, the system SHALL compare each tracked log file's current byte size (and discover newly created stream files in `PerStream` mode) against its in-memory watermarks, SHALL incrementally tail only newly appended bytes when a file grew, and SHALL reload cleanly if a file was replaced or shrank.

#### Scenario: External appends become immediately visible to an open handle
- **WHEN** handle A opens a store and reads stream `"session-1"`, handle B appends two new events to `"session-1"`, and handle A subsequently calls `readStream` and `append`
- **THEN** handle A detects the external appends, observes the updated `StreamVersion` and `GlobalPosition`, and enforces optimistic concurrency against handle B's committed version

### Requirement: Uniform streaming torn-tail recovery and strict corruption protection
When the store encounters a torn trailing line or incomplete trailing batch at EOF, it SHALL honor `RecoveryPolicy` (`RepairTornTail` rewrites the valid prefix atomically via chunked temp-file streaming under an exclusive lock; `Strict` fails without modifying disk), and SHALL always fail with `JsonlOpenError.CorruptLog` (during open) or `EventStoreError.StorageError` (post-open) on mid-file corruption.

#### Scenario: RepairTornTail recovers a truncated final line and incomplete batch on reopen
- **WHEN** a log file has two valid committed events followed by truncated trailing bytes or an incomplete multi-event batch at EOF and is reopened with `RecoveryPolicy.RepairTornTail`
- **THEN** the store rewrites only the valid prefix atomically via chunked temp-file sync and replace, preserves the first two committed events intact, and accepts subsequent appends with contiguous versions and positions

#### Scenario: Strict recovery policy refuses to modify a torn file
- **WHEN** a log file with a torn trailing line is opened with `RecoveryPolicy.Strict`
- **THEN** opening aborts with `JsonlOpenError.CorruptLog` (and post-open reads abort with `EventStoreError.StorageError`) while the file bytes on disk remain unchanged

#### Scenario: Mid-file corruption always fails regardless of RecoveryPolicy
- **WHEN** a log file contains a corrupt line followed by subsequent valid event lines and is opened under either `RepairTornTail` or `Strict`
- **THEN** opening aborts with `JsonlOpenError.CorruptLog` (and post-open reads abort with `EventStoreError.StorageError`) without truncating or discarding committed events

### Requirement: Shared Phase 1 conformance, property laws, and acceptance verification
The workspace test suites SHALL verify `eventing-jsonl` with three-target property laws (`ConfigAndStemLaws`, `CodecAndScannerLaws`), the shared `EventStoreConformanceSuite` on all three targets in memory and on disk for both `SingleLog` and `PerStream`, and all seven Gherkin acceptance scenarios from `jsonl_durability_and_recovery.feature`.

#### Scenario: Shared conformance and acceptance pass on both SingleLog and PerStream across all three targets
- **WHEN** `mise run check` executes across JVM, Scala.js (Node.js), and Scala Native
- **THEN** property laws, `InMemoryFileSystem` conformance, OS disk conformance for both `SingleLog` and `PerStream`, and all seven Gherkin durability/recovery acceptance scenarios pass with non-zero executed tests on every target
