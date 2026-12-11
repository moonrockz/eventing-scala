# jsonl-runtime-and-recovery Specification

## Purpose

Defines the cross-platform OS filesystem runtime (JVM, Scala.js on Node.js, and Scala Native)
backed by `kyo-system` with zero C stubs, two-tier in-process and cross-process locking,
cross-handle incremental tail synchronization, streaming torn-tail crash recovery, and shared
conformance, law, and acceptance test coverage. Ported from `jsonl-runtime-and-recovery` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Target-gated OS filesystem runtime without C stubs
The `eventing-jsonl` module SHALL support JVM, Scala.js (Node.js), and Scala Native with zero C native stubs and zero custom JavaScript FFI by implementing `OsFileSystem` over `kyo-system` (`kyo.FileSystem.host` / `kyo.Path`) plus a pure Scala Native POSIX `fcntl` lock adapter, while keeping `eventing-core` free of filesystem dependencies.

#### Scenario: JVM and Scala Native targets persist on disk without C stubs
- **WHEN** `eventing-jsonl` compiles and executes tests on JVM and Scala Native
- **THEN** all filesystem I/O executes through `kyo-system` with zero `.c` native stubs (and Scala Native uses pure `scala.scalanative.posix.fcntl` for cross-process advisory locks) and passes without Docker or database servers

#### Scenario: Scala.js target runs real disk persistence under Node.js via kyo-system
- **WHEN** `eventing-jsonl` compiles and executes tests on Scala.js under Node.js
- **THEN** `JsonlStore.openOs` persists and reloads events, checkpoints, and snapshots on the local filesystem through `kyo-system`'s Node.js backend

### Requirement: Two-tier in-process and cross-process locking
The OS filesystem runtime SHALL serialize concurrent fibers via an unscoped `kyo.Meter` gate without permit loss, SHALL enforce one bounded `LockTimeout` deadline across both tiers, and SHALL coordinate processes per lock-protocol family (POSIX advisory locks on `<root>/store.lock` for JVM/Native; Kyo lockfiles with dead-PID reclaim on Node) while rejecting live cross-family write contention.

#### Scenario: JVM and Scala Native processes share POSIX advisory locking on store.lock
- **WHEN** concurrent JVM and/or Scala Native processes acquire shared or exclusive locks on the same canonical root directory
- **THEN** shared readers proceed concurrently, writers serialize cleanly via POSIX `fcntl` on persistent never-unlinked `<root>/store.lock` without duplicate `GlobalPosition` values, and independent processes fail past `LockTimeout` with `LockTimeoutExceeded`

#### Scenario: Scala.js Node.js handles serialize via atomic lockfile and reclaim dead-PID locks
- **WHEN** Scala.js handles coordinate through `OsFileSystem` and encounter a same-host RC7 lockfile owned by a dead process
- **THEN** the runtime reclaims the dead lockfile cleanly and completes its operation instead of deadlocking permanently, while aged live owners and foreign/legacy claims time out cleanly

#### Scenario: Live mixed-family write contention is rejected rather than corrupting the log
- **WHEN** a JVM or Scala Native process holds an exclusive lock on a root and a Scala.js Node.js writer contends on that root (or vice versa)
- **THEN** the contending writer waits up to `LockTimeout` and aborts with a typed lock timeout rather than writing concurrently

#### Scenario: Lock contention past LockTimeout aborts with typed lock failure
- **WHEN** an open or store operation cannot acquire the in-process gate or cross-process lock within the single monotonic `LockTimeout` deadline
- **THEN** opening aborts with `JsonlOpenError.LockTimeoutExceeded`, post-open operations abort with `EventStoreError.StorageError`, no store files are modified, and once acquired the body is never timed out by `LockTimeout`

### Requirement: Cross-process incremental tail synchronization
When an already-open `JsonlStore` acquires the lock for a read or write, the system SHALL compare each tracked log file's `FileStat` (`size`, `identity`, and `lastModifiedMs`) and discover new `PerStream` files against its watermarks, SHALL incrementally tail appended bytes when unchanged-identity files grow, and SHALL rebuild cleanly on shrink, disappearance, or replacement.

#### Scenario: External appends become immediately visible to an open handle
- **WHEN** handle A opens a store and reads stream `"session-1"`, handle B appends two new events to `"session-1"`, and handle A subsequently calls `readStream` and `append`
- **THEN** handle A detects the external appends, observes the updated `StreamVersion` and `GlobalPosition`, and enforces optimistic concurrency against handle B's committed version

#### Scenario: Equal-size or larger atomic file replacement triggers full reload
- **WHEN** a tracked log file is atomically replaced with a different valid history of the same or larger byte length while a handle is open
- **THEN** the open handle detects the identity/metadata change, reloads the replacement history cleanly, and rejects any stale index assumptions

### Requirement: Uniform streaming torn-tail recovery and strict corruption protection
When the store encounters a torn trailing line or incomplete trailing batch at EOF, it SHALL honor `RecoveryPolicy` (`RepairTornTail` streams the valid prefix into an exclusively created `CreateNew` sibling temp file and atomically replaces it; `Strict` fails without modifying disk), and SHALL always fail without modifying disk on mid-file corruption or complete EOF unsupported-version records.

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
