# Design

## Context

`port-jsonl-runtime-and-recovery` ports `moonrockz/eventing` `openspec/specs/jsonl-runtime-and-recovery`
at pinned commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `modules/jsonl`
(`eventing-jsonl`, package `moonrockz.eventing.jsonl`). Because `kyo-system` (`1.0.0-RC7`) ships a
complete cross-platform `FileSystem` / `Path` / `ReadChannel` / `WriteChannel` / `Lock`
implementation across JVM, Scala.js (Node.js), and Scala Native, `OsFileSystem` is a single pure
Scala implementation shared by all three targets with zero C stubs and zero custom JS FFI.

## Goals / Non-Goals

**Goals:**

- Implement `OsFileSystem` over `kyo.FileSystem.host` (`kyo-system`) and `kyo.Meter` (`kyo-core`)
  using safe high-level Kyo effects (no `AllowUnsafe`, no `var`, no `while`, no `throw`).
- Stream `readRange` and `repairPrefix` in 64 KiB chunks via `Path.ReadChannel` and
  `Path.WriteChannel` so arbitrarily large log files never load entirely into RAM during reads or
  torn-tail recovery.
- Honor `SyncPolicy` (`NoSync`, `Data` -> `channel.sync(metaData = false)`, `Full` ->
  `channel.sync(metaData = true)`), close channels before atomic `move` (`Atomicity.Required`,
  `Replace.Yes`), and clean up sibling temp files automatically via `Scope.ensure` on failure or
  interruption.
- Guarantee cancellation-safe release of both Tier 1 (`Meter`) and Tier 2 (`FileSystem.host.lock`)
  locks in `withLock`, mapping `FileLockTimeoutException` / `FileLockUnavailableException` /
  gate timeout to `JsonlFsError.LockTimeoutExceeded`.
- Verify all 7 conformance areas on real temporary directories for both `SingleLog` and
  `PerStream` plus all 7 scenarios from `jsonl_durability_and_recovery.feature` on JVM, Scala.js
  (Node.js), and Scala Native.

**Non-Goals:**

- Browser OPFS / IndexedDB filesystem backends.
- Custom C or JavaScript native bridges.

## Domain Types (ADTs) and Workflow Signatures

### `OsFileSystem` (`OsFileSystem.scala`)

```scala
final class OsFileSystem private (
  private val hostFs: FileSystem.Write[Async & Abort[FileSystemException]],
  private val gate: Meter,
  private val tmpSeq: AtomicLong
) extends JsonlFileSystem

object OsFileSystem:
  val ioChunkSize: Int = 65_536
  def init: OsFileSystem < Sync
  private[jsonl] def initWith(
    hostFs: FileSystem.Write[Async & Abort[FileSystemException]]
  ): OsFileSystem < Sync
```

### Convenience Entry Point on `JsonlStore`

```scala
object JsonlStore:
  def openOs(config: JsonlConfig): JsonlStore[OsFileSystem] < (Async & Abort[JsonlOpenError])
```

`JsonlStore.openOs(config)` initializes an `OsFileSystem` and delegates to
`JsonlStore.open(fs, config)`. Because `JsonlStore[FS]`, `JsonlEventStore[FS]`,
`JsonlCheckpointStore[FS]`, and `JsonlSnapshotStore[FS]` already expose the complete store API
and traits (`EventStore`, `CheckpointStore`, `SnapshotStore`), `openOs` avoids duplicating
four wrapper classes while giving callers a single-call OS entry point.

## Decisions

### JSONL-RT-1. Single cross-platform `OsFileSystem` on `kyo-system` (`FileSystem.host`) (Owner / Call)

Per the 2026-12-11 Owner decisions (target all three platforms and use standard Kyo libraries
instead of reimplementing platform glue), `OsFileSystem` delegates directly to `kyo.FileSystem.host`:
- `mkdirAll(dir)` -> `hostFs.mkDir(toPath(dir))` (creates missing parent directories idempotently).
- `fileSize(path)` -> `hostFs.exists(p)` then `hostFs.size(p)`, mapping `FileNotFoundException` to
  `Maybe.empty`.
- `readRange(path, offset, length)` -> opens a `Scope`-scoped `Path.ReadChannel` via
  `hostFs.openReadChannel(p)`, checks `offset <= total` in 64-bit `Long`, and streams up to
  `length` (or EOF) in 64 KiB chunks using `@tailrec`/recursive Kyo continuation.
- `appendBytes(path, data, sync)` -> opens a `Scope`-scoped `Path.ReadWriteChannel` via
  `hostFs.openReadWriteChannel(p, FileSystem.WriteOpen.Create)`, queries `channel.size`, writes
  `data` at `size` (`channel.writeAt(pos, chunk)`), and calls `applySync(channel, sync)`.
  (All writes execute while the caller holds `Exclusive` lock, so `size` is stable across the
  append.)
- `repairPrefix(path, validLength, sync)` -> allocates a unique sibling temp path
  `<path>.recover.<seq>.tmp` (guarded by `Scope.ensure` cleanup unless renamed), streams
  `0..<validLength` in 64 KiB chunks from `openReadChannel(src)` to
  `openWriteChannel(tmp, WriteOpen.Create)` inside an inner `Scope.run` (guaranteeing BOTH channels
  close BEFORE rename for Windows compatibility), calls `applySync(dst, sync)`, then atomically
  replaces `path` via `hostFs.move(tmp, dst, MoveOptions(Replace.Yes, Atomicity.Required))`.
- `writeAtomic(path, data, sync)` -> writes `data` to sibling `<path>.tmp.<seq>` inside an inner
  `Scope.run`, calls `applySync(dst, sync)`, closes channel, then atomically replaces `path` via
  `hostFs.move(tmp, dst, MoveOptions(Replace.Yes, Atomicity.Required))`, with `Scope.ensure`
  cleanup on failure/interruption.
- `listFiles(dir)` -> checks `hostFs.exists(p)` (returning `Chunk.empty` on absent directory or
  `FileNotFoundException`), calls `hostFs.list(p)`, extracts entry names excluding hidden entries
  starting with `"."`, and sorts lexicographically.

### JSONL-RT-2. Two-tier locking via `kyo.Meter` + `kyo.FileSystem.host.lock` (Call)

`withLock(lockPath, mode, timeout, staleTtl)(body)` enforces the two-tier discipline:
1. **Tier 1 (in-process gate):** acquires `gate: Meter` bounded by `timeout`:
   - If `timeout.millis == 0`: uses `gate.tryRun` — if unavailable, aborts immediately with
     `JsonlFsError.LockTimeoutExceeded(lockPath, timeout)`.
   - If `timeout.millis > 0`: uses `Async.timeout(timeout.millis.millis)(gate.run(...))`?
     **Important subtlety:** `Async.timeout` must bound ONLY gate acquisition, NOT `body` execution!
     To bound gate acquisition without aborting a long-running `body`, acquire a permit or
     synchronize via `Scope` / `Async.timeout` on the acquisition step (or measure `elapsed` before
     acquiring Tier 2). Specifically, we implement a clean Kyo helper (`acquireGate(timeout)`)
     using an `AtomicBoolean` + `Latch` / `Meter` (or `Async.timeout` ONLY on acquiring a
     `Scope`-released permit from a Kyo `Channel[Unit]` of capacity 1!) so:
     - `gateChannel.take` bounded by `Async.timeout(timeout)` (or `gateChannel.poll` when
       `timeout == 0`) bounds ONLY wait time, never `body` duration!
     - `Scope.ensure(Async.uninterruptible(gateChannel.put(()).unit))` releases the gate
       unconditionally on success, error, or fiber interruption!
     - `withInProcessGate` simply takes from `gateChannel` without timeout and releases in
       `Scope.ensure`, never acquiring cross-process locks!
2. **Tier 2 (cross-process lock):** inside the Tier 1 `Scope`, computes remaining timeout budget
   (`remaining = max(1, timeout.millis - elapsedMs)` or `LockWait.Immediate` when `timeout == 0`),
   and acquires `hostFs.lock(toPath(lockPath), mapLockMode(mode), lockWait, suffix = "")` inside
   the `Scope`:
   - On JVM and Scala Native, `kyo-system`'s `NioRawLock` acquires an OS advisory `FileLock`
     (`Shared` or `Exclusive`) on the persistent never-unlinked `<root>/store.lock` file and
     releases it automatically on `Scope` exit.
   - On Scala.js (Node.js), `kyo-system`'s `NodePathLock` acquires an atomic ownership-verified
     lockfile with automatic dead-PID reclamation (`reclaimIfProvenDead`) and releases it on
     `Scope` exit.
   - `FileLockTimeoutException` and `FileLockUnavailableException` map directly to
     `JsonlFsError.LockTimeoutExceeded(lockPath, timeout)`; `FileNotFoundException` maps to
     `JsonlFsError.NotFound`; all other `FileSystemException`s map to `JsonlFsError.IoFailure`.

Note on `StaleLockTtl`: `StaleLockTtl` remains validated in `JsonlConfig` and passed through
`JsonlFileSystem.withLock` so custom `JsonlFileSystem` backends can honor TTL-based lease expiry.
`OsFileSystem` delegates cross-process locking to `kyo-system` (`NioRawLock` kernel-released locks
on JVM/Native; `NodePathLock` host+PID+token verified dead-PID reclamation on Scala.js) rather than
reimplementing Node lockfiles by hand (recorded in the differences table below).

### JSONL-RT-3. Mapping `SyncPolicy` to `Path.WriteChannel.sync` (Call)

- `SyncPolicy.NoSync` -> no `sync` call.
- `SyncPolicy.Data` -> `channel.sync(metaData = false)` (`fdatasync` / `FileChannel.force(false)`).
- `SyncPolicy.Full` -> `channel.sync(metaData = true)` (`fsync` / `FileChannel.force(true)`).

### JSONL-RT-4. Temporary test directories cleaned via `Scope` (Call)

Disk conformance and acceptance suites create isolated per-case temporary directories via
`kyo.FileSystem.host.tempDir("eventing-jsonl-test-")` inside `ConformanceHarness`'s `Scope`
(and clean up via `hostFs.removeAll(dir)` in `Scope` / `cleanup`), ensuring zero leftover temp
directories across JVM, Scala.js, and Scala Native.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Separate `files_native_wasm.mbt` (`moonbitlang/async/fs`) and `files_js.mbt` (custom `node:fs/promises` JS FFI) | Single pure Scala `OsFileSystem` backed by `kyo-system` (`kyo.FileSystem.host`) on JVM, Scala.js (Node.js), and Scala Native | Reuses standard Kyo filesystem library across all three targets with zero custom JS FFI or C stubs (Owner decision, 2026-12-11; JSONL-RT-1) | Owner |
| Custom JS `"wx"` lockfile with both dead-PID and `StaleLockTtl` age reclaim (`files_js.mbt`) | `kyo-system` `NodePathLock` (atomic ownership-verified lockfile with dead-PID reclaim) on Scala.js; `NioRawLock` OS advisory `FileLock` on JVM and Scala Native; `StaleLockTtl` retained in `JsonlConfig` and `JsonlFileSystem.withLock` | Avoids reimplementing platform lockfiles when `kyo-system` provides ownership-verified cross-process locking on all three targets (JSONL-RT-2) | Call |
| `JsonlStore` root wrapper struct hiding `@core.JsonlStore[OsFileSystem]` | `JsonlStore.openOs(config): JsonlStore[OsFileSystem] < (Async & Abort[JsonlOpenError])` | Reuses generic `JsonlStore[FS]` directly without duplicating 4 wrapper classes | Call |
| `wasm-gc` exclusion for OS runtime | All three Scala targets (`jvm`, `js`, `native`) run full OS disk conformance and acceptance suites | Scala.js runs on Node.js under `mise run test:js`, so all three targets have real OS filesystem access (Owner decision, 2026-12-11) | Owner |

## Test Mapping

| Source test suite | Scala test suite (`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`) |
| --- | --- |
| `pkgs/eventing-jsonl/jsonl_native_wasm_test.mbt` + `jsonl_js_test.mbt` | `OsFileSystemTest.scala` |
| `tests/jsonl-disk-conformance/disk_native_wasm_test.mbt` + `disk_js_test.mbt` | `JsonlDiskConformanceTest.scala` (both `SingleLog` and `PerStream`) |
| `tests/jsonl-acceptance/jsonl_acceptance_test.mbt` (`jsonl_durability_and_recovery.feature`, 7 scenarios) | `JsonlDurabilityAndRecoveryAcceptance.scala` |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `kyo.FileSystem.host.lock(lockPath, ..., suffix = "")` could behave differently with empty suffix vs default `".lock"` across NIO and Node backends | Verify `suffix` behavior in `OsFileSystemTest` on JVM, Scala.js, and Scala Native (testing real contention past a 50 ms `LockTimeout` and verifying `<root>/store.lock` is never unlinked on JVM/Native) |
| `Async.timeout` applied around `body` would cancel slow valid operations instead of only lock acquisition | Bound ONLY Tier 1 `gateChannel.take` wait and pass remaining time into `LockWait.Until(remaining)` so `body` is never timed out by `LockTimeout` |
| `hostFs.move` with `Atomicity.Required` on temp files in sibling directory | Always place temp files in the exact same parent directory as the target path (`<target>.tmp.<seq>`, `<target>.recover.<seq>.tmp`) so source and target are on the same filesystem mount |
