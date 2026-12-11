# Design

## Context

`port-jsonl-runtime-and-recovery` ports `moonrockz/eventing` `openspec/specs/jsonl-runtime-and-recovery`
at pinned commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `modules/jsonl`
(`eventing-jsonl`, package `moonrockz.eventing.jsonl`). `OsFileSystem` uses `kyo-system` (`1.0.0-RC7`)
`kyo.FileSystem.host` for all file I/O across JVM, Scala.js (Node.js), and Scala Native with zero
C stubs and zero custom JS FFI, paired with a small target-specific `PlatformLock` split
(`scala-jvm`, `scala-js`, `scala-native`) so Scala Native uses pure `scala.scalanative.posix.fcntl`
(bypassing Scala Native 0.5.12's broken `FileChannelImpl.tryLock`) and all three targets enforce
cross-family write safety.

## Goals / Non-Goals

**Goals:**

- Implement `OsFileSystem` over `kyo.FileSystem.host: FileSystem.Write[Sync] & FileSystem.Watch`
  and `Meter.initMutexUnscoped` (`kyo-core`) using safe high-level Kyo effects (no `AllowUnsafe`,
  no `var`, no `while`, no `throw`).
- Stream `repairPrefix` end-to-end in 64 KiB chunks (`O(64 KiB)` copy buffer) into an exclusively
  created `WriteOpen.CreateNew` sibling temp file (never reusing stale temp bytes), verifying
  exact copied byte count == `validLength` and closing BOTH channels before atomic `move`
  (`MoveOptions(Replace.Existing, Atomicity.Required)`), with `Scope.ensure` cleanup registered
  only for temp files this operation created (P1-5, P2-4).
- Issue bounded 64 KiB channel reads in `readRange` (note: `readRange(..., None)` returns a
  materialized `Chunk[Byte]` guarded by the `Int.MaxValue` range cap, so unbounded scan memory is
  bounded by the requested range rather than `O(64 KiB)` — P2-4).
- Implement `fileStat` via `hostFs.stat` (`Path.PathStat`) and symlink-following
  `PlatformLock.fileIdentity` (`BasicFileAttributes.fileKey` / Node `statSync` `(dev, ino)`) so
  equal-size and larger file replacements trigger full index reloads cleanly (P1-6).
- Honor `SyncPolicy` (`NoSync`, `Data` -> `channel.sync(metadata = false)`, `Full` ->
  `channel.sync(metadata = true)`), documenting Scala Native's `FileChannelImpl.force` calling
  `fsync` for both `Data` and `Full` (P3-1).
- Guarantee permit-safe Tier 1 acquisition (`Meter.initMutexUnscoped` + deadline-bounded
  `Meter.tryRun` retry loop; untimed `Meter.run` for `withInProcessGate`), a single monotonic
  `Clock.Deadline` across Tier 1 and Tier 2 without budget extension, canonical lock-path
  resolution on case-insensitive volumes, real cross-process POSIX `fcntl` locking on Scala Native,
  and live cross-family write mutual exclusion between POSIX (JVM/Native) and Node (Scala.js)
  (P1-1, P1-2, P1-3, P1-4, P2-2, P2-3).
- Verify all 7 conformance areas (with 7 closes per layout) on real temporary directories for both
  `SingleLog` and `PerStream`, all 7 scenarios from `jsonl_durability_and_recovery.feature`, and
  real multi-process lock regressions on JVM, Scala.js (Node.js), and Scala Native.

**Non-Goals:**

- Browser OPFS / IndexedDB filesystem backends.
- Custom C or JavaScript native bridges.

## Domain Types (ADTs) and Workflow Signatures

### `OsFileSystem` (`OsFileSystem.scala`) and `PlatformLock` (`scala-{jvm,js,native}/.../PlatformLock.scala`)

```scala
final class OsFileSystem private (
  private val hostFs: FileSystem.Write[Sync],
  private val gate: Meter,
  private val tmpSeq: AtomicLong,
  private val instanceNonce: Long
) extends JsonlFileSystem

object OsFileSystem:
  val ioChunkSize: Int = 65_536
  def init: OsFileSystem < Sync
  private[jsonl] def initWith(
    hostFs: FileSystem.Write[Sync]
  ): OsFileSystem < Sync
```

Target-specific `PlatformLock` (`modules/jsonl/src/main/scala-{jvm,js,native}/moonrockz/eventing/jsonl/PlatformLock.scala`, wired via `jvmSettings`/`jsSettings`/`nativeSettings` `Compile / unmanagedSourceDirectories`):
```scala
private[jsonl] object PlatformLock:
  def acquire[A](
    hostFs: FileSystem.Write[Sync],
    canonicalLockBase: Path, // canonicalized <realRoot>/store
    lockPath: FsPath,
    mode: LockMode,
    timeout: LockTimeout,
    deadline: Clock.Deadline
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError])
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

### JSONL-RT-1. Cross-platform `OsFileSystem` on `kyo-system` (`FileSystem.host`) with safe RC7 APIs (Owner / Call)

Per the 2026-12-11 Owner decisions, `OsFileSystem` delegates all file I/O to
`kyo.FileSystem.host: FileSystem.Write[Sync] & FileSystem.Watch` using exact verified RC7 types
and spellings (P1-1, P1-5, P1-6, P2-4):
- `mkdirAll(dir)` -> `hostFs.mkDir(toPath(dir))` (creates missing parent directories idempotently).
- `fileStat(path)` -> queries `hostFs.stat(p)` (`Path.PathStat(lastModifiedMs, sizeBytes)`) and
  `PlatformLock.fileIdentity(p)` (`BasicFileAttributes.fileKey()` on JVM/Native and `node:fs`
  `statSync` `(dev, ino)` on Node.js, all following symlinks consistently with `hostFs.stat`,
  because `FileSystem.Read.stableIdentity` is `private[kyo]` in Kyo 1.0.0-RC7), returning
  `Maybe.Absent` on `FileNotFoundException` so `JsonlStore` detects shrink, disappearance,
  equal-size atomic replacement, and larger replacement cleanly (P1-6). `fileSize(path)` delegates
  to `fileStat(path).map(_.map(_.size))`.
- `readRange(path, offset, length)` -> opens a `Scope`-scoped `Path.ReadChannel` via
  `hostFs.openReadChannel(p)`, checks `offset <= total` in 64-bit `Long` (returning `Chunk.empty`
  at exact EOF, aborting `IoFailure` when `offset > total` or when `length` is `Absent` and
  `total - offset > Int.MaxValue`), and reads in 64 KiB `readAt(pos, chunkLen)` slices into the
  returned `Chunk[Byte]`.
- `appendBytes(path, data, sync)` -> opens a `Scope`-scoped `Path.ReadWriteChannel` via
  `hostFs.openReadWriteChannel(p, FileSystem.WriteOpen.Create)`, queries `channel.size`, writes
  `data` at `size` (`channel.writeAt(pos, span)`), and calls `applySync(channel, sync)`.
  (Difference from MoonBit's `O_APPEND` open recorded below: safe because all writers serialize
  under the exclusive lock.)
- `repairPrefix(path, validLength, sync)` -> reserves a unique sibling temp file
  `<path>.recover.<nonce>.<seq>.tmp` using `FileSystem.WriteOpen.CreateNew` (retrying on
  `FileAlreadyExistsException`), attaches `Scope.ensure` cleanup **only after `CreateNew`
  succeeds**, streams `0..<validLength` in 64 KiB chunks (`O(64 KiB)` memory) inside an inner
  `Scope.run`, verifies `copied == validLength` (aborting without rename if short!), calls
  `applySync(dst, sync)`, closes BOTH channels on inner `Scope` exit (Windows compatibility), and
  atomically replaces `path` via
  `hostFs.move(tmp, dst, Path.MoveOptions(Path.Replace.Existing, Path.Atomicity.Required))` (P1-5).
- `writeAtomic(path, data, sync)` -> reserves `<path>.tmp.<nonce>.<seq>` via
  `FileSystem.WriteOpen.CreateNew` with collision retry, attaches `Scope.ensure` cleanup only after
  `CreateNew` succeeds, writes `data` + `applySync(dst, sync)` inside inner `Scope.run`, closes
  channel, then replaces `path` via
  `hostFs.move(tmp, dst, Path.MoveOptions(Path.Replace.Existing, Path.Atomicity.Required))` (P1-5).
- `listFiles(dir)` -> calls `hostFs.list(p)` (mapping `FileNotFoundException` to `Chunk.empty`),
  extracts direct entry names excluding hidden entries starting with `"."`, and sorts
  lexicographically.

### JSONL-RT-2. Permit-safe Tier 1 gate, single monotonic deadline, and target-specific Tier 2 locking (Call)

`withLock(lockPath, mode, timeout, staleTtl)(body)` enforces the two-tier discipline without
permit loss, deadline extension, or cross-platform lock bugs (P1-1, P1-2, P1-3, P1-4, P2-1, P2-2,
P2-3):
1. **Single monotonic deadline (P2-2):** compute `deadline <- Clock.deadline(timeout.millis.millis)`
   ONCE before Tier 1 (for `timeout.millis == 0`, perform a single immediate attempt).
2. **Canonical lock path resolution (P2-3):** resolve the lock directory through
   `hostFs.realPathPrefix` (ensuring parent directory exists) and strip `.lock` suffix to form the
   canonical lock base `<realRoot>/store` (rejecting invalid lock paths cleanly so case aliases on
   APFS/NTFS like `<root>/store.lock` vs `<root>/STORE.lock` map to the same canonical base).
3. **Tier 1 (in-process gate without permit loss — P1-4):**
   - Uses `gate = Meter.initMutexUnscoped` (never wrapped in `Async.timeout`!).
   - When `timeout.millis == 0`: calls `gate.tryRun(acquireTier2AndRunBody)` once; `Maybe.Absent`
     aborts with `LockTimeoutExceeded`.
   - When `timeout.millis > 0`: retries `gate.tryRun(acquireTier2AndRunBody)` with short bounded
     sleeps (`min(2.millis, timeLeft)`) until `deadline.isOverdue`. Because `Meter.tryRun` binds
     permit acquisition and release atomically inside `Meter`, timeout or fiber interruption can
     **never** lose a permit, and once acquired `body` is never timed out by `LockTimeout`.
   - Inside `tryRun`, before entering Tier 2, check `deadline.isOverdue`: if already expired, abort
     immediately with `LockTimeoutExceeded` (never extending Tier 2 past `deadline`).
   - `withInProcessGate(body)` calls `gate.run(body)` directly (untimed drain, mapping
     `Abort[Closed]` explicitly to `IoFailure`).
4. **Tier 2 (`PlatformLock`) — runtime-family locking & cross-family mutual exclusion (P1-1, P1-2, P1-3, P2-1):**
   - **JVM (`scala-jvm`):** manages NIO `FileChannel` + `FileLock` (`tryLock(0L, Long.MaxValue, shared)`)
     on persistent never-unlinked `<realRoot>/store.lock` through a process-wide canonical-path
     `SlotState` registry (`Pending`, `Releasing`, `Shared(ch, lock, count)`, `Exclusive(ch, lock)`),
     checking for live Node lockfiles (parsing Kyo RC7's 3-line `<host>\n<pid>\n<token>` format and
     legacy JSON claims with same-host PID liveness and conservative foreign-host handling),
     writing/truncating `exclusive:<pid>\n` on that **exact same locked `FileChannel`** (never
     opening/closing a second descriptor that would drop POSIX `fcntl` locks), and running a Dekker
     re-check before entering `body`.
   - **Scala Native (`scala-native`):** on POSIX, bypasses Scala Native 0.5.12's broken
     `FileChannelImpl.tryLock` (which throws `IOException` on `EAGAIN` and hardcodes `F_WRLCK` for
     shared locks) using pure `scala.scalanative.posix.fcntl` (`F_RDLCK` for `Shared`, `F_WRLCK`
     for `Exclusive`, `F_UNLCK` on `Scope.ensure`) + a process-wide canonical-path lock registry
     (preventing POSIX per-process `close(fd)` from dropping another handle's `fcntl` lock in the
     same process), retrying `EAGAIN`/`EACCES` until `deadline` -> `LockTimeoutExceeded` and
     preserving unrelated `errno` as `IoFailure`! Uses the exact same `<realRoot>/store.lock` file
     and `exclusive:<pid>\n` cross-family marker as JVM, so **JVM ↔ JVM, Native ↔ Native, and
     JVM ↔ Native all serialize natively via POSIX `fcntl`!**
   - **Scala.js / Node.js (`scala-js`):** before acquiring `Exclusive` (or `Shared`), checks
     `<realRoot>/store.lock` for a live same-host `exclusive:<pid>` marker (using `process.kill(pid, 0)`;
     dead PIDs from `SIGKILL` are ignored; live PIDs retry until `deadline` -> `LockTimeoutExceeded`),
     then acquires `hostFs.lock(canonicalBase, mapLockMode(mode), wait, sentinelSuffix = ".lock")`
     (Kyo `NodePathLock`, producing `<realRoot>/store.lock.exclusive` /
     `<realRoot>/store.lock.shared.<token>`, reclaiming dead same-host RC7 owners automatically).
   - **Node stale-lock & release policy (P2-1):** Kyo RC7 `NodePathLock` reclaims same-host dead
     RC7 claim owners; aged live owners, foreign-host claims, and legacy MoonBit-format claim files
     time out cleanly with `LockTimeoutExceeded` (no blind TTL steal of live owners); if an
     external actor deletes a held claim file before release, RC7 logs
     `FileLockOwnershipLostException` while preserving the body outcome.
   - **Body-first error precedence (`event-store` P2-1):** body `Result` is captured inside
     `PlatformLock.acquire` before lock release runs so release failures never mask body errors or
     panics.

### JSONL-RT-3. Mapping `SyncPolicy` to `Path.WriteChannel.sync` (Call)

- `SyncPolicy.NoSync` -> no `sync` call.
- `SyncPolicy.Data` -> `channel.sync(metadata = false)` (`fdatasync` / `FileChannel.force(false)`
  on JVM and Node; on Scala Native 0.5.12, `FileChannelImpl.force(metadata)` ignores `metadata`
  and invokes `fsync` for both `Data` and `Full` — P3-1).
- `SyncPolicy.Full` -> `channel.sync(metadata = true)` (`fsync` / `FileChannel.force(true)`).

### JSONL-RT-4. Temporary test directories cleaned via `Scope` (Call)

Disk conformance and acceptance suites create isolated per-case temporary directories via
`Path.run(Path.tempDir("eventing-jsonl-test-"))` (or `hostFs.tempDir` with `Scope.ensure`
`hostFs.removeAll(handle.path)`), ensuring zero leftover temp directories across JVM, Scala.js,
and Scala Native (P1-1).

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Separate `files_native_wasm.mbt` (`moonbitlang/async/fs`) and `files_js.mbt` (custom `node:fs/promises` JS FFI) | Shared `OsFileSystem` backed by `kyo-system` (`kyo.FileSystem.host`) on JVM, Scala.js (Node.js), and Scala Native, plus thin `PlatformLock` split (`scala-native` uses pure `scala.scalanative.posix.fcntl` to work around Scala Native 0.5.12 `FileChannel.tryLock` bugs) | Reuses standard Kyo filesystem library with zero C stubs or JS FFI while guaranteeing true POSIX `F_RDLCK`/`F_WRLCK` and cross-process timeout semantics on Scala Native (Owner decision, 2026-12-11; P1-2) | Owner |
| Native `O_APPEND` file open (`files_native_wasm.mbt:130`) | Positioned `writeAt(channel.size, data)` under exclusive lock | `kyo-system` channels expose positioned writes (`writeAt`), safe under exclusive serialization (P1-3) | Call |
| Custom JS `"wx"` lockfile with both dead-PID and `StaleLockTtl` age reclaim (`files_js.mbt`) | `kyo-system` `NodePathLock` (dead same-host RC7 owner reclaim; aged live owners and foreign/legacy MoonBit claim files time out cleanly; release ownership loss logged while body result returns); POSIX `fcntl` on JVM/Native with active cross-family writer detection | Avoids reimplementing Node lockfiles and prevents live-owner theft or silent mixed-family concurrent writes (JSONL-RT-2, P1-3, P2-1) | Call |
| `SyncPolicy::Data` calls `fdatasync` on POSIX native | Dispatches `channel.sync(metadata = false)` on JVM/Node/Native (note: Scala Native 0.5.12 `FileChannelImpl.force` invokes `fsync` for both `Data` and `Full`) | Preserves policy dispatch cleanly while recording Native's stronger `fsync` durability (P3-1) | Call |
| `JsonlStore` root wrapper struct hiding `@core.JsonlStore[OsFileSystem]` | `JsonlStore.openOs(config): JsonlStore[OsFileSystem] < (Async & Abort[JsonlOpenError])` | Reuses generic `JsonlStore[FS]` directly without duplicating 4 wrapper classes | Call |
| `wasm-gc` exclusion for OS runtime | All three Scala targets (`jvm`, `js`, `native`) run full OS disk conformance, acceptance, and cross-process lock suites | Scala.js runs on Node.js under `mise run test:js`, so all three targets have real OS filesystem access (Owner decision, 2026-12-11) | Owner |

## Test Mapping

| Source test suite / cases | Scala test suite (`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`) | Disposition |
| --- | --- | --- |
| `pkgs/eventing-jsonl/jsonl_native_wasm_test.mbt` (OS I/O, >64 KiB read/repair, sync policies, lock timeout, `store.lock` persistence, close drain) | `OsFileSystemTest.scala` + independent-process lock tests | Full parity + added `CreateNew` stale-temp collision, permit-loss stress, single-deadline, APFS case-alias, and equal/larger file replacement regressions |
| `pkgs/eventing-jsonl/jsonl_js_test.mbt` — basic persistence & live contention | `OsFileSystemTest.scala` (Scala.js leg) | Full parity |
| `pkgs/eventing-jsonl/jsonl_js_test.mbt` — dead same-host PID reclaim | `OsFileSystemTest.scala` (Scala.js real killed child process) | Full parity via RC7 `NodePathLock` |
| `pkgs/eventing-jsonl/jsonl_js_test.mbt` — aged live-owner TTL reclaim & legacy MoonBit claim & reclaim-release error | `OsFileSystemTest.scala` (Scala.js leg) | Recorded difference (P2-1): verifies aged live owner and legacy MoonBit claim time out with `LockTimeoutExceeded` and deleted-claim ownership loss preserves body outcome |
| `tests/jsonl-disk-conformance/disk_native_wasm_test.mbt` + `disk_js_test.mbt` | `JsonlDiskConformanceTest.scala` (both `SingleLog` and `PerStream`) | Full parity: all 7 conformance checks + 7 verified closes per layout (14 checks, 14 closes per target) |
| `tests/jsonl-acceptance/jsonl_acceptance_test.mbt` (`jsonl_durability_and_recovery.feature`, 7 scenarios) | `JsonlDurabilityAndRecoveryAcceptance.scala` | Full parity across JVM, Scala.js (Node.js), and Scala Native |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| Scala Native 0.5.12 `FileChannelImpl.tryLock` throws `IOException` on `EAGAIN` and hardcodes `F_WRLCK` | Dedicated `scala-native` `PlatformLock` using pure `scala.scalanative.posix.fcntl` + process-wide registry, verified by real two-process Native tests (P1-2) |
| Tier 1 `Async.timeout` race losing gate permits | Use `Meter.initMutexUnscoped` + deadline-bounded `Meter.tryRun` retry loop (no `Async.timeout` around acquire or body), verified by stress tests (P1-4, P2-2) |
| Stale recovery temp files from a crashed process | Reserve sibling temps strictly with `WriteOpen.CreateNew`, attach cleanup only after creation, and assert `copied == validLength` before `move(Replace.Existing, Atomicity.Required)` (P1-5) |
| Mixed-family concurrent writers (Node + JVM/Native) | Active `exclusive:<pid>` marker in `<root>/store.lock` + Node lockfile check ensures live mixed-family writers serialize or abort with `LockTimeoutExceeded` rather than corrupting logs (P1-3) |
