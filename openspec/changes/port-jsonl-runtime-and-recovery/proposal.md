# Proposal

## Why

To run `eventing-jsonl` against real OS directories across JVM, Scala.js (Node.js), and Scala
Native (Owner decision, 2026-12-11) with zero C stubs and zero custom JavaScript FFI, Wave C needs
the `OsFileSystem` runtime backed by `kyo-system` (`kyo.FileSystem.host`, `kyo.Path`,
`Path.ReadChannel` / `Path.WriteChannel`, `Path.lock`) and `kyo-core` (`kyo.Meter`), plus full
real-disk conformance, recovery, and Gherkin acceptance suites on all three targets.

## What Changes

- Port `jsonl-runtime-and-recovery` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into `eventing-jsonl`
  (`modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/`):
  - `OsFileSystem` implementing `JsonlFileSystem` uniformly across JVM, Scala.js (Node.js), and
    Scala Native using `kyo.FileSystem.host` (`kyo-system`) and `kyo.Meter` (`kyo-core`) with zero
    C stubs and zero custom JS FFI:
    - Two-tier locking: Tier 1 in-process `kyo.Meter` mutex gate (`withInProcessGate` and
      `LockTimeout`-bounded acquisition in `withLock`) + Tier 2 cross-process `kyo.FileSystem.host.lock`
      (`LockMode.Shared` / `LockMode.Exclusive`, `LockWait.Immediate` / `LockWait.Until(timeout)`
      using OS advisory `FileLock` on JVM/Native and atomic ownership-verified `NodePathLock` with
      dead-PID reclaim on Scala.js).
    - Streaming 64 KiB chunked `readRange` and `repairPrefix` (temp-file copy, `channel.sync` per
      `SyncPolicy`, close before atomic `move` with `Atomicity.Required`, and `Scope`-guaranteed
      temp-file cleanup on failure/interruption).
    - Atomic `writeAtomic` (temp file, `channel.sync` per `SyncPolicy`, close before atomic `move`)
      and `appendBytes` (write at EOF, `channel.sync` per `SyncPolicy`).
    - Sorted non-hidden `listFiles` returning `Chunk.empty` when directory is absent.
  - Convenience `JsonlStore.openOs(config)` entry point creating an `OsFileSystem` and opening a
    `JsonlStore[OsFileSystem]`.
- Add real-disk test suites running on JVM, Scala.js (Node.js), and Scala Native:
  - `OsFileSystemTest.scala` (direct OS operations, `SyncPolicy` variants, chunked >64 KiB
    `readRange`/`repairPrefix`, lock timeout contention, and `close` draining).
  - `JsonlDiskConformanceTest.scala` executing all 7 shared `EventStoreConformanceSuite` areas
    on real temporary directories for BOTH `JsonlLayout.SingleLog` and `JsonlLayout.PerStream`.
  - `JsonlDurabilityAndRecoveryAcceptance.scala` porting all 7 Gherkin scenarios from
    `tests/jsonl-acceptance/features/jsonl_durability_and_recovery.feature`.

## Capabilities

### New Capabilities

- `jsonl-runtime-and-recovery`: Three-target `kyo-system` OS filesystem runtime, two-tier locking,
  cross-handle incremental tail synchronization, streaming torn-tail recovery, and real-disk
  conformance and acceptance verification across JVM, Scala.js (Node.js), and Scala Native.

### Modified Capabilities

None.

## Out of Scope

- Browser-only storage (IndexedDB belongs to a later Owner decision).
- Database adapters (`eventing-sqlite`, `eventing-postgres` belong to Wave D).

## Tracking

- Wave epic: `eventing-scala-9gj.3`
- Bead: `eventing-scala-9gj.3.3` (depends on `eventing-scala-9gj.3.1` and `eventing-scala-9gj.3.2`)

## Impact

- Module: `eventing-jsonl` (`modules/jsonl`), cross-built and tested on JVM, Scala.js (Node.js),
  and Scala Native.
- Dependencies: no new external dependencies beyond `kyo-system` and `kyo-schema-json` added in
  `port-jsonl-format-and-config`.
