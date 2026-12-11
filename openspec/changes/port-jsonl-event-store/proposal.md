# Proposal

## Why

With the pure JSONL format, scanner, config, and `JsonlFileSystem` port in place from
`port-jsonl-format-and-config`, Wave C needs the backend-agnostic JSONL storage engine
(`JsonlStore[FS]`, `JsonlEventStore[FS]`, `JsonlCheckpointStore[FS]`, `JsonlSnapshotStore[FS]`)
supporting both `SingleLog` and `PerStream` canonical layouts, manifest verification, lazy
byte-offset indexing, optimistic concurrency, global `EventId` idempotency, incremental tail sync,
per-key atomic checkpoints and snapshots, and clean store shutdown.

## What Changes

- Port `jsonl-event-store` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into `eventing-jsonl`
  (`modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/`):
  - Pure immutable byte-offset `LogIndex` (`IndexedRecord`, `StreamIndex`, `LogIndex`) holding
    zero event payloads in memory and enforcing duplicate `EventId`, duplicate `GlobalPosition`,
    immutable `StreamType`, and contiguous `StreamVersion` invariants on load and incremental tail
    sync.
  - `JsonlStore[FS <: JsonlFileSystem]` with `open(fs, config)`, `config`, `isClosed`,
    uninterruptible idempotent `close`, `eventStore`, `checkpointStore`, and `snapshotStore`.
  - `JsonlEventStore[FS]` implementing `EventStore` across both `SingleLog` (`<root>/events.jsonl`)
    and `PerStream` (`<root>/streams/<SafeFileStem>.jsonl`) layouts with lazy `readRange` payload
    loading, exact validation precedence, 64-bit bounds checks, overflow preflight before reading
    `EventClock`, single-buffer atomic batch appends, and `Shared`-to-`Exclusive` lock upgrade when
    `RepairTornTail` detects an external torn tail.
  - `JsonlCheckpointStore[FS]` implementing `CheckpointStore` (`<root>/checkpoints/<SafeFileStem>.json`)
    and `JsonlSnapshotStore[FS]` implementing `SnapshotStore` (`<root>/snapshots/<SafeFileStem>.json`)
    using atomic write-and-replace under lock with identity verification on load.
- Add store unit tests (`JsonlStoreTest.scala`) and execute the full shared 7-area
  `EventStoreConformanceSuite` against `InMemoryFileSystem` for both `SingleLog` and `PerStream`
  layouts (`JsonlInMemoryConformanceTest.scala`) across JVM, Scala.js, and Scala Native.

## Capabilities

### New Capabilities

- `jsonl-event-store`: Append-only JSONL `EventStore`, `CheckpointStore`, and `SnapshotStore`
  engine over `JsonlFileSystem` with `SingleLog` and `PerStream` layouts, manifest guards, lazy
  byte-offset indexing, optimistic concurrency, idempotent retry, and lifecycle management.

### Modified Capabilities

None.

## Out of Scope

- The OS-backed `OsFileSystem` runtime (`kyo-system`), real-disk conformance, and Gherkin disk
  acceptance suites (covered by `port-jsonl-runtime-and-recovery`).

## Tracking

- Wave epic: `eventing-scala-9gj.3`
- Bead: `eventing-scala-9gj.3.2` (depends on `eventing-scala-9gj.3.1`)

## Impact

- Module: `eventing-jsonl` (`modules/jsonl`), cross-built and tested on JVM, Scala.js, and Scala
  Native.
- No new dependencies beyond those introduced in `port-jsonl-format-and-config`.
