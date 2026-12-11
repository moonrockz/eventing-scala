# Proposal

## Why

Callers, unit tests, acceptance suites, and `DeciderRunner` / `CatchUpRunner` workflows need a
fast, deterministic in-memory implementation of `EventStore`, `CheckpointStore`, and
`SnapshotStore` that runs identically on JVM, Scala.js, and Scala Native with no external storage
or database dependencies.

Wiring `InMemoryEventStore` into `eventing-conformance` also exercises all seven backend-agnostic
conformance areas end-to-end across all three targets and completes the deferred Wave A
in-memory codec-store acceptance scenario (`CODEC-4` on bead `eventing-scala-9gj.2`).

## What Changes

- Add the `memory` (`modules/memory`, `eventing-memory`) cross-project sbt module (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` (depending on `core`; test scope
  depending on `testkit`, `conformance`, and `kyo("kyo-schema-json")`) and update `root.aggregate`
  plus `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- Port the `in-memory-event-store` capability from `moonrockz/eventing`
  `openspec/specs/in-memory-event-store` at pinned revision `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into `eventing-memory`
  (package `moonrockz.eventing.memory`):
  - Pure immutable state engine (`InMemoryEventStoreState`, package-private) implementing atomic
    optimistic concurrency, idempotent `EventId` retry detection, `StreamType` consistency,
    intra-batch and global `EventId` uniqueness, contiguous `StreamVersion` and `GlobalPosition`
    assignment, and forward/backward/global paginated reads.
  - `InMemoryEventStore` backed by Kyo `AtomicRef[InMemoryEventStoreState]` and an explicit
    `EventClock`, exposing both direct `Sync` methods (`appendSync`, `readStreamSync`,
    `readAllSync`, `streamVersionSync`) requiring no async fiber scheduler and the full
    `EventStore` contract implementation backed by the exact same state.
  - `InMemoryCheckpointStore` and `InMemorySnapshotStore` backed by `AtomicRef`, exposing both
    direct `Sync` methods (`loadSync`, `saveSync`) and the `CheckpointStore` / `SnapshotStore`
    contract implementations.
- Add unit tests, the full 7-area `InMemoryEventStoreConformanceTest`, `RunnersAndProjectionsAcceptance`
  (all 9 scenarios from `runners_and_projections.feature`), and the deferred Wave A store check for
  `EventCodecUpcasting` ("Historical v1 event decodes as current domain event without mutating the
  store") in `modules/memory/src/test/scala/`.

## Capabilities

### New Capabilities

- `in-memory-event-store`: Deterministic in-memory `EventStore`, `CheckpointStore`, and
  `SnapshotStore` implementations with both direct `Sync` and `Async` trait access across JVM,
  Scala.js, and Scala Native.

### Modified Capabilities

None.

## Out of Scope

- Durable disk or database storage adapters (`eventing-jsonl`, `eventing-sqlite`,
  `eventing-postgres` belong to Waves C and D).
- Unbounded live subscription streams or cross-process replication.
- Any modification to `eventing-core` pure domain primitives.

## Tracking

- Wave epic: `eventing-scala-9gj.2`
- Bead: `eventing-scala-9gj.2.3` (depends on `eventing-scala-9gj.2.1` and `eventing-scala-9gj.2.2`)

## Impact

- Module: `eventing-memory` (`modules/memory`), cross-built and tested on JVM, Scala.js, and Scala
  Native.
- Pure core separation: all append, conflict, idempotency, stream-type, and read-slice rules live
  in pure immutable functions on `InMemoryEventStoreState`; only the `AtomicRef` shell uses `Sync`.
- Dependencies: `eventing-memory` runtime depends only on `eventing-core` (no extra external
  dependencies); test scope depends on `eventing-testkit`, `eventing-conformance`, and
  `kyo("kyo-schema-json")`.
- `.config/mise/config.toml` updated to include `memoryJVM`, `memoryJS`, and `memoryNative` in
  `test:jvm`, `test:js`, and `test:native`.
