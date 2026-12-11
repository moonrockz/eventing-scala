# Proposal

## Why

Wave A ported the pure domain primitives (`event-primitives`, `decider-view-reactor`, and
`event-codec-upcasting`) to `eventing-core`. Storage adapters, command execution, and projections
now need the backend-agnostic `EventStore`, `CheckpointStore`, and `SnapshotStore` contracts,
typed `EventStoreError` failures, `EventClock` and `IdGenerator` services (deferred from Wave A
`PRIM-8`), snapshot support, `DeciderRunner`, and Live and Checkpointed catch-up projection runners.

Under the 2026-12-11 Owner decision recorded in `PORTING.md` and `CODING_STANDARDS.md`, all pinned
Kyo `1.0.0-RC7` modules are standard and available as needed, so `event-store-contract` lives in
`eventing-core` using Kyo effects (`Async`, `Sync`, `Abort[EventStoreError]`) while Wave A's pure
domain units remain free of Kyo effects and side effects.

## What Changes

- Add `kyo("kyo-core")` to `eventing-core` in `build.sbt` (preserving JMH exclusion checked by
  `checkKyoDependencies`).
- Port the `event-store-contract` capability from `moonrockz/eventing`
  `openspec/specs/event-store-contract` at pinned revision `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into `eventing-core`:
  - `EventClock` and `IdGenerator` explicit shell service ports (`Timestamp < Sync` and
    `EventId < Sync`, with `EventClock.fromKyoClock` bridging `kyo.Clock`).
  - `EventStoreError` closed `enum` (`ConcurrencyConflict`, `DuplicateEventId`, `CodecError`,
    `InvalidStream`, `StorageError`).
  - `AppendResult`, `ReadDirection`, `ReadStreamOptions`, `ReadAllOptions`, and `Snapshot`.
  - `EventStore`, `CheckpointStore`, and `SnapshotStore` traits with Kyo effect rows
    `A < (Async & Abort[EventStoreError])`.
  - `SnapshotPolicyError`, `SnapshotPolicy`, `SnapshotCodec[S]` type class, `SnapshotSource[S]`,
    and `SnapshotConfig[S]`.
  - `RetryPolicyError`, `RetryPolicy`, `CommandOutcome[S, E, R]`, and `DeciderRunner[C, S, E, R]`.
  - `Projections.projectStream` (Live projection runner), `ProjectionHandler[E]`,
    `CatchUpSummary`, and `CatchUpRunner[E]`.
- Add unit tests and contract law tests in `modules/core/src/test/scala/moonrockz/eventing/`.

## Capabilities

### New Capabilities

- `event-store-contract`: Backend-agnostic Kyo-effectful `EventStore`, `CheckpointStore`, and
  `SnapshotStore` contracts, typed `EventStoreError` failures, `EventClock` and `IdGenerator`
  services, snapshot support, `DeciderRunner` with bounded conflict retry, and Live and
  Checkpointed catch-up projection runners.

### Modified Capabilities

None.

## Out of Scope

- Concrete storage implementations (`InMemoryEventStore`, `InMemoryCheckpointStore`,
  `InMemorySnapshotStore` belong to `port-in-memory-event-store`).
- The BDD Given-When-Then specification kit, `FakeClock`, `SequentialIdGenerator`, and the shared
  7-area conformance suite (belong to `port-testing-kits`).
- File-backed or database adapters (`eventing-jsonl`, `eventing-sqlite`, `eventing-postgres` belong
  to Waves C and D).
- Streaming push subscriptions (`kyo.Stream` live subscriptions are not part of the pinned `v0.5.0`
  contract).

## Tracking

- Wave epic: `eventing-scala-9gj.2`
- Bead: `eventing-scala-9gj.2.1`

## Impact

- Module: `eventing-core` (`modules/core`), cross-built and tested on JVM, Scala.js, and Scala
  Native.
- Pure domain units (`Identifiers`, `Versions`, `Time`, `Events`, `EventMetadata`, `Decider`,
  `View`, `Reactor`, `EventCodec`, `Upcaster`) remain pure and free of I/O and Kyo effects.
- Dependencies: `eventing-core` adds `kyo("kyo-core")` (minimal Kyo dependency for `Async`, `Sync`,
  `Abort`, and `kyo.Clock` interop; JMH excluded and verified by `checkKyoDependencies`).
