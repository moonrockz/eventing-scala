# Eventing for Scala

Pure functional Event Sourcing, `Decider`, `View`, `Reactor`, and `EventStore` primitives for Scala 3, with [Kyo](https://github.com/getkyo/kyo) as the effect library of the imperative shell.

`moonrockz/eventing-scala` ports [moonrockz/eventing](https://github.com/moonrockz/eventing) to idiomatic Scala 3 across the **JVM**, **Scala.js**, and **Scala Native**, interoperating through shared cross-runtime contracts (`contracts/` `v0.1.0`).

## Architecture

- **Functional core, imperative shell:** Domain types, [[moonrockz.eventing.Decider]], [[moonrockz.eventing.View]], [[moonrockz.eventing.Reactor]], [[moonrockz.eventing.EventCodec]], and [[moonrockz.eventing.Upcaster]] are pure values with zero side effects.
- **Explicit Kyo effects:** Store contracts ([[moonrockz.eventing.EventStore]], [[moonrockz.eventing.CheckpointStore]], [[moonrockz.eventing.SnapshotStore]]), runners, clocks ([[moonrockz.eventing.EventClock]]), and adapters declare exact Kyo effect rows (`Sync`, `Async`, `Scope`, `Abort[E]`).
- **Parse, do not validate:** Every boundary identifier and coordinate (`StreamId`, `StreamVersion`, `GlobalPosition`, `Timestamp`, `BatchSize`, `RetryPolicy`) is an `opaque type` or smart-constructed ADT with typed error enums.

## Published Modules

| Artifact | Package | Targets | Summary |
| --- | --- | --- | --- |
| `eventing-core` | `moonrockz.eventing` | JVM, JS, Native | Primitives, `Decider`, `View`, `Reactor`, `EventCodec`, `Upcaster`, `EventStore` contract, and runners |
| `eventing-testkit` | `moonrockz.eventing.testing` | JVM, JS, Native | Pure BDD `Given` / `When` / `Then` `Decider` specs, `FakeClock`, `SequentialIdGenerator` |
| `eventing-conformance` | `moonrockz.eventing.conformance` | JVM, JS, Native | Shared backend-agnostic `EventStore`, `CheckpointStore`, and `SnapshotStore` conformance suite |
| `eventing-memory` | `moonrockz.eventing.memory` | JVM, JS, Native | Deterministic in-memory stores backed by Kyo `AtomicRef` (`Sync` and `Async` APIs) |
| `eventing-jsonl` | `moonrockz.eventing.jsonl` | JVM, JS, Native | Local append-only JSONL stores (`SingleLog` and `PerStream` layouts, torn-tail recovery, locking) |
| `eventing-sqlite` | `moonrockz.eventing.sqlite` | JVM, JS, Native | Embedded SQLite stores and transactional inline projections built on `kyo-sql-sqlite` (zero JDBC) |
| `eventing-postgres` | `moonrockz.eventing.postgres` | JVM, JS, Native | Production PostgreSQL stores, `LISTEN`/`NOTIFY`, MVCC gap-aware catch-up, leader leases, inline projections |
| `eventing-indexeddb-core` | `moonrockz.eventing.indexeddb.core` | JVM, JS, Native | Pure cross-target IndexedDB storage engine, lossless 8-byte `Int64` keys, and `InMemoryIdbBackend` |
| `eventing-indexeddb` | `moonrockz.eventing.indexeddb` | Scala.js | Browser IndexedDB stores, sequential inline projections, and `BroadcastChannel` notifications |
| `eventing-git-core` | `moonrockz.eventing.git` | JVM, JS, Native | Per-stream cursors, replay planning and archive verification |
| `eventing-git` | `moonrockz.eventing.git` | JVM, JS (Node.js), Native | Offline journals with explicit publication to a dedicated Git branch |

## Start Here

- [Getting Started](guides/getting-started.html) — Add dependencies and run your first `Decider` with `InMemoryEventStore`.
- [Primitives & Errors](guides/primitives-and-errors.html) — Smart constructors, `ExpectedVersion`, and Kyo `Abort[E]`.
- [Decider, View & Reactor](guides/decider-view-reactor.html) — Pure functional domain logic and runners.
- [Codecs & Upcasting](guides/codecs-and-upcasting.html) — Explicit wire codecs and read-time schema evolution.
- [Storage Adapters](guides/storage-adapters.html) — Memory, JSONL, SQLite, PostgreSQL, IndexedDB, and offline Git journals.
- [Testing & Conformance](guides/testing-and-conformance.html) — BDD specifications, property laws, and conformance testing.
- [Cross-Runtime Contracts](guides/cross-runtime-contracts.html) — Interoperability with `moonrockz/eventing` (`contracts/` `v0.1.0`).
