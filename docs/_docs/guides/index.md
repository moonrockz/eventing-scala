---
title: Guides
---

# Guides

Explore the core architecture, storage adapters, testing kits, and cross-runtime contracts of `moonrockz/eventing-scala`:

- [Getting Started](getting-started.html) — Add dependencies, write your first `Decider`, test with `Given`, and append to `InMemoryEventStore`.
- [Primitives & Errors](primitives-and-errors.html) — Smart constructors, `ExpectedVersion`, and Kyo `Abort[E]`.
- [Decider, View & Reactor](decider-view-reactor.html) — Pure domain logic, combinators, `DeciderRunner`, `Projections`, and `CatchUpRunner`.
- [Codecs & Upcasting](codecs-and-upcasting.html) — Explicit `EventCodec` wire mapping and read-time `Upcaster` pipelines.
- [Storage Adapters](storage-adapters.html) — Memory, JSONL, SQLite, PostgreSQL, and IndexedDB.
- [Testing & Conformance](testing-and-conformance.html) — `eventing-testkit` BDD specs, deterministic test doubles, and `eventing-conformance`.
- [Cross-Runtime Contracts](cross-runtime-contracts.html) — Shared `contracts/` `v0.1.0` verification with `moonrockz/eventing`.
