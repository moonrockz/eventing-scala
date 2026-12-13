# Tasks

Bead: `eventing-scala-lxp`

## 1. Core, Testkit, Conformance, and Memory

- [x] Migrate `eventing-core` smart constructors, bounded coordinates, `Decider`, `EventCodec`, `SnapshotCodec`, `Upcaster`, `DeciderRunner`, `Services`, and `Projections` from `Either` to `kyo.Result` (retaining `Either` only for `Decider.combine` symmetric coproducts).
- [x] Migrate `eventing-testkit` (`DeciderSpec`, `SequentialIdGenerator`, `FakeClock`), `eventing-conformance` (`ConformanceChecks`), and `eventing-memory` (`InMemoryEventStoreState`, `InMemoryEventStore`), plus all unit, law, and acceptance tests across these four modules.

## 2. Storage Adapters (JSONL, SQLite, PostgreSQL, IndexedDB)

- [x] Migrate `eventing-jsonl` main sources (shared, JVM, JS, Native) and test suites to `kyo.Result`, replacing `.toMaybe.get` with `JsonlTestSupport.mustOk` and eliminating raw `throw` in `LogScanner`.
- [x] Migrate `eventing-sqlite` main sources (shared, JVM, JS, Native) and test suites to `kyo.Result`, using a private `JournalScanStep` enum in `SqliteHeaderGuard`.
- [x] Migrate `eventing-postgres` and `modules/postgres-it` main and test sources to `kyo.Result`.
- [x] Migrate `eventing-indexeddb-core`, `eventing-indexeddb`, and `modules/indexeddb-browser-harness` to `kyo.Result`, documenting and testing `Result.Panic` atomic rollback + `StorageError` normalization in `IndexedDbInlineProjection`.

## 3. Contracts, Docs, Standards, OpenSpec, and Verification

- [x] Migrate `modules/contracts`, `modules/docs-examples`, `docs/_docs/guides/*.md`, `CODING_STANDARDS.md`, `.agents/skills/scala-kyo-guide/SKILL.md`, and affected `openspec/specs/*/spec.md` files.
- [x] Pass full `Strict` verification (`mise run format`, `mise run check` across JVM, Scala.js, and Scala Native, `mise run check:docs`, and CI Docker/Chromium suites) and resolve all Code Review and Adversarial Review findings.
