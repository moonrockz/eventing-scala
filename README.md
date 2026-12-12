# Eventing for Scala

Pure functional Event Sourcing, Decider, View, Reactor, and EventStore primitives for Scala 3, with
[Kyo](https://github.com/getkyo/kyo) as the effect library of the imperative shell.

This repository is a port of [moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit).
[PORTING.md](PORTING.md) has the pinned source, the capability map and the parity status.
Wave A (`event-primitives`, `decider-view-reactor`, `event-codec-upcasting`), Wave B
(`event-store-contract`, `testing-kits`, `in-memory-event-store`), Wave C
(`jsonl-format-and-config`, `jsonl-event-store`, `jsonl-runtime-and-recovery`), Wave D.1
(`sqlite-connection-schema`, `sqlite-event-store`, `sqlite-inline-projections`), and Wave D.2
(`postgres-schema-and-config`, `postgres-event-store`, `postgres-async-coordination`,
`postgres-inline-projections`, `postgres-conformance-testing`) are implemented across
`eventing-core`, `eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`,
`eventing-sqlite`, and `eventing-postgres`.

## How this repository is built

People and AI agents change this repository through a software factory with the conventions of
[Mission Control](https://github.com/moonrockz/mission-control): OpenSpec requirements, Beads
issues, shared skills and review agents, mise tasks, git hooks and one CI gate (`ci-ok`).

| Read | For |
| --- | --- |
| [AGENTS.md](AGENTS.md) | Entry guidance for agents and people |
| [SOFTWARE_FACTORY.md](SOFTWARE_FACTORY.md) | The parts of the factory and the delivery flows |
| [CODING_STANDARDS.md](CODING_STANDARDS.md) | Architecture, domain types, effects and tests |
| [CONTEXT.md](CONTEXT.md) | Domain terms |
| [PORTING.md](PORTING.md) | The port of moonrockz/eventing |

## Layout

| Path | Module | Purpose |
| --- | --- | --- |
| `modules/core` | `eventing-core` | Pure domain primitives (`Decider`, `View`, `Reactor`, identifiers, versions, metadata, codecs, upcasters) and Kyo-based store contracts and runners (`EventStore`, `CheckpointStore`, `SnapshotStore`, `DeciderRunner`, `Projections`, `CatchUpRunner`). JVM, Scala.js and Scala Native |
| `modules/testkit` | `eventing-testkit` | Pure BDD Given-When-Then `Decider` specification kit and deterministic `FakeClock` / `SequentialIdGenerator` test doubles. JVM, Scala.js and Scala Native |
| `modules/conformance` | `eventing-conformance` | Shared backend-agnostic `EventStore`, `CheckpointStore`, and `SnapshotStore` conformance suite (`ConformanceHarness`, `ConformanceChecks`, `EventStoreConformanceSuite`). JVM, Scala.js and Scala Native |
| `modules/memory` | `eventing-memory` | Deterministic in-memory `EventStore`, `CheckpointStore`, and `SnapshotStore` backed by Kyo `AtomicRef` with direct `Sync` and `Async` APIs. JVM, Scala.js and Scala Native |
| `modules/jsonl` | `eventing-jsonl` | Local append-only JSONL `EventStore`, `CheckpointStore`, and `SnapshotStore` (`SingleLog` and `PerStream` layouts, streaming torn-tail crash recovery, two-tier POSIX/Node locking, and `InMemoryFileSystem`) backed by `kyo-schema-json` and `kyo-system`. JVM, Scala.js (Node.js) and Scala Native |
| `modules/sqlite` | `eventing-sqlite` | Embedded SQLite `EventStore`, `CheckpointStore`, `SnapshotStore`, and transactional inline projection hooks (`SqliteDatabase`, `SqliteTransaction`, `SqliteInlineProjection`, `SqliteSqlGuard`) backed by `kyo-sql-sqlite` (zero JDBC). JVM, Scala.js (Node.js) and Scala Native |
| `modules/postgres` | `eventing-postgres` | Production PostgreSQL `EventStore`, `CheckpointStore`, `SnapshotStore`, Marten-inspired `append_events` schema bootstrap, dedicated `LISTEN`/`NOTIFY` (`PgNotificationListener`), MVCC gap-aware catch-up (`GapAwareCatchUp`), advisory lock leader coordination (`PgLeaderCoordinator`), and transactional inline projections (`PgTx`, `PgInlineProjection`, `PgSqlGuard`) backed by `kyo-sql-postgres` (zero JDBC). JVM, Scala.js (Node.js) and Scala Native |
| `modules/postgres-it` | `eventing-postgres-it` | Unaggregated real-PostgreSQL conformance, integration, and Gherkin acceptance suites executed via `mise run test:docker` (`project/PostgresDockerPlugin.scala`) against ephemeral `postgres:16-alpine` or `EVENTING_PG_URL` |
| `openspec/` | | Requirements, change proposals and the `moonrockz-design` schema |
| `.agents/skills/` | | Canonical agent skills (`.claude/skills/` links to them) |
| `.config/mise/config.toml` | | Pinned tools and every task |

## Setup

Install [mise](https://mise.jdx.dev/). It installs every other tool: Temurin JDK 25, sbt, Node.js,
OpenSpec, the Mission Control CLIs, lefthook and yamllint. The Scala Native tests also need clang
and OpenSSL headers/libraries (`openssl` via Homebrew on macOS; `clang` and `libssl-dev` on Linux),
and the Scala.js SQLite tests need `npm ci` to install the pinned `koffi` native FFI binding.

```shell
git clone https://github.com/moonrockz/eventing-scala.git
cd eventing-scala
mise trust
mise install
npm ci                  # installs pinned koffi for Scala.js SQLite tests
mise run hooks:install
bd bootstrap            # Beads issues, if you use bd
```

## Tasks

```shell
mise run check          # the Strict gate: lint, validate, build and test (Docker-free)
mise run test:docker    # real-PostgreSQL conformance, integration, and acceptance suites
mise run format         # format the Scala sources and the sbt build
mise run test           # run every test suite
mise run openspec:validate
mise tasks              # the full list
```

sbt 2 reads all its arguments as one command: use `sbt "compile; test"`.

## License

Licensed under the [Apache License 2.0](LICENSE).
