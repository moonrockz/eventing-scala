# Eventing for Scala

Pure functional Event Sourcing, Decider, View, Reactor, and EventStore primitives for Scala 3, with
[Kyo](https://github.com/getkyo/kyo) as the effect library of the imperative shell.

This repository is a port of [moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit).
[PORTING.md](PORTING.md) has the pinned source, the capability map and the parity status.
Wave A (`event-primitives`, `decider-view-reactor`, `event-codec-upcasting`), Wave B
(`event-store-contract`, `testing-kits`, `in-memory-event-store`), Wave C
(`jsonl-format-and-config`, `jsonl-event-store`, `jsonl-runtime-and-recovery`), Wave D.1
(`sqlite-connection-schema`, `sqlite-event-store`, `sqlite-inline-projections`), Wave D.2
(`postgres-schema-and-config`, `postgres-event-store`, `postgres-async-coordination`,
`postgres-inline-projections`, `postgres-conformance-testing`), and Wave E
(`indexeddb-schema-and-config`, `indexeddb-event-store`,
`indexeddb-inline-projections-and-sync`) are implemented across `eventing-core`,
`eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`,
`eventing-sqlite`, `eventing-postgres`, `eventing-indexeddb-core`, and `eventing-indexeddb`.

[The Git journal](modules/git/README.md) queues stream batches offline and publishes
them explicitly. Its portable archive verifier checks retained detail and report coverage.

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
| `modules/git-core` | `eventing-git-core` | Stream journals, cursors and verifiable archives on JVM, Scala.js and Scala Native |
| `modules/git` | `eventing-git` | Git process host on JVM, Scala.js (Node.js) and Scala Native. Requires Git on PATH |
| `modules/indexeddb-core` | `eventing-indexeddb-core` | Pure cross-target IndexedDB storage engine (`IndexedDbConfig`, `IdbKeys`, `IdbJsonCodec`, wire record DTOs, `IdbTxStep`, `InMemoryIdbBackend`, `IndexedDbEngine`, sequential inline projections, and `CommitListenerRegistry`). JVM, Scala.js and Scala Native |
| `modules/indexeddb` | `eventing-indexeddb` | Scala.js browser IndexedDB `EventStore`, `CheckpointStore`, `SnapshotStore`, sequential transactional inline projections, and `BroadcastChannel` pub/sub (`IndexedDbStore`, `BrowserIdbBackend`, `BroadcastNotifier`, `IdbEnvironment`) verified against `fake-indexeddb` and real headless Chromium |
| `modules/indexeddb-browser-harness` | `eventing-indexeddb-browser-harness` | Private unaggregated Scala.js ES module browser E2E harness executed via `mise run test:indexeddb:browser` (`project/IndexedDbBrowserPlugin.scala`) against real headless Chromium via Playwright |
| `modules/contracts` | `eventing-contracts-verify` | Private cross-target verification suite executing pinned `contracts/` `v0.1.0` golden vectors (`core/v1`, `wire/v1`, `postgres/v1`) across JVM, Scala.js, and Scala Native |
| `modules/docs-examples` | `eventing-docs-examples` | Private cross-target runnable documentation example suites verified across JVM, Scala.js, and Scala Native |
| `docs/` | | Laika guide sources and Scaladoc 3 site root (`sidebar.yml` and Markdown guides with compiler-checked Scala 3 snippets), built with `mise run build:docs` and verified by `mise run check:docs` (`project/DocsSitePlugin.scala`) |
| `contracts/` | | Pinned offline copy of `moonrockz/eventing` shared cross-runtime contracts (`v0.1.0`), verified by `mise run validate:contracts` |
| `openspec/` | | Requirements, change proposals and the `moonrockz-design` schema |
| `.agents/skills/` | | Canonical agent skills; `.claude/skills/` and `.cursor/skills/` hold managed Mission Control wrappers (`.config/factory.lock.json`) plus symlinks for local/OpenSpec skills |
| `.config/mise/config.toml` | | Pinned tools and every task |

## Setup

Install [mise](https://mise.jdx.dev/). It installs every other tool: Temurin JDK 25, sbt, Node.js,
OpenSpec, the Mission Control CLIs, lefthook and yamllint. The Scala Native tests also need clang
and OpenSSL headers/libraries (`openssl` via Homebrew on macOS; `clang` and `libssl-dev` on Linux),
and the Scala.js SQLite and IndexedDB tests need `npm ci` to install the pinned `koffi`,
`fake-indexeddb`, and `playwright` Node packages.

```shell
git clone https://github.com/moonrockz/eventing-scala.git
cd eventing-scala
mise trust
mise install
npm ci                  # installs pinned koffi, fake-indexeddb, and playwright for Scala.js tests
mise run hooks:install
bd bootstrap            # Beads issues, if you use bd
```

## Tasks

```shell
mise run check                   # the Strict gate: lint, validate, build and test (Docker-free)
mise run test:docker             # real-PostgreSQL conformance, integration, and acceptance suites
mise run test:indexeddb:browser  # real headless Chromium Playwright E2E for eventing-indexeddb
mise run format                  # format the Scala sources and the sbt build
mise run test                    # run every test suite
mise run openspec:validate
mise run factory:check           # verify managed Mission Control skills, scala3-sbt-kyo profile, and lock
mise run port:status             # verify openspec/port.yaml parity manifest and target specs offline
mise run validate:contracts      # verify contracts/ VERSION, MANIFEST.sha256, and strict JSON
mise run build:docs              # build Laika guides and a unified Scaladoc API reference into target/docs-site/
mise run check:docs              # build and verify Laika guides, Scaladoc APIs, compiled snippets, and internal links
mise run release:version         # print next suggested version from git-cliff
mise run release:prepare -- X.Y.Z # prepare release/vX.Y.Z locally (version.sbt, getting-started.md, CHANGELOG.md)
mise run release:validate        # validate version.sbt, finished changelog highlights, and getting-started.md
mise run release:status          # verify GitHub Release and the Maven Central POMs for that version
mise tasks                       # the full list
```

sbt 2 reads all its arguments as one command: use `sbt "compile; test"`.

## Build the documentation

Run `mise run check:docs` to build and verify the site. To preview it locally, run

```sh
mise exec -- jwebserver -b 127.0.0.1 -p 8000 -d "$PWD/target/docs-site"
```

Open <http://127.0.0.1:8000/> and follow the Scala API link from any guide.
Press Ctrl+C to stop the server.

Edit guides in
`docs/_docs/` and keep `docs/sidebar.yml` in sync. Use Scala fences for checked
examples and Scaladoc links such as `[[moonrockz.eventing.Decider]]`.
Scaladoc compiles the snippets and resolves API links. Laika renders the same
Markdown for readers. The build checks both the compiler output and the
assembled site, including links back to every published module.

To check an existing output directory, run
`mise exec -- sbt "verifyDocsSiteDir target/docs-site"`. Run `mise run test`
for the executable examples on the JVM, Scala.js and Scala Native.

## License

Licensed under the [Apache License 2.0](LICENSE).
