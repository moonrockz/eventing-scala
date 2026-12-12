# Design: `add-scala-docs-site`

## Architecture and Module Boundary

- **`docs/` (Scaladoc 3 static site root)**:
  - Uses Scala 3.9.0's built-in Scaladoc 3 static site engine (`-siteroot docs`, `-Yapi-subdirectory`, `-snippet-compiler:compile`, `-project`, `-project-version`, `-source-links`, `-social-links`, `-doc-canonical-base-url`) with zero external documentation frameworks or Node site generators.
  - Layout:
    - `docs/sidebar.yml`: Explicit navigation tree for the landing page, guides, and API documentation.
    - `docs/_docs/index.md`: Landing page introducing `moonrockz/eventing-scala`, module table, target support matrix, and quick links.
    - `docs/_docs/guides/getting-started.md`: Dependency setup (`build.sbt`), target overview, and first Decider + InMemoryEventStore workflow.
    - `docs/_docs/guides/primitives-and-errors.md`: Smart constructors (`StreamId`, `StreamVersion`, `GlobalPosition`, `Timestamp`, `BatchSize`, `RetryPolicy`), typed errors, and Kyo effect rows.
    - `docs/_docs/guides/decider-view-reactor.md`: Pure functional `Decider`, `View`, `Reactor`, `DeciderRunner`, `Projections`, and `CatchUpRunner`.
    - `docs/_docs/guides/codecs-and-upcasting.md`: `EventCodec`, `Payload`, `EventMetadata`, `Upcaster`, and `UpcasterChain`.
    - `docs/_docs/guides/storage-adapters.md`: Choosing and configuring `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`, and `eventing-indexeddb` (including inline projections and async coordination).
    - `docs/_docs/guides/testing-and-conformance.md`: `eventing-testkit` (`Given`, `FakeClock`, `SequentialIdGenerator`), `kyo-test` property laws, and `eventing-conformance`.
    - `docs/_docs/guides/cross-runtime-contracts.md`: Interoperability with `moonrockz/eventing` via pinned `contracts/` (`v0.1.0`) and `mise run validate:contracts`.
  - Every ` ```scala ` code fence in `docs/_docs/` is compiled by Scaladoc 3 (`-snippet-compiler:compile`) against all nine published modules unless explicitly marked `sc:nocompile` (reserved only for `build.sbt` DSL snippets).
- **`project/DocsSitePlugin.scala` (Scala sbt automation, `CODING_STANDARDS.md` §5)**:
  - Registers `buildDocsSite` (`mise run build:docs`) and `checkDocsSite` (`mise run check:docs`).
  - Compiles all nine published modules on Scala.js (`coreJS`, `testkitJS`, `conformanceJS`, `memoryJS`, `jsonlJS`, `sqliteJS`, `postgresJS`, `indexeddbCoreJS`, `indexeddb`) because all nine share identical public APIs across targets and `eventing-indexeddb` is Scala.js-only, yielding one unified TASTy/classpath graph with zero missing modules.
  - Invokes Scala 3.9.0 `dotty.tools.scaladoc.Main` with the nine `.tasty` product directories, the merged compile classpath, `-siteroot docs`, `-Yapi-subdirectory`, `-snippet-compiler:compile`, `-d target/docs-site`, and fails on non-zero exit or Scaladoc errors/link warnings.
  - `checkDocsSite` validates the generated `target/docs-site/` directory in pure Scala:
    1. Required entry pages exist and are non-empty (`index.html`, `api/index.html`, `scripts/searchData.js`, and every guide HTML page).
    2. All nine published packages (`moonrockz/eventing`, `testing`, `conformance`, `memory`, `jsonl`, `sqlite`, `postgres`, `indexeddb/core`, `indexeddb`) and representative public symbol pages are present under `api/`.
    3. Every generated `.html` file has zero broken internal relative `href`/`src` paths and zero broken local `#fragment` targets.
- **`modules/docs-examples` (`eventing-docs-examples`, `publish / skip := true`)**:
  - Cross-project (`JVM`, `JS`, `Native`) aggregated in `root` depending on `core`, `testkit`, `memory`, `jsonl`, `sqlite`, `postgres`, and `indexeddbCore` (plus `indexeddb` on Scala.js), compiled with `-Werror -Wunused:all` and executed by `kyo-test` across all three targets.
  - Verifies runnable end-to-end documentation examples (Bank Account `Decider` + `View` + `Reactor` + `Given`, `EventCodec` + `Upcaster`, `InMemoryEventStore`, `JsonlStore`, `SqliteEventStore` + inline projection, PostgreSQL pure primitives (`PgQuery`, `PgSchemaLayout`, `SequenceGapTracker`), and `IndexedDbEngine` / Scala.js `IndexedDbStore`).
- **CI & GitHub Pages**:
  - `.github/workflows/ci.yml`: Adds `docs` job running `mise run check:docs` and includes `docs` in `ci-ok`'s `needs`.
  - `.github/workflows/docs.yml`: Builds and verifies `target/docs-site/` via `mise run check:docs` on pushes to `main` (and `workflow_dispatch`), uploads it with `actions/upload-pages-artifact`, and deploys to GitHub Pages via `actions/deploy-pages`.

## Decisions

| Label | Decision | Rationale |
| --- | --- | --- |
| Owner | Replace MoonBit's Telescope site with a Scala-idiomatic documentation site (`PORTING.md`, 2026-12-11) | Avoids porting a MoonBit web engine; leverages Scala 3's native Scaladoc 3 static site + TASTy API docs. |
| Call | Generate unified API docs from Scala.js TASTy of all 9 published modules | All 8 cross-target modules have identical public APIs across JVM/JS/Native (target-specific files are `private[jsonl]`/`private[sqlite]`), and `eventing-indexeddb` is Scala.js-only, enabling one unified API site covering 100% of published modules. |
| Call | Use both Scaladoc `-snippet-compiler:compile` and `modules/docs-examples` `kyo-test` suites | `-snippet-compiler:compile` guarantees every prose Scala code fence compiles, while `modules/docs-examples` executes end-to-end runtime assertions across JVM, Scala.js, and Scala Native. |
| Call | Implement site build and HTML link/anchor checker in `project/DocsSitePlugin.scala` | Keeps automation in pure Scala sbt code (`CODING_STANDARDS.md` §5) with zero shell scripting or external Node site dependencies. |
