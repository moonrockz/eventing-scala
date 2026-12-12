# Tasks: `add-scala-docs-site`

Bead: `eventing-scala-vkz`

## 1. Scaladoc 3 Static Site & Plugin
- [x] Create `project/DocsSitePlugin.scala` with `buildDocsSite` (unified Scaladoc 3 generation across all 9 published modules with `-siteroot docs`, `-Yapi-subdirectory`, `-snippet-compiler:compile`) and `checkDocsSite` (required pages, 9 module namespaces, search index, and internal link/anchor validation).
- [x] Add `docs/sidebar.yml`, `docs/_docs/index.md`, and guides under `docs/_docs/guides/` (`getting-started.md`, `primitives-and-errors.md`, `decider-view-reactor.md`, `codecs-and-upcasting.md`, `storage-adapters.md`, `testing-and-conformance.md`, `cross-runtime-contracts.md`).
- [x] Wire `docsSite` / `DocsSitePlugin` in `build.sbt` and expose `build:docs` and `check:docs` in `.config/mise/config.toml`.

## 2. Compiled & Runnable Documentation Examples
- [x] Add private cross-target `modules/docs-examples` (`eventing-docs-examples`, `publish / skip := true`) aggregated in `root` and wired into `test:jvm`, `test:js`, and `test:native`.
- [x] Implement `kyo-test` example suites covering Core (`Decider`, `View`, `Reactor`, `EventCodec`, `Upcaster`, `Given`), Memory, JSONL, SQLite (+ inline projection), PostgreSQL pure primitives (`RawSql`, `PgQuery`, `PgSchemaLayout`, `EventNotification`, `SequenceGapTracker`), and IndexedDB (`IndexedDbEngine` cross-target + Scala.js `IndexedDbStore`).

## 3. CI, GitHub Pages, Docs Updates & Strict Verification
- [x] Add `docs` job (`mise run check:docs`) to `.github/workflows/ci.yml` and include it in `ci-ok`'s `needs`.
- [x] Add `.github/workflows/docs.yml` for GitHub Pages deployment on `main` and `workflow_dispatch`.
- [x] Update `README.md` and `PORTING.md` to document the Scala 3 documentation site and tasks.
- [x] Verify `mise run check` and `mise run check:docs` (plus negative tests on broken link, fragment, and root-relative subpath detection), run read-only Code Reviewer, fix all 27 findings, and archive `add-scala-docs-site`.
