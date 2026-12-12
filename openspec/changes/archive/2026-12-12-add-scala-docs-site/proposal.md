# Proposal: `add-scala-docs-site`

## Why

The `v0.5.0` port campaign completed all nine published Scala 3 modules (`eventing-core`, `eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`, `eventing-indexeddb-core`, and `eventing-indexeddb`), and `PORTING.md` recorded the owner decision to replace MoonBit's Telescope site (`docs-site`) with a Scala-idiomatic documentation site post-campaign. Users and contributors need a unified static documentation site with guides, cross-linked API documentation for all nine published modules, compiler- and runtime-verified Scala 3 examples, automated link checking, and GitHub Pages publishing.

## What Changes

- Add a Scaladoc 3 static site root under `docs/` (`docs/sidebar.yml`, `docs/_docs/index.md`, and guides covering Getting Started, Primitives & Errors, Decider/View/Reactor, Codecs & Upcasting, Storage Adapters, Testing & Conformance, and Cross-Runtime Contracts) with Scala 3 compiler-checked code snippets.
- Add a private cross-target `modules/docs-examples` (`eventing-docs-examples`, `publish / skip := true`) sbt module executing end-to-end `kyo-test` examples across JVM, Scala.js, and Scala Native (plus Scala.js `IndexedDbStore` examples) so documented workflows are both compile-checked and runtime-verified.
- Add a pure Scala sbt plugin (`project/DocsSitePlugin.scala`) exposing `buildDocsSite` (`mise run build:docs`) and `checkDocsSite` (`mise run check:docs`) to generate a unified Scaladoc 3 site covering all nine published modules under `target/docs-site/` and verify guides, package API pages, search index, and internal links/anchors.
- Integrate `mise run check:docs` into `.github/workflows/ci.yml` (`docs` job required by `ci-ok`), add `.github/workflows/docs.yml` for GitHub Pages deployment on `main`, and update `README.md` and `PORTING.md`.

## Impact

- Affected modules: root `build.sbt`, new private `modules/docs-examples`, new `project/DocsSitePlugin.scala`, new `docs/` static site sources, `.config/mise/config.toml`, `.github/workflows/ci.yml`, new `.github/workflows/docs.yml`, `README.md`, and `PORTING.md`.
- Zero changes to published library APIs or dependencies; `checkKyoDependencies`, `-Werror`, and all existing JVM/Scala.js/Scala Native test suites stay green.
