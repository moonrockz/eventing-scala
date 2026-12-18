# scala-docs-site Specification

## Purpose

Define the Scala 3 documentation site for `moonrockz/eventing-scala`, combining Scaladoc 3 static guides, unified multi-module API documentation across all nine published modules, compiler- and runtime-verified Scala 3 examples, static HTML link/anchor checking, and CI/GitHub Pages integration.

## Requirements

### Requirement: Unified Scaladoc 3 static site covering all nine published modules

WHEN a maintainer runs `mise run build:docs`, the build SHALL render the landing page and guides from the shared Markdown under `docs/` with Laika and assemble them with the unified Scaladoc 3 API reference and search metadata in `target/docs-site/`. The build SHALL retain the existing snippet, example, API, highlighting, link and fragment checks.

#### Scenario: A reader opens a guide and follows an API link

- **WHEN** the site is built for a project subpath
- **THEN** the Laika landing page and guide pages link to the generated Scaladoc API under `api/`, all public module namespaces remain present, and `scripts/searchData.js` is nonempty. Getting Started has highlighted Scala and working Decider and Given API links.

#### Scenario: A broken site cannot pass

- **WHEN** a required guide is absent or an internal link or fragment is broken in the final site
- **THEN** the docs gate fails and identifies the missing page or broken target.

#### Scenario: Unified site build generates landing page, guides, search index, and all nine module APIs
- **WHEN** `mise run build:docs` executes
- **THEN** `target/docs-site/` contains `index.html`, `api/index.html`, `scripts/searchData.js`, all configured guide pages, and generated HTML API documentation for all eleven published modules, including both Git modules

### Requirement: Compiler- and runtime-verified Scala 3 documentation examples
The system SHALL compile every Scala code snippet in `docs/_docs/` via Scaladoc 3 (`-snippet-compiler:compile`) during `buildDocsSite` and SHALL provide a private cross-target `modules/docs-examples` (`eventing-docs-examples`, `publish / skip := true`) `kyo-test` module compiling with `-Werror -Wunused:all` and executing end-to-end examples across JVM, Scala.js, and Scala Native.

#### Scenario: Documentation examples compile cleanly and pass on JVM, Scala.js, and Scala Native
- **WHEN** `mise run test` and `mise run build:docs` execute
- **THEN** all Markdown Scala snippets typecheck with zero errors and `docsExamplesJVM`, `docsExamplesJS`, and `docsExamplesNative` report non-zero passing `kyo-test` counts

### Requirement: Automated static HTML verification and broken-link rejection
The sbt plugin SHALL expose `checkDocsSite` (`mise run check:docs`) that builds `target/docs-site/` and verifies required entry pages, all nine module API namespaces, non-empty search metadata, and zero broken internal relative `href`/`src` links or local `#fragment` anchors across every generated HTML file.

#### Scenario: Docs site checker passes on valid output and rejects broken internal links
- **WHEN** `mise run check:docs` runs on the built site
- **THEN** verification succeeds with zero errors, and a negative test introducing a broken internal link fails verification with a diagnostic naming the HTML file and target

### Requirement: CI gate and GitHub Pages deployment integration
The repository SHALL wire `mise run check:docs` into a `docs` job in `.github/workflows/ci.yml` required by `ci-ok`, SHALL provide `.github/workflows/docs.yml` to deploy `target/docs-site/` to GitHub Pages on pushes to `main` and manual dispatch, and SHALL document the docs tasks in `README.md` and `PORTING.md`.

#### Scenario: Pull requests validate docs through ci-ok and main deploys to GitHub Pages
- **WHEN** a pull request triggers `.github/workflows/ci.yml`
- **THEN** the `docs` job runs `mise run check:docs` and `ci-ok` requires `docs` to pass without requiring `pages: write`, while `.github/workflows/docs.yml` publishes `target/docs-site/` on `main`
