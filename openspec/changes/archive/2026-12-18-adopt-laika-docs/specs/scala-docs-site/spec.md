## MODIFIED Requirements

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
