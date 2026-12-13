# Local factory rules: eventing-scala

Repository-specific overrides and suite catalog on top of `.agents/factory/profile.md` (`scala3-sbt-kyo`). Where this file differs from `profile.md`, this file wins.

## Command role overrides

| Role | Command | Notes |
| --- | --- | --- |
| `format` | `mise run format` | Formats all aggregated projects plus unaggregated `postgresIt*`, `indexeddbBrowserHarness`, and `scalafmtSbt`. |
| `format-check` | `mise run lint:scala` | Runs `scalafmtCheckAll`, `scalafmtSbtCheck`, and `checkKyoDependencies` (JMH exclusion enforcement). |
| `lint` | `mise run lint` | Runs `lint:scala` and `yamllint --strict .`. |
| `validate` | `mise run validate` | Runs `openspec:check`, `openspec:validate`, `factory:check`, `port:status`, `validate:contracts`, and `validate:release`. |
| `unit-tests` | `mise run test` | Runs `test:jvm`, `test:js`, and `test:native` across all aggregated projects with `TestCountPlugin` enforcing non-zero executed tests. |
| `build` | `mise run build` | Compiles main and test sources for all aggregated projects plus `postgresIt*` and `indexeddbBrowserHarness`. |
| `full-check` | `mise run check` | Stops sbt server (`sbt shutdown`), then runs `lint`, `validate`, `build`, and `test`. |

## Area-specific verification suites

Run these in addition to `mise run check` whenever a change touches their area:

- **PostgreSQL integration & acceptance (`modules/postgres`, `modules/postgres-it`):** `mise run test:docker` (or target legs `test:docker:jvm`, `test:docker:js`, `test:docker:native`; Linux CI sets `EVENTING_REQUIRE_DOCKER=true`). On macOS, Native live-TCP tests are skipped until Kyo implements macOS `kqueue` (issue #19).
- **Browser IndexedDB (`modules/indexeddb`, `modules/indexeddb-browser-harness`):** `mise run test:indexeddb:browser` (real headless Chromium via Playwright; CI sets `EVENTING_REQUIRE_BROWSER=true`).
- **Documentation site (`docs/`, `modules/docs-examples`, `project/DocsSitePlugin.scala`):** `mise run check:docs` (compiles Markdown snippets with `-snippet-compiler:compile` and checks all internal links/anchors).
- **Maven Central staging & release (`build.sbt`, `version.sbt`, `project/ReleasePlugin.scala`, `.github/workflows/release.yml`):** `mise run validate:release` (`releaseSelfTest`) plus CI's `Verify Maven staging` job (`publishSigned` + `releaseStageVerify`).

## Repository-specific invariants

- **Kyo JMH exclusion:** Add every `io.getkyo` dependency via `kyo("<module>")` in `build.sbt` so published POMs exclude `org.openjdk.jmh`. `checkKyoDependencies` (in `mise run lint`) and `releaseStageVerify` both enforce this.
- **Unaggregated modules:** `postgresIt`, `indexeddbBrowserHarness`, and `docsSite` are intentionally unaggregated from `root` so default `mise run check` stays Docker-free and browser-free. `format`, `lint:scala`, and `build` cover `postgresIt*` and `indexeddbBrowserHarness` explicitly; `lint:scala` checks `docsSite/checkKyoDependencies`, and `mise run check:docs` builds and verifies `docsSite`.
- **Zero-test guard:** `project/TestCountPlugin.scala` fails any `testFull` leg that executes zero `kyo-test` cases.
- **sbt 2 server hygiene:** Always run `sbt shutdown` before changing `GNUPGHOME` or Sonatype environment variables, and after local verification runs.
- **CI caching:** The `dependencies` job fills the offline dependency cache (`COURSIER_MODE=offline`) and refreshes `~/.cache/sbt` weekly on `main`. Every new job in `.github/workflows/ci.yml` needs `needs: dependencies` and must be added to `needs` of `ci-ok`.
