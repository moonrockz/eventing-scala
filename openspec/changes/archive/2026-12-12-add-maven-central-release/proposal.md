# Proposal

## Why

All nine public Scala 3 modules (`eventing-core`, `eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`, `eventing-indexeddb-core`, and `eventing-indexeddb`), shared contracts verification, and the Scaladoc 3 documentation site are complete on `main`, but the repository cannot yet publish signed artifacts to Maven Central or cut reproducible GitHub releases. Right now `build.sbt` has no explicit version file (defaulting to `0.1.0-SNAPSHOT`), lacks required Maven Central POM metadata (`scmInfo`, `developers`, `description`), uses `io.github.moonrockz.eventing` instead of the verified `io.github.moonrockz` group ID, has no PGP signing or Central Portal staging/upload configuration, and has no release validation, changelog generation, or CI release workflow.

## What Changes

- **Switch Maven group ID (`organization`) to `io.github.moonrockz`** in `build.sbt` and `docs/_docs/guides/getting-started.md` (Owner decision, 2026-12-12) so published coordinates are `io.github.moonrockz:eventing-<module>_<platform>_3:<version>` without repeating `eventing`.
- **Complete Maven Central POM and packaging compliance** in `build.sbt` across all 25 published artifacts (8 three-target modules on JVM, Scala.js, and Scala Native + 1 Scala.js-only module `eventing-indexeddb`): add `version.sbt` (initial unpublished scaffold `0.0.0`), `organizationName`, `description`, `scmInfo`, `developers`, `publishMavenStyle := true`, `Test / publishArtifact := false`, `pomIncludeRepository := { _ => false }`, `publishTo := localStaging.value` (with Central Portal snapshots fallback for `-SNAPSHOT`), and prevent per-module `Compile / doc` from ingesting the workspace-root `docs/` site directory into module `-javadoc.jar` files.
- **Add `sbt-pgp` (`2.4.0`)** in `project/plugins.sbt` with headless CI signing support (`Global / pgpPassphrase` from `PGP_PASSPHRASE` and `Global / useGpgPinentry := false`), targeting sbt 2.1.2's built-in `localStaging` (`target/sona-staging`) and native Central Portal commands (`sonaUpload` / `sonaRelease`).
- **Add `sbt-release` (`1.6.0`)** in `project/plugins.sbt` for the `release:prepare` process (design REL-6). The Maven Central upload stays a command chain in `release.yml`.
- **Add Scala release automation plugin** (`project/ReleasePlugin.scala`) and mise tasks (`release:version`, `release:prepare`, `release:validate`, `release:stage-verify`, `release:notes`, `release:github`, `release:status`) following `CODING_STANDARDS.md` §5 (no shell scripts with logic):
  - Enforces strict `X.Y.Z` semantic versions and rejects `0.0.0` (unpublished scaffold) and `-SNAPSHOT` versions for releases.
  - Prepends conventional-commit release sections to `CHANGELOG.md` via `cliff.toml` and `git-cliff` (already pinned at `2.14.2` in `.config/mise/config.toml`), updates `version.sbt` and `docs/_docs/guides/getting-started.md`, and verifies completed highlights before releasing.
  - Verifies staged Maven Central artifacts in `target/sona-staging/` (`releaseStageVerify`): confirms all 25 expected module/platform coordinates exist, zero private/test modules (`eventing-scala`, `eventing-postgres-it`, `eventing-indexeddb-browser-harness`, `eventing-contracts-verify`, `eventing-docs-site`, `eventing-docs-examples`) are staged, every artifact has `.jar`, `-sources.jar`, `-javadoc.jar`, `.pom`, `.asc`, `.md5`, and `.sha1`, every `.pom` has required Maven Central metadata and zero `org.openjdk.jmh` dependencies, and every `.asc` signature verifies with `gpg` when `gpg` verification is requested.
- **Add `.github/workflows/release.yml`** (`workflow_dispatch` with `version` and `dry_run=true` default):
  - Validates `version.sbt`, `CHANGELOG.md`, `mise run lint`, `mise run validate`, `mise run test` (JVM, JS, Native), `mise run test:docker` (JVM, JS, Native), `mise run test:indexeddb:browser`, and `mise run check:docs`.
  - Runs a signed local staging and POM/signature verification step (`publishSigned` + `releaseStageVerify`) even during `dry_run=true` (using an ephemeral GPG key on `dry_run=true` and the org-level `PGP_SECRET` + `PGP_PASSPHRASE` on `dry_run=false`), uploads only when `dry_run=false` via sbt 2.1.2's `sonaRelease` using `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`, creates the GitHub Release `vX.Y.Z` at the validated commit, and dispatches `docs.yml`.
- **Add `.agents/skills/release-manager/SKILL.md`** (with `.claude/skills/release-manager` symlink) and update `AGENTS.md`, `SOFTWARE_FACTORY.md`, and `README.md` to document the release process and tasks.
- **Out of scope**:
  - Actually executing `mise run release:prepare -- 0.5.0` or publishing `v0.5.0` to Maven Central in this PR (this PR establishes and verifies the release pipeline; the `0.5.0` release PR and CI dispatch happen after this PR merges on `main`).
  - Modifying `contracts/README.md` (vendored and checksummed by `contracts/MANIFEST.sha256`).
  - Changing runtime library code or Kyo dependencies in any of the nine published Scala modules.

## Capabilities

### New Capabilities

- `maven-central-release`: Signed Maven Central Portal staging, POM/artifact verification, `git-cliff` changelog preparation, release validation, GitHub Release creation, and manual-dispatch CI release workflow for all nine published Scala 3 modules (`25` cross-target artifacts) under `io.github.moonrockz`.

### Modified Capabilities

<!-- None. Existing capability specifications do not change. -->

## Tracking

- Owning epic: `eventing-scala-cx0`
- Task groups: `eventing-scala-cx0.1`, `eventing-scala-cx0.2`, `eventing-scala-cx0.3` (see `tasks.md`).

## Impact

- **Affected sbt modules (build/packaging metadata only — zero library source or Kyo dependency changes)**:
  - Published three-target modules (JVM, Scala.js, Scala Native): `eventing-core` (`modules/core`), `eventing-testkit` (`modules/testkit`), `eventing-conformance` (`modules/conformance`), `eventing-memory` (`modules/memory`), `eventing-jsonl` (`modules/jsonl`), `eventing-sqlite` (`modules/sqlite`), `eventing-postgres` (`modules/postgres`), `eventing-indexeddb-core` (`modules/indexeddb-core`).
  - Published Scala.js-only module: `eventing-indexeddb` (`modules/indexeddb`).
  - Pure domain units in `eventing-core` and all other modules remain completely free of I/O and side effects, with unchanged minimal Kyo dependencies per module.
  - Private/unaggregated modules verified as `publish / skip := true`: `eventing-scala` (root), `eventing-postgres-it` (`modules/postgres-it`), `eventing-indexeddb-browser-harness` (`modules/indexeddb-browser-harness`), `eventing-contracts-verify` (`modules/contracts`), `eventing-docs-site` (`modules/docs-site`), `eventing-docs-examples` (`modules/docs-examples`).
- **Build, tooling, CI, and docs files**:
  - `build.sbt`, `version.sbt`, `project/plugins.sbt`, `project/ReleasePlugin.scala`
  - `cliff.toml`, `CHANGELOG.md`, `.config/mise/config.toml`
  - `.github/workflows/release.yml`, `.github/workflows/ci.yml` (add `release:validate-staging` dry-run check or keep staging verification covered in CI without requiring secrets!)
  - `docs/_docs/guides/getting-started.md`, `README.md`, `AGENTS.md`, `SOFTWARE_FACTORY.md`, `.agents/skills/release-manager/SKILL.md`, `.claude/skills/release-manager`
