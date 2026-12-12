# Design

## Context

`moonrockz/eventing-scala` builds nine public Scala 3.9.0 modules on sbt 2.1.2 (25 published coordinates across JVM, Scala.js, and Scala Native) plus six private/test-only sbt projects (`root`, `postgresIt`, `indexeddbBrowserHarness`, `contracts`, `docsSite`, `docsExamples`). All library code and Kyo dependencies stay unchanged; this design covers packaging, signing, Maven Central Portal upload, changelog automation, and CI release gating.

Empirically verified platform behavior on `sbt 2.1.2` before drafting this design:
- `com.github.sbt:sbt-pgp_sbt2_3:2.4.0` resolves on Maven Central (compiled against sbt 2.1.0) and provides `publishSigned`, `pgpPassphrase`, and `useGpgPinentry`.
- `sbt 2.1.2` natively provides `Global / localStaging` (writing Maven-layout artifacts + `.md5` + `.sha1` to `target/sona-staging/`), `sonaUpload`, `sonaRelease`, `sonaUploadRequestTimeout`, and automatic Central Portal authentication from `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`.
- `sbt 2.1.2` `homepage`, `ScmInfo`, and `Developer` take `java.net.URI` (`uri(...)`), not deprecated `url(...)`.
- Running `Compile / packageDoc` on any module without overriding `-siteroot` causes Scaladoc 3 to auto-discover workspace-root `./docs`, bundling all cross-module site guides into each module's `-javadoc.jar` and emitting dozens of unresolved-link warnings.
- Modern GnuPG 2.x invokes interactive `pinentry` during headless signing unless `GNUPGHOME` configures `pinentry-mode loopback` (`gpg.conf`) and `allow-loopback-pinentry` (`gpg-agent.conf`) together with `Global / useGpgPinentry := false` and `Global / pgpPassphrase`.

## Goals / Non-Goals

**Goals:**
- Publish all 25 artifacts across the 9 public modules under `io.github.moonrockz` to Maven Central Portal via `sbt 2.1.2` native `localStaging` + `sonaRelease` and `sbt-pgp 2.4.0`.
- Guarantee complete Maven Central POM metadata, zero `org.openjdk.jmh` dependency leakage, zero private module leakage, clean per-module `-javadoc.jar` artifacts, and verified `.asc`/`.md5`/`.sha1` files before any upload.
- Provide deterministic Scala release tooling (`project/ReleasePlugin.scala` + mise tasks) modeled on `moonrockz/eventing`'s release governance (`0.0.0` unpublished scaffold, `git-cliff` `CHANGELOG.md`, highlights gate, manual-dispatch `release.yml` with `dry_run=true` default).
- Catch packaging, POM, and signing regressions on every pull request in `.github/workflows/ci.yml` without needing production secrets.

**Non-Goals:**
- Modifying any runtime Scala source code or Kyo dependencies under `modules/`.
- Publishing `0.5.0` inside this change (the `0.5.0` release PR and CI dispatch run after this pipeline lands on `main`).
- Editing vendored `contracts/README.md` (protected by `contracts/MANIFEST.sha256`).
- OIDC Trusted Publishing for Maven Central (not supported by Sonatype Central Portal).

## Decisions

### REL-1. Verified Maven group ID and initial scaffold version (`Owner` + `Call`)
- **Decision (`Owner`, 2026-12-12):** Switch `ThisBuild / organization` from `io.github.moonrockz.eventing` to `io.github.moonrockz` (verified on `central.sonatype.com`), and target `0.5.0` as the first published release after this pipeline merges. Update `docs/_docs/guides/getting-started.md` to use `io.github.moonrockz`.
- **Decision (`Call`):** Store `ThisBuild / version` in a dedicated one-line `version.sbt` file initialized to `"0.0.0"` (the unpublished scaffold convention from `moonrockz/eventing`). `release:validate` and `release.yml` unconditionally reject `0.0.0` and any `-SNAPSHOT` or non-canonical version.
- **Why:** Using `version.sbt` lets sbt detect version edits natively, formats cleanly via `scalafmtSbt`, and avoids claiming `main` is already `0.5.0` before the `0.5.0` changelog highlights and release PR are prepared.
- **Alternatives considered:** Hardcoding `0.5.0` directly in `build.sbt` (rejected: skips the `release:prepare` workflow and blurs pre-release vs prepared state); `sbt-dynver` tag-derived versions (rejected: incompatible with the Moonrockz workflow where the release PR commits the target version and changelog on `main` before tagging).

### REL-2. Maven Central POM metadata and per-module Scaladoc isolation (`Call`)
- **Decision (`Call`):** Define `organizationName := "Moonrockz"`, `homepage`, `scmInfo`, `developers`, `licenses := Seq(License.Apache2)`, `versionScheme := Some("early-semver")`, `publishMavenStyle := true`, `Test / publishArtifact := false`, `pomIncludeRepository := { _ => false }`, and per-module `description` settings in `build.sbt` using `uri(...)`.
- **Decision (`Call`):** Isolate per-module `Compile / doc` from workspace-root `./docs` by passing `Compile / doc / scalacOptions ++= Seq("-siteroot", emptySiteRoot.getAbsolutePath)` where `emptySiteRoot` is an empty directory under `target/empty-scaladoc-siteroot` created lazily during `Compile / doc`. Keep `buildDocsSite` (`project/DocsSitePlugin.scala`) pointed at workspace-root `./docs`.
- **Why:** Prevents Scaladoc 3 from bundling cross-module Markdown guides into every individual `-javadoc.jar` and eliminates broken cross-module guide link warnings while preserving clean API Scaladoc per module.
- **Failure behavior:** If any published module omits a description or leaks a JMH dependency into its generated POM, `releaseStageVerify` fails the build with the exact artifact coordinate and missing element.

### REL-3. Native sbt 2.1.2 Central Portal publishing and headless GPG signing (`Owner` + `Call`)
- **Decision (`Owner`, 2026-12-12):** Use organization-level GitHub Actions secrets `SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, and `PGP_PASSPHRASE`.
- **Decision (`Call`):** Add `addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.4.0")` to `project/plugins.sbt`, set `ThisBuild / publishTo` to `localStaging.value` (with Central Portal snapshots fallback for `-SNAPSHOT`), and publish via sbt 2.1.2's built-in `sonaRelease` command (which zips `target/sona-staging` and publishes to `central.sonatype.com` using `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`).
- **Decision (`Call`):** Configure `Global / pgpPassphrase := sys.env.get("PGP_PASSPHRASE").filter(_.nonEmpty).map(_.toCharArray)` and `Global / useGpgPinentry := false`. Before `publishSigned`, `ReleasePlugin` cleans `target/sona-staging` so stale files from older versions can never contaminate a bundle. In CI, a private temporary `GNUPGHOME` (mode `0700`) writes `gpg.conf` (`pinentry-mode loopback`, `batch`, `yes`) and `gpg-agent.conf` (`allow-loopback-pinentry`), imports the base64-decoded (or raw ASCII-armored) `PGP_SECRET` via `gpg --batch --import` (never passing passphrases on process command lines), runs `publishSigned`, verifies every `.asc` file with `gpg --verify`, and kills `gpg-agent` + wipes `GNUPGHOME` in a cleanup step (`if: always()`).
- **Alternatives considered:** `sbt-ci-release` / `sbt-sonatype` (rejected: `sbt-sonatype` is superseded by sbt 2's built-in `sonaUpload`/`sonaRelease`, and `sbt-ci-release` assumes tag-push triggers with `sbt-dynver` rather than Moonrockz's `workflow_dispatch` + `CHANGELOG.md` workflow); custom HTTP client for Central Portal API (rejected: duplicates sbt 2.1.2's built-in `sbt.internal.sona.Sona` client).

### REL-4. Pure Scala release plugin and mise tasks (`Call`)
- **Decision (`Call`):** Implement all release logic in `project/ReleasePlugin.scala` (following `CODING_STANDARDS.md` §5: Scala automation, no shell scripts with logic) and expose thin single-command mise tasks in `.config/mise/config.toml`:
  - `release:version` (`sbt "releaseVersion"`) — prints `git-cliff --bumped-version`.
  - `release:prepare` (`sbt "releasePrepare <X.Y.Z>"`) — checks clean `main` synced with `origin/main` and unused tag `vX.Y.Z`, creates `release/vX.Y.Z`, updates `version.sbt` and `docs/_docs/guides/getting-started.md`, and prepends a `git-cliff` section to `CHANGELOG.md`.
  - `release:validate` (`sbt "releaseValidate [X.Y.Z]"`) — parses `version.sbt` into strict `SemVer(major, minor, patch)`, rejects `0.0.0` or mismatch, verifies `CHANGELOG.md` has the section with no `<!-- Highlights:` placeholder, and verifies `getting-started.md` matches the version.
  - `release:stage-verify` (`sbt "releaseStageVerify [--version=X.Y.Z] [--verify-gpg=true|false]"`) — verifies `target/sona-staging/io/github/moonrockz/` contains exactly the 25 expected published coordinates (and zero private modules), all 16 files per artifact (`.jar`, `-sources.jar`, `-javadoc.jar`, `.pom`, each with `.asc`, `.md5`, `.sha1`), valid Maven Central POM XML (`groupId`, `artifactId`, `version`, `name`, `description`, `url`, `licenses`, `scm`, `developers`, `organization`), zero `org.openjdk.jmh` dependencies, and valid `gpg --verify` signatures when `--verify-gpg=true`.
  - `release:notes` (`sbt "releaseNotes <X.Y.Z>"`) — validates and renders Markdown release notes (highlights + changelog section + sbt dependency snippets for `io.github.moonrockz`).
  - `release:github` (`sbt "releaseGithub <X.Y.Z>"`) — idempotently creates or updates GitHub Release `vX.Y.Z` at the validated `HEAD` SHA via `gh release`.
  - `release:status` (`sbt "releaseStatus"`) — checks GitHub Release `vX.Y.Z` and probes `repo1.maven.org/maven2/io/github/moonrockz/<artifact>/<version>/<artifact>-<version>.pom` for all 25 published artifacts.
  - `releaseSelfTest` (wired into `mise run validate`) — deterministic pure unit self-tests covering version parsing, changelog section extraction, highlights rejection, getting-started version rewrite, POM XML validation, JMH rejection, private-module rejection, and missing-file diagnostics.
- **Functional core / imperative shell split:** Domain types (`SemVer`, `ArtifactCoord`, `ReleaseError`, `StageReport`) and pure parsers/validators live in pure functions returning `Either[ReleaseError, A]` inside `ReleasePlugin`; git, `git-cliff`, `gpg`, `gh`, HTTP, and file I/O live strictly in the imperative task wrappers.

### REL-5. Manual-dispatch `release.yml` and PR staging gate in `ci.yml` (`Call`)
- **Decision (`Call`):**
  - `.github/workflows/release.yml` runs ONLY on `workflow_dispatch` with required `version` (string, without `v`) and `dry_run` (boolean, default `true`), `concurrency: { group: release, cancel-in-progress: false }`, and least-privilege permissions (`contents: read` at workflow level; `contents: write` + `actions: write` only on `publish`).
  - Job graph:
    1. `validate` (`main` checkout, `fetch-depth: 0`): `mise run release:validate -- "$RELEASE_VERSION"`, `mise run lint`, `mise run validate`, outputs pinned `sha`.
    2. `test` (matrix `[jvm, js, native]` at `sha`), `test-docker` (matrix `[jvm, js, native]` at `sha`), `test-indexeddb-browser` (at `sha`), `docs` (`mise run check:docs` at `sha`).
    3. `stage-dry-run` (at `sha`, runs for BOTH `dry_run=true` and `dry_run=false`): generates a disposable ephemeral GPG key in `$RUNNER_TEMP`, cleans `target/sona-staging`, runs `sbt "publishSigned"`, and runs `mise run release:stage-verify -- --version="$RELEASE_VERSION" --verify-gpg=true`.
    4. `publish` (`if: ${{ !inputs.dry_run }}`, `environment: release`, `needs: [validate, test, test-docker, test-indexeddb-browser, docs, stage-dry-run]`): checks out `sha`, verifies all 4 secrets (`SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, `PGP_PASSPHRASE`) are non-empty before any irreversible action, re-runs `release:validate`, imports org GPG key into temp `GNUPGHOME`, cleans `target/sona-staging`, runs `sbt "publishSigned"`, runs `mise run release:stage-verify -- --version="$RELEASE_VERSION" --verify-gpg=true`, runs `sbt "sonaRelease"`, runs `mise run release:github -- "$RELEASE_VERSION"`, dispatches `docs.yml`, and wipes `GNUPGHOME` in `if: always()`.
  - Add a `staging` job to `.github/workflows/ci.yml` (and add `staging` to `needs` of `ci-ok`) that stages all 25 artifacts with an ephemeral GPG key and runs `releaseStageVerify` on every PR so packaging, Scaladoc, POM, or signing regressions are caught immediately.

### Worked Release Journey (`0.5.0`)
1. Maintainer runs `mise run release:prepare -- 0.5.0` on clean `main` -> creates `release/v0.5.0`, writes `version.sbt` (`0.5.0`), updates `getting-started.md`, prepends `CHANGELOG.md`.
2. Maintainer replaces `<!-- Highlights: ... -->` in `CHANGELOG.md`, runs `mise run check`, `mise run check:docs`, and `mise run release:validate -- 0.5.0`, commits `chore(release): v0.5.0`, opens PR, and merges after `ci-ok`.
3. Maintainer dispatches `.github/workflows/release.yml` with `version=0.5.0`, `dry_run=true` -> validates tests, docs, and signed staging of all 25 artifacts with zero external side effects.
4. Maintainer authorizes and dispatches `release.yml` with `version=0.5.0`, `dry_run=false` -> signs with org GPG key, verifies all 25 artifacts, runs `sonaRelease` to Maven Central Portal, creates GitHub Release `v0.5.0`, and redeploys GitHub Pages docs.
5. Maintainer runs `mise run release:status` once Maven Central syncs to confirm all 25 POMs are live on `repo1.maven.org`.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `sonaRelease` transient network or Central Portal polling timeout after partial upload | Set `Global / sonaUploadRequestTimeout := 15.minutes`; `sonaRelease` uploads a single atomic zip bundle for all 25 artifacts, so Maven Central validates and publishes atomically rather than module-by-module. |
| GPG key exported as raw ASCII armor vs base64 string in `PGP_SECRET` | Decode helper detects `-----BEGIN PGP PRIVATE KEY BLOCK-----` directly or falls back to `base64 --decode`, failing fast with a clear message if no secret key is imported. |
| Stale files left in `target/sona-staging` from a previous version | `cleanSonaStaging` removes `target/sona-staging` before `publishSigned`, and `releaseStageVerify` fails if any unexpected version or artifact directory exists under `target/sona-staging`. |
| Per-module `packageDoc` slows down `staging` job in CI | `staging` runs in parallel with `test` and `test-docker` in `ci.yml`, keeping total PR wall-clock time unchanged. |
| `environment: release` in `release.yml` interacts with org-level secrets | GitHub Actions environments inherit organization-level secrets automatically, and `environment: release` lets the owner optionally enable required reviewers or branch protection without editing the workflow later. |
| First release uses Kyo `1.0.0-RC7` pre-release dependency | Verified `io.getkyo:kyo-*_3:1.0.0-RC7` (and `_sjs1_3`, `_native0.5_3`) are published releases (not `-SNAPSHOT`) on Maven Central, and `kyo(...)` puts `org.openjdk.jmh` exclusions into every published POM, enforced by both `checkKyoDependencies` and `releaseStageVerify`. |
