# Design

## Context

`moonrockz/eventing-scala` builds nine public Scala 3.9.0 modules on sbt 2.1.2 (25 published coordinates across JVM, Scala.js, and Scala Native) plus six private/test-only sbt projects (`root`, `postgresIt`, `indexeddbBrowserHarness`, `contracts`, `docsSite`, `docsExamples`). All library code and Kyo dependencies stay unchanged; this design covers packaging, signing, Maven Central Portal upload, changelog automation, and CI release gating.

Empirically verified platform behavior on `sbt 2.1.2` before drafting this design:
- `com.github.sbt:sbt-pgp_sbt2_3:2.4.0` resolves on Maven Central (compiled against sbt 2.1.0) and provides `publishSigned`, `pgpPassphrase`, and `useGpgPinentry`.
- `sbt 2.1.2` natively provides `Global / localStaging` (writing Maven-layout artifacts + `.md5` + `.sha1` to `target/sona-staging/`), `sonaUpload`, `sonaRelease`, `sonaUploadRequestTimeout`, and automatic Central Portal authentication from `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`.
- `sbt 2.1.2` `homepage`, `ScmInfo`, and `Developer` take `java.net.URI` (`uri(...)`), not deprecated `url(...)`.
- Running `Compile / packageDoc` on any module without overriding `-siteroot` causes Scaladoc 3 to auto-discover workspace-root `./docs`, bundling all cross-module site guides into each module's `-javadoc.jar` and emitting dozens of unresolved-link warnings.
- Modern GnuPG 2.x invokes interactive `pinentry` during headless signing, and `sbt-pgp 2.4.0` passes `--passphrase <PLAINTEXT>` on `gpg` argv (and logs it on error) whenever `Global / pgpPassphrase` or `PGP_PASSPHRASE` is set. Presetting every secret keygrip in `gpg-agent` via `gpg-preset-passphrase` over stdin and running `sbt "publishSigned"` with `Global / pgpPassphrase := None` and `PGP_PASSPHRASE` unset signs all artifacts headlessly with zero passphrases on command lines or in sbt logs.
- `sbt 2.1.2` starts a persistent background server on the first invocation; any subsequent invocation reuses that server's initial environment and ignores newly exported `GNUPGHOME`, `SONATYPE_USERNAME`, or `SONATYPE_PASSWORD` unless `sbt shutdown` runs before launching sbt with the new environment.
- Setting `Global / sonaUploadRequestTimeout := 15.minutes` triggers sbt 2's `lintUnused` warning because `sonaRelease` is a `Command`; pairing it with `Global / excludeLintKeys += sonaUploadRequestTimeout` eliminates the warning.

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
- **Decision (`Call`):** Add `addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.4.0")` to `project/plugins.sbt`, set `ThisBuild / publishTo` to `localStaging.value` (with `Some(Resolver.sonatypeCentralSnapshots)` fallback for `-SNAPSHOT`), set `Global / sonaUploadRequestTimeout := 15.minutes` paired with `Global / excludeLintKeys += sonaUploadRequestTimeout`, and publish via sbt 2.1.2's built-in `sonaRelease` command (which zips `target/sona-staging` into `target/sona-bundle` and publishes to `central.sonatype.com` using `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`).
- **Decision (`Call`):** Never pass `PGP_PASSPHRASE` into `sbt` (`Global / pgpPassphrase := None`, `Global / useGpgPinentry := false`, and `env -u PGP_PASSPHRASE` when invoking `sbt "publishSigned"`). Centralize CI GPG setup in a single composite action `.github/actions/setup-gpg/action.yml` (documented §5 CI-plumbing exception alongside `.github/actions/setup/action.yml`) supporting `mode: ephemeral | import`:
  1. Runs `sbt shutdown` first so no warm sbt 2.1.2 server retains an earlier `GNUPGHOME` or unset Sonatype credentials.
  2. Creates an isolated `$RUNNER_TEMP/eventing-gnupg` (`chmod 700`) with `gpg.conf` (`batch`, `yes`, `pinentry-mode loopback`) and `gpg-agent.conf` (`allow-loopback-pinentry`, `allow-preset-passphrase`, `default-cache-ttl 3600`, `max-cache-ttl 3600`).
  3. In `ephemeral` mode, generates a disposable 2048-bit RSA key with a random passphrase and presets all secret keygrips via `gpg-preset-passphrase` over stdin.
  4. In `import` mode, decodes `PGP_SECRET` (supporting raw ASCII-armored or base64-encoded keys) to a `chmod 600` temp file inside `$GNUPGHOME`, imports via `gpg --batch --pinentry-mode loopback --passphrase-fd 0 --import` (or `--batch --import` when passphrase is empty), immediately removes the key file, verifies a secret key was imported, and presets every secret keygrip (`gpg --list-secret-keys --with-keygrip --with-colons`) via `gpg-preset-passphrase` over stdin when passphrase is non-empty.
  5. Exports only `GNUPGHOME` to `$GITHUB_ENV` (never `PGP_SECRET` or `PGP_PASSPHRASE`). Always run `sbt shutdown`, `gpgconf --kill gpg-agent`, and `rm -rf "$GNUPGHOME"` in `if: always()`.
- **Decision (`Call`):** `cleanSonaStaging` deletes BOTH `target/sona-staging` and `target/sona-bundle` before `publishSigned` so stale staged files or bundles never leak across runs.
- **Alternatives considered:** Passing `PGP_PASSPHRASE` to `sbt-pgp` (rejected: empirically proven `CommandLineGpgSigner` puts plaintext `--passphrase` in `gpg` argv and error logs); `sbt-ci-release` / `sbt-sonatype` (rejected: `sbt-sonatype` is superseded by sbt 2's built-in `sonaUpload`/`sonaRelease`, and `sbt-ci-release` assumes tag-push triggers with `sbt-dynver`).

### REL-4. Pure Scala release plugin and mise tasks (`Call`)
- **Decision (`Call`):** Implement all release logic in `project/ReleasePlugin.scala` (following `CODING_STANDARDS.md` §5: Scala automation, no shell scripts with logic) and expose thin single-command mise tasks in `.config/mise/config.toml`:
  - `release:version` (`sbt "releaseVersion"`) — runs `git-cliff --bumped-version` capturing stdout only (ignoring zero-tag `WARN` on stderr).
  - `release:prepare` (`sbt "releasePrepare <X.Y.Z>"`) — checks clean `main` synced with `origin/main` and unused tag `vX.Y.Z`, creates `release/vX.Y.Z`, writes exact `scalafmtSbt`-compliant `ThisBuild / version := "X.Y.Z"\n` to `version.sbt`, updates any `val eventingVersion = "..."` in `docs/_docs/guides/getting-started.md` (including initial `"0.1.0-SNAPSHOT"`), and prepends a `git-cliff` section to `CHANGELOG.md`.
  - `release:validate` (`sbt "releaseValidate [X.Y.Z]"`) — parses `version.sbt` into strict `ReleaseVersion` (canonical `X.Y.Z` != `0.0.0`), rejects mismatch, verifies `CHANGELOG.md` has the section with no `<!-- Highlights:` placeholder, and verifies `getting-started.md` matches the version.
  - `release:stage-verify` (`sbt "releaseStageVerify [--version=X.Y.Z] [--verify-gpg=true|false] [--allow-scaffold=true|false]"`) — distinguishes `SemVer` (`0.0.0` allowed) from `ReleaseVersion` (`!= 0.0.0`); rejects `0.0.0` by default (used by `release.yml`) and permits `0.0.0` only with `--allow-scaffold=true` (used by `ci.yml` PR `staging` job). Verifies `target/sona-staging/io/github/moonrockz/` contains exactly the 25 expected published coordinates (and zero private modules or extra version dirs), all 16 files per artifact (`.jar`, `-sources.jar`, `-javadoc.jar`, `.pom`, each with `.asc`, `.md5`, `.sha1`), valid Maven Central POM XML parsed structurally with XXE disabled (`groupId`, `artifactId`, `version`, `name`, `description`, `url`, `licenses`, `scm`, `developers`, `organization`), BOTH zero `<dependency>` elements with direct child `<groupId>org.openjdk.jmh</groupId>` AND every `<dependency>` with direct child `<groupId>io.getkyo</groupId>` containing `<exclusions>/<exclusion>/<groupId>org.openjdk.jmh</groupId>`, and valid `gpg --verify` signatures when `--verify-gpg=true`.
  - `release:notes` (`sbt "releaseNotes <X.Y.Z>"`) — validates and renders Markdown release notes (highlights + changelog section + sbt dependency snippets for `io.github.moonrockz`).
  - `release:github` (`sbt "releaseGithub <X.Y.Z>"`) — verifies any existing tag `vX.Y.Z` resolves to `HEAD` SHA before idempotently creating or updating GitHub Release `vX.Y.Z` via `gh release`.
  - `release:status` (`sbt "releaseStatus [X.Y.Z]"`) — accepts optional `[X.Y.Z]` defaulting to `version.sbt` (when `version.sbt` is scaffold `0.0.0` with no argument, prints an informational notice and exits `0`; an explicit `0.0.0` argument is rejected), checks GitHub Release `vX.Y.Z`, and probes `repo1.maven.org/maven2/io/github/moonrockz/<artifact>/<version>/<artifact>-<version>.pom` for all 25 published artifacts.
  - `releaseSelfTest` (wired into `mise run validate`) — deterministic pure unit self-tests covering `SemVer` vs `ReleaseVersion`, `0.0.0` rejection vs `--allow-scaffold=true`, changelog section extraction, highlights rejection, getting-started rewrite (including `"0.1.0-SNAPSHOT"`), structural POM XML validation (valid Kyo+exclusion passes, direct JMH dep fails, Kyo dep missing exclusion fails), private-module rejection, and missing-file diagnostics.
- **Functional core / imperative shell split:** Domain types (`SemVer`, `ReleaseVersion`, `ArtifactCoord`, `ReleaseError`, `StageReport`) and pure parsers/validators live in pure functions returning `Either[ReleaseError, A]` inside `ReleasePlugin`; git, `git-cliff`, `gpg`, `gh`, HTTP, and file I/O live strictly in the imperative task wrappers.

### REL-5. Manual-dispatch `release.yml` and PR staging gate in `ci.yml` (`Call`)
- **Decision (`Call`):**
  - `.github/workflows/release.yml` runs ONLY on `workflow_dispatch` with required `version` (string, without `v`) and `dry_run` (boolean, default `true`), `concurrency: { group: release, cancel-in-progress: false }`, and least-privilege permissions (`contents: read` at workflow level; `contents: write` + `actions: write` only on `publish`).
  - Job graph:
    1. `validate` (`main` checkout, `fetch-depth: 0`): enforces `github.ref == 'refs/heads/main'` when `!inputs.dry_run` (and checks out `ref: main` cleanly), runs `mise run release:validate -- "$RELEASE_VERSION"`, `mise run lint`, `mise run validate`, outputs pinned `sha`.
    2. `test` (matrix `[jvm, js, native]` at `sha`), `test-docker` (matrix `[jvm, js, native]` at `sha`, mirroring `ci.yml`'s `libssl-dev` install check on `native`), `test-indexeddb-browser` (at `sha`, mirroring `ci.yml`'s Playwright Chromium cache and `npx playwright install --with-deps chromium`), `docs` (`mise run check:docs` at `sha`).
    3. `stage-dry-run` (at `sha`, runs for BOTH `dry_run=true` and `dry_run=false`): uses `.github/actions/setup-gpg` (`mode: ephemeral`, which runs `sbt shutdown`), runs `sbt "cleanSonaStaging; publishSigned; releaseStageVerify --version=$RELEASE_VERSION --verify-gpg=true"` with `PGP_PASSPHRASE` unset, and cleans up (`sbt shutdown`, `gpgconf --kill gpg-agent`, `rm -rf "$GNUPGHOME"`) in `if: always()`.
    4. `publish` (`if: ${{ !inputs.dry_run && github.ref == 'refs/heads/main' }}`, `environment: release`, `needs: [validate, test, test-docker, test-indexeddb-browser, docs, stage-dry-run]`): checks out `sha`, verifies all 4 secrets (`SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, `PGP_PASSPHRASE`) are non-empty before any irreversible action, re-runs `release:validate`, runs `.github/actions/setup-gpg` (`mode: import`, which runs `sbt shutdown` and presets keygrips without exporting `PGP_PASSPHRASE`), runs `sbt "cleanSonaStaging; publishSigned; releaseStageVerify --version=$RELEASE_VERSION --verify-gpg=true; sonaRelease"` with `SONATYPE_USERNAME` + `SONATYPE_PASSWORD` set and `PGP_PASSPHRASE` unset (single fresh sbt server after `sbt shutdown`), runs `mise run release:github -- "$RELEASE_VERSION"`, dispatches `docs.yml --ref main`, and runs `sbt shutdown`, `gpgconf --kill gpg-agent`, and `rm -rf "$GNUPGHOME"` in `if: always()`.
  - Add a `staging` job to `.github/workflows/ci.yml` (and add `staging` to `needs` of `ci-ok`) that uses `.github/actions/setup-gpg` (`mode: ephemeral`) and runs `sbt "cleanSonaStaging; publishSigned; releaseStageVerify --allow-scaffold=true --verify-gpg=true"` (with `if: always()` cleanup) on every PR so packaging, Scaladoc, POM, or signing regressions are caught immediately even while `version.sbt` is `"0.0.0"`.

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
