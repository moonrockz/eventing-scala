---
name: release-manager
description: Prepare, validate, publish, and verify moonrockz/eventing-scala releases to Maven Central and GitHub Releases.
---

# Release manager

Read `AGENTS.md`, `SOFTWARE_FACTORY.md`, `CODING_STANDARDS.md`, and `README.md`. This repository publishes eleven Scala 3 modules (`29` cross-target artifacts across JVM, Scala.js, and Scala Native) under `io.github.moonrockz` to Maven Central Portal (`central.sonatype.com`) and creates matching GitHub Releases `vX.Y.Z`.

Version `0.0.0` is the unpublished scaffold and must never be released.

## Published artifacts (29 total)

- Three-target (`_3`, `_sjs1_3`, `_native0.5_3`): `eventing-core`, `eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`, `eventing-indexeddb-core`, `eventing-git-core`
- JVM only (`_3`): `eventing-git`
- Scala.js only (`_sjs1_3`): `eventing-indexeddb`

## Release procedure

1. Verify a clean `main` branch synced with `origin/main`, passing `ci-ok`, and `mise run release:status`.
2. Track the release in Beads under the appropriate epic and claim the release task.
3. Inspect `mise run release:version`, then run `mise run release:prepare -- X.Y.Z` with the intended nonzero version. This runs the `release` command of sbt-release with the process in `project/ReleasePlugin.scala`. It does not commit, tag, publish, or push. It creates `release/vX.Y.Z` locally, updates `version.sbt` and `docs/_docs/guides/getting-started.md`, and prepends a `git-cliff` section to `CHANGELOG.md`.
4. Replace the `<!-- Highlights: ... -->` placeholder in `CHANGELOG.md` with concrete user-facing release notes.
5. Run `mise run check`, `mise run check:docs`, and `mise run release:validate -- X.Y.Z`. Run `sbt shutdown` when done.
6. Commit `chore(release): vX.Y.Z`, push, and open a release PR once authorized by the owner. Wait for `ci-ok` (including the `staging` job) and code review before merging.
7. After merge to `main`, dispatch dry-run validation first:
   ```shell
   gh workflow run release.yml --ref main -f version=X.Y.Z -f dry_run=true
   ```
   Wait for every job (`validate`, `test`, `test-docker`, `test-indexeddb-browser`, `docs`, `stage-dry-run`) to succeed.
8. Only when explicitly authorized by the owner, dispatch the live release:
   ```shell
   gh workflow run release.yml --ref main -f version=X.Y.Z -f dry_run=false
   ```
   The `publish` job verifies `refs/heads/main` and all four organization-level secrets (`SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, `PGP_PASSPHRASE`), shuts down any warm sbt server before setting `GNUPGHOME` and presetting GPG keygrips via `gpg-preset-passphrase`, signs and verifies all 29 artifacts with `PGP_PASSPHRASE` unset, and uploads and releases atomically via `sbt "sonaRelease"`. A separate dependent `finalize` job then creates GitHub Release `vX.Y.Z` and triggers `docs.yml`, so transient GitHub API errors can be retried via "Re-run failed jobs" without re-running `sonaRelease`.
9. Once Maven Central sync completes, run `mise run release:status -- X.Y.Z` to confirm the GitHub Release and the POMs for that version on `repo1.maven.org`, close the Beads task, and run `bd dolt pull && bd dolt push`.

## Safety rules

- Keep `sonaRelease` out of `releaseProcess` until a release of sbt-release contains [sbt/sbt-release#681](https://github.com/sbt/sbt-release/pull/681). Until then, wrap each release step in `failFast`: without it, a failed step does not stop the next steps on sbt 2.
- Never publish `0.0.0` or `-SNAPSHOT` versions.
- Never publish from a local workstation; publishing runs only through `.github/workflows/release.yml` on `refs/heads/main`.
- Always run `sbt shutdown` before changing `GNUPGHOME`, `SONATYPE_USERNAME`, or `SONATYPE_PASSWORD` because sbt 2 keeps a persistent server process.
- Never pass `PGP_PASSPHRASE` on command lines or into sbt; use `gpg-preset-passphrase` over stdin and unset `PGP_PASSPHRASE` before `publishSigned`.
- Never delete published releases or move published `vX.Y.Z` tags. Re-run failed jobs after transient network errors.
