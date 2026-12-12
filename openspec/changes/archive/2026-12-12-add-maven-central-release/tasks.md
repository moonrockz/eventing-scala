# Tasks

## 1. Maven Central coordinates, POM metadata, signing, and staging tracer bullet

Bead: eventing-scala-cx0.1

- [x] 1.1 Switch `ThisBuild / organization` to `"io.github.moonrockz"`, add `version.sbt` (`"0.0.0"`), add `sbt-pgp` (`2.4.0`) to `project/plugins.sbt`, complete Maven Central POM metadata (`organizationName`, `description`, `scmInfo`, `developers`, `publishMavenStyle`, `Test / publishArtifact := false`, `pomIncludeRepository`, `publishTo := localStaging.value`, `Global / sonaUploadRequestTimeout := 15.minutes` + `Global / excludeLintKeys += sonaUploadRequestTimeout`, `Global / pgpPassphrase := None`, `Global / useGpgPinentry := false`), isolate per-module `Compile / doc` `-siteroot` from `./docs`, and update `docs/_docs/guides/getting-started.md` to `io.github.moonrockz`; verify `sbt "coreJVM/packageDoc; publishLocal"` succeeds with zero `lintUnused` and zero cross-module guide link warnings.
- [x] 1.2 Implement `project/ReleasePlugin.scala` core staging verification (`cleanSonaStaging` deleting both `target/sona-staging` and `target/sona-bundle`, `releaseStageVerify` with `--allow-scaffold=true` vs default `0.0.0` rejection, structural XXE-safe POM XML validation checking both zero direct JMH deps and JMH exclusions on every `io.getkyo` dep, and pure `releaseSelfTest`); verify `sbt "releaseSelfTest"` passes and a local ephemeral-GPG preset-passphrase signed `publishSigned` + `releaseStageVerify --allow-scaffold=true --verify-gpg=true` (after `sbt shutdown`, with `PGP_PASSPHRASE` unset) passes across all 25 artifacts.

## 2. Changelog, release preparation, validation, notes, GitHub release, and status automation

Bead: eventing-scala-cx0.2

- [x] 2.1 Add `cliff.toml`, initial `CHANGELOG.md` header, and the release lifecycle tasks in `project/ReleasePlugin.scala` (`releaseVersion`, `releasePrepare`, `releaseValidate`, `releaseNotes`, `releaseGithub`, `releaseStatus`) wired to mise tasks in `.config/mise/config.toml` (plus `releaseSelfTest` wired into `mise run validate`); verify `mise run lint`, `mise run validate`, and `releaseSelfTest` negative tests (rejecting `0.0.0`, malformed versions, unfinished highlights, and getting-started drift) pass.
- [x] 2.2 Add `.agents/skills/release-manager/SKILL.md` with `.claude/skills/release-manager` symlink and update `AGENTS.md`, `SOFTWARE_FACTORY.md`, and `README.md` with the release tasks and governance rules; verify `mise run check:docs` passes and symlink resolves cleanly.

## 3. CI release workflow, PR staging gate, and Strict verification

Bead: eventing-scala-cx0.3

- [x] 3.1 Add `.github/actions/setup-gpg/action.yml` (`mode: ephemeral | import`, running `sbt shutdown`, `--passphrase-fd 0` import, and `gpg-preset-passphrase` with zero passphrase in `GITHUB_ENV` or `argv`), `.github/workflows/release.yml` (`workflow_dispatch`, `dry_run=true` default, `refs/heads/main` guard, mirrored `libssl-dev` and Playwright Chromium setup, ephemeral staging verification, and `dry_run=false` org-secret signing + `sonaRelease` + `release:github` + `docs.yml` dispatch), and a `staging` job in `.github/workflows/ci.yml` wired into `ci-ok`; verify `mise run lint:yaml` passes with `--strict`.
- [x] 3.2 Run full `Strict` verification (`mise run check`, `mise run check:docs`, and ephemeral-GPG `publishSigned` + `release:stage-verify`) and confirm zero errors and clean `sbt shutdown`.

## 4. Release preparation on sbt-release

Bead: eventing-scala-cx0.4

- [x] 4.1 Add `sbt-release` (`1.6.0`) to `project/plugins.sbt`, replace the `releasePrepare` command with `PrepareProcess` (each step wrapped in `failFast`) on every project, point `release:prepare` at `release with-defaults release-version`, and rename the `releaseVersion` command to `releaseSuggestVersion` (sbt-release has a `releaseVersion` key); verify `releaseSelfTest` and, in a scratch clone with its own remote, one successful preparation and the rejection of `0.0.0`, a malformed version, a used tag, an unclean tree, a wrong branch, an unsynced `main`, and an existing release branch.

## Workflow follow-up

- Run `delivery-manager` checkpoints (requirements written, review corrected, pull request) and `adversarial-review` before implementation.
- Run read-only `code-review` against `CODING_STANDARDS.md`, `AGENTS.md`, and `openspec/changes/add-maven-central-release/` before opening the PR.
- Archive `add-maven-central-release` (`openspec-archive-change`) before opening the PR, then wait for `ci-ok` and owner merge approval.
