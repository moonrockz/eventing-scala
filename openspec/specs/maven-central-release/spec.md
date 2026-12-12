# maven-central-release Specification

## Purpose

Define the Maven Central publishing, artifact signing, release preparation, changelog validation, and GitHub Release workflow for `moonrockz/eventing-scala` under the verified `io.github.moonrockz` namespace across all nine public Scala 3 modules (`25` cross-target artifacts).

## Requirements

### Requirement: Verified Maven coordinates and Central Portal POM metadata
The build SHALL publish all nine public modules (`eventing-core`, `eventing-testkit`, `eventing-conformance`, `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`, `eventing-indexeddb-core`, and `eventing-indexeddb`) under organization `io.github.moonrockz` with complete Maven Central POM metadata (`name`, `description`, `url`, `licenses`, `scm`, `developers`, `organization`) and zero `org.openjdk.jmh` dependencies, while skipping all private and test-only projects.

#### Scenario: Published artifacts match the 25 expected coordinates and clean POMs
- **WHEN** signed staging runs for a release version `X.Y.Z`
- **THEN** `target/sona-staging/io/github/moonrockz/` contains exactly the 25 published artifacts (8 modules across `_3`, `_sjs1_3`, and `_native0.5_3`, plus `eventing-indexeddb_sjs1_3`), zero private modules, valid POM metadata, and zero `org.openjdk.jmh` dependency entries

#### Scenario: Per-module javadoc jars exclude workspace-root site guides
- **WHEN** `Compile / packageDoc` generates `-javadoc.jar` for any published module
- **THEN** Scaladoc generates API documentation for that module without ingesting the workspace-root `docs/` site directory or emitting cross-module guide link warnings

### Requirement: Headless PGP signing and local Central Portal staging verification
The build SHALL configure PGP signing without passing passphrases on command lines, SHALL stage to `target/sona-staging`, and SHALL expose `releaseStageVerify` (`mise run release:stage-verify`) checking all 25 coordinates, 16 files per artifact, POM metadata, structural JMH absence and Kyo JMH exclusions, and optional `gpg` signature checks, rejecting `0.0.0` unless `--allow-scaffold=true`.

#### Scenario: Complete signed staging passes verification
- **WHEN** `publishSigned` stages all 25 artifacts with a valid GPG key and `mise run release:stage-verify` executes
- **THEN** verification succeeds with zero errors, confirming all 25 coordinates, all 16 files per artifact, required POM elements, zero direct JMH entries, JMH exclusions on every Kyo dependency, and valid GPG signatures

#### Scenario: Missing signature, scaffold version without opt-in, private module leak, or JMH violation fails verification
- **WHEN** staged output is version `0.0.0` without `--allow-scaffold=true`, misses any required artifact file, includes a private module, lacks required POM metadata, contains a direct `org.openjdk.jmh` dependency, or contains an `io.getkyo` dependency lacking an `org.openjdk.jmh` exclusion
- **THEN** `releaseStageVerify` fails with a diagnostic naming the offending coordinate and violation

### Requirement: Semantic version management and changelog release preparation
The repository SHALL store the single release version in `version.sbt` (defaulting to unpublished scaffold `0.0.0`), SHALL configure `git-cliff` in `cliff.toml` for `CHANGELOG.md`, and SHALL expose Scala release tasks (`release:version`, `release:prepare`, `release:validate`, `release:notes`, `release:github`, `release:status`) enforcing nonzero `X.Y.Z` versions, completed highlights, and aligned getting-started docs.

#### Scenario: Validation rejects scaffold 0.0.0, malformed versions, and unfinished highlights
- **WHEN** `mise run release:validate` runs against `0.0.0`, a malformed or `-SNAPSHOT` version, a mismatched requested version, or a `CHANGELOG.md` section that still contains the `<!-- Highlights:` placeholder
- **THEN** validation fails with a clear diagnostic and non-zero exit status

#### Scenario: Release preparation creates release branch, updates version files, and prepends changelog
- **WHEN** `mise run release:prepare -- X.Y.Z` runs from a clean `main` synchronized with `origin/main` for an unused nonzero `X.Y.Z` version
- **THEN** the task creates branch `release/vX.Y.Z`, writes `version.sbt`, updates `eventingVersion` in `docs/_docs/guides/getting-started.md`, and prepends the `X.Y.Z` section to `CHANGELOG.md` using `git-cliff`

### Requirement: Fail-fast release preparation with sbt-release
`mise run release:prepare` SHALL run the `release` command of sbt-release with a release process that does not commit, tag, publish, or push, and each step of that process SHALL stop the process when it fails.

#### Scenario: A rejected or failed preparation stops before the next step
- **WHEN** `mise run release:prepare -- X.Y.Z` runs with version `0.0.0`, a malformed version, a used version, an unclean tree, a branch other than `main`, or a `main` that differs from `origin/main`, or when a release step fails
- **THEN** the task prints a diagnostic, exits with a non-zero status, and does not run the next steps

#### Scenario: No project keeps the default sbt-release process
- **WHEN** `releaseSelfTest` runs
- **THEN** it confirms that every sbt project uses the prepare process, and that this process does not contain the tag, publish, or push step of sbt-release

### Requirement: Manual-dispatch CI release workflow with dry-run default
The repository SHALL provide `.github/workflows/release.yml` triggered only by `workflow_dispatch` with required `version` and `dry_run` (default `true`), running full validation, cross-target tests, Docker/browser checks, docs checks, and signed staging verification before publishing via `sonaRelease`, creating GitHub Release `vX.Y.Z`, and dispatching `docs.yml` only when `dry_run` is `false`.

#### Scenario: Dry-run validates code, tests, docs, and signed staging without publishing
- **WHEN** `.github/workflows/release.yml` is dispatched with `dry_run=true`
- **THEN** all validation, test, docs, and ephemeral-key signed staging verification jobs run on the pinned `main` commit, and no upload to Maven Central, git tag, or GitHub Release occurs

#### Scenario: Live release publishes to Maven Central and creates GitHub Release
- **WHEN** `.github/workflows/release.yml` is dispatched on `refs/heads/main` with `dry_run=false` after all validation jobs pass
- **THEN** the `publish` job verifies `github.ref == 'refs/heads/main'` and all four secrets (`SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, `PGP_PASSPHRASE`), shuts down any warm sbt server before importing and presetting the org GPG key, stages and verifies all 25 artifacts with `PGP_PASSPHRASE` unset, and runs `sonaRelease`, after which a separate dependent `finalize` job creates GitHub Release `vX.Y.Z` at the validated commit SHA and dispatches `docs.yml`

### Requirement: Release governance documentation and agent skill
The repository SHALL document the release workflow and tasks in `.agents/skills/release-manager/SKILL.md` (linked from `.claude/skills/release-manager`), `AGENTS.md`, `SOFTWARE_FACTORY.md`, and `README.md`, stating that `0.0.0` is never released and publishing occurs only through `.github/workflows/release.yml` after owner authorization.

#### Scenario: Agent skill and factory documentation stay linked and consistent
- **WHEN** contributors or agents consult `AGENTS.md`, `SOFTWARE_FACTORY.md`, `README.md`, or `.agents/skills/release-manager/SKILL.md`
- **THEN** every release task, safety rule, and `.claude/skills/release-manager` symlink matches the implemented mise tasks and workflow
