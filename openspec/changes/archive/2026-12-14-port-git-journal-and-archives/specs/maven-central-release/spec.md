## MODIFIED Requirements

### Requirement: Verified Maven coordinates and Central Portal POM metadata
The build SHALL publish all eleven public modules including `eventing-git-core` and `eventing-git` under organization `io.github.moonrockz` with complete Maven Central POM metadata (`name`, `description`, `url`, `licenses`, `scm`, `developers`, `organization`) and zero `org.openjdk.jmh` dependencies, while skipping all private and test-only projects.

#### Scenario: Published artifacts match the 29 expected coordinates and clean POMs
- **WHEN** signed staging runs for a release version `X.Y.Z`
- **THEN** `target/sona-staging/io/github/moonrockz/` contains exactly the 29 published artifacts (9 modules across `_3`, `_sjs1_3`, and `_native0.5_3`, plus `eventing-indexeddb_sjs1_3` and `eventing-git_3`), zero private modules, valid POM metadata, and zero `org.openjdk.jmh` dependency entries

#### Scenario: Per-module javadoc jars exclude workspace-root site guides
- **WHEN** `Compile / packageDoc` generates `-javadoc.jar` for any published module
- **THEN** Scaladoc generates API documentation for that module without ingesting the workspace-root `docs/` site directory or emitting cross-module guide link warnings

### Requirement: Headless PGP signing and local Central Portal staging verification
The build SHALL configure PGP signing without passing passphrases on command lines, SHALL stage to `target/sona-staging`, and SHALL expose `releaseStageVerify` (`mise run release:stage-verify`) checking all 29 coordinates, 16 files per artifact, POM metadata, structural JMH absence and Kyo JMH exclusions, and optional `gpg` signature checks, rejecting `0.0.0` unless `--allow-scaffold=true`.

#### Scenario: Complete signed staging passes verification
- **WHEN** `publishSigned` stages all 29 artifacts with a valid GPG key and `mise run release:stage-verify` executes
- **THEN** verification succeeds with zero errors, confirming all 29 coordinates, all 16 files per artifact, required POM elements, zero direct JMH entries, JMH exclusions on every Kyo dependency, and valid GPG signatures

#### Scenario: Missing signature, scaffold version without opt-in, private module leak, or JMH violation fails verification
- **WHEN** staged output is version `0.0.0` without `--allow-scaffold=true`, misses any required artifact file, includes a private module, lacks required POM metadata, contains a direct `org.openjdk.jmh` dependency, or contains an `io.getkyo` dependency lacking an `org.openjdk.jmh` exclusion
- **THEN** `releaseStageVerify` fails with a diagnostic naming the offending coordinate and violation

### Requirement: Manual-dispatch CI release workflow with dry-run default
The repository SHALL provide `.github/workflows/release.yml` triggered only by `workflow_dispatch` with required `version` and `dry_run` (default `true`), running full validation, cross-target tests, Docker/browser checks, docs checks, and signed staging verification before publishing via `sonaRelease`, creating GitHub Release `vX.Y.Z`, and dispatching `docs.yml` only when `dry_run` is `false`.

#### Scenario: Dry-run validates code, tests, docs, and signed staging without publishing
- **WHEN** `.github/workflows/release.yml` is dispatched with `dry_run=true`
- **THEN** all validation, test, docs, and ephemeral-key signed staging verification jobs run on the pinned `main` commit, and no upload to Maven Central, git tag, or GitHub Release occurs

#### Scenario: Live release publishes to Maven Central and creates GitHub Release
- **WHEN** `.github/workflows/release.yml` is dispatched on `refs/heads/main` with `dry_run=false` after all validation jobs pass
- **THEN** the `publish` job verifies `github.ref == 'refs/heads/main'` and all four secrets (`SONATYPE_USERNAME`, `SONATYPE_PASSWORD`, `PGP_SECRET`, `PGP_PASSPHRASE`), shuts down any warm sbt server before importing and presetting the org GPG key, stages and verifies all 29 artifacts with `PGP_PASSPHRASE` unset, and runs `sonaRelease`, after which a separate dependent `finalize` job creates GitHub Release `vX.Y.Z` at the validated commit SHA and dispatches `docs.yml`
