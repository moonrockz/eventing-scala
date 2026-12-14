# Agent Instructions

This is a Scala 3 (3.9) and sbt 2 repository for `moonrockz/eventing-scala`: pure functional Event
Sourcing, Decider, View, Reactor, and EventStore primitives. It is a port of
[moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit), with
[Kyo](https://github.com/getkyo/kyo) as the effect library of the imperative shell.

[Mission Control](https://github.com/moonrockz/mission-control) supplies the conventions of the
software factory of this repository. [SOFTWARE_FACTORY.md](SOFTWARE_FACTORY.md) is the map of the
parts and the source of truth for the delivery flows. Do not claim that a module implements a
contract that its tests do not show.

## Read on demand (progressive disclosure)

Read these files when your task enters their area:

| When your task involves | Read |
| --- | --- |
| The parts of the factory, the stages of a change, delivery flows and campaigns | [SOFTWARE_FACTORY.md](SOFTWARE_FACTORY.md) |
| Mission Control usage, language profile, and local factory rules | [.agents/skills/mission-control/SKILL.md](.agents/skills/mission-control/SKILL.md), [.agents/factory/profile.md](.agents/factory/profile.md), and [.agents/factory/local.md](.agents/factory/local.md) |
| Writing, designing, or refactoring Scala code or tests | [CODING_STANDARDS.md](CODING_STANDARDS.md) |
| Scala 3, sbt 2 and Kyo idioms | [.agents/skills/scala-kyo-guide/SKILL.md](.agents/skills/scala-kyo-guide/SKILL.md) |
| Porting a capability from moonrockz/eventing | [openspec/port.yaml](openspec/port.yaml), [PORTING.md](PORTING.md) and [.agents/skills/porting/SKILL.md](.agents/skills/porting/SKILL.md) |
| Planning or running tests, or choosing a verification mode | [.agents/skills/test-director/SKILL.md](.agents/skills/test-director/SKILL.md) |
| Reviewing a diff, branch, or pull request | [.agents/skills/code-review/SKILL.md](.agents/skills/code-review/SKILL.md) |
| Trying to prove a proposal, design, plan or claim wrong | [.agents/skills/adversarial-review/SKILL.md](.agents/skills/adversarial-review/SKILL.md) |
| A delivery checkpoint (requirements written, review corrected, pull request, end of an unattended turn) | [.agents/skills/delivery-manager/SKILL.md](.agents/skills/delivery-manager/SKILL.md) |
| Preparing, validating, publishing, or verifying a Maven Central release | [.agents/skills/release-manager/SKILL.md](.agents/skills/release-manager/SKILL.md) |
| OpenSpec changes | The `openspec-*` skills in `.agents/skills/` and [openspec/config.yaml](openspec/config.yaml) |
| Event Sourcing and Decider domain terms | [CONTEXT.md](CONTEXT.md) |
| Setup commands and layout | [README.md](README.md) |

## Closed loop of a change

Every non-trivial feature, public API change or ported capability moves through the stages in
[SOFTWARE_FACTORY.md](SOFTWARE_FACTORY.md#stages-of-a-change):

1. **Spec (`openspec-propose`):** `proposal.md`, EARS requirements (`specs/<capability>/spec.md`,
   upper case `SHALL`), `design.md` (Markdown, not HTML) and `tasks.md` under
   `openspec/changes/<change>/`, with the `moonrockz-design` schema. Validate with
   `mise run openspec:validate`.
2. **Adversarial review (`adversarial-review`):** One review, by an agent with a new context, before
   the first task starts.
3. **Beads (`bd`):** One owning epic for the change and one child bead for each task group of
   `tasks.md` (`Bead:` line). Claim one bead with `bd update <id> --claim` before you write code.
4. **Build and test (`openspec-apply-change`, `test-director`):** Follow
   [CODING_STANDARDS.md](CODING_STANDARDS.md). Verify in **`Strict`** mode (`mise run check`).
   Tick a task in `tasks.md` only after its code passes `Strict`.
5. **Code review (`code-review`):** A read-only review of the diff before the pull request opens.
   Correct each confirmed finding.
6. **CI (`ci-ok`):** Open a pull request and wait for the aggregate `ci-ok` check. The pull request
   that lands the last task group archives the OpenSpec change (`openspec-archive-change`).
7. **Delivery checkpoints (`delivery-manager`):** At each checkpoint, run the delivery manager with a
   new context and follow its verdict.

## Toolchain and tasks

- `mise` pins every tool in [.config/mise/config.toml](.config/mise/config.toml): Temurin JDK 25, the
  sbt launcher, Node.js, OpenSpec 2.3.0, `mission-control-tools`, lefthook, yamllint and git-cliff.
  `project/build.properties` sets the sbt version of the build. Run `mise trust` and `mise install`
  once. The Scala Native tests also need clang.
- Each module is a cross project for the JVM, Scala.js and Scala Native, and tests use `kyo-test`.
  `mise run test` runs the tests on the three targets; `test:jvm`, `test:js` and `test:native` run
  one target.
- Each check and each build is one mise task in `.config/mise/config.toml`. Run `mise tasks` for the
  list. The git hooks and CI call the same tasks.
- sbt 2 reads all its command-line arguments as one command. Join sbt commands with `;` in one
  argument: `sbt "compile; test"`, not `sbt compile test`.
- Install the git hooks with `mise run hooks:install` ([lefthook.yml](lefthook.yml)). Pre-commit
  checks the format. Pre-push runs `lint`, `validate` and `test`.

| Task | What it does |
| --- | --- |
| `mise run check` | The `Strict` gate: lint, validate, build and test |
| `mise run format` | Format the Scala sources and the sbt build |
| `mise run lint` | `scalafmt` checks and yamllint |
| `mise run validate` | OpenSpec, Mission Control factory bundles, `port:status`, contracts, and release self-tests |
| `mise run factory:converge` | Report Git delivery convergence facts against `origin/main` |
| `mise run factory` / `factory:brief` / `factory:summary` | Mission Control factory situation and verification ledger |
| `mise run port:status` | Validate `openspec/port.yaml` and target specs offline |
| `mise run build` / `mise run test` | Compile every module with tests / run every test suite |
| `mise run release:prepare -- X.Y.Z` | Prepare `release/vX.Y.Z` (`version.sbt`, `getting-started.md`, `CHANGELOG.md`) |
| `mise run release:validate -- X.Y.Z` | Validate release version, finished changelog highlights, and docs alignment |
| `mise run release:status` | Verify GitHub Release and the Maven Central POMs for that version |
| `mise run openspec:setup` | Check the schema snapshot and regenerate the `openspec-*` skills |
| `mise exec -- mission-control web .` | Open this repository in the Mission Control web UI |

## Verification modes

The full policy is in [.agents/skills/test-director/SKILL.md](.agents/skills/test-director/SKILL.md).

- **`Strict` (default):** `mise run check`. A module or test leg that ran zero tests is a failure.
- **`Focused` (opt-in):** Only on an explicit user signal that names a capability.
- **`Rapid Prototyping` (opt-in):** Only on an explicit user signal.

`Focused` and `Rapid Prototyping` MUST graduate to `Strict` before a push to a pull request, a
merge, or a tick in `tasks.md`. A flaky test is a bug: file a bead and correct the cause.

## CI checks and commits

- `ci-ok` is the only required check for a merge into `main`. Add each new job in
  `.github/workflows/ci.yml` to the `needs` of `ci-ok`.
- The `dependencies` job fills one dependency cache before the other jobs start, and the other jobs
  resolve offline from it (`COURSIER_MODE=offline`). It also refreshes sbt 2's hermetic task disk
  cache (`~/.cache/sbt`, rotated weekly) on pushes to `main` so downstream jobs and PRs reuse
  compiled outputs without saving PR-scoped build caches. Give each new job `needs: dependencies`.
  When a job needs a tool that `update` does not download, add it to `fetchDependencies` in
  `build.sbt`.
- Run `mise run format` before you commit Scala code.
- Use Conventional Commits in plain English. Do not add AI attribution or `Co-Authored-By` lines.
- Never use `--no-verify`. Do not merge with failed or pending required checks.

## Working documents (`.dev/`)

`.dev/` is a gitignored scratch area: design notes, plans, scratch scripts and outputs. Never commit
anything under `.dev/`, and never put working plans under `docs/`. When you work on an OpenSpec
change, its `specs/`, `design.md` and `tasks.md` win over a scratch plan in `.dev/`.

## OpenSpec (`moonrockz-design`) and Beads (`bd`)

- `openspec/` holds accepted requirements (`openspec/specs/`), change proposals (`openspec/changes/`),
  the cross-language port manifest (`openspec/port.yaml`), and the lock-managed `moonrockz-design`
  schema (`openspec/schemas/moonrockz-design/`, locked in `openspec/extensions.lock.json`). Do not
  edit managed schema files by hand; update via `mission-control-tools openspec install`.
- Run `mise run openspec:setup` (`mission-control-tools openspec setup`) to verify the schema
  snapshot and regenerate the `openspec-*` skills. Never hand-edit them.
- Beads tracks all implementation work. The database is `eventing_scala` with the issue prefix
  `eventing-scala`. Sync it with `git+https://github.com/moonrockz/eventing-scala.git`
  (`refs/dolt/data`) through `bd dolt pull` and `bd dolt push`. On a fresh clone, run
  `bd bootstrap`.

## Skills, agents and wrappers

Canonical skills live in `.agents/skills/`. The six portable Mission Control factory skills
(`mission-control`, `test-director`, `code-review`, `adversarial-review`, `delivery-manager`,
`domain-language`), `.agents/factory/profile.md` (`scala3-sbt-kyo`), and their `.claude/skills/` and
`.cursor/skills/` wrappers are managed and locked in `.config/factory.lock.json` (verified by
`mise run factory:check`). Local repository skills (`porting`, `scala-kyo-guide`, `release-manager`)
are linked from `.claude/skills/`. Never hand-edit managed files; put local rules in `AGENTS.md`,
`.agents/factory/local.md`, `CODING_STANDARDS.md`, or `SOFTWARE_FACTORY.md`.

| Agent | Skill | Claude Code | Codex | Cursor |
| --- | --- | --- | --- | --- |
| `code-reviewer` | `code-review` | `.claude/agents/code-reviewer.md` | `.codex/agents/code-reviewer.toml` | `.cursor/agents/code-reviewer.md` |
| `test-director` | `test-director` | `.claude/agents/test-director.md` | `.codex/agents/test-director.toml` | `.cursor/agents/test-director.md` |
| `adversarial-reviewer` | `adversarial-review` | `.claude/agents/adversarial-reviewer.md` | `.codex/agents/adversarial-reviewer.toml` | `.cursor/agents/adversarial-reviewer.md` |
| `delivery-manager` | `delivery-manager` | `.claude/agents/delivery-manager.md` | `.codex/agents/delivery-manager.toml` | `.cursor/agents/delivery-manager.md` |
