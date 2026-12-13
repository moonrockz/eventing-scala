# Software factory

The software factory is the guidance, the managed skills, the language profile, the agents and the
automation that people and AI agents use to change `moonrockz/eventing-scala`. Each part has its own
file, and that file is the source of truth for its rules.

This repository adopts the managed software factory of
[Mission Control](https://github.com/moonrockz/mission-control) (`mission-control` `0.16.0` and
`mission-control-tools` `0.5.0`, installed with `--profile scala3-sbt-kyo`). The upstream map is
[SOFTWARE_FACTORY.md in moonrockz/mission-control](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/SOFTWARE_FACTORY.md).
This file is the map of the parts of this repository and the source of truth for its delivery flows.
[Differences from Mission Control](#differences-from-mission-control) lists each intentional
difference and the reason.

## Parts

| Part | What it does | Where |
| --- | --- | --- |
| Entry guidance | Tells an agent which file to read for a task | [AGENTS.md](AGENTS.md). `CLAUDE.md` points to it |
| Mission Control usage | Managed CLI commands, factory bundle, ledger, dictionary, and port parity | [.agents/skills/mission-control/SKILL.md](.agents/skills/mission-control/SKILL.md) |
| Language profile | Managed Scala 3 / sbt 2 / Kyo / `kyo-test` command roles and review checklist (`scala3-sbt-kyo`) | [.agents/factory/profile.md](.agents/factory/profile.md) |
| Local factory rules | Repository-specific command overrides, integration suites, and CI invariants | [.agents/factory/local.md](.agents/factory/local.md) |
| Coding standards | The rules for architecture, domain types, effects, tests and builds | [CODING_STANDARDS.md](CODING_STANDARDS.md) |
| Language guide | Scala 3, sbt 2 and Kyo idioms | [.agents/skills/scala-kyo-guide/SKILL.md](.agents/skills/scala-kyo-guide/SKILL.md) |
| Domain language | The terms of the Event Sourcing model and dictionary skill | [CONTEXT.md](CONTEXT.md), [.agents/skills/domain-language/SKILL.md](.agents/skills/domain-language/SKILL.md) |
| Port plan and parity manifest | The pinned source, capability map, and offline/drift parity check (`mise run port:status`) | [openspec/port.yaml](openspec/port.yaml), [PORTING.md](PORTING.md), [.agents/skills/porting/SKILL.md](.agents/skills/porting/SKILL.md) |
| Managed skills and locks | Six portable factory skills locked in `.config/factory.lock.json` (`mise run factory:check`) | `.agents/skills/`, `.claude/skills/`, `.cursor/skills/`, `.config/factory.lock.json` |
| Agents | Subagent wrappers for Claude Code, Codex, and Cursor | The agent table in [AGENTS.md](AGENTS.md) |
| Requirements and designs | Committed specs, active change proposals, and lock-managed `moonrockz-design` schema (`mise run openspec:check`) | `openspec/`, `openspec/extensions.lock.json`, `openspec-*` skills |
| Working documents | Specs, plans and scratch output that nobody commits | `.dev/` |
| Work tracking | The issues of the work in progress, with their dependencies | `.beads/` and the `bd` command |
| Tasks | Each check and each build as one command, the same on your machine and in CI | `.config/mise/config.toml` |
| Situation and verification ledger | Event-sourced record of reviews, findings, evidence and retry loops | `mise run factory`, `mise run factory:brief`, `mise run factory:summary` |
| Delivery convergence check | Git-only branch convergence check against `origin/main` | `mise run factory:converge` |
| Git hooks | Run the checks before a commit and before a push | `lefthook.yml` |
| CI | Runs the checks for a pull request and for `main`. `ci-ok` is the gate for a merge | `.github/workflows/ci.yml` |
| Releases | Prepares releases (`sbt-release`), validates, signs, and publishes all 25 artifacts to Maven Central and GitHub Releases (`dry_run=true` default, never `0.0.0`) | `.github/workflows/release.yml`, `project/ReleasePlugin.scala`, `cliff.toml`, [.agents/skills/release-manager/SKILL.md](.agents/skills/release-manager/SKILL.md) |

## Stages of a change

A change goes through these stages. Each skill states its own gate, so this table does not repeat
it.

| Stage | Skill, agent or task |
| --- | --- |
| Explore the problem | `openspec-explore` |
| Write the proposal, the design, the requirements and the tasks | `openspec-propose`; for a ported capability also `porting` |
| Try to prove the proposal wrong | `adversarial-review` |
| Build and test | `openspec-apply-change`, `test-director`, `scala-kyo-guide` |
| Compare the diff with the standards | `code-review` |
| Land the code on `main` | A pull request and `ci-ok` |
| Move the requirements into the main specs | `openspec-archive-change` |
| Keep the work converging on delivery, at each delivery checkpoint | `delivery-manager` (`mise run factory:converge`) |

A delivery checkpoint is a fixed point at which the agent that does the work runs the
`delivery-manager` agent with a new context and follows its verdict before its next step:

- after the agent writes the proposal, specs, design and tasks of a change;
- after the agent corrects a change for a review;
- before the agent opens a pull request;
- before an agent that works without a user ends its turn.

## Delivery flows

A delivery flow is the path of the work from a branch to `main`. CI runs for a pull request to
`main` and for `main`. It does not run for a branch that has no pull request.

### Work during a wait

- While a step waits for CI, for a review or for a merge, start the next task that does not need
  that step.
- An agent that works without a user ends its turn only when no task can start. It then names the
  step that blocks each remaining task.
- Before an agent without a user ends its turn, it runs the `delivery-manager` agent.

### Standard flow

One change has one branch and one pull request. This is the default. Use it for a single change, for
a fix, and for work that is not a part of a campaign.

### Campaign flow

A campaign is a group of related changes that land together in a small number of pull requests. The
port of `moonrockz/eventing` is a campaign. A campaign uses either **landing waves** (one
integration pull request per wave) or the **CI-optimized campaign flow** (squash waves on one
integration branch and one final pull request). See the
[campaign flow of Mission Control](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/SOFTWARE_FACTORY.md#campaign-flow):

- one requirements pull request (or requirements wave) with the OpenSpec changes of the wave;
- one integration branch (`campaign/<name>/integration` or wave integration branch);
- one working branch for each change, from the integration branch;
- narrowed checks (`Focused` or `Rapid Prototyping`) on a working branch only after the owner said
  yes to the campaign flow, and `Strict` on the integration branch before its pull request opens;
- one adversarial review of each change before its first task, and one code review of each change
  before its working branch merges into the integration branch.

### CI-optimized campaign flow

For a campaign delivered in one final pull request:

1. **Requirements wave:** OpenSpec proposals, designs, delta specs, and tasks. Run the adversarial
   review of each change before its first code task.
2. **Change squash waves:** One squash commit per reviewed change, gated locally by `mise run check`
   (`wave-gate` in `.agents/factory/profile.md`).
3. **Strict gate and archive wave:** Pass `mise run check` on the integration branch, then tick
   tasks and archive completed changes before opening the final pull request.

#### Delivery checks

- Run `mise run factory:converge` (or `mission-control-tools factory converge --base <base>`) at
  each delivery checkpoint.
- For a working branch, `<base>` is the integration branch; for the integration branch or a
  standard branch, `<base>` is `origin/main`.
- For a requirements wave containing multiple changes, scale the line budget (`--max-lines <n>`) to
  2,000 lines per change in the wave.
- Run the `delivery-manager` checkpoint before opening a pull request.

When the work has more than one change, ask the owner before the first task:

> Does this campaign use the campaign flow? It has one requirements pull request for the first
> wave, one integration pull request for each landing wave, narrowed checks on the working branches,
> and `Strict` checks at the landing.

When the answer is yes, propose the wave plan and ask the owner to approve it. Record the answer and
the plan in the epic bead of the campaign. Do not select the campaign flow without an answer.

## Execution environments

Each check is a mise task, so a user can run it on a machine without GitHub. An agent in a shared
environment for agents (for example T3 Code, Rex or Orca) can run a check on a machine of the system
that the check needs. Say in the pull request which systems you used, and for which commit. Such a
run is evidence for the pull request. It does not replace a CI job.

## Differences from Mission Control

| Upstream default | In this repository | Reason |
| --- | --- | --- |
| Language profile `moonbit` | Managed `--profile scala3-sbt-kyo` plus unlocked [.agents/factory/local.md](.agents/factory/local.md) | Primary language and build tool of this repository (Scala 3, sbt 2, Kyo, `kyo-test`) |
| Task scripts in MoonBit (`scripts/*.mbtx`) | Tasks in `.config/mise/config.toml`; automation in Scala (`project/*.scala`) | Keep automation in the language of the repository (no MoonBit toolchain required) |
| Selected factory wrapper agents | `claude,codex,cursor,antigravity` in `.config/factory.lock.json` | The agent tools used in this repository; add others via `mission-control-tools factory install --agents ...` |

## Changes to the factory

- Never hand-edit managed files locked in `.config/factory.lock.json` or `openspec/extensions.lock.json`. Put local rules in `AGENTS.md`, `.agents/factory/local.md`, or `SOFTWARE_FACTORY.md`.
- After bumping `mission-control-tools` in `.config/mise/config.toml`, run `mission-control-tools openspec install`, `mission-control-tools factory install`, `mise run openspec:setup`, and `mise run validate`.
- When you add a local skill (not managed by `mission-control-tools`), link it in `.claude/skills/`. When you add a part, add it to the table of parts.
