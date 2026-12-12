# Software factory

The software factory is the guidance, the skills, the agents and the automation that people and AI
agents use to change `moonrockz/eventing-scala`. Each part has its own file, and that file is the
source of truth for its rules.

This repository is a consumer of the conventions of
[Mission Control](https://github.com/moonrockz/mission-control). The upstream map is
[SOFTWARE_FACTORY.md in moonrockz/mission-control](https://github.com/moonrockz/mission-control/blob/main/SOFTWARE_FACTORY.md).
This file is the map of the parts of this repository, and the source of truth for its delivery
flows. [Differences from Mission Control](#differences-from-mission-control) lists each place where
this repository does not follow the upstream map, and the reason.

## Parts

| Part | What it does | Where |
| --- | --- | --- |
| Entry guidance | Tells an agent which file to read for a task | [AGENTS.md](AGENTS.md). `CLAUDE.md` points to it |
| Mission Control usage | The Mission Control commands, the factory ledger and the shared conventions | [.agents/skills/mission-control/SKILL.md](.agents/skills/mission-control/SKILL.md) |
| Coding standards | The rules for architecture, domain types, effects, tests and builds | [CODING_STANDARDS.md](CODING_STANDARDS.md) |
| Language guide | Scala 3, sbt 2 and Kyo idioms | [.agents/skills/scala-kyo-guide/SKILL.md](.agents/skills/scala-kyo-guide/SKILL.md) |
| Domain language | The terms of the Event Sourcing model | [CONTEXT.md](CONTEXT.md) |
| Port plan | The pinned source of the port, the capability map and the parity status | [PORTING.md](PORTING.md) and [.agents/skills/porting/SKILL.md](.agents/skills/porting/SKILL.md) |
| Skills | The method for one kind of work | `.agents/skills/<name>/SKILL.md`. `.claude/skills/<name>` links to it |
| Agents | A skill that runs with its own context: `code-reviewer`, `adversarial-reviewer`, `test-director`, `delivery-manager` | The agent table in [AGENTS.md](AGENTS.md) |
| Requirements and designs | The requirements that the team keeps, and the changes to them | `openspec/` and the `openspec-*` skills |
| Working documents | Specs, plans and scratch output that nobody commits | `.dev/` |
| Work tracking | The issues of the work in progress, with their dependencies | `.beads/` and the `bd` command |
| Tasks | Each check and each build as one command, the same on your machine and in CI | `.config/mise/config.toml` |
| Situation and verification ledger | Event-sourced record of reviews, findings, evidence and loops (opt-in trial) | `mission-control-tools factory`, see the [ledger guide](https://github.com/moonrockz/mission-control/blob/main/docs/guides/factory-ledger.md) |
| Git hooks | Run the checks before a commit and before a push | `lefthook.yml` |
| CI | Runs the checks for a pull request and for `main`. `ci-ok` is the gate for a merge | `.github/workflows/ci.yml` |
| Releases | Prepares, validates, signs, and publishes all 25 artifacts to Maven Central and GitHub Releases (manual dispatch, `dry_run=true` default, never `0.0.0`) | `.github/workflows/release.yml`, `project/ReleasePlugin.scala`, `cliff.toml`, [.agents/skills/release-manager/SKILL.md](.agents/skills/release-manager/SKILL.md) |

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
| Keep the work converging on delivery, at each delivery checkpoint | `delivery-manager` |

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
port of moonrockz/eventing is a campaign. The rules are the rules of the
[campaign flow of Mission Control](https://github.com/moonrockz/mission-control/blob/main/SOFTWARE_FACTORY.md#campaign-flow):

- one requirements pull request with the OpenSpec changes of the first landing wave;
- one integration pull request for each landing wave, from an integration branch of the wave;
- one working branch for each change, from the integration branch of its wave;
- narrowed checks (`Focused` or `Rapid Prototyping`) on a working branch only after the owner said
  yes to the campaign flow, and `Strict` on the integration branch before its pull request opens;
- one adversarial review of each change before its first task, and one code review of each change
  before its working branch merges into the integration branch.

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

| Upstream part | In this repository | Reason |
| --- | --- | --- |
| Task scripts in MoonBit (`scripts/*.mbtx`, run with `moonx`) | Tasks in `.config/mise/config.toml`; logic in Scala (sbt tasks or Scala CLI scripts) | This repository has no MoonBit toolchain. Keep each check in the language of the repository |
| Factory checks in `checks/` (`check.mbtx`) | No `checks/` folder yet | The check runner needs `moonx`. The coordination of Mission Control changes tracks a portable runner |
| The `delivery-convergence` check | The delivery manager collects the same facts with `git` (see its skill) | The check needs `moonx` |
| Shared skills in Mission Control (`code-review`, `test-director`, `adversarial-review`, `delivery-manager`) | Local copies, rewritten for Scala and sbt | Mission Control has no released, language-neutral skill set for a consumer yet |
| `mission-control` skill | Local interim skill in `.agents/skills/mission-control/` | Mission Control has no released consumer skill yet |
| Per-tool wrappers for seven agent tools | Claude Code, Codex and Cursor | The tools that this repository uses now. Add a tool when a person uses it |
| `moonrockz-design` schema | Installed by hand from `moonrockz-design.zip` of `tools-v0.1.4` | `mission-control-tools openspec install` manages only `html-design` |

When Mission Control releases a part that replaces a local copy, replace the copy in one pull
request and remove its row here.

## Changes to the factory

- Change a rule only in its source of truth. This file points to the rule and does not copy it.
- When you add a part, such as a skill, an agent, a group of tasks or a workflow, add it to the
  table of parts.
- A new skill needs a link in `.claude/skills/`. A new agent needs a wrapper for each tool in the
  agent table of [AGENTS.md](AGENTS.md).
- When a gap in Mission Control blocks or slows the work here, record it in the epic bead of the
  factory and report it to the Mission Control coordination work, not only in a local workaround.
