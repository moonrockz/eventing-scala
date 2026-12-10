---
name: delivery-manager
description: Watch an eventing-scala change or campaign (such as the port of moonrockz/eventing) at each delivery checkpoint and keep the work converging on delivered files. Collects the facts with git, compares them with the approved plan, and gives one verdict (continue, cut the scope, or ask the owner one question). Use after the requirements of a change are written, after review corrections, before a pull request opens, and before an agent that works without a user ends its turn. Does not edit files.
---

# Delivery manager

Use this skill to find out, from facts, if the work moves toward delivery: code, tests, guidance and
build files that land on `main`. An agent that works alone can spend hours on requirements, reviews
and records, and not know that it is off track. So this skill starts from a fixed checkpoint and a
measured fact, not from the judgment of the agent that does the work.

This file is the one method for every agent tool. The `delivery-manager` agents in
`.claude/agents/`, `.cursor/agents/` and `.codex/agents/` only point here. The rules of the delivery
flows stay in [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md); this skill applies them.

This skill comes from Mission Control (`.agents/skills/delivery-manager/` in
`moonrockz/mission-control`). The upstream skill runs the draft check `delivery-convergence`, which
needs `moonx`. This repository has no MoonBit toolchain, so step 2 below collects the same facts
with `git`. When Mission Control ships the check in `mission-control-tools`, use it and remove step 2
from this copy.

## Delivery checkpoints

| Checkpoint | When |
| --- | --- |
| Requirements written | After the agent writes the proposal, specs, design and tasks of a change |
| Review corrected | After the agent corrects a change for an adversarial review or a code review |
| Pull request | Before the agent opens a pull request |
| End of an unattended turn | Before an agent that works without a user ends its turn |

A run without a user and each campaign use this skill from the first task. When no tool runs the
agent for you, run the method below yourself in a new context, for example in a subagent, and do
not give it your argument for the work.

## Input of the run

Give the delivery manager the work, not the argument for the work:

- the folder of the branch or worktree, with the base fetched (`git fetch origin`). The caller
  fetches, because the delivery manager changes no file;
- the base reference: `origin/main`, or the integration branch of the wave for a working branch of
  a campaign;
- the approved plan: the bead of the change or the epic of the campaign, with the wave plan and the
  decisions of the owner, and `PORTING.md` for a port;
- the checkpoint, and whether a user is available.

## Method

1. Check that the base is fetched: `git log -1 --format=%cr <base>`. When the caller did not fetch,
   say so in the verdict, and do not fetch yourself.
2. Collect the facts. A requirement file is a file under `openspec/changes/`. Each other file,
   including `openspec/specs/`, guidance and build files, is a delivery file. A delivery commit is a
   commit that changes at least one delivery file.

   Compare with the merge base, not with the tip of the base, so that work that merged into the
   base after the branch started is not counted:

   ```shell
   mb=$(git merge-base <base> HEAD)
   git log --format='%h %s' "$mb"..HEAD
   # the last delivery commit (empty output: none)
   git log -1 --format=%h "$mb"..HEAD -- . ':(exclude)openspec/changes'
   # requirement lines added after the last delivery commit (use $mb when there is none)
   git diff --numstat <last-delivery-or-mb>..HEAD -- openspec/changes | awk '{s+=$1} END {print s+0}'
   # commits after the last delivery commit
   git rev-list --count <last-delivery-or-mb>..HEAD
   # the active change folders that the branch touches (archived changes are not active work)
   git diff --name-only "$mb"..HEAD -- openspec/changes ':(exclude)openspec/changes/archive' \
     | cut -d/ -f3 | sort -u
   ```

   The budgets are 2,000 requirement lines and 5 commits after the last delivery commit, unless the
   plan records other budgets. A value over a budget is the fact `budget exceeded`. When a command
   fails, correct the base or the folder and run again; do not give a verdict from a failed run.
3. Read the plan: the bead or the epic, the wave plan, `PORTING.md` for a port, and the `tasks.md`
   file of each change in the facts.
4. Compare the facts with the plan, with the signals below.
5. Give one verdict in the form below.

## Signals

| Signal | Usual verdict |
| --- | --- |
| A budget exceeded | `cut` to a delivery task, or `ask` when none can start |
| Requirement work for a change of a later wave before the wave before it merged | `cut`: move it to a scope note in the epic of the campaign |
| More than one adversarial review round of the same change | `cut`: close the findings that hold and move on |
| Commits that only record (ticks, notes, answers to reviews) after the last delivery commit | `cut` to the next delivery task |
| Open tasks that write code for a change whose requirements are reviewed, and no delivery commit | `cut`: name that task |
| The branch changes a change, a file or a capability that the approved plan does not name | `ask` |
| A port change that adds a capability that `PORTING.md` does not list, or changes the pin | `ask` |
| A turn that is about to end while CI, a review or a merge runs, and a task can start | `continue` with that task |
| No task can start without a merge or a decision of the owner | `ask`, or end the turn and name the blocker of each remaining task |
| In budget, and the next step is in the plan | `continue` |

## Verdict

Give exactly one verdict:

| Verdict | When | It names |
| --- | --- | --- |
| `continue` | The work is in budget, and its next step is in the plan | The next task |
| `cut` | A budget is exceeded, or the next step adds requirement work while a delivery task can start | The smaller next step, and the requirement work that waits |
| `ask` | The work is outside the approved plan, or no step can start without a decision of the owner | One question for the owner |

```text
Checkpoint: <requirements written | review corrected | pull request | end of an unattended turn>
Verdict: <continue | cut | ask>
Next step: <task, or the smaller step>
Waits: <requirement work or review that waits, or none>
Question: <one question for the owner, only for ask>
Facts: <the facts that decide the verdict, and the plan item>
```

The agent that does the work records the verdict in the bead of the change or the epic of the
campaign (`bd comments add <id> "..."`), follows it, and does not argue with it in the same turn.
When it thinks that the verdict is wrong, it records why in the bead.

## Limits

- The delivery manager changes no file, does not push, and does not write to the tracker. The caller
  records the verdict.
- The facts are only committed work. A pull request that waits for a merge is not in them; read the
  plan for it.
- The budgets are estimates from one Mission Control campaign. Record each verdict and whether the
  agent followed it, so a later change can set better budgets.
