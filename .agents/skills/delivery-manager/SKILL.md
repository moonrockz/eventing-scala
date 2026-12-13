---
name: delivery-manager
description: Watch a change or campaign at each delivery checkpoint and keep the work converging on delivered files. Runs the delivery-convergence check, compares the facts with the approved plan, and gives one verdict (continue, cut the scope, or ask the owner one question). Use after the requirements of a change are written, after review corrections, before a pull request opens, and before an agent that works without a user ends its turn. Does not edit files.
---

# Delivery manager

Use this skill to find out, from facts, if the work moves toward delivery: code,
tests, guidance and scripts that land on the target branch (usually `main`). An
agent that works alone can spend hours on requirements, reviews and records, and
not know that it is off track. So this skill starts from a fixed checkpoint and
a measured fact, not from the judgment of the agent that does the work.

This file is the one method for every agent tool. Per-tool `delivery-manager`
agents and skill wrappers only point here. Change the method here, not in a
wrapper. The rules of the delivery flows stay in `SOFTWARE_FACTORY.md`; this
skill applies them.

## Delivery checkpoints

The agent that does the work runs the `delivery-manager` agent, with a new
context, at each of these checkpoints, and follows its verdict before its next
step:

| Checkpoint | When |
| --- | --- |
| Requirements written | After the agent writes the proposal, specs, design and tasks of a change |
| Review corrected | After the agent corrects a change for an adversarial review or a code review |
| Pull request | Before the agent opens a pull request. In the CI-optimized campaign flow, this includes the final pull request, on the integration branch |
| End of an unattended turn | Before an agent that works without a user ends its turn |

A run without a user and each campaign use this skill from the first task. When
no tool runs the agent for you, run the method below yourself in a new context,
for example in a subagent, and do not give it your argument for the work.

## Input of the run

Give the delivery manager the work, not the argument for the work:

- the folder of the branch or worktree of the work, with the base fetched
  (`git fetch origin`). The caller fetches, because the delivery manager
  changes no file, and an old base counts the commits of `main` that the
  branch merged after it;
- the base reference: `origin/main` for the standard flow. In a campaign, the
  base of a working branch is the integration branch of its campaign or wave.
  In the CI-optimized campaign flow, the base of the integration branch is the
  target branch, for example `origin/main`. The flow is in
  [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md#delivery-checks);
- the approved plan: the issue of the change or of the campaign, with the wave
  plan and the decisions of the owner;
- the checkpoint, and whether a user is available.

## Method

1. Read `AGENTS.md` and `.agents/factory/local.md` (when present) to see whether
   the repository defines a local command override for `factory converge`.
2. Check that the base is fetched: `git log -1 --format=%cr <base>`. When the
   caller did not fetch, say so in the verdict, and do not fetch yourself.
3. Run the check from the folder of the work:

   ```shell
   mission-control-tools factory converge --base <base>
   ```

   If `.agents/factory/local.md` specifies a repository source-run equivalent,
   use that command instead. The command requires `mission-control-tools` later
   than 0.2.0 and reads only Git, so it works in any repository regardless of
   language.

   Add `--max-lines <n>` or `--max-commits <n>` only when the plan or the flow
   gives other budgets. For the bases and the budget of the requirements wave
   of a CI-optimized campaign, see
   [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md#delivery-checks). Add
   `--json` to get the same facts as one JSON line. Exit code 0 means in
   budget, 1 means a budget is exceeded or Git failed, and 2 means a usage
   error. Read the output: a report with a `budget exceeded` line is a fact
   for the verdict. An error of Git with no report is a fault of the input.
   Correct the base or the folder and run again, and do not give a verdict
   from it.
4. Read the plan: the issue, the wave plan, and the `tasks.md` file of each
   change in the report. Read `git log --oneline <base>..HEAD` for the kind of
   each commit.
5. Compare the facts with the plan, with the signals in
   [references/signals.md](references/signals.md).
6. Give one verdict in the form below.

## Verdict

Give exactly one verdict:

| Verdict | When | It names |
| --- | --- | --- |
| `continue` | The work is in budget, and its next step is in the plan | The next task |
| `cut` | A budget is exceeded, or the next step adds requirement work while a delivery task can start | The smaller next step, usually an open task that writes code or guidance for a change whose requirements are reviewed, and the requirement work that waits until that step is done |
| `ask` | The work is outside the approved plan, or no step can start without a decision of the owner | One question for the owner |

Report it in this form:

```text
Checkpoint: <requirements written | review corrected | pull request | end of an unattended turn>
Verdict: <continue | cut | ask>
Next step: <task, or the smaller step>
Waits: <requirement work or review that waits, or none>
Question: <one question for the owner, only for ask>
Facts: <the lines of the report that decide the verdict, and the plan item>
```

The agent that does the work records the verdict in the issue of the change or
of the campaign, follows it, and does not argue with it in the same turn. When it
thinks that the verdict is wrong, it records why in the issue, and the trial of
the check uses that record.

## Work during a wait

The wait rule is in
[SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md#work-during-a-wait), for each
delivery flow. A verdict at the checkpoint "end of an unattended turn" applies it:
when a task can start, the verdict is `continue` with that task.

## Limits

- The delivery manager changes no file, does not push, and does not write to
  the tracker. The caller records the verdict.
- The check sees only committed work, and not the situation ledger or GitHub.
  A pull request that waits for a merge is not in its report; read the plan
  for it.
- The budgets are estimates until a trial gives evidence. Run
  `mission-control-tools factory help` for command options, and check
  `.agents/factory/local.md` for any repository-specific trial notes.
