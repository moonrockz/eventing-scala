# Software factory

This repository adopts the Mission Control software factory. Copy this template to `SOFTWARE_FACTORY.md` at the repository root and customize it for your project; `mission-control-tools factory install` manages `.agents/factory/SOFTWARE_FACTORY.template.md` and leaves your `SOFTWARE_FACTORY.md` unlocked.

## Parts

| Part | What it does | Where |
| --- | --- | --- |
| Entry guidance | Tells an agent which file to read for a task | `AGENTS.md` |
| Coding standards | The rules for architecture, domain types, tests, and platforms | `CODING_STANDARDS.md` (or your project standards file) |
| Language profile | Maps command roles, targets, suites, and language review rules | `.agents/factory/profile.md` |
| Local factory rules | Optional repository-specific suites, CI rules, and overrides | `.agents/factory/local.md` |
| Domain language | The terms of the product and delivery model | `.mission-control/dictionary/` (`mission-control dictionary show`) |
| Skills | The shared method for each kind of work | `.agents/skills/<name>/SKILL.md` and selected tool wrappers |
| Requirements and designs | Committed specs and active change proposals | `openspec/` |
| Working documents | Uncommitted scratch specs, plans, and outputs | `.dev/` |
| Tasks and checks | Repeatable local and CI verification commands | `.config/mise/config.toml` and `.github/workflows/` |

## Stages of a change

| Stage | Skill or command |
| --- | --- |
| Explore the problem | `openspec-explore` |
| Write the proposal, design, specs, and tasks | `openspec-propose` |
| Try to prove the proposal wrong | `adversarial-review` |
| Build and test | `openspec-apply-change`, `test-director` |
| Compare the diff with the standards | `code-review` |
| Land the change on the target branch | Pull request and CI gate |
| Move requirements into main specs | `openspec-archive-change` |
| Keep work converging on delivery | `delivery-manager` |

### Delivery checkpoints

Run the `delivery-manager` skill in a new context at each checkpoint and follow its verdict before the next step:

- after writing the proposal, specs, design, and tasks of a change;
- after correcting a change for an adversarial review or a code review;
- before opening a pull request (including the final pull request of a campaign);
- before an agent working without a user ends its turn.

## Delivery flows

A delivery flow is the path of work from a branch to the target branch (usually `main`).

| Flow | Use it for |
| --- | --- |
| [Standard flow](#standard-flow) | A single change, a fix, and work outside a campaign. Default |
| [CI-optimized campaign flow](#ci-optimized-campaign-flow) | A campaign of related changes delivered in squash waves and one final pull request |
| [Campaign flow with landing waves](#campaign-flow-with-landing-waves) | A campaign that needs an early landing on `main` or whose diff is too large for one review |

### Work during a wait

This rule applies to each delivery flow:

- While a step waits for CI, a review, or a merge, start the next task that does not depend on that step.
- An agent working without a user ends its turn only when no task can start, and names the blocker for each remaining task.
- Before an agent without a user ends its turn, it runs the `delivery-manager` checkpoint.

### Standard flow

One change has one branch and one pull request. Pass the `Strict` pre-push and pre-PR gate (see `.agents/skills/test-director/references/strict-mode.md` and `.agents/factory/profile.md`) before pushing to a pull request, merging, or ticking tasks in `openspec/changes/<name>/tasks.md`.

### Campaign flow with landing waves

A campaign flow with landing waves groups related changes into landing waves, each delivered through one integration pull request:

- Working branches may use `Focused` or `Rapid Prototyping` mode after the owner approves the campaign flow, and merge into the wave's integration branch once reviewed.
- The wave's integration branch graduates to `Strict` mode before its pull request opens and before each later push.
- Tick tasks in `tasks.md` after the integration branch passes `Strict`.

### CI-optimized campaign flow

The CI-optimized campaign flow integrates related changes on one integration branch (`campaign/<name>/integration`) in squash waves without intermediate pull requests, and delivers them in one final pull request:

1. **Requirements wave:** OpenSpec proposals, designs, delta specs, and tasks. Run the adversarial review of each change before its first code task.
2. **Change squash waves:** One squash commit per reviewed change, gated locally by the `wave-gate` command in `.agents/factory/profile.md`.
3. **Strict gate and archive wave:** Pass the `Strict` gate on the integration branch, then tick tasks and archive completed changes in one archive wave before opening the final pull request.

#### Delivery checks

- Run `mission-control-tools factory converge --base <base>` at each delivery checkpoint.
- For a working branch, `<base>` is the integration branch (`campaign/<name>/integration`); for the integration branch, `<base>` is the target branch (`origin/main`).
- For a requirements wave containing multiple changes, scale the line budget (`--max-lines <n>`) to 2,000 lines per change in the wave.
- Run the `delivery-manager` checkpoint on the integration branch before opening the final pull request.

## Execution environments

Keep checks runnable locally through the commands mapped in `.agents/factory/profile.md` and `.agents/factory/local.md` (when `.agents/factory/local.md` maps a role or rule differently from `.agents/factory/profile.md`, `local.md` wins) so contributors and agents can reproduce CI locally. Keep OS-agnostic tests on your primary Linux runner and reserve scarce platform runners for OS-dependent behavior.

## Differences from upstream

Record every intentional difference between this repository and Mission Control's upstream `SOFTWARE_FACTORY.md` here:

| Area | Upstream default | This repository | Reason |
| --- | --- | --- | --- |
| Language profile | `moonbit` | `<your-profile>` | Primary language and build tool of this repository |
| Local overrides | `.agents/factory/local.md` | `<summarize or none>` | Repository-specific suites and CI rules |
| Delivery flow | Standard flow | `<standard or campaign>` | Team workflow preference |
