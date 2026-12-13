# Non-Negotiable Testing Invariants

These rules apply in **every** verification mode (`Strict`, `Focused`, `Rapid Prototyping`, and any future mode). Never relax them for speed or convenience. Resolve concrete commands through `.agents/factory/profile.md` and optional `.agents/factory/local.md`.

## 1. Real behavioral correctness

- Verify observable behavior with the repository's assertion library (see `.agents/factory/profile.md`).
- Group related independent assertions with soft/multi-assertion helpers where supported so one failure does not hide other failures. Keep prerequisite assertions outside the soft-assertion group when later assertions depend on their results.
- Verify that every filtered or scoped test command actually executes tests: zero executed tests is never passing evidence.
- Never weaken, delete, skip, comment out, or fake an assertion to make a failing test pass.
- Never ship or declare done a feature with known broken behavior or failing assertions.

## 2. Clean compilation and zero warnings

- Every touched package or module MUST compile cleanly with warnings denied using the `type-check` command in `.agents/factory/profile.md`.
- Never add a compiler warning suppression without a comment that states the reason and the condition to remove it. Keep any suppression as narrow as possible.

## 3. Adherence to coding standards

- Follow `CODING_STANDARDS.md` (when present) and `.agents/factory/profile.md` in both production code and test code:
  - Functional core / imperative shell.
  - Domain Modeling Made Functional (no primitive obsession; parse, do not validate; smart constructors; discriminated unions and typestate; immutable value graphs; separation of wire/persistence DTOs from core business types).
  - Follow the repository's task-script and automation conventions in `.agents/factory/profile.md` and `.agents/factory/local.md`.

## 4. Formatting before commit

- Run the `format` command in `.agents/factory/profile.md` before you commit code.
- Never bypass the `format-check` gate or leave unformatted source or build files in a commit.

## 5. Security and test isolation

- Never write tokens, secrets, cookies, or view keys into test traces, videos, screenshots, fixtures, or committed logs.
- Keep secret redaction and artifact-capture restrictions intact in test harnesses (see `.agents/factory/local.md` for repository-specific harness rules).
- Keep test state isolated per test or scenario:
  - In acceptance and behavior tests, keep all mutable state inside each scenario's isolated context or `World`.
  - In integration, process-launch, and browser tests, give each scenario its own temporary directory, isolated environment, and free port, and stop any started server on cleanup.

## 6. Explicit mode signaling and graduation

- `Strict` is always the default mode.
- Enter `Focused` or `Rapid Prototyping` only on an explicit user signal. Agents must never silently downgrade the verification level on their own.
- When working in `Focused` or `Rapid Prototyping` mode, explicitly list the selected capability set or slice, the checks you ran, and every check you deferred.
- Graduate back to `Strict` mode before pushing to a pull request, merging, or ticking an OpenSpec task complete.

### Campaign flow exception

`SOFTWARE_FACTORY.md` has two campaign flows. Each has one exception to the graduation rule above, and no exception to a different invariant in this file. This subsection is the exception of the campaign flow with landing waves. The next subsection is the exception of the CI-optimized campaign flow.

The campaign flow with landing waves delivers a group of changes through one integration branch for each landing wave.

- The yes of the user to the question at the start of a campaign is the explicit signal for `Focused` or `Rapid Prototyping` mode on the working branches of that campaign. In `Focused` mode, the capability set of a working branch is the capabilities of its change.
- A merge of a working branch into the integration branch of its landing wave is not the merge that needs `Strict`. The working branch can merge with the checks of its mode, when its change is complete and reviewed, and you reported each deferred check.
- The integration branch graduates to `Strict` mode before its pull request opens, and again before each later push to that pull request. It passes the pre-push and pre-PR gate of `.agents/skills/test-director/references/strict-mode.md`. No deferred check of a working branch stays open after that.
- Tick an OpenSpec task complete only after the integration branch that has its code passes `Strict`.
- A push of a working branch to a remote still runs the repository's pre-push hook (the `wave-gate` command in `.agents/factory/profile.md`). The exception does not change the hook.
- Without a yes to this flow, this exception does not apply.

### CI-optimized campaign flow exception

The CI-optimized campaign flow of `SOFTWARE_FACTORY.md` integrates a group of changes on one integration branch in squash waves, without pull requests, and delivers them in one final pull request. A squash wave is one squash commit on the integration branch.

- The yes of the user to this flow at the start of a campaign is the explicit signal for `Focused` mode on the working branches of that campaign. The capability set of a working branch is the capabilities of its change.
- A squash wave is not the merge that needs `Strict`. Its gate is the `wave-gate` command in `.agents/factory/profile.md` on the integration branch with the wave, on the platform that runs the work. A run on a different platform is optional, unless the user asks for strict checks on each system. Record the platform and the commit of each run: the gate report goes into the body of the squash commit and the comment on the issue of the campaign.
- The integration branch graduates to `Strict` mode before the final pull request opens, and again before each later push to that pull request, for example a squash wave that corrects a failed CI job. It passes the pre-push and pre-PR gate of `.agents/skills/test-director/references/strict-mode.md`. No deferred check of a working branch stays open after that.
- The archive wave comes after the `Strict` gate and changes only `openspec/`. It needs no second `Strict` run, but it passes OpenSpec validation (`validate` role / `openspec validate --all --strict`).
- Tick an OpenSpec task complete only after the integration branch passes `Strict`. The ticks go into the first push of the final pull request, and no squash wave before it has a tick.
- A push of a working branch to a remote still runs the repository's pre-push hook. The exception does not change the hook.
- Without a yes to this flow, this exception does not apply.

### Spike flow exception

The spike flow of `SOFTWARE_FACTORY.md` runs a time-limited investigation on a `spike/<name>` branch that is never merged and opens no pull request.

- Because a spike branch is never merged and opens no pull request, it skips writing or running tests and skips the `Strict` gate.
- Invariants 2, 4 and 5 still apply: every commit must compile cleanly without warnings, pass the repository's pre-commit hook (using the `format-check` and `type-check` roles from `.agents/factory/profile.md`, never `--no-verify`), and keep secret-handling rules intact (no tokens, secrets, cookies or view keys in code, screenshots or findings).
- Without owner approval of the spike plan and time limit, this exception does not apply. A spike branch must never be merged into `main` or an integration branch.

Without a yes to a campaign flow or an approved spike, each merge needs `Strict`.

## 7. CI and scarce-runner hygiene

- Keep OS-agnostic unit, property-law, and acceptance tests on Linux. Reserve scarce macOS and Windows runners strictly for behavior that depends on the operating system (processes, paths/symlinks, native toolchains, packaging, or platform-specific harnesses).
- Follow any repository runner-budget checks, smoke-test scopes, and minimal CI opt-in label rules documented in `.agents/factory/local.md`. Never bypass or weaken a CI runner-budget check.
