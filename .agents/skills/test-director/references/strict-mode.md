# Strict Mode (Default)

`Strict` mode is the default verification standard. Use it for all production changes, pre-push verification, pull requests, CI parity, and releases.

All rules in `.agents/skills/test-director/references/non-negotiables.md` apply here. Resolve each command role through `.agents/factory/profile.md`, and check `.agents/factory/local.md` (when present) for repository-specific suites, generated-file tasks, and scarce-runner rules. When `.agents/factory/local.md` maps a role or rule differently from `.agents/factory/profile.md`, `local.md` wins.

## Required test layers

### 1. Package unit and smart-constructor boundary tests

- Keep focused unit and regression tests beside each production package or module (following the layout in `.agents/factory/profile.md`).
- Test every smart-constructor rule with boundary values on **both sides** of each limit (valid minimum, valid maximum, just below minimum, just above maximum, empty/whitespace, invalid characters or formats).
- Group related independent assertions with soft/multi-assertion helpers where supported, keeping prerequisite checks outside the group.
- When you fix a bug found by a law test or user report, keep a focused regression test for the discovered counterexample.

### 2. Property-based laws

- Add or update property-based laws for domain types, state transitions, parsers, codecs, and pure models using the property testing framework in `.agents/factory/profile.md`.
- Generate valid domain inputs by construction, provide shrinkers that preserve validity, and declare explicit seeds, case counts, and size limits so failures reproduce across machines and targets.
- Verify law suites on all targets required by `.agents/factory/profile.md` unless a module explicitly documents its target restriction.

### 3. Acceptance tests

- Write behavioral scenarios in the repository's acceptance suite (`acceptance-tests` role in `.agents/factory/profile.md`).
- Test through public APIs only and verify observable outcomes, not private internals.
- Keep all scenario state isolated per test or `World`.

### 4. Repository conditional suites and validators

Check `.agents/factory/local.md` (when present) for additional conditional suites required when relevant areas change, such as:

- real-process CLI launch or end-to-end suites;
- cross-browser E2E and browser-storage conformance suites;
- external SDK, oracle, or guest-kit conformance matrices;
- standalone task-script tests and documentation-site tests;
- OpenSpec validation (`validate` role / `openspec validate --all --strict`) whenever `openspec/` changes;
- local cross-platform runs on your host OS when changing shell code, scripts, generators, or test harnesses (record which systems ran them).

### 5. Declared contracts and formal proofs

- When a change defines an API contract or pure invariant that uses compiler-checked declarations or formal proofs, run the additional checks in [Compiler contracts and formal proofs](contracts-and-proofs.md) using the `contracts-and-proofs` role in `.agents/factory/profile.md`. Include affected dependency contracts. These checks supplement the gate below.

## Pre-push and pre-PR gate

Before pushing to a pull request, merging, or ticking tasks complete in `openspec/changes/<name>/tasks.md`, run and pass the steps below.

In the campaign flow with landing waves of `SOFTWARE_FACTORY.md`, this gate applies to the integration branch of a landing wave, before its pull request opens and before each later push to that pull request. A merge of a working branch into the integration branch does not need this gate. See the campaign flow exception in section 6 of `.agents/skills/test-director/references/non-negotiables.md`.

In the CI-optimized campaign flow of `SOFTWARE_FACTORY.md`, this gate applies to the integration branch before the final pull request opens and before each later push to that pull request. A squash wave does not need this gate: its gate is the `wave-gate` command in `.agents/factory/profile.md` on the platform that runs the work. Tick the tasks after this gate, in the first push of the final pull request. See the CI-optimized campaign flow exception in section 6 of `.agents/skills/test-director/references/non-negotiables.md`.

1. **Refresh any generated assets or bundles** required by `.agents/factory/local.md` (when their inputs changed).
2. **Format code** using the `format` command in `.agents/factory/profile.md`.
3. **Run the repository's single full local gate** using the `full-check` command in `.agents/factory/profile.md`.
   Do not run `lint` and `validate` separately as preliminary steps in the same uninterrupted gate. If a check fails or its relevant inputs change, correct the fault and rerun the affected checks. Record which checks passed for the resulting revision; an incomplete or failed run does not pass this gate. Existing git hooks and the repository's CI merge gate still apply.
4. **Run applicable conditional suites** from `.agents/factory/local.md` (such as cross-browser E2E, task-script tests, docs-site tests, or local cross-platform checks when touching shell, scripts, generators, or harnesses) and record the systems that ran them.
5. **Review the diff** against `.agents/skills/code-review/SKILL.md`, `.agents/factory/profile.md`, and `.agents/factory/local.md`.
6. **Apply minimal CI opt-in selectors for OS-specific changes:** When CI defaults to Linux-only and the PR touches OS-specific behavior, run local cross-platform checks and apply only the minimal matching opt-in label or selector documented in `.agents/factory/local.md` rather than skipping cross-platform checks or over-requesting scarce runners.
7. **CI note:** Push a tick in `openspec/changes/<name>/tasks.md` only after the code checks pass, so a new push does not cancel an in-flight CI run.
