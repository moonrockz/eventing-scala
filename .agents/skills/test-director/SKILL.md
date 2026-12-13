---
name: test-director
description: Directs testing strategy, verification mode selection, and test execution discipline. Enforces Strict mode by default, permits opt-in Focused (selected capability set) or Rapid Prototyping (fast inner loop) modes only on explicit user signal, and routes invariants, mode playbooks, and contract/proof guidance to on-demand reference files alongside `.agents/factory/profile.md` and optional `.agents/factory/local.md`.
---

# Test Director (`test-director`)

This skill is the single source of truth for testing strategy, verification mode selection, and test execution discipline. Per-tool `test-director` agent definitions and skill wrappers only point here. Change method rules only under `.agents/skills/test-director/`.

Core files name commands only by **role** (for example, `format`, `type-check`, `unit-tests`, `filtered-tests`, `property-laws`, `acceptance-tests`, `full-check`, `wave-gate`). Always read `.agents/factory/profile.md` for language command mappings, target rules, and suite invariants, and read `.agents/factory/local.md` (when present) for repository-specific test catalogs, multi-suite gates, and CI rules. When `.agents/factory/local.md` maps a role or rule differently from `.agents/factory/profile.md`, `local.md` wins.

## Verification modes

The factory uses three testing modes:

| Mode | Activation | Scope | Full integration & E2E |
| --- | --- | --- | --- |
| **`Strict`** | **Default** (always active unless user opts out) | Whole workspace, all required targets, laws, acceptance, lint, validate | Required: run the repository's `full-check` command plus any conditional checks and local cross-platform checks named in `.agents/factory/profile.md` and `.agents/factory/local.md` |
| **`Focused`** | **Opt-in** on explicit user signal + capability set | Full unit, boundary, multi-target law, and in-process acceptance rigor for the selected capability set | Deferred until graduation |
| **`Rapid Prototyping`** | **Opt-in** on explicit user signal | Fast inner loop on one thin vertical slice, single target, filtered tests | Deferred until graduation |

- Never silently downgrade from `Strict` to `Focused` or `Rapid Prototyping`.
- Every task that uses `Focused` or `Rapid Prototyping` MUST graduate back to `Strict` mode before you push to a pull request, merge, or tick an OpenSpec task complete.
- Each campaign flow of `SOFTWARE_FACTORY.md` has one exception. In the campaign flow with landing waves, a merge of a working branch into the integration branch of its landing wave is not the merge that needs `Strict`; the integration branch graduates before its pull request opens and before each later push. In the CI-optimized campaign flow, a squash wave is not the merge that needs `Strict`; the integration branch graduates before the final pull request opens and before each later push. The rules are in section 6 of `.agents/skills/test-director/references/non-negotiables.md`.

## Progressive disclosure map

Keep context focused by reading only the reference files your task needs:

| When your task involves | Read |
| --- | --- |
| Language command roles, targets, build rules, and suite invariants | `.agents/factory/profile.md` |
| Repository-specific test catalog, extra multi-suite gates, and scarce-runner rules (when present) | `.agents/factory/local.md` |
| Invariants that apply in every mode (correctness, warnings denied, security, isolation, graduation) | `.agents/skills/test-director/references/non-negotiables.md` |
| Verification on the working branches and on the integration branch of a campaign | Section 6 of `.agents/skills/test-director/references/non-negotiables.md`, and `SOFTWARE_FACTORY.md` |
| Default Strict mode requirements, multi-target laws, acceptance, and pre-PR gates | `.agents/skills/test-director/references/strict-mode.md` |
| Opt-in Focused mode for a selected capability set (full unit/boundary/law/in-process rigor, no full integration or E2E) | `.agents/skills/test-director/references/focused-mode.md` |
| Opt-in Rapid Prototyping thin-slice rules, single-target loops, and graduation checklist | `.agents/skills/test-director/references/rapid-prototyping-mode.md` |
| Selecting compiler-checked interface contracts or formal proofs for pure invariants, or verifying changes that use them | `.agents/skills/test-director/references/contracts-and-proofs.md` |
| Coding standards, domain modeling, and testing conventions | `CODING_STANDARDS.md` (when present) |
| Repository workflow, generated assets, CI scope, and pre-push checks | `AGENTS.md` |
| Pre-PR code review checklist | `.agents/skills/code-review/SKILL.md` |

## Testing workflow

1. **Read the profile and local rules.** Read `.agents/factory/profile.md` and `.agents/factory/local.md` (when present) to resolve command roles and repository suites.
2. **Select the mode explicitly.** Start in `Strict` mode. Switch to `Focused` or `Rapid Prototyping` only when the user explicitly requests it.
3. **Enforce non-negotiables in every mode.** Read `.agents/skills/test-director/references/non-negotiables.md`. Never weaken assertions, ignore warnings, accept zero-test runs as passing evidence, leak secrets, or skip formatting on commits.
4. **Run checks that match the active mode.**
   - In `Strict` mode, follow `.agents/skills/test-director/references/strict-mode.md`.
   - In `Focused` mode, follow `.agents/skills/test-director/references/focused-mode.md`.
   - In `Rapid Prototyping` mode, follow `.agents/skills/test-director/references/rapid-prototyping-mode.md`.
5. **Report scope and deferred checks honestly.** Whenever you run narrowed checks in `Focused` or `Rapid Prototyping` mode, state the active mode, the selected capability set or slice, the exact commands you ran, and every check deferred until graduation.
6. **Graduate before shipping.** Complete the mode's Graduation Checklist (`focused-mode.md` or `rapid-prototyping-mode.md`) and pass the full `Strict` gates before pushing to a pull request, merging, or ticking tasks in `openspec/changes/<name>/tasks.md`. In a campaign flow, the integration branch graduates as section 6 of `non-negotiables.md` specifies.
