# Rapid Prototyping Mode (Opt-In Fast Inner Loop)

`Rapid Prototyping` mode minimizes feedback time while you explore an idea, validate a design hypothesis, or iterate on one vertical slice.

All rules in `.agents/skills/test-director/references/non-negotiables.md` still apply. Resolve each command role through `.agents/factory/profile.md` and check `.agents/factory/local.md` (when present) for repository-specific inner-loop shortcuts.

## Entry rule (explicit user signal only)

Enter `Rapid Prototyping` mode **only** when the user explicitly requests it, for example:
- "rapid prototyping"
- "fast inner loop"
- "prototype quickly"
- "spike this first"
- "skip the full test matrix for now"

Never infer this mode from urgency, task size, or time pressure. If the user has not explicitly asked for `Rapid Prototyping`, remain in `Strict` mode.

In the campaign flow with landing waves of `SOFTWARE_FACTORY.md`, the yes of the user to the question at the start of the campaign is this signal for the working branches of the campaign. See the campaign flow exception in section 6 of `.agents/skills/test-director/references/non-negotiables.md`.

## Mandatory disclosure

In every status update or handoff while in `Rapid Prototyping` mode, state:
1. **Active mode:** `Rapid Prototyping`
2. **Checks run:** Exact commands, packages or modules, targets, and filters executed
3. **Checks deferred:** Every check skipped during the inner loop that must run before graduation

## Thin-slice inner-loop rules

### 1. Test one thin vertical slice

- Focus on the single touched package, module, or feature path that proves or disproves the current hypothesis.
- Prefer fast feedback (seconds) so you can inspect results and adjust immediately.

### 2. Run one target only

- Run only the single fast target that matches the slice (see `Targets and build rules` in `.agents/factory/profile.md`) instead of every cross-compilation target.
- Defer secondary targets until graduation.

### 3. Use scoped and filtered commands

- Compile-check only the touched package or module with warnings denied using the `type-check` command in `.agents/factory/profile.md`.
- Run only the touched tests using the `filtered-tests` command in `.agents/factory/profile.md`. Always confirm the filter executed at least one test.
- Follow any single-package vs. sub-package discovery rules in `.agents/factory/profile.md`.
- Skip full workspace sweeps (`full-check`) during the inner loop.

### 4. Interactive UI, browser, and secondary-matrix prototyping

- Verify pure state transitions first with unit tests before launching a real browser or external harness.
- When you need real browser or integration verification during prototyping, use the narrowed single-browser or single-SDK loop documented in `.agents/factory/local.md`, and defer full cross-browser, secondary-platform, and multi-target law matrices until graduation.

### 5. Keep test depth proportionate while prototyping

- Start with focused unit, state, or slice tests that verify real behavior and prove or disprove the hypothesis fast.
- Do not write fake or placeholder assertions.
- Expand to full smart-constructor boundary matrices, property-based laws, acceptance scenarios, and multi-target coverage when graduating to `Strict` mode.

## Graduation checklist (`Rapid Prototyping` -> `Strict`)

Complete every applicable item before pushing to a pull request, merging, or ticking an OpenSpec task complete. In the campaign flow with landing waves, the integration branch of the landing wave completes this checklist, and a merge of a working branch into it is not such a merge (section 6 of `non-negotiables.md`).

- [ ] Expand prototype tests to cover both sides of every smart-constructor limit.
- [ ] Add or update property-based laws (valid-by-construction generators, validity-preserving shrinkers, explicit seeds, case counts, size limits) and acceptance scenarios where required.
- [ ] Pass the [Strict pre-push and pre-PR gate](strict-mode.md#pre-push-and-pre-pr-gate), including its conditional checks and review of the full diff.
- [ ] State explicitly in your report that verification has graduated to `Strict` mode with no deferred checks remaining.
