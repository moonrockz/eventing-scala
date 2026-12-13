# Focused Mode (Opt-In Selected Capability Set)

`Focused` mode is the intermediate verification mode between `Rapid Prototyping` and `Strict`. Use it when you are implementing, refactoring, or hardening a **selected capability set** and want full unit, boundary, law, and in-process acceptance rigor for that capability set **without** running full cross-system integration or end-to-end (E2E) test suites.

All rules in `.agents/skills/test-director/references/non-negotiables.md` still apply. Resolve each command role through `.agents/factory/profile.md` and check `.agents/factory/local.md` (when present) for repository capability scopes.

## Entry rule (explicit user signal + named capability set)

Enter `Focused` mode **only** when the user explicitly requests it and identifies (or confirms) the capability set in scope, for example:
- "focused mode on `<capability>`"
- "use focused capability testing for `<area>`"
- "test only `<capability>` and skip full integration and E2E for now"
- "intermediate mode for `<packages/suites>`"

Never infer this mode silently. If the user has not explicitly asked for `Focused` (or `Rapid Prototyping`), remain in `Strict` mode.

In each campaign flow of `SOFTWARE_FACTORY.md`, the CI-optimized campaign flow and the campaign flow with landing waves, the yes of the user to the question at the start of the campaign is this signal for the working branches of the campaign. The capability set of a working branch is the capabilities of its change. See the exception of each flow in section 6 of `.agents/skills/test-director/references/non-negotiables.md`.

## Mandatory disclosure

In every status update or handoff while in `Focused` mode, state:
1. **Active mode:** `Focused`
2. **Selected capability set:** Exact packages, modules, law suites, and in-process acceptance suites in scope
3. **Checks run:** Exact commands and targets executed
4. **Checks deferred:** Every full integration, E2E, cross-browser, and out-of-scope workspace check deferred until graduation to `Strict`

## Required verification within the selected capability set

Unlike `Rapid Prototyping`, `Focused` mode does **not** cut corners on domain rigor inside the selected capability set:

### 1. Clean compilation with warnings denied across the capability set

- Run the `type-check` command from `.agents/factory/profile.md` on every package or module in the selected capability set across its supported targets.

### 2. Full unit and smart-constructor boundary tests

- Run the full `unit-tests` command from `.agents/factory/profile.md` for every package or module in the selected capability set (no filtered cherry-picking once a slice stabilizes).
- Test every smart-constructor rule on **both sides** of each limit and keep regression tests for discovered bugs.
- Group related independent assertions with soft/multi-assertion helpers where supported, keeping prerequisites outside the group.

### 3. Property-based laws for the selected capability set

- Add or update property-based laws for the capability (valid-by-construction generators, validity-preserving shrinkers, explicit seeds, case counts, and size limits).
- Run the capability's `property-laws` command across **all of its supported targets** from `.agents/factory/profile.md` so cross-target issues are caught before graduation.

### 4. In-process package acceptance tests for the selected capability set

- Run the capability's in-process `acceptance-tests` suite from `.agents/factory/profile.md` on its supported targets.
- Exercise public APIs only and keep scenario state isolated in each test or `World`.

### 5. Scoped local validators when relevant

- If OpenSpec artifacts in the capability changed, run OpenSpec validation (`openspec validate --all --strict` and any repo OpenSpec validator in `.agents/factory/local.md`).
- If generated assets, bundles, or task scripts are part of the selected capability, run their scoped regeneration and validation checks from `.agents/factory/profile.md` and `.agents/factory/local.md`.

## Explicitly deferred checks (outside `Focused` scope)

`Focused` mode intentionally defers heavy cross-system integration, E2E, and unrelated workspace gates until graduation (see `.agents/factory/local.md` for repository-specific suite names):
- Real-process CLI launch E2E suites
- Cross-browser E2E and browser-storage/SDK suites
- External cross-SDK or oracle matrices (unless that matrix is itself the selected capability)
- Docs site E2E (unless the docs site is the selected capability)
- Unrelated workspace modules and the full workspace `full-check` gate

## Graduation checklist (`Focused` -> `Strict`)

Because unit, boundary, law, and in-process acceptance rigor for the selected capability is already in place, graduating from `Focused` to `Strict` focuses on full integration, E2E, and workspace-wide parity before pushing to a pull request, merging, or ticking an OpenSpec task complete. In a campaign flow, the integration branch completes this checklist, and a merge or squash wave of a working branch is governed by section 6 of `non-negotiables.md`.

- [ ] Pass the [Strict pre-push and pre-PR gate](strict-mode.md#pre-push-and-pre-pr-gate), including its conditional checks and review of the full diff.
- [ ] State explicitly in your report that verification has graduated to `Strict` mode with no deferred checks remaining.
