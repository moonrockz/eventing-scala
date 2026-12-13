---
name: mission-control
description: Use when you work in a repository that uses Mission Control for commands, language-neutral factory skills, language profiles, port parity checks, project data dictionary, factory ledger, and OpenSpec setup.
---

# Mission Control

This skill is the entry guide for an AI agent in a consumer repository that uses Mission Control. It lists the portable CLI commands, managed factory files, language profiles, domain dictionary workflow, OpenSpec setup, factory flow links, and ledger workflow. It points to source files instead of copying their rules.

## Read first

Read the repository's own `AGENTS.md`, `.agents/factory/profile.md`, and `.agents/factory/local.md` (when present) first, then read this skill.

The repository's own `AGENTS.md` and local rule files always have priority over this skill. When `.agents/factory/local.md` maps a role or rule differently from `.agents/factory/profile.md`, `local.md` wins. Put every local rule of this repository in a local file (such as `AGENTS.md`, `.agents/factory/local.md`, or `SOFTWARE_FACTORY.md`), not in a managed file, because `mission-control-tools factory install` refuses a local edit of a managed file.

## Release

This skill is from `mission-control-tools` 0.5.0.

Verify the installed binary and managed bundle files with these commands:

```shell
mission-control-tools version
mission-control-tools factory check --bundle
```

If the main `mission-control` CLI in this repository is a different version, run `mission-control --help` to see its exact commands (`mission-control dictionary` requires `mission-control` `>= 0.15.0`).

## Commands

Run `mission-control-tools help`, `mission-control-tools factory help`, `mission-control-tools port help`, or `mission-control --help` for full options and usage.

| Command | When to use it |
| --- | --- |
| `mission-control-tools help` | List the top-level commands of `mission-control-tools`. |
| `mission-control-tools version` | Print the installed tools version (add `--json` for machine output). |
| `mission-control-tools openspec help` | List the OpenSpec bundle subcommands. |
| `mission-control-tools openspec check --bundle` | Check the installed OpenSpec schema and lock against this binary without writing. |
| `mission-control-tools openspec install --schema <schema>` | Install or update `moonrockz-design` or `html-design` and write its lock. Omit `--schema` to keep the locked schema. |
| `mission-control-tools openspec setup` | Check the OpenSpec snapshot and regenerate the core OpenSpec agent skills. |
| `mission-control-tools factory help` | List the factory bundle, ledger, and check subcommands. |
| `mission-control-tools factory install --agents <list> --profile <profile>` | Install or update the six factory skills, selected wrappers, skeleton template, and language profile (`moonbit`, `scala3-sbt-kyo`, or `custom`). |
| `mission-control-tools factory check --bundle` | Check the installed factory files and lock against this binary without writing. |
| `mission-control-tools factory converge` | Report Git delivery convergence facts for the current branch (add `--json` for machine output). |
| `mission-control-tools factory open <change-id>` | Open a factory ledger stream for a change. |
| `mission-control-tools factory record-review <change-id>` | Record a review and its findings for a change. |
| `mission-control-tools factory record-evidence <change-id>` | Record verification evidence for a check or finding. |
| `mission-control-tools factory close-finding <change-id>` | Close a finding against fresh passing evidence. |
| `mission-control-tools factory brief <change-id>` | Print a compact resume brief for a change (add `--json` for machine output). |
| `mission-control-tools factory summary <change-id>` | Print a Markdown summary of a change for a pull request. |
| `mission-control-tools factory sync` | Synchronize the orphan `factory-ledger` branch with a remote. |
| `mission-control-tools factory close <change-id>` | Close a change ledger stream as merged or abandoned. |
| `mission-control-tools port help` | List the port parity subcommands and options. |
| `mission-control-tools port status` | Validate `openspec/port.yaml` and target specs offline and report parity counts (add `--json` for machine output). |
| `mission-control-tools port check --source <path>` | Verify all pinned source capabilities are mapped; add `--compare <ref>` (an upstream tip such as `origin/main`) to fail on upstream spec drift. |
| `mission-control --help` | List the commands of the main `mission-control` CLI. |
| `mission-control doctor` | Diagnose local Mission Control workspace, toolchain, and configuration health. |
| `mission-control kb validate` | Validate knowledge bundles, document sets, or a single document. |
| `mission-control run list` | List project runs (branches, OpenSpec changes, and pull requests) with health and size. |
| `mission-control dictionary show` | List project data dictionary terms under `.mission-control/dictionary/` (`mission-control` `>= 0.15.0`). |
| `mission-control dictionary audit <path>` | Audit Markdown files for non-preferred or deprecated dictionary labels. |

## Managed files

`mission-control-tools` manages two sets of files in a consumer repository and records their SHA-256 digests in two lock files:

- **Six factory skills:** `mission-control`, `test-director`, `code-review`, `adversarial-review`, `delivery-manager`, and `domain-language` under `.agents/skills/<skill>/`, plus wrapper folders for selected agent tools (`.claude/skills/<skill>/`, `.cursor/skills/<skill>/`, `.github/skills/<skill>/`, `.gemini/skills/<skill>/`, `.grok/skills/<skill>/`, `.opencode/skills/<skill>/`), locked in `.config/factory.lock.json`.
- **Language profile and template:** `.agents/factory/profile.md` (managed for `--profile moonbit` or `--profile scala3-sbt-kyo`; omitted and unlocked for `--profile custom`) and `.agents/factory/SOFTWARE_FACTORY.template.md` (managed skeleton you can copy to your own unlocked `SOFTWARE_FACTORY.md`), locked in `.config/factory.lock.json`.
- **Optional consumer-owned files (unlocked):** `.agents/factory/local.md` (repository-specific test catalogs, extra CI gates, and local overrides) and `SOFTWARE_FACTORY.md` (local factory guide copied or adapted from `.agents/factory/SOFTWARE_FACTORY.template.md`).
- **OpenSpec schema:** `openspec/schemas/<schema>/`, locked in `openspec/extensions.lock.json`.

> **Do not edit managed files:** Put local rules in `AGENTS.md`, `.agents/factory/local.md`, or `SOFTWARE_FACTORY.md`. Both `mission-control-tools factory install` and `mission-control-tools openspec install` stop before writing if a managed file has local edits.

### Switching to a custom profile

To customize `.agents/factory/profile.md` yourself, switch the repository to `--profile custom`:

1. If `.agents/factory/profile.md` has no local edits, run `mission-control-tools factory install --profile custom` to retire the managed file, then write your custom `.agents/factory/profile.md` following the [six-section command-role contract](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/apps/tools/README.md#custom-profile-format---profile-custom).
2. If you already edited `.agents/factory/profile.md`, move it aside first, run `mission-control-tools factory install --profile custom`, and then move your edited file back to `.agents/factory/profile.md`.
3. To return from `--profile custom` to a named profile later, move any consumer-written `.agents/factory/profile.md` aside first, then run `mission-control-tools factory install --profile <profile>`.

### Line endings (`.gitattributes`)

`mission-control-tools` compares managed files byte for byte. Add these `.gitattributes` lines for `.agents/skills/**`, `.agents/factory/**`, your selected agent wrapper folders, and your OpenSpec schema so Windows checkouts keep LF line endings:

```text
.agents/skills/** text eol=lf
.agents/factory/** text eol=lf
.claude/skills/** text eol=lf
.cursor/skills/** text eol=lf
.github/skills/** text eol=lf
.gemini/skills/** text eol=lf
.grok/skills/** text eol=lf
.opencode/skills/** text eol=lf
openspec/schemas/moonrockz-design/** text eol=lf
openspec/schemas/html-design/** text eol=lf
```

## OpenSpec setup

`openspec/config.yaml` selects the active schema, and `openspec/schemas/<schema>/` holds its artifact definitions and templates.

1. Run `mission-control-tools openspec check --bundle` to verify that the installed schema and `openspec/extensions.lock.json` match the pinned tools binary.
2. After a tools version bump, run `mission-control-tools openspec install` to update the managed schema files and lock.
3. Run `mission-control-tools openspec setup` to check the snapshot and regenerate the core OpenSpec agent skills.

## Domain language

Use `.agents/skills/domain-language/SKILL.md` to keep repository vocabulary aligned with `.mission-control/dictionary/` using `mission-control dictionary` (`mission-control` `>= 0.15.0`). Run `mission-control dictionary show` before introducing domain terms, record settled terms with `mission-control dictionary add <label> --definition <text>`, and audit guides and specs with `mission-control dictionary audit <path>`.

## Factory flow

The factory flow defines the stages of a change, the delivery checkpoints, and the standard and campaign delivery flows. Read this repository's `SOFTWARE_FACTORY.md` when present (or copy `.agents/factory/SOFTWARE_FACTORY.template.md` to start one). Otherwise read Mission Control's `SOFTWARE_FACTORY.md` for this release: [Stages of a change](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/SOFTWARE_FACTORY.md#stages-of-a-change) and [Delivery flows](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/SOFTWARE_FACTORY.md#delivery-flows).

Its rules about MoonBit commands apply only to Mission Control; resolve command roles through `.agents/factory/profile.md` and `.agents/factory/local.md`, and follow your own `AGENTS.md`. Use `mission-control-tools factory converge` to inspect branch convergence from Git.

## Port parity

For cross-language port campaigns, commit a port manifest at `openspec/port.yaml` (`format: 1`) as the single source of truth for the upstream source pin, capability map, and parity status.

1. Run `mission-control-tools port status` offline to validate `openspec/port.yaml`, verify target `openspec/specs/<target>/spec.md` files for `ported` and `partial` capabilities, and inspect parity counts.
2. Run `mission-control-tools port check --source <path>` against a local Git clone of the upstream repository to confirm every capability at the pinned commit is mapped.
3. Add `--compare <ref>` (for example `origin/main` after fetching, not a pin-checked-out `HEAD`) to detect upstream source drift under `openspec/specs/`. If `--compare` resolves to the pinned commit itself, the check exits 0 and prints a reminder note.

## Factory ledger

Use the factory ledger to keep durable state across sessions. Open a stream with `mission-control-tools factory open <change-id>` and record reviews and verification evidence as work progresses. Run `mission-control-tools factory brief <change-id>` to resume work cleanly.

Run `mission-control-tools factory help` for subcommand usage, and read the [Factory situation ledger guide](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/docs/guides/factory-ledger.md) for the full workflow and storage modes.

## Where each rule lives

| Kind of rule | File |
| --- | --- |
| Repository rules, local commands, and overrides | `AGENTS.md`, optional `.agents/factory/local.md`, and local `SOFTWARE_FACTORY.md` |
| Language command roles, targets, suites, and review additions | `.agents/factory/profile.md` |
| Shared method skills (testing, review, adversarial, delivery, domain terms) | `.agents/skills/<skill>/SKILL.md` |
| Installed factory skills, profile, and agent selection | `.config/factory.lock.json` |
| Managed factory skeleton template | `.agents/factory/SOFTWARE_FACTORY.template.md` |
| Installed OpenSpec schema pin and digests | `openspec/extensions.lock.json` |
| Port campaign source pin, capability map, and parity status | `openspec/port.yaml` |
| OpenSpec schema selection and templates | `openspec/config.yaml` and `openspec/schemas/<schema>/` |
| Stages of a change, checkpoints, and delivery flows | [SOFTWARE_FACTORY.md](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/SOFTWARE_FACTORY.md) |
| Factory situation ledger workflow and storage modes | [docs/guides/factory-ledger.md](https://github.com/moonrockz/mission-control/blob/tools-v0.5.0/docs/guides/factory-ledger.md) |
| Full CLI options and help text | `mission-control-tools help`, `mission-control-tools factory help`, `mission-control-tools port help`, `mission-control --help` |
