---
name: mission-control
description: How eventing-scala uses Mission Control (moonrockz/mission-control) as its software factory - the mission-control and mission-control-tools commands, the OpenSpec schema, the factory ledger, and where each shared convention lives. Use when you open the repository in Mission Control, check the factory setup, install or update a Mission Control tool or schema, or need to know which factory rule comes from Mission Control.
---

# Mission Control

[Mission Control](https://github.com/moonrockz/mission-control) supplies the conventions of the
software factory of this repository, an app that shows the repository (projects, OpenSpec changes,
knowledge), and repository tools.

This is an interim local skill. Mission Control has no released skill for a consumer repository yet.
When it releases one, replace this file with it and remove the row of this skill in
"Differences from Mission Control" of [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md).

## Where each rule lives

| Subject | Source of truth here | Upstream |
| --- | --- | --- |
| Parts of the factory, stages, delivery flows, campaigns | [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md) | `SOFTWARE_FACTORY.md` in Mission Control |
| Entry guidance for agents | [AGENTS.md](../../../AGENTS.md) | `AGENTS.md` in Mission Control |
| Adversarial review method | [adversarial-review](../adversarial-review/SKILL.md) | `.agents/skills/adversarial-review/` |
| Delivery checkpoints and verdicts | [delivery-manager](../delivery-manager/SKILL.md) | `.agents/skills/delivery-manager/` |
| Code review, test modes | [code-review](../code-review/SKILL.md), [test-director](../test-director/SKILL.md) | Same skills, written for MoonBit |
| OpenSpec schema | `openspec/schemas/moonrockz-design/` | `moonrockz-design.zip` of a `tools-v*` release |

When this repository and Mission Control disagree, this repository wins here. When the difference
is a gap or a defect in Mission Control, report it (see [Report a gap](#report-a-gap)).

## Commands

Both commands are pinned in `.config/mise/config.toml`. Run them through mise
(`mise exec -- <command>`) or in a shell where mise is active.

| Command | Use it to |
| --- | --- |
| `mission-control web .` | Open this repository in the Mission Control web UI. A server starts in the background; `mission-control stop` ends it |
| `mission-control desktop .` | Open the same UI in a desktop window (after `mission-control desktop install`) |
| `mission-control project add .` / `project list` / `project show` | Manage this repository in the project list from a terminal |
| `mission-control workspace list` / `workspace create` | List or create Git worktree workspaces of a project |
| `mission-control doctor` | Check the environment, the configuration and the agent providers |
| `mission-control kb validate` | Check OKF knowledge bundles |
| `mission-control-tools version` | Show the pinned tools version |
| `mission-control-tools factory ...` | The factory situation ledger. Not in tools-v0.1.4; see below |

`mission-control-tools openspec install|check|setup` manage only the `html-design` schema. This
repository uses `moonrockz-design`, so do not run them here. Use `mise run openspec:setup` and
`mise run openspec:validate`.

## OpenSpec schema

- The schema is `moonrockz-design` (Markdown `design.md`), from `moonrockz-design.zip` of
  `tools-v0.1.4`. Do not edit the schema files.
- To update it: download `moonrockz-design.zip` and `checksums.txt` from the new tools release,
  check the SHA-256, extract the zip into `openspec/schemas/`, run `mise run openspec:setup` and
  `mise run openspec:validate`, and record the release in the commit message.

## Factory situation ledger

The ledger records reviews, findings, evidence and retry loops of a change as an append-only event
log (an opt-in trial in Mission Control). The `factory` command group is on Mission Control `main`
and not in tools-v0.1.4. When a release has it:

1. Move the `mission-control-tools` pin in `.config/mise/config.toml` to that release.
2. Add the tasks `factory`, `factory:brief` and `factory:summary` again.
3. Use the ledger as the
   [ledger guide](https://github.com/moonrockz/mission-control/blob/main/docs/guides/factory-ledger.md)
   says: `factory open <change> --base-branch main --require-check test`, `record-review`,
   `record-evidence`, `brief`, `summary`, `sync`.

Until then, record reviews, findings and evidence in the bead of the change.

## Report a gap

A Mission Control coordination thread collects the changes that this repository needs from Mission
Control. When a Mission Control command, schema, skill or rule is missing or wrong for this
repository:

1. Make the smallest local workaround and say in its file that it is temporary.
2. Add a row to "Differences from Mission Control" in [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md).
3. Add a comment to the epic bead of the factory setup with the evidence (the command and its output).
4. Tell the owner, or the Mission Control coordination thread when you have access to it, so the gap
   gets an issue in `moonrockz/mission-control`.
