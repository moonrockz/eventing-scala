---
name: porting
description: Port one capability of moonrockz/eventing (MoonBit) to eventing-scala (Scala 3 and Kyo) - read the pinned source requirements, code and tests, write the OpenSpec change with mapped requirements and recorded differences, port the conformance scenarios, and update the parity table in PORTING.md. Use when you plan, write, review or finish a ported capability.
---

# Porting a capability

[openspec/port.yaml](../../../openspec/port.yaml) is the machine-checked manifest for the pinned
source revision, capability map, and parity status (verified by `mise run port:status` and
`mission-control-tools port check --source <path>`). [PORTING.md](../../../PORTING.md) records the
owner decisions, shared contracts pin, and parity rules alongside a human summary table. This skill
is the method.

The port is a campaign. Follow the campaign flow of
[SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md#campaign-flow), and the wave plan that the owner
approved in the epic bead of the campaign.

## 1. Read the source at the pin

1. Get the source at the commit in `PORTING.md` (not `main`), for example into `.dev/ref/eventing`.
2. Read, for the capability:
   - `openspec/specs/<capability>/spec.md`: the requirements and scenarios;
   - the archived change of the capability in `openspec/changes/archive/` for the design reasons;
   - the module in `pkgs/` and its public interface (`pkg.generated.mbti`);
   - the tests: unit tests in the package, `tests/<area>-laws`, `tests/<area>-acceptance` and
     `tests/<area>-conformance`.
3. List each requirement, each public type and function, and each conformance scenario. This list
   is the input of the parity check in step 4.

## 2. Write the OpenSpec change

- Name: `port-<capability>` (for example `port-event-primitives`).
- `proposal.md`: name the source capability and the pinned commit, the target sbt module, what is
  out of scope, and whether `eventing-core` stays pure.
- `specs/<capability>/spec.md`: one requirement for each source requirement. Keep the source
  requirement name when the behavior is the same. Change the text only for Scala names
  (`camelCase`), Scala types and Kyo effect rows. Keep each scenario.
- `design.md`: a table **Differences from the source** with one row for each difference (a type, an
  error, an effect row, a target, a dropped or added operation), its reason, and its label (`Owner`
  or `Call`). An Owner decision of `PORTING.md` that the change needs must have an answer first.
- `tasks.md`: the first task group is a tracer bullet through the slice. Put the conformance
  scenarios in their own task group.
- Run `mise run openspec:validate`.

## 3. Build it

- Follow [CODING_STANDARDS.md](../../../CODING_STANDARDS.md) and the
  [scala-kyo-guide](../scala-kyo-guide/SKILL.md).
- Port the tests with the code. Each source test of a rule has a Scala test of the same rule. Each
  source law has a Scala law. Each source conformance scenario has a Scala scenario, or a row in
  `design.md` that says why it does not apply.
- Write functional Scala (section 1 of CODING_STANDARDS.md): total functions, no side effects in
  the core, errors as values, folds in place of loops, data separate from functions, type classes
  with `given`. Translate each MoonBit imperative idiom with the port notes of the scala-kyo-guide.
- Port behavior, not MoonBit structure. When the Scala form is simpler and the behavior is the same,
  use the Scala form and record it as a `Call` difference.

## 4. Check parity

Before the pull request (or before the working branch merges into the integration branch):

- Each item of the list of step 1 maps to a target requirement, type, test or scenario, or to a row
  of the differences table.
- Update the capability entry in `openspec/port.yaml` (`in-progress` while the change is open,
  `ported` or `partial` when archived) and keep the summary row in `PORTING.md` in sync. For
  `partial`, include a non-empty `note` in `openspec/port.yaml` and list the gaps in the epic bead.
- Run `mise run port:status` (and `mission-control-tools port check --source <path>` when a local
  clone of `moonrockz/eventing` is available) to confirm zero parity problems.

## 5. Moving the pin

Do not move the pin inside a port change. To port a newer source, open a separate change that updates
the pin in `openspec/port.yaml` and `PORTING.md`, runs
`mission-control-tools port check --source <path> --compare <ref>` (and
`git diff <old>..<new> -- openspec/specs`) to list every changed source capability, updates the
status of each affected capability in `openspec/port.yaml` and `PORTING.md`, and passes
`mise run port:status`.
