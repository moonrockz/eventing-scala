---
name: adversarial-review
description: Try to prove an eventing-scala proposal, design, plan, format, security boundary, tool claim or platform claim wrong, with evidence. Use before the tasks of a proposal or plan start (OpenSpec, superpowers or a different spec-driven method), and for a change to a format on disk or on the wire, a security boundary, a claim about an outside tool or format, or platform behavior that CI does not run. Reports a verdict for each claim and does not edit files.
---

# Adversarial review

Use this skill to try to prove a piece of work wrong. The work can be a proposal,
a design or a plan of spec-driven work, a diff, or one claim that someone made.
The proposal, design or plan can be an OpenSpec change, a superpowers spec or
plan, or a document of a different spec-driven method. The review does not
edit files. It reports which claims hold, which claims fail, and which claims it
did not test.

This review is different from the code review in
`.agents/skills/code-review/SKILL.md`. The code review compares a diff with the
standards. This review looks for the case in which the work fails. Do not repeat
the code review checklist here. When you see a fault against the standards, give
it one line and send it to the code review.

This file is the one method for every agent tool. The `adversarial-reviewer`
agents in `.claude/agents/`, `.cursor/agents/` and `.codex/agents/` only point
here. Change the method here, not in a wrapper.

This skill comes from Mission Control
(`moonrockz/mission-control/.agents/skills/adversarial-review/SKILL.md`), with
the attack lists changed for this repository. When Mission Control changes the
method, take the change here.

## When this review is necessary

An adversarial review is necessary for these kinds of work:

| Kind | When |
| --- | --- |
| A proposal, design or plan of spec-driven work: an OpenSpec change, a superpowers spec or plan, or a document of a different spec-driven method | Before its first task starts |
| A format that is kept on disk or sent on the wire | Before the format merges |
| A security boundary: path containment of a file store, SQL built from input, trust tiers | Before the change merges |
| A ported capability that claims parity with its source in moonrockz/eventing | Before its first task starts |
| A claim about an outside tool or format | Before a design or code depends on the claim |
| Platform behavior that CI does not run | Before the change merges |

For other work, the review is optional. Do not run it on a routine diff.

## Independence

The value of this review is that the reviewer does not share the reasoning of
the author.

- The reviewer is an agent that did not write the work, with a new context.
- Give the reviewer the work: the path of the change, the diff, or the claim.
  Do not give the reviewer the argument for the work or the result that you
  expect.
- Use a different model from the model that wrote the work when one is available.
- An agent must not do the adversarial review of its own work in the same
  context.

## Start

1. Read `AGENTS.md` and `CODING_STANDARDS.md`.
2. Find the work. Use the target that the caller gives.
   - For an OpenSpec change, read `proposal.md`, `design.md`, `tasks.md` and the
     spec deltas in `openspec/changes/<name>/`, and the main specs that the
     deltas change.
   - For a superpowers spec or plan, read the files in
     `.dev/docs/superpowers/specs/` and `.dev/docs/superpowers/plans/` that the
     caller names. When the plan argues from an OpenSpec change, read that
     change also.
   - For a document of a different spec-driven method, read each document of
     the plan.
3. Read the full files that the work changes or depends on.

## Method

1. **List the claims.** Write each fact that the work needs to be true. Include
   the claims that the work does not state, such as "this file has no
   frontmatter", "these two parts always ship together" or "this cannot occur".
2. **Select a test for each claim.** Select the test with the lowest cost that
   can show the claim is false:
   - Run the tool. Do not reason about what the tool probably does.
   - Read the code that the claim is about.
   - Make a small case in a temporary folder outside the repository, or in
     `.dev/out/`, and run the tool or the tests on it.
   - Run an existing test with an input that is hostile.
3. **Attack the work.** Use the list for its kind below.
4. **Record a verdict for each claim**, with the evidence.

### Proposal, design or plan

- A plan that disagrees with the requirements or the `tasks.md` of the OpenSpec
  change that it argues from.
- An assumption that the design does not state.
- A simpler design that the proposal did not compare.
- An input that satisfies each requirement and still gives a wrong result.
- A decision that a later change cannot undo, such as a format or an identifier.
- A second change that the scope hides.
- A requirement that no test can check.

### Format on disk or on the wire

- A reader of an older version that reads a file from a newer version.
- A reader of a newer version that reads a file from an older version.
- Two writers at the same time, and a merge of two branches.
- A write that stops before it is complete.
- A value that the format cannot hold: empty, very large, not ASCII, a line break.
- A union (`enum`) whose encoding cannot add a variant without breaking an older reader.
- An event log written by the MoonBit source that the Scala reader must read, or the opposite,
  when the change claims a shared format (JSONL, SQL schema).

### Security boundary

- A path that leaves its container through a symbolic link, `..`, letter case, a
  drive letter or a UNC path.
- Input from a lower trust tier that the code treats as a higher tier.
- A stream name, an event type or a payload from a caller that reaches a SQL text
  or a file path without parsing into a domain type.
- A limit on depth, size or count that is missing.

### Ported capability

- A source requirement in moonrockz/eventing (at the commit pinned in
  `PORTING.md`) that no target requirement maps to and no recorded difference
  explains.
- A Scala type or effect row that accepts a value or a failure that the source
  type rejects, or the opposite, with no recorded difference.
- A source conformance scenario with no Scala scenario.
- A claim that a Kyo API (pinned version in `build.sbt`) behaves in a given way.
  Run it on a small case.

### Claim about an outside tool or format

- Run the pinned version of the tool on a small project. Record the version.
- Test the opposite of the claim.
- Test the operations that move or write files, not only the operations that
  read them.

### Platform behavior

- Find the CI job that runs the code on each system. When no job runs it, say so.
- Path separators, line endings, a file system that ignores letter case, and how
  a process starts.

## Rules

- A finding needs evidence: a command and its output, or `path:line`. Do not
  report a finding without evidence.
- "No findings" is a correct result. Do not invent an objection.
- Say which claims you did not test, and give the reason.
- Stop when more tests are not likely to change a verdict.
- Do not edit files in the repository, push, or change the tracker. Put each
  experiment in a temporary folder outside the repository or in `.dev/out/`.

## Number of reviews

Use a test, a property law, a formal proof, a validator or direct inspection to check a
correction against its closure condition. Another review is not a substitute
for that evidence.

- Run one adversarial review of a piece of work. The code review has a separate
  purpose and its own limit.
- The author records the review kind, reviewer, checked revision or diff,
  findings and closure evidence in the change, issue or pull request. Read that
  record before starting a review, also when a new agent context resumes work.
- Do not run another review of the same work to check corrections. Run another
  round only when the owner asks for it.
- Work added outside the recorded scope needs its first applicable review.
  Limit that review to the new work and its effects on the reviewed work.
  A correction that meets a recorded closure condition does not by itself
  start a new review.

## Finding closure

For each finding, state the condition that closes it and the lowest-cost check
that can test that condition. Use compilers, linters and validators for the
mechanical rules they check. Use tests or direct evidence for behavior and
review reasoning for requirements, assumptions and architectural consequences.

- Distinguish **proposal structurally validated**, **behavior verified**, and
  **unresolved**. OpenSpec validation establishes artifact structure; it does
  not close a behavioral finding. A wording or structure finding can close
  with the relevant document check or inspected location.
- For a behavioral defect, prefer a regression test whose expectation comes
  from the requirement, counterexample or an independent oracle. Where
  practical, show that it fails before the fix and passes after it. If that is
  not practical, record the limit and direct evidence that meets the closure
  condition, or leave the finding unresolved.
- Record the checked revision or diff, command or inspected `path:line`, result,
  and relevant target or environment. If relevant source, dependencies,
  configuration, toolchain or targets change, rerun the affected checks before
  using that evidence to close the finding.
- When a proposal finding needs implementation to test it, add a blocking task
  that names the finding, closure condition and check. Keep the finding
  unresolved until the evidence meets that condition. Do not proceed with work
  that depends on an unproved design assumption as though it holds.
- A review limit, a passing unrelated validator, or a new task never waives a
  known blocker. Do not declare the affected work complete or land it while the
  blocker remains unresolved.

## Report

Start with one line: the work **holds**, **holds with conditions**, or **does not
hold**.

Then give a table with one row for each claim:

| Claim | Verdict | Evidence |
| --- | --- | --- |
| The claim in one sentence | `verified`, `refuted` or `not tested` | The command and the important output, or `path:line` |

For each `refuted` claim, give a finding in order of severity (`P0` / `P1` / `P2`
/ `P3`):

- The case that fails, with the steps to see it
- The effect on the work
- The smallest change that corrects it
- The closure condition and the check that can test it

Do not praise. If you find nothing, say so in one line after the table.
