---
name: code-review
description: Review an eventing-scala diff, branch, or pull request against CODING_STANDARDS.md, AGENTS.md, the OpenSpec change and PORTING.md, with domain types first (no primitive obsession; parse, do not validate; smart constructors) and effect rows second. Reports findings and does not edit files.
---

# Code review

This file is the single checklist for every agent tool. The `code-reviewer` agents in
`.claude/agents/`, `.cursor/agents/` and `.codex/agents/` only point here. Change the checklist
here, not in a wrapper.

The code review compares a diff with the standards. To look for the case in which a design fails,
use `.agents/skills/adversarial-review/SKILL.md` instead.

## Start

1. Read [AGENTS.md](../../../AGENTS.md) and [CODING_STANDARDS.md](../../../CODING_STANDARDS.md).
2. Find the diff: `git diff origin/main...HEAD` for a branch, or the pull request diff
   (`gh pr diff <n>`). Review only the diff and what it affects.
3. When the diff belongs to an OpenSpec change, read its `proposal.md`, `design.md`, `tasks.md` and
   spec deltas. For a ported capability, also read the source capability at the commit pinned in
   [PORTING.md](../../../PORTING.md).
4. Read the full files that the diff changes, not only the hunks.

## Checklist, in order

### 1. Domain types (check first)

- A raw `String`, `Int`, `Long`, `Seq` or `Map` carries a value that has rules.
- A type with rules has a public constructor, a public `apply` or `copy`, or a field that a caller
  can change.
- A rule is checked with a boolean `isValid*` / `validate*` helper, or checked again deep in the
  core, in place of a parse at the boundary.
- A parse failure is an exception, an `Option` with no reason, or a `String` message, in place of a
  typed error that names the input and the rule.
- Alternatives are flags, nullable fields or string codes, in place of an `enum` or a sealed type.
- A domain concept (command, event, state, rejection, error, result) is not an ADT, or a type has
  values that are not valid states (fields that can contradict each other, a status flag beside
  data that only some states have).
- A `sealed trait` is used where an `enum` states the same sum, with no reason in the Scaladoc, or
  each case overrides a method in place of a function over the ADT.
- A wildcard case hides a variant of a closed type.
- A lifecycle is not typestate where operation order matters.
- A wire or storage DTO is used as a core type, or a core type has SQL or encoding details.
- A name is not a term of `CONTEXT.md`, uses a term of an `_Avoid_` list, or a new domain term is
  not added to `CONTEXT.md`.
- A workflow signature hides a failure (a failure that is not in the return type or the effect
  row), or nested `match` expressions pass an error along in place of a `for` over `Either`.
- A dependency comes from a global object, a service locator or a dependency injection framework, in
  place of a parameter.
- A domain error, an infrastructure error and a defect are mixed: a domain error in `Abort` of the
  core, an I/O failure in a core type, or an exception for a domain rule.

### 2. Core purity and effects

- A pure domain unit (identifiers, versions, payloads, metadata, `Decider`, `View`, `Reactor`,
  `EventCodec`, `Upcaster`) uses a Kyo effect or the effect row `A < S`, does I/O, or reads a
  clock, random values or the environment; or `eventing-core` adds an unneeded Kyo dependency,
  reimplements functionality that a Kyo module already provides, or adds a non-Kyo runtime
  dependency that no accepted OpenSpec change allows.
- A module is not a cross project for the JVM, Scala.js and Scala Native, or uses a JVM-only API
  (for example `java.io.File`, `java.time.Instant.now`, threads) in shared code, with no recorded
  reason. A new cross project is not in the `test:jvm`, `test:js` and `test:native` tasks.
- An effect row is wider than the operation needs, or uses `Abort[Throwable]` / `Abort[String]` for
  a domain failure.
- Library code calls `.eval`, `Sync.Unsafe.*` or `AllowUnsafe` without the required comment.
- A resource is not acquired and released with `Scope`.
- Time or identifiers come from a global source in place of `Clock` / `IdGenerator`.

### 3. Functional Scala, immutability and null

- A core function has a side effect (logs, prints, reads or writes outside state), or returns
  `Unit`.
- A function is partial: `.head`, `.last`, `.tail`, `.reduce` or `.max` on a collection that can be
  empty, `.get` on `Option` / `Maybe` / `Either` / `Try`, `apply` on a key or an index that can be
  absent, or `asInstanceOf`.
- The core uses `throw`, `try`, `catch` or `Try`, in place of `Either` or `Result` with a closed
  error type.
- Behavior changes through implementation inheritance (`abstract class`, an overridden `trait`
  method), in place of data plus functions, a port trait or a type class.
- An instance is found at runtime by class, `ClassTag` or reflection, in place of a `given` type
  class instance.
- The core uses `while`, `var` or `return`, or local mutation has no comment with a measured
  performance reason.
- A combinator or a type class instance has no law in a `*Laws` suite.
- A public API exposes an `Array`, a mutable collection or a `var`, or a mutable alias escapes.
- Code uses `null`, or a `null` from a Java API passes the boundary.

### 4. Behavior and the change

- The diff does what the requirements of the change say, and no more. Each `SHALL` that the diff
  claims has a test.
- For a ported capability: each difference from the source is in `design.md`, and the parity status
  in `PORTING.md` agrees with the diff.
- `tasks.md` ticks only tasks whose code is in the diff and passed `Strict`.

### 5. Tests

- A new rule, branch or error has no test. A smart constructor lacks values on each side of a limit.
- An assertion is weakened, a test is skipped or ignored, or a suite runs zero tests.
- A suite does not use `kyo-test` (`Test` or `PropertyTest`), or the diff adds another test
  framework. A module with tests does not get `kyoTestSettings` in `build.sbt`.
- An assertion is in a `-` group in place of an `in` leaf.
- A property law sets `randomize = true`, or generates invalid inputs and filters them with
  `Gen.filter` in place of generating valid values.
- An EventStore implementation does not run the shared conformance suite.

### 6. Build and conventions

- A `@nowarn`, a weaker compiler option or an unpinned version without a comment with the reason.
- A Kyo dependency that is not added with `kyo("<module>")`, or a change that removes the JMH
  exclusion while the pinned Kyo release still publishes JMH in `kyo-kernel`.
- A feature of the "do not use" list of CODING_STANDARDS.md section 5 (implicit conversions,
  macros, higher-kinded type class hierarchies, tagless final, type-level computation for a domain
  rule, variance or bounds with no need, symbol operators) with no accepted OpenSpec change that
  allows it. A simpler Scala 3 feature of the table states the same thing.
- A shell script with logic, in place of Scala or a one-line mise task.
- A new sbt module that is not aggregated by the root project, or a new CI job that is not in the
  `needs` of `ci-ok`.
- A public item without Scaladoc, or text that is not ASD-STE100 Simplified Technical English.
- A commit message that is not a Conventional Commit, or that has AI attribution.

## Rules

- A finding needs evidence: `path:line`, or a command and its output.
- "No findings" is a correct result. Do not invent an objection or report style that `scalafmt`
  already controls.
- Do not edit files, push, or change the tracker.

## Report

Give one line first: **approve**, **approve with nits**, or **changes required**. Then one entry for
each finding, in order of severity:

```text
<path>:<line> [P0|P1|P2|P3] <rule from the checklist>: <the problem>. <the smallest correction>.
```

`P0`: wrong behavior or broken build. `P1`: a rule of section 1 or 2, or a missing test of a
requirement. `P2`: other rules. `P3`: a nit.
