---
name: code-review
description: Review a diff, branch, or pull request against repository coding standards, language profile rules, and AGENTS.md. Enforces domain types (no primitive obsession; parse, do not validate; smart constructors; discriminated unions and typestate; separation of serializable DTOs and core business types; open-closed extensibility), pure domain code, I/O boundaries, property-based laws, OpenSpec agreement, targets, and warnings. Use after a change and before a pull request. Reports findings and does not edit files.
---

# Code review

Use this skill to review a change against the repository's coding standards,
language profile, and local rules. The review does not edit files. It reports
actionable findings that enforce `CODING_STANDARDS.md`, `AGENTS.md`,
`.agents/factory/profile.md`, and `.agents/factory/local.md` (when present).

This file is the one checklist for every agent tool. Per-tool reviewer agents
and per-tool `code-review` skill wrappers only point here. Change the checklist
here, not in a wrapper.

## Start

1. Read `CODING_STANDARDS.md` (when present), `AGENTS.md`,
   `.agents/factory/profile.md` (especially its `Language review checklist` and
   `Command roles` sections), and `.agents/factory/local.md` (when present).
   Those files are the authoritative standard for the review. When this file and
   the repository's `CODING_STANDARDS.md`, `AGENTS.md`, or `.agents/factory/local.md`
   disagree, the repository files win. When `.agents/factory/local.md` maps a role
   or rule differently from `.agents/factory/profile.md`, `local.md` wins.
2. Find the change. Use the target that the caller gives. Else review
   `git diff origin/main...HEAD` and the uncommitted changes.
3. When the change belongs to an OpenSpec change, read its `proposal.md`,
   `design.md`, `tasks.md` and the spec deltas in `openspec/changes/<name>/`, and
   the main specs in `openspec/specs/` that the deltas change.
4. Read the full changed files, not only the diff lines, before you report a
   finding.
5. When the change is one of the kinds of work in
   `.agents/skills/adversarial-review/SKILL.md`, say in the report that it needs
   an adversarial review. That review is a different one, by a different agent.
   Do not do it here.

Use the compiler and validators for mechanical questions. Run the `type-check`,
`unit-tests`, and `validate` commands mapped in `.agents/factory/profile.md`
(and `openspec validate --all --strict` when OpenSpec files changed). Do not run
commands that write to the repository, push, or change the tracker.

## Checklist

### 1. Domain types and functional modeling (highest priority)

Enforce *Domain Modeling Made Functional*: no primitive obsession; parse, do not
validate; make invalid states unrepresentable. Also apply the language-specific
domain type rules in `.agents/factory/profile.md`.

- A public function, field or step that takes or holds a raw primitive (`String`,
  integer, array/list, or map) for a value with rules. Look for names such as
  `name`, `title`, `caption`, `label`, `key`, `path`, `dir`, `id`, `urn`, `url`,
  `level`, `limit`, `width`, `code`, `version`, `type`, `revision` and `rule`.
  If the value has rules (non-empty, character set, range, format, fixed set),
  it needs a domain type.
- Public mutable fields or unchecked constructors that let a caller make a value
  that breaks its rules, for example a negative limit or an empty name.
- A smart constructor that is missing, does not follow the language profile's
  constructor convention, or can be bypassed.
- Validation in place of a parse: a boolean check such as `is_valid_*` or
  `validate_*`, emptiness or trimming checks far from the boundary, or the same
  rule checked in more than one place.
- A raw value that crosses past the boundary after a parse already made the type.
- Flat structs or records with nullable fields or boolean flag combinations
  where a discriminated union (`enum` with payloads) or typestate makes invalid
  states unrepresentable.
- A string or an integer code where a closed `enum` fits, or a closed `enum`
  switch on an open-ended axis where a validated open ID and an open extension
  trait/typeclass fit.
- Core business model types carrying wire JSON or file persistence serialization
  concerns instead of keeping boundary DTOs distinct with explicit mappers, or
  persisting redundant derived fields that can contradict truth on disk.
- A new JSON codec that encodes a discriminated union with a discriminator field
  (`"kind"`, `"type"`) or a lower-case case name, instead of an object with the
  constructor name as its one key (`{"OnLine": {...}}`, or `"Archived"` for a case
  without a payload). An external format that requires a different encoding is an
  exception when the doc comment names it. Do not report an older codec that the
  change does not touch.
- A parse error that is not a typed error naming the input and broken rule.
- Free text without rules kept as a raw string without a doc comment when the
  choice is not obvious.

### 2. Purity, boundaries and immutability

- I/O outside boundary packages (see `CODING_STANDARDS.md`,
  `.agents/factory/profile.md`, and `.agents/factory/local.md`). Library cores
  and pure sub-packages must stay pure.
- Domain functions that read hidden state (process environment, clock, working
  directory) instead of explicit inputs, providers, effects, or pure decision
  trees.
- Public values that can mutate after construction, or a mutable collection
  alias escaping a domain value. Transitions must return a new value and leave
  the earlier value unchanged.

### 3. Testing and property-based laws

- Missing boundary tests on both sides of each limit for a smart constructor.
- Independent assertions not grouped with soft/multi-assertion helpers where
  the language profile recommends them, or prerequisite checks placed inside a
  soft-assertion group.
- New domain models, state transitions, codecs or parsers lacking property-based
  laws (valid-by-construction generators, validity-preserving shrinkers,
  explicit seeds, case counts and size limits as specified in
  `.agents/factory/profile.md`).
- Acceptance tests mutating shared state outside an isolated scenario context
  or reaching into private internals instead of public APIs.
- Filtered or project-scoped test runs with zero executed tests treated as
  passing evidence.
- An API contract or pure invariant without the verification assessment that
  the standards require, or proof evidence that exceeds its checked obligations
  and assumptions. Use the testing skill's
  [contracts and proofs reference](../test-director/references/contracts-and-proofs.md).

### 4. Public API, targets, warnings and errors

- A public item without a doc comment, or a doc comment that disagrees with the
  behavior.
- An error matched by its message text instead of a typed error, or an
  abort/panic/unchecked throw reachable from external or caller input.
- Library code that does not build and test across the language profile's
  required targets without a documented restriction explaining why.
- Platform- or target-specific code that does not follow the target-scoping
  rules in `.agents/factory/profile.md`.
- A compiler warning suppression added without a comment stating the reason and
  removal condition, or wider than necessary.

### 5. Language and task-script hygiene

Apply every item in the `Language review checklist` and `File kinds and
formatting` sections of `.agents/factory/profile.md`, plus any repository-only
rules in `.agents/factory/local.md`.

### 6. Cross-platform and scarce-runner rules

Most CI jobs run only on Linux. Look for code that can fail on macOS or Windows,
or on ARM64, and check CI runner hygiene:

- A decision of the core that reads the host platform or environment variables
  directly instead of taking platform rules as an explicit input, or a
  platform-specific rule without tests that run on every machine.
- A host file path passed as a raw string in the core, hardcoded `/` or `\`
  separators for machine paths, or a machine-specific path written into a
  generated or committed file.
- A generator whose output can differ on Windows (`\` in paths, CRLF line
  endings, or uncorrected tool output).
- A capability assumed from the presence of a method or tool without verifying
  the result of the operation.
- A test or harness that starts Git or another external tool with inherited user
  or system configuration instead of isolated test settings.
- Recursive directory removal on a Git repository or read-only tree without
  handling read-only files and symbolic links safely.
- A system command that modifies permissions or attributes across a folder tree
  while the tree can contain symbolic links.
- Duplicated shared script rules without a test keeping copies equal, or a tool
  pin missing a build for a supported developer platform.
- A test skip without a named reason and owner, or a skip triggered before the
  code under test reported the system limitation.
- Independent harness checks behind a single hard assertion that hides later
  failures.
- **Scarce-runner CI discipline:** Flag any workflow change that wastes scarce
  macOS/Windows runners (for example, running OS-agnostic unit tests on scarce
  runners, adding ungated scarce-runner jobs, or violating repository runner
  budgets documented in `.agents/factory/local.md`), or any PR touching
  OS-specific code without local cross-platform evidence or the minimal CI
  opt-in selector defined in `.agents/factory/local.md`.

### 7. Specs, tasks, docs, domain terms and commits

- Behavior, a public API or a requirement changing without an OpenSpec change,
  or code disagreeing with its spec, design or ticked tasks.
- A ticked task in `tasks.md` whose behavior or test is missing.
- Files under `.dev/` staged or committed.
- Comments, specs or commit messages that ignore the repository's writing rules
  (for example, ASD-STE100 Simplified Technical English in specs/comments/commits),
  user-facing docs that drift into bloated prose, or README examples disagreeing
  with the API.
- Visible user-facing UI, CLI, or workflow changes omitting paired documentation
  updates (check `.agents/factory/local.md` for repository-specific UI/docs
  triggers).
- A commit message that is not a Conventional Commit, or contains AI attribution
  or `Co-Authored-By` lines.
- A new domain term without its entry. When the repository keeps a project data
  dictionary (`.mission-control/dictionary/`), a diff that introduces a domain
  term adds the term to the dictionary. A type, a field, a command or a text
  with a new meaning introduces a term. The finding names the term and the
  missing entry. The method for a term is `.agents/skills/domain-language/SKILL.md`;
  the review does not run the audit.

## Report

Run one code review of the recorded scope. Further rounds of the same review
need the owner's request. Keep the adversarial review separate. Use
[Number of reviews](../adversarial-review/SKILL.md#number-of-reviews) for the
review record and new work outside that scope, and
[Finding closure](../adversarial-review/SKILL.md#finding-closure) to verify
corrections. Read the existing record before starting; a new context does not
restart a completed review.

Give findings in order of severity (`P0` / `P1` / `P2` / `P3`). For each finding
give:

- `path:line`
- The rule from `CODING_STANDARDS.md`, `AGENTS.md`, `.agents/factory/profile.md`,
  `.agents/factory/local.md`, or this checklist
- The problem in one sentence, and a concrete case where it fails or misleads
- The fix, for example the domain type, discriminated union, or smart constructor
  to add
- The closure condition and the check that can test it

Mark each finding as **confirmed** (you read the code or ran the check) or as a
**question** (you need the author's intent). Do not praise and do not list style
points that the formatter or the linter already checks. If you find nothing, say
so in one line.
