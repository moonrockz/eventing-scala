# Tasks

Bead: `eventing-scala-9gj.1.1`

Each task follows `CODING_STANDARDS.md` (functional Scala, DMMF and algebraic data types) and the
[design](design.md). Port each source test with its code: the source files are in `pkgs/eventing`
and `tests/core-laws` at the commit pinned in `PORTING.md`.

## 1. Tracer bullet: StreamId and JsonValue on three targets

Bead: `eventing-scala-9gj.1.1`

- [x] 1.1 Start from a base that has PR #3 (`kyo(...)` and `checkKyoDependencies`, bead
  `eventing-scala-6kc`). Add `kyo-data` to `eventing-core` with `kyo("kyo-data")` in `build.sbt`
  (the only runtime dependency). Verify that `checkKyoDependencies` passes.
- [x] 1.2 Add `IdentifierKind`, `IdentifierRule`, `IdentifierError`, the private rule function,
  `SourceStringOrdering` (PRIM-1, PRIM-2) and `StreamId` with `parse`, `value` and `Ordering`.
- [x] 1.3 Add `JsonNumber` and `JsonValue` (PRIM-5), with tests for `1e9999999999999999999999999`,
  for `9007199254740992` and `9007199254740993` (different), and for text that is not a JSON
  number.
- [x] 1.4 Add `StreamIdTest` (each rule, with values on each side of the 256 limit, and the full
  whitespace set) and the `JsonValue` test. Run `mise run test` and read the `kyo-test:` count line
  of the JVM, Scala.js and Scala Native. Include `"z"` before `"aa"` in the ordering test.

## 2. Identifier primitives

- [x] 2.1 Add `StreamType`, `EventId`, `EventType`, `CorrelationId`, `CausationId` and
  `ProjectionName` with the shared rule function.
- [x] 2.2 Add `ContentType` with the format rule after the shared rules.
- [x] 2.3 Port `identifiers_test.mbt` to `IdentifiersTest`: each rule for each kind, the rule order,
  and the `ContentType` format cases.

## 3. Numeric primitives and Timestamp

- [x] 3.1 Add `NumericKind`, `NonPositiveError`, `OverflowError`, and `StreamVersion`,
  `GlobalPosition`, `SnapshotVersion` (`Long`), `SchemaVersion` and `BatchSize` (`Int`) with
  `parse`, `first`, `next` and `Ordering` (PRIM-3).
- [x] 3.2 Add `TimestampError` and `Timestamp` with `parse`, `zero`, `epochMillis`, `Ordering` and
  `addMillis`.
- [x] 3.3 Port `versions_test.mbt` and `time_test.mbt`: zero, negative, first, next, the maximum
  value, and both `Timestamp` overflow directions.

## 4. ExpectedVersion and Payload

- [x] 4.1 Add `ExpectedVersion` with `matches(current: Maybe[StreamVersion])` (PRIM-4).
- [x] 4.2 Add `PayloadKind` and `Payload` with `kind` (PRIM-5).
- [x] 4.3 Add tests: each `ExpectedVersion` case against an absent stream and streams at versions
  1 and N; payload kind and payload equality.

## 5. Metadata and event typestate

- [x] 5.1 Add `EventMetadata` with a private constructor, `empty`, the `apply` that copies a
  caller's map, `entries` in key order, `get`, `contains` and the `with*` and `without*` updates
  (PRIM-6).
- [x] 5.2 Add `ProposedEvent` and `StoredEvent[+E]` with the source defaults and `map` (PRIM-7).
  The Scaladoc states that `E` must be immutable.
- [x] 5.3 Port `metadata_test.mbt` and `events_test.mbt`, with a test that changes a caller's
  `mutable.Map` after construction, a key order test with `"z"` and `"aa"`, and a `StoredEvent`
  made with the defaults left out.

## 6. Property laws

- [x] 6.1 Add `PrimitivesLaws` (`PropertyTest`) with one law for each row of the laws table in the
  design. Generate valid inputs by construction with `Gen` (no `Gen.filter` on a narrow rule).
- [x] 6.2 Add the purity law of the "Explicit Clock and IdGenerator dependencies" requirement: two
  runs with the same `Timestamp` and `EventId` inputs give equal values.

## 7. Parity and documentation

- [x] 7.1 Give each public item a Scaladoc comment in Simplified Technical English.
- [x] 7.2 Check each source requirement, public type, function and law against the Scala change or a
  row of the differences table. Update the `event-primitives` row of `PORTING.md`, and record in
  the wave B epic bead that `Clock`, `IdGenerator` and their law move to wave B.
- [x] 7.3 Run `mise run check` (Strict) on the integration branch of wave A.

## Workflow follow-up

- Follow `AGENTS.md` for the code review, the archive, the bead closure and the release.
