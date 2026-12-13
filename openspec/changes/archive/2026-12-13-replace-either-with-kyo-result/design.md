# Design

## Context

All nine published Scala modules depend on `kyo-data` / `kyo-core` (`1.0.0-RC7`), where
`kyo.Result[+E, +A]` is an unboxed opaque union (`Success[A] | Error[E]`, with `Error[E]` being
`Failure[E] | Panic(Throwable)`). Previously, pure parsers, codecs, upcasters, `Decider`,
`DeciderSpec`, and adapter helpers returned `scala.util.Either[E, A]` while the imperative shell
returned `A < Abort[E]` (which handles into `Result[E, A]`). Unifying pure fallible contracts on
`kyo.Result[E, A]` removes all `Either`↔`Result` impedance mismatch across the library.

## Goals / Non-Goals

- **Goals:**
  - Replace every fallible `Either[E, A]` across all nine published modules with `kyo.Result[E, A]`.
  - Preserve exact domain error ADTs, validation precedence, wire contract parity (`contracts/`
    `v0.1.0`), and cross-target behavior across JVM, Scala.js, and Scala Native.
  - Define explicit, uniform `Result.Panic` handling rules at every pure and effectful boundary.
  - Keep `-Werror -Wunused:all` clean with zero unchecked `[E092]` or exhaustivity `[E029]` warnings.
- **Non-Goals:**
  - Replacing `Either` where it models a symmetric coproduct (`Decider.combine`).
  - Adding Kyo dependencies to sbt meta-build plugins under `project/`.

## Decisions

### Decision 1 — `kyo.Result[E, A]` vs `kyo.Result.Partial[E, A]` (`Call`)
- **Choice:** Use `kyo.Result[E, A]` as the standard return type for all fallible operations.
- **Rationale:** In Kyo `1.0.0-RC7`, `Result.Partial[E, A]` only narrows `foldPartial`,
  `toEitherPartial`, and `flattenPartial`; its `map` and `flatMap` widen immediately back to
  `Result[E, B]`, and `Abort.run` / `Abort.get` operate on `Result[E, A]`. Using `Result[E, A]`
  directly makes `for`-comprehensions, union error widening (`Result[E1 | E2, A]`), and `Abort.get`
  seamless with zero widening conversions.

### Decision 2 — Scope of `Either` retention (`Owner`)
- **Choice:** Retain `Either[A, B]` exclusively for true symmetric disjoint sums where neither
  branch is an error: `Decider.combine` (`Decider[Either[C, C2], (S, S2), Either[E, E2], Either[R, R2]]`).
- **Rationale:** Encoding a left-hand `Decider`'s command or event as `Result.Failure` would invert
  the domain semantics. All fallible smart constructors, parsers, codecs, upcasters, `Decider.decide`,
  `DeciderSpec`, inline projections, and adapter helpers use `kyo.Result[E, A]`.

### Decision 3 — `Result.Panic` semantics across boundaries (`Call`)
- **Pure combinators and BDD assertions (`Decider`, `Upcaster`, `EventCodec`, `SnapshotCodec`, `DeciderSpec`):**
  - Use `.map`, `.flatMap`, and `.mapFailure` (which preserve `Result.Panic` untouched).
  - In explicit pattern matches (`Upcaster.apply`, `WhenResult.then*`), propagate
    `case panic: Result.Panic => panic`.
- **Imperative shell (`DeciderRunner`, `SnapshotSource`, `Projections`, `ConformanceChecks`, `InMemoryEventStore`, `JsonlStore`, `SqliteEventStore`, `PgEventStore`):**
  - Lift `Result[E, A]` via `Abort.get(...)` (which propagates `Failure(e)` into `Abort[E]` and
    `Panic(ex)` into Kyo `Panic`), or match `case Result.Panic(cause) => Abort.panic(cause)` explicitly.
- **IndexedDB transactional inline projections (`IndexedDbInlineProjection.project`):**
  - Returning `Result.Failure(err)` aborts the `readwrite` transaction atomically and preserves `err`.
  - Returning `Result.Panic(cause)` aborts the `readwrite` transaction atomically and normalizes
    into `EventStoreError.StorageError` inside `IndexedDbEngine` / `InMemoryIdbBackend` /
    `BrowserIdbBackend`, matching W3C IndexedDB callback parity and existing panicking-clock
    transaction guarantees (`IndexedDbEngineTest`).
- **Pure internal control-flow helpers (`SqliteHeaderGuard`, `LogScanner`):**
  - Avoid raw `throw` on unreachable `Result.Panic` by using private enums (`JournalScanStep`) or
    total direct checks (`carry.size.toLong > Long.MaxValue - lineStartOffset.value`).

### Decision 4 — Scala 3 `-Werror` pattern-match conventions (`Call`)
- Never match `case err: Result.Error[E]` (triggers Scala 3 `[E092]` unchecked type-test warning
  under `-Werror`). Always match `Result.Success(v)`, `Result.Failure(e)`, and `panic: Result.Panic`
  (or use `.fold(onSuccess, onFailure, onPanic)` / `.mapFailure` / `Abort.get`).
- Assign inline `flatMap` chains to a typed `val r: Result[E, A]` before pattern matching so Scala 3
  keeps the opaque `Result` type intact and avoids `[E029]` exhaustivity warnings.
- Remember `Result.fold(onSuccess, onFailure, onPanic)` puts `onSuccess` first (unlike
  `Either.fold(onLeft, onRight)`).

## Risks / Trade-offs

- **Breaking binary and source compatibility:** Callers upgrading from `v0.5.0` must update
  `Right`/`Left` pattern matches and `.left.map` calls to `Result.Success`/`Result.Failure` and
  `.mapFailure` (or `Abort.get`). The commit uses Conventional Commit `refactor!:` so release notes
  highlight the breaking change clearly.
- **Silent `Result.fold` argument inversion risk:** Mitigated by reviewing all 176 `.fold(` sites
  and running full JVM, Scala.js, Scala Native, Docker PostgreSQL, Chromium IndexedDB, contract,
  and compiled Scaladoc snippet verification.
