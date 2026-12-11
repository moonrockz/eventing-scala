# Tasks

Bead: `eventing-scala-9gj.1.2`

Each task follows `CODING_STANDARDS.md` (functional Scala, DMMF and algebraic data types) and the
[design](design.md). Port each source test with its code: the source files are in `pkgs/eventing`,
`tests/core-laws` and `tests/core-acceptance` at the commit pinned in `PORTING.md`.

## 1. Tracer bullet: a bank account Decider on three targets

Bead: `eventing-scala-9gj.1.2`

Start after task 1.1 of `port-event-primitives`, which adds `kyo-data` (`Chunk`, `Maybe`) to
`eventing-core` with `kyo("kyo-data")`.

- [x] 1.1 Add the `Decide` and `Evolve` type aliases, `Decider` with its default `isTerminal`, and
  `fold`, `foldFrom` and `decideFrom` (DVR-1, DVR-2).
- [x] 1.2 Add the bank account fixture of the source acceptance suite in `src/test/scala` (command,
  event, state and rejection `enum` types and the Decider). Add the policy Decider and the follow-up
  Reactor of the source suite in group 4.
- [x] 1.3 Add the first three acceptance leaves (accept, reject, terminal state) to
  `DeciderViewReactorAcceptance`. Run `mise run test` and read the `kyo-test:` count line of the
  JVM, Scala.js and Scala Native.

## 2. Decider combinators

- [x] 2.1 Add `mapCommand`, `mapEvent` and `mapRejection` (DVR-3).
- [x] 2.2 Add `combine` with `Either` routing and product state (DVR-3).
- [x] 2.3 Port `decider_test.mbt`, with the right branch cases of `combine` (success, rejection and
  accepted empty result).

## 3. View and Reactor

- [x] 3.1 Add `View` with `fold`, `foldFrom`, `mapEvent` and `combine`.
- [x] 3.2 Add `Reactor` with `empty`, `combine`, `mapEvent` and `mapCommand`.
- [x] 3.3 Port `view_test.mbt` and `reactor_test.mbt`.

## 4. Acceptance and laws

- [x] 4.1 Add the other 10 scenarios of the source feature to `DeciderViewReactorAcceptance`, one
  leaf for each scenario, with the scenario name.
- [x] 4.2 Add `DeciderViewReactorLaws` (`PropertyTest`) with one law for each ported row of the
  laws table in the design, and the scenario "Reactors form a monoid".

## 5. Parity and documentation

- [x] 5.1 Give each public item a Scaladoc comment in Simplified Technical English. The Scaladoc of
  `decide` states the three outcomes.
- [x] 5.2 Check each source requirement, public function, law and scenario against the Scala change
  or a row of the differences table. Update the `decider-view-reactor` row of `PORTING.md`.
- [x] 5.3 Run `mise run check` (Strict) on the integration branch of wave A.

## Workflow follow-up

- Follow `AGENTS.md` for the code review, the archive, the bead closure and the release.
