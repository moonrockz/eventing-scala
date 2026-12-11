# Design

## Context

See [proposal.md](proposal.md) for the reason. The source files are `pkgs/eventing/decider.mbt`,
`view.mbt`, `reactor.mbt` and `either.mbt`. In the source, each unit is a struct of closures with
private fields, a custom constructor, and methods.

Constraints from `CODING_STANDARDS.md`:

- Behavior is a value: a Decider, a View and a Reactor are immutable values that hold pure
  functions, and combinators return new values (section 1, Functional Scala).
- Operations are functions in the companion object or `extension` methods, not methods that a
  subclass overrides (section 1).
- Each combinator has laws in a `*Laws` suite (sections 1 and 6).
- No Cats or other type class library (section 5).

All types are in the package `moonrockz.eventing`.

## Goals / Non-Goals

**Goals:**

- The same operations and the same results as the source for each operation.
- Signatures that tell the domain story, with named function shapes.
- Laws for each fold and combinator, on the three targets.

**Non-Goals:**

- Running a Decider against a store (`DeciderRunner`, `CommandOutcome`), which is wave B.
- A general type class hierarchy (`Functor`, `Monoid`) for these values.

## Decisions

The worked example is the bank account of the source acceptance suite: commands
`OpenAccount(amount)`, `Deposit(amount)`, `Withdraw(amount)` and `CloseAccount`; events
`AccountOpened(amount)`, `MoneyDeposited(amount)`, `MoneyWithdrawn(amount)` and `AccountClosed`; a
state `enum` with `NotOpened`, `Open(balance)` and `Closed(finalBalance)`; and a rejection `enum`
with `AccountAlreadyOpen`, `AccountNotOpen`, `AccountAlreadyClosed`, `NonPositiveAmount` and
`InsufficientFunds`. The source suite also has a policy Decider and a follow-up Reactor, which the
Scala suite ports too.

### DVR-1. Each unit is a record of functions with named function shapes

```scala
type Decide[C, S, E, R] = (C, S) => Either[R, Chunk[E]]
type Evolve[S, E] = (S, E) => S

final case class Decider[C, S, E, R](
    initial: S,
    decide: Decide[C, S, E, R],
    evolve: Evolve[S, E],
    isTerminal: S => Boolean = (_: S) => false)

final case class View[S, E](initial: S, evolve: Evolve[S, E])

final case class Reactor[E, C](react: E => Chunk[C])
```

Each field is a function or a value with no rule across fields, so the constructors are public. The
operations are `extension` methods in each companion object:

| Unit | Operations |
| --- | --- |
| `Decider` | `fold(events)`, `foldFrom(state, events)`, `decideFrom(history, command)`, `mapCommand(f)`, `mapEvent(toOuter, fromOuter)`, `mapRejection(f)`, `combine(other)` |
| `View` | `fold(events)`, `foldFrom(state, events)`, `mapEvent(fromOuter)`, `combine(other)` |
| `Reactor` | `Reactor.empty`, `combine(other)`, `mapEvent(fromOuter)`, `mapCommand(f)` |

Event sequences are `Chunk[E]`. `fold` is `events.foldLeft(initial)(evolve)`, so no loop and no
mutation are necessary.

Alternative: a `trait Decider` with abstract methods that a user implements. That is
implementation inheritance, which section 1 does not permit for behavior, and it makes combinators
harder to write.

### DVR-2. `decide` returns `Either[R, Chunk[E]]`

For the bank account, `decide(Withdraw(250), Open(100))` gives `Left(InsufficientFunds)`,
`decide(Deposit(50), Open(100))` gives `Right(Chunk(MoneyDeposited(50)))`, and
`decide(CloseAccount, Closed(100))` gives `Right(Chunk.empty)`, the accepted idempotent no-op.

`Either[R, Chunk[E]]` has one value for each valid outcome: a rejection, accepted events, or an
accepted no-op (the empty `Chunk`). So it obeys the rule "make the type count the valid states", and
a caller can chain decisions with a `for`. The source `Result[ReadOnlyArray[E], R]` has the same
three outcomes.

Alternative: an `enum Decision` with `Accepted(events)`, `NoOp` and `Rejected(rejection)`. It
states the no-op by name, but it needs a non-empty `Chunk` type that `kyo-data` does not have, and
it removes the `for` over `Either`. Wave B `CommandOutcome` names the three outcomes for the
runner, as in the source.

### DVR-3. Combinators

- `combine` gives `Decider[Either[C, C2], (S, S2), Either[E, E2], Either[R, R2]]`, as in the
  source: a `Left` command goes to the first Decider, its events and its rejection are tagged
  `Left`, and the state is the pair of both states. `isTerminal` is the conjunction.
- `View.combine` gives `View[(S1, S2), E]`, which folds both views in one pass.
- `Reactor.combine` concatenates the commands of the first and then the second Reactor.
  `Reactor.empty` gives no command. These two make a monoid. There is no `Monoid` type class
  (section 5); the laws suite states the monoid laws.
- `mapEvent` takes `toOuter: E => E2` and `fromOuter: E2 => Maybe[E]` for a Decider, and
  `fromOuter` only for a View or a Reactor. An outer event for which `fromOuter` gives
  `Maybe.empty` leaves the state unchanged (Decider and View) or gives no command (Reactor), as in
  the source.

Each combinator is a total function that builds a new value from the functions of its inputs.

### DVR-4. `scala.util.Either` in place of the source `Either`

The source defines its own `Either[L, R]` with `fold`, `bimap`, `swap`, `map_left`, `map_right`,
`left`, `right`, `is_left` and `is_right`, because the MoonBit core library has none. `combine`
uses it only to tag commands, states and rejections. Scala has `scala.util.Either`, so `combine`
uses it, and the source type is not ported. The Scala forms of its operations are:

| Source | `scala.util.Either` |
| --- | --- |
| `fold(f, g)`, `swap()`, `is_left()`, `is_right()` | `fold(f, g)`, `swap`, `isLeft`, `isRight` |
| `map_right(g)`, `map_left(f)` | `map(g)`, `left.map(f)` |
| `bimap(f, g)` | No method: `left.map(f).map(g)` |
| `left()`, `right()` | `left.toOption`, `toOption` (no `.get`) |

The source unit tests (`either_test.mbt`) and the law for this type test a type that the port does
not have, so they are not ported.

## Differences from the source

| Source | Scala | Reason | Label |
| --- | --- | --- | --- |
| `Result[ReadOnlyArray[E], R]` from `decide` | `Either[R, Chunk[E]]` | Scala order of the error and the value; `Chunk` is the immutable sequence of the standards | Call |
| `is_terminal? : (S) -> Bool` | `isTerminal: S => Boolean = (_: S) => false` | Default argument in place of an optional argument | Call |
| `(E2) -> E?` in `map_event` | `E2 => Maybe[E]` | `Maybe` is the optional type of the standards | Call |
| Source `Either[L, R]` and its methods | `scala.util.Either` | The standard library has the same type (DVR-4) | Call |
| Law "Either functor, swap involution, and branch predicate laws" | Not ported | It tests the source type, which is not ported | Call |
| `ReadOnlyArray[E]` in `fold`, `fold_from`, `decide_from`, and `ReadOnlyArray[C]` from `react` | `Chunk[E]` and `Chunk[C]` | Immutable sequence of the standards | Call |
| Methods on the struct | `extension` methods in the companion | Functions over data (section 1) | Call |
| Private fields, no copy | Public case class fields, `copy`, `equals` and `unapply` | Each field is a function or a value with no rule across fields; `equals` compares function references only, so laws compare results (see Risks) | Call |
| Source `either_test.mbt` unit tests | Not ported | They test the source `Either` type (DVR-4) | Call |
| Four MoonBit targets (wasm, wasm-gc, js, native) | Three Scala targets (JVM, Scala.js, Scala Native) | Owner decision of 2026-12-10 (`PORTING.md`) | Owner |
| `snake_case` names (`decide_from`, `map_command`) | `camelCase` names | Scala naming | Call |
| Gherkin acceptance through `moonspec` | `kyo-test` acceptance suite with one leaf for each scenario | `kyo-test` is the only test framework (section 6) | Call |

## Laws and tests

| Source law (`tests/core-laws/decider_view_reactor_laws_test.mbt`) | Scala (`DeciderViewReactorLaws`) |
| --- | --- |
| Decider fold empty identity, associativity, `decide_from` equivalence and no-op invariance | Same laws |
| Decider `map_command`, `map_event` and `map_rejection` functor identity and composition | Same laws |
| Decider `combine` product state, command routing and terminal conjunction | Same laws |
| View fold identity, associativity, `map_event` functor laws and `combine` product equivalence | Same laws |
| Reactor monoid `combine` laws and `map_event` / `map_command` functor laws | Same laws |
| Either functor, swap involution and branch predicate laws | Not ported (DVR-4) |

The generators follow the source generators: commands with amounts from -100 to 499, so the laws
also cover the zero and negative amounts that the Decider rejects (`Deposit(0)`) or accepts
(`Open(0)`), and events with positive amounts. They use `Gen.oneOf` of the cases and `Gen.int` in a
range, with no `Gen.filter`.

The 13 scenarios of the source acceptance feature "Pure Decider, View, and Reactor primitives"
become leaves of `DeciderViewReactorAcceptance`, with the bank account domain of the source as a
test fixture. The unit tests of `decider_test.mbt`, `view_test.mbt` and `reactor_test.mbt` become
suites beside the code.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| Function values have no structural equality, so a law cannot compare two Deciders | The laws compare the results of `fold` and `decide` for generated inputs, as the source laws do |
| A deep event history makes a deep call stack | `foldLeft` on `Chunk` is a loop in the library, with no recursion in user code |
| A user expects a named no-op outcome | The Scaladoc of `decide` states the three outcomes; wave B `CommandOutcome` names them |

## Open Questions

None.
