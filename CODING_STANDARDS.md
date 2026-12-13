# Coding Standards

These standards apply to all Scala modules, tests and build code in `moonrockz/eventing-scala`. This
file is the single reference for how code is modeled, written, tested and reviewed.
[AGENTS.md](AGENTS.md) describes the workflow and points here.

The review checklist that enforces these rules is in
[.agents/skills/code-review/SKILL.md](.agents/skills/code-review/SKILL.md). The testing workflow is
in [.agents/skills/test-director/SKILL.md](.agents/skills/test-director/SKILL.md). Scala 3, sbt 2
and Kyo idioms are in [.agents/skills/scala-kyo-guide/SKILL.md](.agents/skills/scala-kyo-guide/SKILL.md).

These rules keep the rules of the MoonBit source
([moonrockz/eventing CODING_STANDARDS.md](https://github.com/moonrockz/eventing/blob/main/CODING_STANDARDS.md))
and state them for Scala. When a rule here and the source disagree, this file wins for this
repository.

## 1. Functional core, imperative shell

- Put domain rules, Deciders, Views, Reactors, stream and version algebra, event envelope
  invariants, codecs, upcasters and projection folds in pure functions. Keep I/O, databases, file
  systems, network calls, clocks, ID generators and orchestration in a thin imperative shell.
- Pass all dependencies and inputs explicitly, including `Clock`, `IdGenerator`, randomness and
  configuration. Domain code must never read hidden global or process state.
- Return values, domain events or command lists from the core for the shell to persist or execute.
- All Kyo modules (`kyo-data`, `kyo-prelude`, `kyo-core`, `kyo-schema`, `kyo-schema-json`, and
  the other `kyo-*` artifacts of the pinned release) are standard and available across the
  repository (Owner decision, 2026-12-11). Add only the Kyo dependencies that a module actually
  needs, and do not reimplement functionality that Kyo already provides (for example JSON or
  structured values). Non-Kyo runtime dependencies in `eventing-core` still need an accepted
  OpenSpec change stating the reason.
- Keep the functional core and imperative shell split by concern, not by forbidding Kyo in
  `eventing-core`: domain value types, Deciders, Views, Reactors, codecs and upcasters stay pure
  with no side effects and no Kyo effects, while the `EventStore` contract, runners, and services
  in `eventing-core` use Kyo effects (`kyo-core`).
- Local mutation inside a function is allowed only for a measured performance need. Give the reason
  in a comment. Keep it encapsulated: no mutable alias escapes, and the observable behavior stays
  pure.

### Functional Scala

Write functional Scala in the core and in the shell (Owner request, 2026-12-10). A port of
MoonBit code that uses mutation, loops or `raise` becomes immutable values, folds and typed errors
(see the port notes in the scala-kyo-guide skill). The code review checks these rules.

- **Referential transparency.** A function gives the same result for the same inputs. A core
  function has no side effect: it does not log, print, or read or write state outside its
  arguments. You can replace a call with its result and the behavior does not change. In the shell,
  a side effect is a Kyo effect in the effect row, not a hidden action.
- **Total functions.** A function returns a value for each input of its type. Do not use partial
  operations: `.head`, `.last`, `.tail`, `.reduce` or `.max` on a collection that can be empty;
  `.get` on `Option`, `Maybe`, `Either` or `Try`; `apply` on a `Map` or an index that can be
  absent; `asInstanceOf`. Use `headOption`, `Maybe`, `fold`, `getOrElse` or a pattern match. When an
  input can be incorrect, make the input type narrower (section 3) or return a typed error.
- **Errors are values.** The core returns `kyo.Result[E, A]` with a closed error type. It does not
  use `throw`, `try`, `catch` or `Try`. Reserve `Either[A, B]` for true symmetric disjoint sums
  where neither branch is an error (for example `Decider.combine`). The shell uses `Abort[E]`
  (section 2).
- **Data and functions are separate.** Model data as `enum` and `final case class` values. Put
  operations in companion objects, `extension` methods and pure functions. Do not use
  implementation inheritance (an `abstract class`, or a `trait` method that a subclass overrides) to
  change behavior. A `trait` is a port (open-closed, section 3) or a type class.
- **Type classes.** When a capability depends on a type, for example the codec of an event type,
  make it a type class (`trait EventCodec[E]`) with `given` instances, and ask for it with `using`.
  Do not find an instance at runtime by class, `ClassTag` or reflection.
- **Behavior is a value.** A Decider, a View and a Reactor are immutable values that hold pure
  functions (for example `decide`, `evolve` and the initial state). Combinators compose them and
  return new values. Each combinator and each type class instance has laws in a `*Laws` suite
  (section 6).
- **Folds, not loops.** Compute a result with `foldLeft`, `map`, `flatMap`, `collect` or tail
  recursion (`@tailrec`). Do not use `while`, `var` or `return` in the core, except for the local
  mutation above.
- **No `Unit` in the core.** A core function that returns `Unit` can only do a side effect, so the
  core has none. A core function returns a value.

## 2. Effects with Kyo (imperative shell and store contract)

Kyo is the standard effect and data library of the repository. Domain value types, Deciders, Views,
Reactors, codecs and upcasters stay pure (no effect row `A < S` and no side effects). The
`EventStore` contract, adapters, subscriptions, projections, runners, clocks, ID generators and
test harnesses use Kyo effects.

- Give each effectful operation a precise effect row: `A < (Async & Abort[StoreError])`, not a
  wide row and not `Throwable`. The row is part of the public API.
- Model expected failures as typed errors in `Abort[E]`, with `E` a closed domain error type
  (`enum` or `sealed trait`). Do not use `Abort[Throwable]` or `Abort[String]` for domain failures.
  Convert a library exception into a typed error at the boundary where it enters.
- Discharge effects only at an edge: an application entry point, a test, or an adapter boundary
  that states why. Do not call `.eval`, `Sync.Unsafe.*` or `AllowUnsafe` in library code. A use of
  an unsafe API needs a comment with the reason and the condition to remove it.
- Acquire and release resources (connections, files, fibers) with `Scope`, so release happens on
  success, failure and interruption.
- Read time through Kyo `Clock` or an explicit `Clock` input, never through `System.currentTimeMillis`
  or `Instant.now`. Generate identifiers through an explicit `IdGenerator`.
- Use the monadic style (`map`, `for`) by default. Use `kyo-direct` only where a dense suspension
  graph makes the monadic form hard to read.

## 3. Domain Modeling Made Functional

Apply *Domain Modeling Made Functional* (DMMF). No primitive obsession. Parse, do not validate. Make
invalid states unrepresentable. These rules come before convenience, and the `code-reviewer` agent
checks them first.

### Algebraic data types

Model the domain with algebraic data types (ADTs), the Scala form of the DMMF types (Owner request,
2026-12-10). An ADT is data with no behavior that changes state. Functions over the ADT give the
behavior.

- **Three kinds of type.** A simple type is one value with rules (an `opaque type`). A sum type
  (DMMF choice type) is one of a closed set of cases (an `enum`). A product type (DMMF record type)
  is a set of fields that occur together (a `final case class`). Compose larger types from these
  parts.
- **Make the type count the valid states.** Choose sums and products so that each value of the type
  is a valid state, and each valid state has one value. Replace two fields that can contradict each
  other (a `Boolean` flag and a `Maybe` field, for example) with a sum type whose cases carry only
  the data of their state.
- **ADTs for each domain concept.** Model commands, events, states, rejections, errors and results
  as ADTs. For example, the events of a Decider are the cases of one `enum`, and a state with a
  lifecycle is an `enum` of its states, not a record with status flags.
- **`enum` first.** Use an `enum` for a sum type. Use a `sealed trait` only when a case must also be
  a type of its own elsewhere (typestate, or a case that is part of two sums), and give the reason in
  the Scaladoc.
- **Functions over ADTs.** Handle a sum with an exhaustive `match` or with a `fold` on the type.
  Put the functions in the companion or in `extension` methods, not in methods that each case
  overrides.
- **Generic and recursive ADTs.** Use a type parameter when the shape is the same for many types,
  for example a result of a decision over any event type. Use a recursive ADT for a tree or a chain,
  and give it a fold.

### Ubiquitous language

- Name types, cases, fields and functions with the terms of [CONTEXT.md](CONTEXT.md), the same
  terms as the source of the port. Do not use a term of its `_Avoid_` lists. Add a new domain term to
  `CONTEXT.md` in the same change.
- Make the type signature tell the domain story. A reader must know the inputs, the output and each
  failure of a workflow from its signature only.

### Domain types and smart constructors

- When a value has rules, give it a dedicated type. Do not pass a raw `String`, `Int`, `Long`,
  `Seq` or `Map` for it. Examples: `StreamId`, `StreamCategory`, `StreamVersion`, `GlobalPosition`,
  `EventId`, `EventType`, `SchemaVersion`, `CorrelationId`, `CausationId`, `ProjectionName`,
  `SnapshotVersion` and `BatchSize`.
- Use an `opaque type` for a single wrapped value, with its companion as the only way to make one:

  ```scala
  opaque type StreamId = String

  object StreamId:
    def parse(text: String): Result[StreamIdError, StreamId] = ...
    extension (id: StreamId) def value: String = id
  ```

- Use `final case class Foo private (...)` for a product with rules. In Scala 3 a private
  constructor also makes `apply` and `copy` private. Expose one smart constructor that returns
  `Result[FooError, Foo]`.
- Parse once at the boundary where raw input enters. After that, pass the domain type and do not
  check the same rules again.
- Do not write `isValid*` or `validate*` boolean helpers in place of parsing into a domain type.
- Report each parse failure with a typed error that names the input and the rule it broke. Never
  match on the text of an error message.
- When a value is valid by construction, give a total constructor, such as a constant
  (`StreamVersion.first`) or a total derivation from another valid domain value.
- Free text or opaque payloads with no structural rules can stay `String` or a byte type. Say so in
  the Scaladoc when it is not obvious.

### Discriminated unions and typestate

- Represent alternatives with a sum type (`enum`, see Algebraic data types), not with nullable
  fields, boolean flags or string codes. Examples: `ExpectedVersion` (`NoStream`, `Any`, `StreamExists`,
  `Exact(StreamVersion)`), `ReadDirection` (`Forward`, `Backward`), `AppendResult`.
- Handle alternatives with exhaustive pattern matching. `-Werror` turns a missing case into a
  compile error. Do not add a wildcard case that hides a new variant.
- Use typestate when operations depend on lifecycle or order, for example an unrecorded
  `ProposedEvent` and a persisted `StoredEvent` that carries `StreamVersion` and `GlobalPosition`.
  Give each state a distinct type and expose only valid transitions.

### Workflows as pipelines

- Model each workflow as a function from a command or an input to events or an output, with a
  typed error. Example: a Decider's `decide` is `(Command, State) => Result[Rejection, Chunk[Event]]`.
  Give a function shape that occurs again a name with a type alias, for example
  `type Evolve[S, E] = (S, E) => S`.
- Build a workflow from small steps that compose. Chain the steps that can fail with a `for`
  comprehension over `Result` (railway-oriented programming). Do not nest `match` expressions only
  to pass an error along.
- Pass the dependencies of a workflow as function parameters or as fields of an immutable value. Do
  not use a dependency injection framework, a service locator or a global object.
- When a caller needs every failure, for example a parse of a DTO with many fields, collect all
  failures in a non-empty collection of typed errors. When a step needs the result of the step
  before it, stop at the first failure.

### Errors in the domain

- Keep three kinds of failure apart. A domain error is an expected result of a rule, and it is a
  value (`kyo.Result[E, A]`). An infrastructure error is a failure of I/O, and it belongs to the
  shell (`Abort[E]`). A defect is a bug, and only `assert` or `require` shows it.
- Give each module its own closed error type. When a workflow combines steps with different error
  types, map each error to the error type of the workflow. Inside a module, a Scala 3 union type
  (`E1 | E2`) can combine them. A public API uses a named closed type.

### Boundary DTOs and core models

- Keep wire DTOs and persistence rows separate from core domain types when their representations or
  rules differ. Connect them through explicit `EventCodec`, `Upcaster` and `toDomain` /
  `fromDomain` functions.
- Core types must not leak SQL schemas, wire encodings or storage assumptions.
- Never persist a derived field that can contradict the event log.

### Open-closed extensibility

- Model pluggable store backends, codecs, upcasters, projections and checkpoint stores with traits
  or function values, not with a `match` over backend names.

### Immutability and null

- Public values are immutable through their whole value graph. Use Kyo `Chunk` or
  `scala.collection.immutable` collections. Never expose an `Array`, a mutable collection or a
  `var`.
- Do not use `null`. Use Kyo `Maybe` for an optional value. Convert a `null` from a Java API at the
  boundary.
- Express state changes as transitions that return new values.

## 4. Modules and targets

- Each module is an sbt project under `modules/<name>/`, with the artifact name `eventing-<name>`.
  The root project only aggregates.
- `eventing-core` holds the pure domain primitives and the Kyo-based core contracts (section 1). Each storage adapter (in-memory, JSONL, SQLite, PostgreSQL,
  IndexedDB) is its own module, so a user adds only the adapters that they need.
- Each module is a cross project for the JVM, Scala.js and Scala Native (Owner decision,
  2026-12-10), with `CrossType.Pure` (one source tree). It builds and tests on each of the three
  targets locally (`mise run test`) and in CI (one job for each target). This is the Scala form of the
  four-target rule of the source.
- Put code that only one target can run (a driver, a file system, a browser API) in a module of its
  own, with the targets that it supports, and say why in `build.sbt`. Put per-target code in
  `jvm/`, `js/` or `native/` source folders only when the behavior is the same on each target.
  Example: an IndexedDB adapter is Scala.js only.
- When a module gets a new cross project, add its target projects to the `test:jvm`, `test:js` and
  `test:native` tasks in `.config/mise/config.toml`.

## 5. Scala language and build conventions

- Use Scala 3 syntax: significant indentation, `enum`, `given`/`using`, `extension`, `opaque type`.
  `scalafmt` rewrites to the new syntax (`.scalafmt.conf`).
- Compiler options include `-Werror` and `-Wunused:all`. Do not add `@nowarn` or a weaker option
  without a comment with the reason and the condition to remove it. Keep the scope as narrow as
  possible.
- Do not throw an exception for a fault that a caller or external input can cause. Use a typed
  error. `require` and `assert` are only for programming errors that a test can show.
- Give each public item a Scaladoc comment that agrees with its behavior. Write documentation,
  comments, specs and commit messages in ASD-STE100 Simplified Technical English.
- Run `mise run format` before you commit. `mise run lint`, `mise run validate` and `mise run test`
  must pass.
- Pin each library version in `build.sbt` (one `val` for each library family). Do not use a version
  range or a snapshot.
- Add each Kyo dependency with `kyo("<module>")` in `build.sbt`, not with `"io.getkyo" %% ...`.
  Kyo 1.0.0-RC7 publishes `kyo-kernel` (JVM) with JMH at compile scope. `kyo(...)` puts a JMH
  exclusion into the published POM, so a user of a module does not get JMH, and
  `ThisBuild / excludeDependencies` keeps JMH off each class path of the build.
  `checkKyoDependencies` (in `mise run lint`) fails for a Kyo dependency without the exclusion.
- Write automation in Scala: an sbt task or a Scala CLI script. Do not add shell or PowerShell
  scripts with logic. A mise task can call one or two commands.

### Scala 3 features for simple code

Use the Scala 3 feature that states the domain with the least code. Simple code is the target: a
reader must understand a type or a function without knowledge of an advanced language feature.

| Need | Use |
| --- | --- |
| Choice type | `enum`, with parameters on a case when it has data |
| Simple type with rules | `opaque type` with a companion `parse` and `extension` accessors (no runtime cost) |
| Record type with rules | `final case class Foo private (...)` with one smart constructor |
| Operations on a type | `extension` methods in the companion object |
| Capability for a type | A type class: `trait`, `given` instance, `using` clause, and `derives` when a derivation exists |
| Steps that can fail | `for` over `Result` in the core, `for` over `A < S` in the shell |
| Combined error types inside a module | Union type `E1 \| E2` |
| Function shape with a domain name | Type alias, for example `type Evolve[S, E] = (S, E) => S` |
| Optional parameters | Named arguments with default values, not a builder or overloads |
| All cases handled | `match` with no wildcard on a closed type |

Do not use these features, because they make the code harder to read and give no gain in this
library. An accepted OpenSpec change can allow one, and must state the reason.

- Implicit conversions (`Conversion`) and the Scala 2 `implicit` keyword.
- Macros and `inline` metaprogramming.
- Type class hierarchies over higher-kinded types (`Functor`, `Monad`) and tagless final. Kyo is
  the effect system. Do not add Cats, ZIO or another effect library.
- Type-level computation (match types, `compiletime` operations) for a rule that a smart
  constructor can check.
- Variance annotations and type bounds that the API does not need.
- Operators with symbol names, unless the domain uses the symbol.

## 6. Testing: unit, property laws, acceptance and conformance

- **Framework:** Use [`kyo-test`](https://github.com/getkyo/kyo/tree/v1.0.0-RC7/kyo-test) for every
  suite (Owner decision, 2026-12-10). Extend `Test[S]` for unit, acceptance and conformance suites,
  and `PropertyTest[S]` for property laws. Do not add MUnit, ScalaTest, ScalaCheck or another test
  framework. `kyo-test` runs a Kyo computation as a test body, so a test of the shell needs no
  `.eval` and no unsafe call.
- **Unit and smart constructor tests:** Keep focused unit and regression tests beside each module
  in `src/test/scala`. Test each rule of a smart constructor with values on each side of the limit.
- **Assertions:** Assert on whole values where practical, so one failure shows the full difference.
  Do not weaken an assertion to make a test pass.
- **Property laws (`*Laws` suites):** State algebraic laws for Deciders, Views, Reactors, codecs,
  upcasters and parsers with `PropertyTest` and `forAll`. Generate valid domain inputs by
  construction with `Gen` (`map`, `flatMap`, `Gen.derive`), not with `Gen.filter` on a narrow rule,
  so shrinking stays inside the valid domain. Keep the default fixed seed (`randomize = false`), and
  set `numSamples` when the default (100) is not correct for the law. To replay a failure, use
  `forAllSeeded` with the seed from the failure report.
- **Acceptance (`*Acceptance` suites):** Exercise public APIs and describe observable behavior.
  Keep scenario state local to each test.
- **EventStore conformance:** One shared contract suite covers append order, `ExpectedVersion`
  optimistic concurrency, stream reads, global log reads, subscriptions and checkpoints, snapshots
  and error semantics. Every `EventStore` implementation MUST pass the same suite. Keep the scenarios
  in step with the source conformance suite (see [PORTING.md](PORTING.md)).
- **Containers:** A suite that starts a container (for example PostgreSQL) states that it needs a
  Docker Engine. When Docker is not available, it cancels its leaves with `assume` (a skip, not a
  pass); when `EVENTING_REQUIRE_DOCKER=true`, it fails. CI sets this variable in each job that runs a
  container suite.
- **Zero tests is a failure:** Never accept a module or test leg that ran zero tests as passing.
  `kyo-test` fails a leaf that evaluated no assertion. It does not fail a run that found no leaves,
  so check the test counts (see the test director).
- **Build wiring:** Each module with tests gets `kyoTestSettings` in `build.sbt`. The
  `sbt-kyo-test` plugin is built for sbt 1, so the build adds the `kyo-test-runner` dependency and
  the `kyo.test.runner.SbtFramework` framework by hand.

## 7. Standards enforcement

Every change is reviewed against this file and [AGENTS.md](AGENTS.md) before a pull request opens or
merges, with the checklist in [.agents/skills/code-review/SKILL.md](.agents/skills/code-review/SKILL.md).
