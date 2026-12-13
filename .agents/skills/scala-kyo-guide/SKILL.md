---
name: scala-kyo-guide
description: Scala 3.9, sbt 2 and Kyo 1.0 idioms for eventing-scala - domain types with opaque types and private constructors, enums, effect rows (A < S), Abort, Sync, Async, Scope, handlers, and sbt 2 command syntax. Use when you write or review Scala code or build files in this repository.
---

# Scala 3, sbt 2 and Kyo guide

This guide gives the idioms. The rules are in [CODING_STANDARDS.md](../../../CODING_STANDARDS.md);
when this guide and the standards disagree, the standards win.

Versions: Scala `3.9.0`, sbt `2.1.2`, JDK 25 (Temurin), Kyo `1.0.0-RC7` (built with Scala 3.9.0).
The examples below compile with `-Werror -Wunused:all` on these versions (checked 2026-12-10).
For a Kyo API that this guide does not show, read the module README at the pinned tag
(`https://github.com/getkyo/kyo/tree/v1.0.0-RC7`), or run a small case. Do not guess an API name.

## sbt 2

- sbt 2 reads all its command-line arguments as one command. Use `sbt "compile; test"`, not
  `sbt compile test`. The mise tasks already do this.
- `url(...)` is deprecated. `homepage` takes a `URI`: use `uri("...")`. Use `License.Apache2` for
  `licenses`.
- Build output is under `target/out/jvm/scala-<version>/eventing-<name>/` (the artifact name).
- The first `sbt` call starts a server; later calls connect to it and are fast. A running server
  can hold an old build, so a check can pass locally and fail in CI. `sbt shutdown` stops the
  server; `mise run check` does this first.
- Add a library with one version `val` for each family in `build.sbt` (and wrap every Kyo
  dependency in `kyo(...)` so JMH stays excluded):

  ```scala
  val kyoVersion = "1.0.0-RC7"
  libraryDependencies += kyo("kyo-core")
  ```

- Scala 3.9 on JDK 25 prints a `sun.misc.Unsafe` warning from `scala.runtime.LazyVals` at run time.
  It is not a compiler warning and does not fail the build.

## Domain types

```scala
import kyo.Result

opaque type StreamId = String

object StreamId:
  def parse(text: String): Result[StreamIdError, StreamId] =
    if text.isEmpty then Result.fail(StreamIdError.Empty)
    else Result.succeed(text)

  extension (id: StreamId) def value: String = id

enum StreamIdError:
  case Empty
  case TooLong(length: Int, max: Int)
```

- Inside `object StreamId`, the compiler knows that `StreamId` is a `String`. Outside, it does not.
  So only the companion can make a `StreamId`.
- For a product with rules, use `final case class Foo private (a: A, b: B)` and a smart constructor
  in the companion. In Scala 3 the private constructor also makes `apply` and `copy` private.
- Use `enum` for closed alternatives and for error types. With `-Werror`, a match that misses a case
  does not compile.

## Kyo effects

`A < S` is a computation that gives an `A` and needs the effects `S`. `S` is an intersection of
effect markers: `Sync`, `Async`, `Abort[E]`, `Env[R]`, `Var[V]`, `Emit[V]`, `Scope`. A plain value
is already an `A < Any`; there is no `pure`. `import kyo.*` brings all the types.

```scala
import kyo.*

enum StoreError:
  case Conflict(expected: Long, actual: Long)
  case Unavailable(reason: String)

trait EventStore:
  def append(stream: StreamId, events: Chunk[Event]): Long < (Async & Abort[StoreError])
```

| Need | Kyo |
| --- | --- |
| A side effect | `Sync.defer(expr)` |
| A typed failure | `Abort.fail(error)`; handle with `Abort.run(v)`, which gives `Result[E, A]` |
| Run steps in order over a collection | `Kyo.foreach(xs)(f)`, `Kyo.collectAll(xs)` |
| Run steps in parallel | `Async.foreach(xs, concurrency = n)(f)`, `Async.zip(a, b)` |
| Shared mutable state in the shell | `AtomicRef.init(initial)`, then `get`, `set`, `updateAndGet` |
| Time | `Clock.now` (gives a `kyo.Instant`) |
| A dependency | `Env.get[R]`; give it with `Env.run(value)(v)` |
| Resources | `Scope` (acquire and release on success, failure and interruption) |
| Console output (tools and examples only) | `Console.printLine(text)` |

- Compose with `map` and `for`. `map` and `flatMap` are the same method in Kyo.
- Handlers remove one effect at a time. Chain them with `.handle`:
  `program.handle(Abort.run(_), Env.run(config))`. The order of handlers changes the result type.
- `.eval` gives the value only when no effect is left. Use it in tests and at an edge, never in
  library code.
- `KyoApp` is the entry point of an application: `object Main extends KyoApp: run { ... }`.
- Kyo value types (`Instant`, `Duration`, `Maybe`, `Result`) are opaque or strict. You cannot compare
  them with `null` or with an unrelated type. Use their own methods.
- All Kyo modules of the pinned release (`kyo-data`, `kyo-core`, `kyo-schema`, `kyo-schema-json`,
  etc.) are standard and available across the repository (Owner decision, 2026-12-11). Add only the
  Kyo modules that a module needs, and use Kyo types such as `Maybe`, `Result`, `Chunk` and
  `Structure.Value` rather than reimplementing them. Pure domain units (identifiers, versions,
  metadata, Deciders, Views, Reactors, codecs, upcasters) use no Kyo effect.

## Cross-building (JVM, Scala.js, Scala Native)

- Each module is a `crossProject(JVMPlatform, JSPlatform, NativePlatform)` with
  `CrossType.Pure`. Its sbt projects are `<name>JVM`, `<name>JS` and `<name>Native` (for example
  `coreJS/testFull`).
- Add a Kyo dependency with `kyo("kyo-core")` (a function in `build.sbt`), not with
  `"io.getkyo" %% "kyo-core" % kyoVersion`. Kyo 1.0.0-RC7 `kyo-kernel_3` declares JMH at compile
  scope; `kyo(...)` excludes it from the POM, and `checkKyoDependencies` fails without it.
- In sbt 2, `%%` adds the platform suffix (`_sjs1`, `_native0.5`) from the `platform` setting.
  There is no `%%%`.
- The Scala.js and Scala Native plugins in `project/plugins.sbt` must not be older than those of
  the pinned Kyo release, because an older linker cannot link the Kyo artifacts.
- Shared code cannot use JVM-only APIs: `java.io.File`, `java.nio.file`, threads,
  `java.time.Instant.now`, reflection. Use Kyo (`Clock`, `Path` from `kyo-system`) in the shell.
- The Scala Native link needs a large heap. `.jvmopts` gives sbt `-Xmx4G`. A link with less heap
  fails with `OutOfMemoryError` and can stop the sbt server.
- When an sbt server stops answering (`sbt server did not answer the handshake`), stop it
  (`sbt shutdown`, or end the `java` process of the server in this folder), then run again. To see
  the full error of a crash, run in the foreground: `sbt --server --batch "<command>; exit"`.

## Tests with kyo-test

Every suite uses `kyo-test` (section 6 of CODING_STANDARDS.md). Checked on this build:

```scala
import kyo.test.*

class EventingTest extends Test[Any]:
  "eventing-core" - {
    "has the name of the repository" in {
      assert(Eventing.name == "eventing-scala")
    }
  }
end EventingTest
```

- `"name" - { ... }` is a group: its body runs when the suite registers its tests. Put no assertion
  in a group. `"name" in { ... }` is a leaf: its body is the test.
- A leaf body is a Kyo computation (`Unit < (S & Async & Abort[Any] & Scope)`). A plain `assert`
  lifts into it, and a shell call (for example an `EventStore` operation) runs in it with no `.eval`.
- Use the `kyo-test` `assert` (a power assert), `fail`, `intercept[E]`, `assertEventually`, and
  `typeCheckFailure` for an API that must not compile. A leaf that evaluates no assertion fails.
- `assume(cond, reason)` cancels a leaf (a skip), for example when Docker is not available.
- Extend `PropertyTest[S]` for laws: `forAll(gen) { value => ... }`, one `forAll` on each line.
  `Gen` has `int`, `long`, `string`, `list`, `oneOf`, `frequency`, `map`, `flatMap` and
  `Gen.derive[A]`.
- A suite that needs an extra effect (for example `Env[EventStore]`) declares it in `S` and handles
  it with `.handle` in the leaf or the group.

## Port notes (MoonBit to Scala)

| MoonBit | Scala |
| --- | --- |
| `fn Foo::Foo(...) -> Foo raise FooError` (smart constructor) | `object Foo: def parse(...): Result[FooError, Foo]` (core) |
| Private struct fields | `opaque type` or `final case class Foo private (...)` |
| `enum` with payloads | `enum` with parameters (a sum type) |
| `struct` | `final case class` (a product type) |
| `suberror FooError` | `enum FooError` (core) or `Abort[FooError]` (shell) |
| `async fn ... raise E` | `A < (Async & Abort[E])` |
| `pub(open) trait` | `trait` |
| `ReadOnlyArray[T]` | `Vector[T]`, `List[T]` or `Chunk[T]` |
| `snake_case` names | `camelCase` names (see [CONTEXT.md](../../../CONTEXT.md)) |
| `raise` in a pure function | Return `Result[E, A]`; no `throw` |
| `let mut`, `for` and `while` loops that change state | `foldLeft`, `map`, `collect` or `@tailrec` recursion |
| `mut` struct fields, `Array[T]` that changes | A new immutable value from a transition function; `Chunk[T]` |
| `abort` or `panic` on a programming error | `assert` or `require` only for a programming error; a typed error for an input |
| `pub(open) trait` with methods for a type (codec, ordering) | A type class: `trait EventCodec[E]` with `given` instances and `using` |

The port is functional Scala, not a line-by-line copy of the MoonBit code. See the Functional Scala
rules in section 1 of [CODING_STANDARDS.md](../../../CODING_STANDARDS.md).
