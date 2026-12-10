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
- `url(...)` is deprecated. Use `uri("...").toURL`. Use `License.Apache2` for `licenses`.
- Build output is under `target/out/jvm/scala-<version>/<module>/`.
- The first `sbt` call starts a server; later calls connect to it and are fast. `sbt shutdown`
  stops it.
- Add a library with one version `val` for each family in `build.sbt`:

  ```scala
  val kyoVersion = "1.0.0-RC7"
  libraryDependencies += "io.getkyo" %% "kyo-core" % kyoVersion
  ```

- Scala 3.9 on JDK 25 prints a `sun.misc.Unsafe` warning from `scala.runtime.LazyVals` at run time.
  It is not a compiler warning and does not fail the build.

## Domain types

```scala
opaque type StreamId = String

object StreamId:
  def parse(text: String): Either[StreamIdError, StreamId] =
    if text.isEmpty then Left(StreamIdError.Empty)
    else Right(text)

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
- `Maybe`, `Result` and `Chunk` are in `kyo-data`, which works without the effect system. Whether
  `eventing-core` can use them is an open Owner decision in [PORTING.md](../../../PORTING.md).

## Port notes (MoonBit to Scala)

| MoonBit | Scala |
| --- | --- |
| `fn Foo::Foo(...) -> Foo raise FooError` (smart constructor) | `object Foo: def parse(...): Either[FooError, Foo]` (core) |
| Private struct fields | `opaque type` or `final case class Foo private (...)` |
| `enum` with payloads | `enum` with parameters |
| `suberror FooError` | `enum FooError` (core) or `Abort[FooError]` (shell) |
| `async fn ... raise E` | `A < (Async & Abort[E])` |
| `pub(open) trait` | `trait` |
| `ReadOnlyArray[T]` | `Vector[T]`, `List[T]` or `Chunk[T]` |
| `snake_case` names | `camelCase` names (see [CONTEXT.md](../../../CONTEXT.md)) |
