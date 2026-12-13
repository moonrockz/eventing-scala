# Factory language profile: scala3-sbt-kyo

Language and toolchain rules for Scala 3 repositories built with sbt 2, Kyo, `kyo-test`, `scalafmt`, and `mise` (grounded in `moonrockz/eventing-scala`). Core factory skills under `.agents/skills/` name commands by role and resolve them through this file and any repository-specific `.agents/factory/local.md`.

## Command roles

| Role | Command | Notes |
| --- | --- | --- |
| `format` | `sbt "scalafmtAll; scalafmtSbt"` | Formats Scala sources, tests, and sbt build files with `scalafmt`. |
| `format-check` | `sbt "scalafmtCheckAll; scalafmtSbtCheck"` | Verifies formatting without modifying files. |
| `type-check` | `sbt Test/compile` | Compiles main and test sources across projects with compiler warnings enforced; scope to one project with `sbt "<project>/Test/compile"`. |
| `lint` | `sbt "scalafmtCheckAll; scalafmtSbtCheck"` | Runs format check (or `mise run lint` when the repository defines extra linters). |
| `validate` | `mise run validate` | Runs repository validators (`openspec`, bundle checks, or `n/a` when no separate task exists). |
| `unit-tests` | `sbt testFull` | Runs all `kyo-test` suites across JVM, Scala.js, and Scala Native (`sbt "<module>JVM/testFull"` runs one module on the JVM during `Rapid Prototyping`). |
| `filtered-tests` | `sbt "<module>JVM/testOnly <Suite> -- --filter=**<name>*"` | Runs matching `kyo-test` leaves in one module (`*` in one segment, `**` across segments); verify the `kyo-test: N tests` line reports `N > 0`. |
| `property-laws` | `sbt testFull` | Runs `kyo-test-prop` property-based laws across JVM, Scala.js, and Scala Native (scope with `sbt "<lawsModule>JVM/testFull; <lawsModule>JS/testFull; <lawsModule>Native/testFull"`). |
| `acceptance-tests` | `sbt "<acceptanceModule>JVM/testFull; <acceptanceModule>JS/testFull; <acceptanceModule>Native/testFull"` | Runs behavioral and integration test suites for the selected capability without reusing cached sbt 2 results. |
| `build` | `sbt Test/compile` | Compiles all cross-project targets (`mise run build` when the repository defines a build task). |
| `full-check` | `mise run check` | Single full local CI parity gate (`scalafmtCheckAll`, `scalafmtSbtCheck`, `Test/compile`, `testFull`, and repository validators). |
| `wave-gate` | `mise run check` | Squash-wave and pre-push gate (or `sbt "scalafmtCheckAll; scalafmtSbtCheck; testFull"`). |
| `clean-build` | `sbt shutdown && sbt clean && sbt Test/compile` | Stops the sbt server, removes build outputs, and compiles cleanly from scratch. |
| `contracts-and-proofs` | `n/a` | Express interface contracts and pure invariants via Scala 3 `opaque type`s, sealed `enum`s, trait laws, and `kyo-test-prop` properties. |

## Targets and build rules

- **Cross-project targets:** Cross-compiled libraries target JVM (`*JVM`), Scala.js (`*JS`), and Scala Native (`*Native`) under Scala 3 and sbt 2.
- **Target restrictions:** When a module intentionally targets only one runtime (for example, JVM-only or Native-only bindings), document the reason beside its project definition in `build.sbt`.
- **Warnings denied:** Keep strict compiler flags enabled (`-Werror`, `-Wunused:all`, `-Wvalue-discard`, or the repository's `scalacOptions` baseline). Never add a `-Wconf` suppression without a comment stating the reason and the condition to remove it.
- **sbt 2 command joining:** sbt 2 reads all its arguments as one command, so join multiple commands with `;` inside one argument (for example, `sbt "coreJVM/testFull; coreJS/testFull; coreNative/testFull"`).
- **sbt 2 server hygiene:** After editing `build.sbt`, `project/*.scala`, or plugin versions, run `sbt shutdown` before a clean compile so stale sbt 2 server state does not mask build errors.
- **Single-target inner loop (`Rapid Prototyping`):** Use `sbt "<module>JVM/Test/compile"`, `sbt "<module>JVM/testFull"`, or `sbt "<module>JVM/testOnly <Suite> -- --filter=**<name>*"` (add `~` to watch) for fast JVM feedback; defer Scala.js and Scala Native runs until graduation to `Strict`.

## Suites and test invariants

- **Test framework:** Use `kyo-test` (`kyo-test-runner` for effectful specs and `kyo-test-prop` for property-based laws). Do not add MUnit.
- **Zero-test failure rule:** The sbt summary line (`passed: total N`) is not proof: sbt counts a suite as passed when a filter selected none of its leaves. Read the `kyo-test` line of each module (`kyo-test: N tests, P passed, F failed, ...`) and check that `N > 0`. sbt 2 `test` reuses cached results (`cached N` in the summary) and prints no `kyo-test` line, so always use `testFull` for verification evidence.
- **Property-based laws:** Write algebraic, codec, parser, and state-transition laws with `kyo-test-prop`. Generate valid domain inputs by construction, keep shrinkers validity-preserving, and run law suites across JVM, Scala.js, and Scala Native before graduation.
- **Effect and state isolation:** Scope Kyo effect handlers (`Env`, `Var`, `Abort`, `Resource`, clocks, temporary directories) inside each test case so no shared mutable state leaks between tests.
- **Assertions:** Group related independent checks cleanly so one failure does not hide other defects, and keep a focused regression test for every bug or counterexample fixed.

## File kinds and formatting

- **Source and build files:** `.scala` files under `src/main/scala`, `src/test/scala`, and platform-specific source directories (`jvm/`, `js/`, `native/`), plus `build.sbt`, `project/*.scala`, `.scalafmt.conf`, and `.config/mise/config.toml`.
- **Formatting before commit:** Run `sbt "scalafmtAll; scalafmtSbt"` before every commit and verify with `sbt "scalafmtCheckAll; scalafmtSbtCheck"`. Never commit unformatted `.scala` or `.sbt` files.

## Language review checklist

Check these Scala 3 and Kyo items alongside the language-neutral checklist in `.agents/skills/code-review/SKILL.md`:

- **Domain types and smart constructors:** Values with rules use Scala 3 `opaque type` or a `final case class` with a private constructor and a smart constructor returning a typed error (`Result[Error, T]` or `T < Abort[Error]`) rather than raw `String`, `Int`, or thrown exceptions.
- **Discriminated unions and typestate:** Closed alternatives use Scala 3 `enum` with exhaustive pattern matching. Avoid `null`, nullable field clusters, or boolean flags where an `enum` or typestate makes invalid states unrepresentable.
- **Kyo effect purity and boundaries:** Keep core domain logic pure or typed with explicit Kyo effects (`Abort`, `Env`, `Emit`, `Clock`); keep `IO` and external side effects at the shell boundary. Never hide side effects behind `Unsafe` or `.eval` inside pure core packages.
- **Immutability:** Public APIs return immutable collections (`Chunk`, `Vector`, `List`, `Map`); never expose mutable `Array`, `ArrayBuffer`, or `scala.collection.mutable` aliases.
- **Cross-target and test hygiene:** Cross-project changes compile and pass `sbt testFull` across JVM, Scala.js, and Scala Native; `kyo-test` runs execute non-zero tests; no `-Wconf` suppression is added without a documented reason and removal condition.
