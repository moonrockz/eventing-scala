---
name: test-director
description: Directs eventing-scala testing strategy, verification mode selection, and test execution. Enforces Strict mode by default, permits opt-in Focused (one capability) or Rapid Prototyping (fast inner loop) only on an explicit user signal, and gives the exact sbt and mise commands for each mode.
---

# Test director

This skill is the single source of truth for testing strategy, verification modes and test
execution in `moonrockz/eventing-scala`. The `test-director` agents in `.claude/agents/`,
`.cursor/agents/` and `.codex/agents/` only point here. Change rules only here. The rules for test
design (unit, laws, acceptance, conformance) are in section 6 of
[CODING_STANDARDS.md](../../../CODING_STANDARDS.md).

## Verification modes

| Mode | Activation | Scope | Commands |
| --- | --- | --- | --- |
| **`Strict`** | **Default**, always active unless the user opts out | Every module and every target that a module builds for: lint, validate, build, test | `mise run check` |
| **`Focused`** | **Opt-in**, on an explicit user signal that names a capability | Full unit, law and acceptance rigor for the modules of that capability, on the three targets | `sbt "<module>JVM/testFull; <module>JS/testFull; <module>Native/testFull"`, `mise run lint`, `mise run openspec:validate` |
| **`Rapid Prototyping`** | **Opt-in**, on an explicit user signal | One thin slice, one module, one target (usually the JVM), filtered tests | `sbt "~<module>JVM/testOnly <Suite> -- --filter=**<name>*"` |

- Never move from `Strict` to another mode without an explicit user signal.
- Every task in `Focused` or `Rapid Prototyping` MUST graduate to `Strict` before a push to a pull
  request, a merge, or a tick in `openspec/changes/<name>/tasks.md`.
- Campaign exception: a merge of a working branch into the integration branch of its landing wave is
  not the merge that needs `Strict`. The integration branch graduates before its pull request opens
  and before each later push. See [SOFTWARE_FACTORY.md](../../../SOFTWARE_FACTORY.md#campaign-flow).

## Invariants in every mode

1. Never weaken an assertion, skip a test, or mark a test as ignored to get a pass.
2. Never accept a compiler warning: the build uses `-Werror`. Do not add `@nowarn` to get a pass.
3. A module or test leg that ran zero tests is a failure. The sbt suite summary line
   (`passed: total N`) alone is not proof because sbt counts a suite as passed even when a filter
   selects zero leaves. Likewise, `kyo-test`'s own `Runner.done()` line (`kyo-test: N tests, ...`)
   is **not** authoritative across forked JVMs (`Test / fork := true`, where `SbtRunner` reports
   `0 tests` on the master runner) or Scala.js / Scala Native (where `JsFramework` and
   `NativeFramework` ignore `slaveRunner`'s `send` callback and report only one worker's count).
   Read the `[test-counts]` line emitted by `project/TestCountPlugin.scala` for every project
   (`[test-counts] <projectId>: S suite(s), T test(s) (P passed, F failed, K skipped)`), which
   aggregates every `sbt.testing.Event` emitted via `EventHandler` across forked JVMs, JS slaves,
   and Native slaves and fails automatically when `S > 0 && T == 0`. On forked JVM modules, sbt 2
   may print an intermediate cumulative `[test-counts]` line per fork batch; read the final
   `[test-counts]` line directly preceding `passed: total S` and cross-check `S` against sbt's
   `passed: total S` line for each module. sbt 2 `test` reuses cached results (`cached N` in the
   summary) and skips executing listeners; `mise run test` uses `sbt testFull`, which runs every
   test.
4. A flaky test is a bug. File a bead and correct the cause. Do not run it again until it passes.
5. Tests are isolated: no shared mutable state between tests, no fixed ports, no files outside a
   temporary folder, and no dependency on test order.
6. Tests do not read secrets or network services, except a container suite that states that it
   needs a Docker Engine (see CODING_STANDARDS.md).
7. Format before a commit (`mise run format`). The pre-commit hook checks it.

## Strict gate (pre-push and pre-pull-request)

1. `mise run check`: `sbt shutdown` (so a new sbt server loads the current build, as in CI),
   `lint` (`scalafmt` checks, yamllint), `validate` (OpenSpec strict), `build`
   (`sbt Test/compile`) and `test` (`sbt testFull`).
2. The tests run on each target: JVM, Scala.js and Scala Native. `mise run test` runs all three;
   CI runs one job for each (`mise run test:jvm`, `test:js`, `test:native`). Check the
   `[test-counts]` line of each project on each target (`T > 0` and `P == T` with `F == 0`,
   `K == 0`). A target or module that ran zero tests is a failure.
3. For an EventStore adapter, the shared conformance suite runs against it.
4. When a change touches a container suite and Docker is available, run it with
   `EVENTING_REQUIRE_DOCKER=true`.

## Useful sbt commands

sbt 2 reads all its arguments as one command, so join commands with `;` in one argument.

| Purpose | Command |
| --- | --- |
| All tests, no cached results | `sbt testFull` |
| All tests, cached results where the inputs did not change | `sbt test` |
| One module on one target | `sbt "coreJVM/testFull"` (or `coreJS`, `coreNative`) |
| One suite | `sbt "coreJVM/testOnly moonrockz.eventing.EventingTest"` |
| Leaves by path (`kyo-test` glob on the dot-joined path: `*` in one segment, `**` across segments) | `sbt "coreJVM/testOnly moonrockz.eventing.EventingTest -- --filter=**repository"` |
| Watch one suite | `sbt "~coreJVM/testOnly moonrockz.eventing.EventingTest"` |
| Compile with tests | `sbt Test/compile` |

## Report

When you run narrowed checks, state the active mode, the capability or slice, the exact commands,
the test counts, and each check that waits for graduation. When you claim `Strict`, give the
`mise run check` result and the test count of each module.
