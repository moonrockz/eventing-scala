# Port of moonrockz/eventing

This repository ports [moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit) to
Scala 3, with Kyo as the effect library of the imperative shell. [openspec/port.yaml](openspec/port.yaml)
is the machine-checked manifest for the pinned source, capability map, and parity status (verified
offline by `mise run port:status` and against a source clone by `mission-control-tools port check`).
This file records the owner decisions, shared contracts pin, and parity rules. The method is in
[.agents/skills/porting/SKILL.md](.agents/skills/porting/SKILL.md).

## Pinned source

| Item | Value |
| --- | --- |
| Repository | `https://github.com/moonrockz/eventing` |
| Tag | `v0.5.0` |
| Commit | `1b9a565a75929469951b1a0e41ad7e5273023b37` |
| Requirements | `openspec/specs/<capability>/spec.md` at that commit |
| Code and tests | `pkgs/`, `tests/` at that commit |
| Shared contracts pin | `contracts/` `v0.1.0` from commit `5cdf1e628ee4c2e8609b33c0603399ac4eed1450` (verified by `mise run validate:contracts` and `modules/contracts`) |

Read the source at the pinned commit, not at `main`:

```shell
git clone https://github.com/moonrockz/eventing.git .dev/ref/eventing
git -C .dev/ref/eventing checkout 1b9a565a75929469951b1a0e41ad7e5273023b37
```

To move the pin, open a change that updates `openspec/port.yaml` and this table, runs
`mission-control-tools port check --source <path> --compare <ref>` to list the source requirements
that changed between the two commits, updates the status of each affected capability, and passes
`mise run port:status`.

## Supplemental pin for Git and archives

[PR #34](https://github.com/moonrockz/eventing/pull/34) at
`8fd25bd9738cc1baf9ef35e81ac81bad10081394` supplies only these two capabilities.
[The supplemental map](openspec/port-git.yaml) includes every source capability for
Mission Control. The other additions since v0.5.0 are the existing shared contracts
(Scala consumer verification only) and edits to two out-of-scope TypeScript specs.
Neither changes the baseline. Run `mise run port:status` to check both maps and
`mise exec -- mission-control-tools port check --manifest openspec/port-git.yaml --source <clone>`
to check the supplemental revision against the source.

| Source capability | Requirements | Modules | Status |
| --- | --- | --- | --- |
| `git-journal` | 5 | `eventing-git-core`, `eventing-git` (JVM, Node.js, Native) | ported |
| `stream-archives` | 3 | `eventing-git-core` | ported |

## Capability map

Status values: `not started`, `in progress` (an OpenSpec change exists), `ported` (archived into
`openspec/specs/`, all source requirements mapped), `partial` (archived with recorded gaps),
`out of scope` (an Owner decision with a reason).

The owner approved this wave plan on 2026-12-10. The epic bead of the campaign records it. A
change to the plan needs a new approval.

| Source capability | Source requirements | Target module | Wave | Status |
| --- | --- | --- | --- | --- |
| `event-primitives` | 7 | `eventing-core` | A | ported |
| `decider-view-reactor` | 6 | `eventing-core` | A | ported |
| `event-codec-upcasting` | 4 | `eventing-core` | A | ported |
| `event-store-contract` | 8 | `eventing-core` (contract), `eventing-conformance` (suite) | B | ported |
| `in-memory-event-store` | 4 | `eventing-memory` | B | ported |
| `testing-kits` | 3 | `eventing-testkit` | B | ported |
| `jsonl-format-and-config` | 5 | `eventing-jsonl` | C | ported |
| `jsonl-event-store` | 7 | `eventing-jsonl` | C | ported |
| `jsonl-runtime-and-recovery` | 5 | `eventing-jsonl` | C | ported |
| `sqlite-connection-schema` | 6 | `eventing-sqlite` | D | ported |
| `sqlite-event-store` | 6 | `eventing-sqlite` | D | ported |
| `sqlite-inline-projections` | 4 | `eventing-sqlite` | D | ported |
| `postgres-schema-and-config` | 4 | `eventing-postgres` | D | ported |
| `postgres-event-store` | 6 | `eventing-postgres` | D | ported |
| `postgres-async-coordination` | 4 | `eventing-postgres` | D | ported |
| `postgres-inline-projections` | 4 | `eventing-postgres` | D | ported |
| `postgres-conformance-testing` | 4 | `eventing-postgres` (`postgres-it`) | D | ported |
| `indexeddb-schema-and-config` | 5 | `eventing-indexeddb-core`, `eventing-indexeddb` | E | ported |
| `indexeddb-event-store` | 5 | `eventing-indexeddb-core`, `eventing-indexeddb` | E | ported |
| `indexeddb-inline-projections-and-sync` | 4 | `eventing-indexeddb-core`, `eventing-indexeddb` (`indexeddb-browser-harness`) | E | ported |
| `docs-site` | 4 | Replaced post-campaign by `scala-docs-site` (`docs/`, `modules/docs-examples`) | — | out of scope |
| `ts-js-bridge` | 4 | Owned by `moonrockz/eventing` | — | out of scope |
| `ts-npm-sdk` | 5 | Owned by `moonrockz/eventing` | — | out of scope |
| `ts-storage-adapters` | 6 | Owned by `moonrockz/eventing` | — | out of scope |

Wave A is the pure core. Wave B is the store contract, the conformance suite, the in-memory store
and the test kits, which every adapter needs. Waves C, D, and E are the storage adapters.

## Open Owner decisions

None — all capabilities in the `v0.5.0` capability map are assigned to Waves A–E or marked
`out of scope`.

## Answered Owner decisions

| Decision | Answer | Date |
| --- | --- | --- |
| Test framework | `kyo-test` for every suite (`Test` and `PropertyTest`), no other framework. See section 6 of [CODING_STANDARDS.md](CODING_STANDARDS.md) | 2026-12-10 |
| Targets | JVM, Scala.js and Scala Native. Each module is a cross project and tests on the three targets. See section 4 of [CODING_STANDARDS.md](CODING_STANDARDS.md) | 2026-12-10 |
| `kyo-data` in `eventing-core` | Superseded on 2026-12-11: all Kyo modules (`kyo-data`, `kyo-core`, `kyo-schema`, `kyo-schema-json`, etc.) are standard and available as needed across modules, including `eventing-core`. Add only the Kyo dependencies a module needs, and do not reimplement Kyo functionality. Pure domain types, Deciders, Views, Reactors, codecs and upcasters stay pure; `event-store-contract` stays in `eventing-core` with Kyo effects. See sections 1 and 2 of [CODING_STANDARDS.md](CODING_STANDARDS.md) | 2026-12-11 |
| Campaign flow | Yes. The port uses the campaign flow of [SOFTWARE_FACTORY.md](SOFTWARE_FACTORY.md#campaign-flow), with the wave plan in the capability map (A to D). The epic bead of the campaign records it | 2026-12-10 |
| Wave C (`eventing-jsonl`) targets | Target all three platforms: JVM, Scala.js (Node.js `fs`), and Scala Native, using pinned Kyo modules (`kyo-schema-json` and `kyo-system`) | 2026-12-11 |
| Wave D adapter drivers | Use the pinned Kyo SQL libraries (`kyo-sql-sqlite` and `kyo-sql-postgres` `1.0.0-RC7`) with no JDBC, targeting JVM, Scala.js (Node.js), and Scala Native. Pure `eventing-postgres` tests run on all 3 targets on macOS and Linux; live-TCP `postgres-it` runs on JVM, Scala.js (Node.js), and Linux Scala Native (`epoll` CI) while macOS Native live-TCP sockets remain blocked upstream by `kyo-net_native0.5_3:1.0.0-RC7`'s stubbed `KqueueBindingsImpl`. `modules/postgres-it` is intentionally unaggregated from `root` (integration-only exception to `CODING_STANDARDS.md` §4) so default `mise run check` stays Docker-free while explicitly checking `postgresIt` formatting, compilation, and Kyo dependencies. | 2026-12-11 |
| TypeScript SDK & JS bridges (`ts-js-bridge`, `ts-npm-sdk`, `ts-storage-adapters`) | Mark `out of scope` in `eventing-scala`. `@moonrockz/eventing` stays owned exclusively by `moonrockz/eventing` (`sdks/ts/`); MoonBit/TS/Scala interoperability is governed by the shared `contracts/` boundary (`v0.1.0` vectors and storage formats). | 2026-12-11 |
| IndexedDB adapter (`indexeddb-schema-and-config`, `indexeddb-event-store`, `indexeddb-inline-projections-and-sync`) | Port as **Wave E** (`eventing-indexeddb`): cross-target pure core (`IdbTransactionProgram`, lossless 8-byte unsigned big-endian `Int64` keys, externally tagged record DTOs, `InMemoryIdbBackend`) built and tested on JVM, Scala.js, and Scala Native, plus a Scala.js browser shell (`IDBFactory` / `BroadcastChannel`) verified with `fake-indexeddb` / browser testing. | 2026-12-11 |
| Documentation site (`docs-site`) | Mark `out of scope` for the `v0.5.0` port campaign. Do not port MoonBit's Telescope site engine (`apps/site/`); replace with a Scala-idiomatic documentation site (Scaladoc 3 + compiled Scala examples) in a dedicated post-campaign change (delivered via `scala-docs-site`: `docs/`, `modules/docs-examples`, `project/DocsSitePlugin.scala`, `mise run check:docs`, and `.github/workflows/docs.yml`). | 2026-12-11 |

## Parity rules

- Each ported requirement keeps the name of its source requirement when the behavior is the same.
- Each difference from the source (a type, an error, an effect row, a target) is in the `design.md`
  of the change, with the reason.
- The Scala conformance suite has a scenario for each scenario of the source conformance suite
  (`tests/event-store-conformance` and the adapter conformance suites). A scenario that does not
  apply is listed with the reason.
- A capability is `ported` only when each of its source requirements maps to a target requirement or
  to a recorded difference.

## Documentation builds

Use `mise run build:docs` for the combined Laika guides and Scaladoc API. Run `mise run check:docs` to verify the compiler output and assembled site. The published root remains `target/docs-site/`.
