# Port of moonrockz/eventing

This repository ports [moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit) to
Scala 3, with Kyo as the effect library of the imperative shell. This file is the source of truth
for the pinned source, the capability map and the parity status. The method is in
[.agents/skills/porting/SKILL.md](.agents/skills/porting/SKILL.md).

## Pinned source

| Item | Value |
| --- | --- |
| Repository | `https://github.com/moonrockz/eventing` |
| Tag | `v0.5.0` |
| Commit | `1b9a565a75929469951b1a0e41ad7e5273023b37` |
| Requirements | `openspec/specs/<capability>/spec.md` at that commit |
| Code and tests | `pkgs/`, `tests/` at that commit |

Read the source at the pinned commit, not at `main`:

```shell
git clone https://github.com/moonrockz/eventing.git .dev/ref/eventing
git -C .dev/ref/eventing checkout 1b9a565a75929469951b1a0e41ad7e5273023b37
```

To move the pin, open a change that updates this table, lists the source requirements that changed
between the two commits, and updates the status of each affected capability.

## Capability map

Status values: `not started`, `in progress` (an OpenSpec change exists), `ported` (archived into
`openspec/specs/`, all source requirements mapped), `partial` (archived with recorded gaps),
`out of scope` (an Owner decision with a reason).

The wave of each capability is a proposal. The owner approves the wave plan of the campaign, and
the epic bead of the campaign records it.

| Source capability | Source requirements | Target module | Proposed wave | Status |
| --- | --- | --- | --- | --- |
| `event-primitives` | 7 | `eventing-core` | A | not started |
| `decider-view-reactor` | 6 | `eventing-core` | A | not started |
| `event-codec-upcasting` | 4 | `eventing-core` | A | not started |
| `event-store-contract` | 8 | `eventing-core` (contract), `eventing-conformance` (suite) | B | not started |
| `in-memory-event-store` | 4 | `eventing-memory` | B | not started |
| `testing-kits` | 3 | `eventing-testkit` | B | not started |
| `jsonl-format-and-config` | 5 | `eventing-jsonl` | C | not started |
| `jsonl-event-store` | 7 | `eventing-jsonl` | C | not started |
| `jsonl-runtime-and-recovery` | 5 | `eventing-jsonl` | C | not started |
| `sqlite-connection-schema` | 6 | `eventing-sqlite` | D | not started |
| `sqlite-event-store` | 6 | `eventing-sqlite` | D | not started |
| `sqlite-inline-projections` | 4 | `eventing-sqlite` | D | not started |
| `postgres-schema-and-config` | 4 | `eventing-postgres` | D | not started |
| `postgres-event-store` | 6 | `eventing-postgres` | D | not started |
| `postgres-async-coordination` | 4 | `eventing-postgres` | D | not started |
| `postgres-inline-projections` | 4 | `eventing-postgres` | D | not started |
| `postgres-conformance-testing` | 4 | `eventing-postgres` | D | not started |
| `indexeddb-schema-and-config` | 5 | `eventing-indexeddb` (Scala.js) | Decision | not started |
| `indexeddb-event-store` | 5 | `eventing-indexeddb` (Scala.js) | Decision | not started |
| `indexeddb-inline-projections-and-sync` | 4 | `eventing-indexeddb` (Scala.js) | Decision | not started |
| `docs-site` | 4 | Documentation site | Decision | not started |
| `ts-js-bridge` | 4 | None proposed | Decision | not started |
| `ts-npm-sdk` | 5 | None proposed | Decision | not started |
| `ts-storage-adapters` | 6 | None proposed | Decision | not started |

Wave A is the pure core. Wave B is the store contract, the conformance suite, the in-memory store
and the test kits, which every adapter needs. Waves C and D are the storage adapters. A row with
`Decision` waits for an Owner decision below.

## Open Owner decisions

Record each answer here and in the epic bead of the campaign before the change that needs it.

| Decision | Needed before | Options |
| --- | --- | --- |
| Targets: JVM only, or also Scala.js and Scala Native | Wave A | Kyo supports JVM, JS, Native and WASM. IndexedDB needs Scala.js |
| May `eventing-core` depend on `kyo-data` (`Maybe`, `Result`, `Chunk`) | Wave A | Zero dependencies (as in the source), or `kyo-data` only |
| Adapter drivers: `kyo-sql-sqlite` and `kyo-sql-postgres`, or JDBC | Wave D | `kyo-sql` drivers speak the wire protocol with no JDBC |
| IndexedDB, the TypeScript SDK and its bridges, and the documentation site | Their wave | Port, replace with a Scala equivalent, or mark `out of scope` |

## Answered Owner decisions

| Decision | Answer | Date |
| --- | --- | --- |
| Test framework | `kyo-test` for every suite (`Test` and `PropertyTest`), no other framework. See section 6 of [CODING_STANDARDS.md](CODING_STANDARDS.md) | 2026-12-10 |

## Parity rules

- Each ported requirement keeps the name of its source requirement when the behavior is the same.
- Each difference from the source (a type, an error, an effect row, a target) is in the `design.md`
  of the change, with the reason.
- The Scala conformance suite has a scenario for each scenario of the source conformance suite
  (`tests/event-store-conformance` and the adapter conformance suites). A scenario that does not
  apply is listed with the reason.
- A capability is `ported` only when each of its source requirements maps to a target requirement or
  to a recorded difference.
