# Proposal

## Why

Wave A introduced a custom `JsonValue` and `JsonNumber` AST in `eventing-core` only because earlier
guidance limited `eventing-core` to `kyo-data`. On 2026-12-11 the owner decided that all Kyo
modules (`kyo-data`, `kyo-core`, `kyo-schema`, `kyo-schema-json`, etc.) are standard and available
across the repository as needed, and that `eventing-scala` should not reimplement functionality that
Kyo already provides.

`kyo-schema` provides `kyo.Structure.Value`, an immutable structured value ADT with built-in
`Schema[Structure.Value]` support and direct interoperability with `kyo-schema-json` (`kyo.Json`,
`kyo.Jsonl`) and the other `kyo-schema-*` codecs. Using `kyo.Structure.Value` for `Payload.Json`
removes the custom JSON AST and prepares `eventing-core` for `kyo-schema`-based codecs and Wave C
JSONL persistence.

## What Changes

- Add `kyo("kyo-schema")` to `eventing-core` (`build.sbt`) and `kyo("kyo-schema-json") % Test` to
  verify JSON round-tripping on all three targets.
- Change `Payload.Json` from `Payload.Json(value: JsonValue)` to
  `Payload.Json(value: kyo.Structure.Value)`.
- Remove the custom `JsonValue`, `JsonNumber`, and `JsonNumberError` types and `JsonValueTest`.
- Update all `eventing-core` tests, acceptance suites, and property laws to use
  `kyo.Structure.Value`, and add a `kyo.Json` round-trip check across JVM, Scala.js, and Scala
  Native.
- Update `CODING_STANDARDS.md`, `PORTING.md`, and the agent skills to record the 2026-12-11 Owner
  decision allowing Kyo modules and Kyo effects in `eventing-core` as needed (keeping pure domain
  units pure while letting `event-store-contract` live in `eventing-core` in Wave B).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `event-primitives` (ported from `moonrockz/eventing` `openspec/specs/event-primitives` at pinned
  revision `v0.5.0`, commit `1b9a565a75929469951b1a0e41ad7e5273023b37`; see `PORTING.md`):
  `Payload.Json` carries `kyo.Structure.Value` from `kyo-schema` instead of a custom `JsonValue` /
  `JsonNumber` ADT.

## Out of Scope

- Adding `EventStore` or Kyo effects to `eventing-core` (belongs to Wave B).
- Adding automatic `Schema[E]` to `EventCodec[E]` derivation helpers (can be proposed separately if
  needed).

## Tracking

- Bead: `eventing-scala-9gj.6` (campaign epic `eventing-scala-9gj`).

## Impact

- Module: `eventing-core` (`modules/core`), cross-built for JVM, Scala.js, and Scala Native.
- Dependencies: `eventing-core` adds `kyo("kyo-schema")` (runtime; depends only on `kyo-data`) and
  `kyo("kyo-schema-json") % Test`, both with JMH exclusion verified by `checkKyoDependencies`.
- Breaking API change before any release (`0.1.0-SNAPSHOT`): `JsonValue`, `JsonNumber`, and
  `JsonNumberError` are removed in favor of `kyo.Structure.Value`.
