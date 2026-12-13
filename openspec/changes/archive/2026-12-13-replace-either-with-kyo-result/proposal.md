# Proposal

## Why

`moonrockz/eventing-scala` uses Kyo (`kyo-data`, `kyo-prelude`, `kyo-core`, `kyo-schema`) as its
standard data and effect library, yet public smart constructors, parsers, codecs, upcasters,
`Decider`, `DeciderSpec`, inline projections, and storage adapters previously returned Scala's
`Either[E, A]`. That forced callers to bridge `Either` and `kyo.Result` at every boundary
(`.left.map`, `Abort.get` adapters, mixed `Left`/`Right` vs `Result.Failure`/`Result.Success`
matches) and bypassed `kyo.Result`'s unboxed opaque representation and union-error composition.

On 2026-12-13 the owner requested replacing `Either` with `kyo.Result` across all fallible
contracts (especially public-facing smart constructors, parsers, and domain contracts) while
retaining `Either` strictly where it models a symmetric disjoint sum rather than success-or-error.

## What Changes

- **BREAKING (`eventing-core`):**
  - Change all smart constructors and bounded arithmetic (`StreamId`, `StreamType`, `EventId`,
    `EventType`, `CorrelationId`, `CausationId`, `ProjectionName`, `ContentType`, `StreamVersion`,
    `GlobalPosition`, `SchemaVersion`, `SnapshotVersion`, `BatchSize`, `Timestamp`, `RetryPolicy`,
    `SnapshotPolicy`) to return `kyo.Result[E, A]`.
  - Change `Decide[C, S, E, R]` and `Decider.decideFrom` to return `Result[R, Chunk[E]]`. Keep
    `Decider.combine` using `Either[C, C2]`, `Either[E, E2]`, and `Either[R, R2]` as symmetric
    coproducts.
  - Change `EventCodec`, `SnapshotCodec`, and `Upcaster` (`Upcast`, `forEventType`, `apply`) to
    return `Result[CodecError, ...]`.
  - Update `DeciderRunner`, `SnapshotSupport`, and `Projections` to lift `Result` directly via
    `Abort.get` and propagate `Result.Panic` explicitly.
- **BREAKING (`eventing-testkit`, `eventing-conformance`):**
  - Change `WhenResult.outcome` to `Result[R, Chunk[E]]`, `thenEvents` / `thenNoEvents` /
    `thenRejected` to return `Result[BddAssertionError, WhenResult[S, E, R]]`, and
    `SequentialIdGenerator.parsePrefix` to return `Result[SequentialIdGeneratorError, String]`.
- **BREAKING (storage adapters `memory`, `jsonl`, `sqlite`, `postgres`, `indexeddb-core`, `indexeddb`):**
  - Migrate all public config, identifier, key, record, notification, SQL-guard, and codec parsers,
    `IndexedDbInlineProjection.project`, and internal fallible helpers from `Either` to `kyo.Result`.
- **Docs, coding standards, and OpenSpec specifications:**
  - Update `docs/_docs/guides/*.md`, `modules/docs-examples`, `modules/contracts`,
    `CODING_STANDARDS.md`, `.agents/skills/scala-kyo-guide/SKILL.md`, and all six affected main
    specs under `openspec/specs/`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `decider-view-reactor`: `Decide[C, S, E, R]` and `Decider.decideFrom` return `Result[R, Chunk[E]]`
  (`Result.Success(events)`, `Result.Success(Chunk.empty)`, `Result.Failure(rejection)`).
- `event-store-contract`: `DeciderRunner` handles `Result.Success(Chunk.empty)` and
  `Result.Failure(rejection)` from `Decider.decide` and lifts codec/batch results via `Abort.get`.
- `testing-kits`: `Given`/`WhenResult` assertions return `Result[BddAssertionError, WhenResult[S, E, R]]`
  and `SequentialIdGenerator.parsePrefix` returns `Result[SequentialIdGeneratorError, String]`.
- `postgres-schema-and-config`: PostgreSQL configuration smart constructors return `kyo.Result`.
- `indexeddb-schema-and-config`: IndexedDB configuration smart constructors and `IdbKeys` codecs
  return `kyo.Result`.
- `indexeddb-inline-projections-and-sync`: `IndexedDbInlineProjection.project` returns
  `Result[EventStoreError, Chunk[IdbProjectionOp]]` with explicit rollback and `StorageError`
  normalization on `Result.Panic` for W3C IndexedDB callback parity.

## Out of Scope

- `Decider.combine`'s symmetric disjoint sums (`Either[C, C2]`, `Either[E, E2]`, `Either[R, R2]`),
  where neither branch represents an error.
- Private sbt build plugins under `project/` (`DocsSitePlugin`, `ReleasePlugin`, `ContractsPlugin`),
  which run on sbt's build classpath without Kyo dependencies.
- Changing wire formats (`contracts/v0.1.0`) or `EventStore` Kyo `Abort[EventStoreError]` effect
  rows.
