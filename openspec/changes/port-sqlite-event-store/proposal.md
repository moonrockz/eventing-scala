# Proposal

## Why

With `sqlite-connection-schema` providing validated SQLite configuration, `STRICT` schema setup,
and FIFO connection serialization on `kyo-sql-sqlite`, `eventing-sqlite` needs the durable
`EventStore`, `CheckpointStore`, and `SnapshotStore` implementations verified against the shared
Wave B `EventStore` Conformance Suite across JVM, Scala.js (Node.js), and Scala Native.

## What Changes

- Port `sqlite-event-store` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into package
  `moonrockz.eventing.sqlite`:
  - Boundary row DTOs and pure codec (`SqliteRowCodec`) encoding and decoding `eventing_events`
    and `eventing_snapshots` rows with strict RFC 8259 persistable `Payload.Json` (`kyo.Structure.Value`)
    validation, lossless `Payload.Binary` + `ContentType` BLOB persistence, `EventMetadata` JSON
    object encoding/decoding, and exact 64-bit `GlobalPosition`, `StreamVersion`, and `Timestamp`
    round-tripping.
  - `SqliteEventStore` implementing `moonrockz.eventing.EventStore`:
    - `append` inside an explicit `BEGIN IMMEDIATE` transaction with pre-transaction intra-batch
      `EventId` deduplication, `ExpectedVersion` checking, positional `EventId`-slice idempotent
      retry, `StreamType` consistency enforcement, empty-batch no-op handling, `INSERT ... RETURNING
      global_position`, and structured `SqlServerConstraintViolationException` (`sqlState == "23505"`)
      error normalization without message-text parsing.
    - `readStream` (Forward/Backward, optional inclusive `fromVersion`, optional `BatchSize`),
      `readAll` (ordered by `GlobalPosition`, optional exclusive `afterPosition`, optional
      `StreamType` filter using `idx_eventing_events_stream_type_global_pos`, optional `BatchSize`),
      and `streamVersion`.
  - `SqliteCheckpointStore` implementing `moonrockz.eventing.CheckpointStore` with atomic
    `BEGIN IMMEDIATE` upsert timestamped by `SqliteDatabase`'s injected `EventClock`.
  - `SqliteSnapshotStore` implementing `moonrockz.eventing.SnapshotStore` with atomic
    `BEGIN IMMEDIATE` upsert preserving both `Payload.Json` and `Payload.Binary`.
  - Factory accessors on `SqliteDatabase`: `eventStore`, `checkpointStore`, `snapshotStore`.
- Add unit tests, row-codec/error-normalization tests, WAL file reopen durability tests, and
  shared `EventStoreConformanceSuite` suites running both in-memory and file-backed WAL modes on
  JVM, Scala.js (Node.js), and Scala Native.

## Capabilities

### New Capabilities

- `sqlite-event-store`: Durable SQLite `EventStore`, `CheckpointStore`, and `SnapshotStore`
  implementations with `BEGIN IMMEDIATE` atomic appends, structured unique-constraint
  normalization, idempotent `EventId` retries, lossless JSON/binary payload persistence, and full
  shared conformance verification across JVM, Scala.js, and Scala Native.

### Modified Capabilities

None.

## Out of Scope

- Transactional inline projection hooks (`SqliteTransaction`, `SqliteInlineProjection`, and
  `SqliteEventStore.withInlineProjection` / `SqliteDatabase.eventStore(inlineProjections = ...)`)
  (covered by `port-sqlite-inline-projections`).
- PostgreSQL adapter (`eventing-postgres`, covered by Wave D.2).

## Tracking

- Wave epic: `eventing-scala-9gj.4`
- Bead: `eventing-scala-9gj.4.2`

## Impact

- Module: `eventing-sqlite` (`modules/sqlite`), cross-built and tested on JVM, Scala.js (Node.js),
  and Scala Native.
- Depends on `port-sqlite-connection-schema` (`eventing-scala-9gj.4.1`).
