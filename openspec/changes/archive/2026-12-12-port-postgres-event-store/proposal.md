# Proposal: Port `postgres-event-store` to `eventing-postgres`

## Why

Porting `postgres-event-store` from `moonrockz/eventing` `v0.5.0`
(`1b9a565a75929469951b1a0e41ad7e5273023b37`) adds the durable PostgreSQL implementations of the
Wave B storage contracts (`EventStore`, `CheckpointStore`, and `SnapshotStore`) on top of
`postgres-schema-and-config`, including atomic `append_events` execution, structured `SQLSTATE 23505`
error normalization without error-message parsing, lossless JSONB/`'json_raw'`/`'binary'` payload
and metadata persistence, checked timestamp bounds, and PostgreSQL stream archiving.

## What Changes

- Implement `PgCodec.scala`: `enum PgPayloadKind` (`Jsonb`, `JsonRaw`, `Binary`),
  `PgEncodedPayload`, `PgEncodedMetadata`, `stringContainsNul`, `jsonContainsNul`, canonical JSON
  normalization (ensuring PostgreSQL JSONB key reordering preserves equality across fresh appends,
  reads, and retries), checked PostgreSQL `TIMESTAMPTZ` bounds (rejecting `±infinity` and
  out-of-range instants), lossless `\u0000` round-trips via `'json_raw'` (`BYTEA`), and strict RFC
  8259 + depth/collection/duplicate-key validation.
- Implement `PgErrors.scala`: `SqlState`, `SqlStateError`, `PgErrorKind`, `PgServerErrorInfo`,
  `PgErrorClass`, `PgAppendStatus`, `PgTxContext`, `StreamConflictSnapshot`,
  `UniqueViolationResolution`, `classifyServerError`, `resolveUniqueViolation`,
  `findDuplicateEventId`, and `PgErrorBridge` mapping `kyo.SqlException` and all
  `kyo.SqlServerException` subclasses strictly via structured `sqlState` and constraint fields
  (zero error-message parsing).
- Implement `PgEventStore.scala` (one atomic `append_events` SQL invocation executing in a single
  network roundtrip on a prepared-statement cache hit, `SET LOCAL array_nulls = on`, structured
  `SQLSTATE 23505` normalization with `ExpectedVersion.Any` retry, fresh-transaction retry for
  `40001`/`40P01` with automatic transport retries disabled on appends, stored-row idempotent retry
  reconstruction, `readStream` Forward and Backward, `readAll` ordered by `seq_id` with
  `StreamType` and `BatchSize` filtering, `streamVersion`, `archiveStream`, `isStreamArchived`,
  `open`), leaving `eventing-core` untouched.
- Implement `PgCheckpointStore.scala` (`event_progression` upsert and load) and
  `PgSnapshotStore.scala` (`snapshots` upsert and load with `'jsonb'`/`'json_raw'`/`'binary'`
  fidelity).

## Out of Scope

- Schema DDL, pool lifecycle, and configuration types (covered in `port-postgres-schema-and-config`).
- Dedicated `LISTEN`/`NOTIFY` listener, sequence-gap-aware catch-up, and advisory lock leader
  coordination (covered in `port-postgres-async-coordination`).
- Transactional inline projection hooks and `PgTx` (covered in `port-postgres-inline-projections`).
- Docker-backed real-PostgreSQL conformance and acceptance suites (covered in
  `port-postgres-conformance-testing`).

## Capabilities

### New Capabilities

- `postgres-event-store`: Durable PostgreSQL `EventStore`, `CheckpointStore`, and `SnapshotStore`
  over `kyo-sql-postgres` with atomic `append_events`, structured `SQLSTATE 23505` normalization,
  lossless canonical payload and metadata persistence, and stream archiving.

## Impact

- Adds pure codec and error-classification unit and property-law suites running on JVM, Scala.js,
  and Scala Native without Docker, and implements the durable store classes verified against real
  PostgreSQL in Change 5 (`port-postgres-conformance-testing`).
- Zero changes to `eventing-core`.
