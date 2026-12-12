# Proposal: Port `postgres-event-store` to `eventing-postgres`

## Why

With `postgres-schema-and-config` providing validated configuration, Marten-inspired DDL,
`PgSchemaBootstrap`, and `PgPool`, `eventing-postgres` needs the durable PostgreSQL implementations
of the Wave B storage contracts (`EventStore`, `CheckpointStore`, and `SnapshotStore`) plus
PostgreSQL stream archiving, lossless JSONB/`'json_raw'`/`'binary'` payload & metadata codecs, and
structured `SQLSTATE 23505` error normalization without error-message parsing.

## What Changes

- Implement `PgCodec.scala`: strict JSON/metadata validation and encoding (`PgPayloadKind`:
  `Jsonb` / `JsonRaw` / `Binary`, `PgEncodedPayload`, `PgEncodedMetadata`, `stringContainsNul`,
  `jsonContainsNul`, `decodePgPayload`, `decodePgMetadata`) supporting lossless `\u0000` round-trips
  via `'json_raw'` (`BYTEA`) fallback and strict RFC 8259 + depth/collection/duplicate-key checks.
- Implement `PgErrors.scala`: `SqlState`, `SqlStateError`, `PgErrorKind`, `PgServerErrorInfo`,
  `PgErrorClass`, `PgAppendStatus`, `PgTxContext`, `StreamConflictSnapshot`,
  `UniqueViolationResolution`, `classifyServerError`, `resolveUniqueViolation`,
  `findDuplicateEventId`, and `PgErrorBridge` mapping `kyo.SqlException` / `kyo.SqlServerException`
  strictly via structured `sqlState` (zero error-message parsing).
- Implement `PgEventStore.scala` (single-roundtrip `append_events` call on the non-conflicting path,
  structured `SQLSTATE 23505` normalization with `ExpectedVersion.Any` retry, `readStream` Forward
  & Backward, `readAll` ordered by `seq_id` with `StreamType` & `BatchSize` filtering,
  `streamVersion`, `archiveStream`, `isStreamArchived`, `open`).
- Implement `PgCheckpointStore.scala` (`event_progression` upsert & load) and
  `PgSnapshotStore.scala` (`snapshots` upsert & load with `'jsonb'`/`'json_raw'`/`'binary'`
  fidelity).

## Capabilities

### New Capabilities

- `postgres-event-store`: Durable PostgreSQL `EventStore`, `CheckpointStore`, and `SnapshotStore`
  over `kyo-sql-postgres` with single-roundtrip atomic appends, structured `SQLSTATE 23505`
  normalization, lossless payload/metadata persistence, and stream archiving.

## Impact

- Adds pure codec & error-classification unit + law suites running on all 3 targets without Docker,
  and implements the store classes verified against real PostgreSQL in Change 5
  (`port-postgres-conformance-testing`).
