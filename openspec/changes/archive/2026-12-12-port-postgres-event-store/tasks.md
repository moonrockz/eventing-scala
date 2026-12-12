# Tasks

Bead: `eventing-scala-9gj.4.5`

## 1. Pure PostgreSQL codec and structured error normalization

- [x] 1.1 Implement `PgCodec.scala` (`enum PgPayloadKind`, `PgEncodedPayload`, `PgEncodedMetadata`,
  `stringContainsNul`, `jsonContainsNul`, canonical JSON normalization for JSONB key-order
  invariance, checked PostgreSQL `TIMESTAMPTZ` bounds, strict JSON/metadata validation,
  `'jsonb'`/`'json_raw'`/`'binary'` encode/decode using `Maybe` at optional Scala boundaries, and
  `encodeExpectedVersion`).
- [x] 1.2 Implement `PgErrors.scala` (`SqlState`, `SqlStateError`, `PgErrorKind`,
  `PgServerErrorInfo`, `PgErrorClass`, `PgAppendStatus`, `PgTxContext`, `StreamConflictSnapshot`,
  `UniqueViolationResolution`, `classifyServerError`, `resolveUniqueViolation`,
  `findDuplicateEventId`, and `PgErrorBridge` mapping all `kyo.SqlServerException` and
  pool/transport `kyo.SqlException` subclasses).

## 2. Durable `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore`

- [x] 2.1 Implement `PgEventStore.scala` (atomic `append_events` execution with `SET LOCAL array_nulls = on`,
  structured `SQLSTATE 23505` normalization and fresh-transaction `40001`/`40P01` retry with
  automatic transport retries off, stored-row idempotent retry reconstruction, `readStream`
  Forward/Backward, `readAll` with `StreamType`/`BatchSize`, `streamVersion`, `archiveStream`,
  `isStreamArchived`, `open`).
- [x] 2.2 Implement `PgCheckpointStore.scala` (`event_progression` upsert and load) and
  `PgSnapshotStore.scala` (`snapshots` upsert and load with `'jsonb'`/`'json_raw'`/`'binary'` and
  checked `TIMESTAMPTZ` extraction).

## 3. Pure unit/law tests and review

- [x] 3.1 Add `PgCodecTest.scala`, `PgCodecLaws.scala` (including JSONB key-order canonicalization,
  `\u0000` `'json_raw'` routing, timestamp range bounds, and `±infinity` rejection),
  `PgErrorsTest.scala` (including all `kyo.SqlServerException` subclasses and constraint-name
  discrimination), and `PgErrorsLaws.scala` running on JVM, Scala.js, and Scala Native without
  Docker. (Real-PostgreSQL conformance and store edge cases — changed-payload positional retry
  after later append, non-positional duplicates, backward page boundaries, `Exact(Long.MaxValue)`,
  corrupt rows, lower-value checkpoint/snapshot overwrites — are verified in Change 5
  `port-postgres-conformance-testing`.)
- [x] 3.2 Run full `mise run check` (`Strict`), plus read-only `code-review`, fixing all confirmed
  findings before merging into `campaign/wave-d-postgres`.
