# Tasks

Bead: `eventing-scala-9gj.4.5`

## 1. Pure PostgreSQL codec and structured error normalization

- [ ] 1.1 Implement `PgCodec.scala` (`PgPayloadKind`, `PgEncodedPayload`, `PgEncodedMetadata`,
  `stringContainsNul`, `jsonContainsNul`, strict JSON/metadata validation, `'jsonb'`/`'json_raw'`/
  `'binary'` encode/decode, and `encodeExpectedVersion`).
- [ ] 1.2 Implement `PgErrors.scala` (`SqlState`, `SqlStateError`, `PgErrorKind`,
  `PgServerErrorInfo`, `PgErrorClass`, `PgAppendStatus`, `PgTxContext`, `StreamConflictSnapshot`,
  `UniqueViolationResolution`, `classifyServerError`, `resolveUniqueViolation`,
  `findDuplicateEventId`, and `PgErrorBridge` for `kyo.SqlException` / `kyo.SqlServerException`).

## 2. Durable `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore`

- [ ] 2.1 Implement `PgEventStore.scala` (single-roundtrip `append_events` execution, `SQLSTATE 23505`
  & transient concurrency retry/normalization, stored-row idempotent retry reconstruction,
  `readStream` Forward/Backward, `readAll` with `StreamType`/`BatchSize`, `streamVersion`,
  `archiveStream`, `isStreamArchived`, `open`).
- [ ] 2.2 Implement `PgCheckpointStore.scala` (`event_progression` upsert/load) and
  `PgSnapshotStore.scala` (`snapshots` upsert/load with `'jsonb'`/`'json_raw'`/`'binary'` support).

## 3. Pure unit/law tests and review

- [ ] 3.1 Add `PgCodecTest.scala`, `PgCodecLaws.scala`, `PgErrorsTest.scala`, and `PgErrorsLaws.scala`
  running on JVM, Scala.js, and Scala Native without Docker.
- [ ] 3.2 Run `mise run lint`, `mise run validate`, and `postgresJVM/testFull`, `postgresJS/testFull`,
  `postgresNative/testFull` (`Strict`), plus read-only `code-review`, fixing all confirmed findings
  before merging into `campaign/wave-d-postgres`.
