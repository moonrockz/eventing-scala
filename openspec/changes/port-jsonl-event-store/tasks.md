# Tasks

Bead: `eventing-scala-9gj.3.2`

## 1. Tracer bullet: pure immutable byte-offset index

- [x] 1.1 Implement immutable `IndexedRecord`, `StreamIndex`, `StagedFileUpdate`, and `LogIndex`
  (invariant checks for duplicate `EventId`, duplicate `GlobalPosition`, immutable `StreamType`,
  contiguous `StreamVersion`, strictly ascending `SingleLog` positions, canonical `PerStream`
  `streams/<SafeFileStem>.jsonl` path binding, `FileStat` watermarks, 64-bit-safe idempotent retry
  index lookup, `Forward`/`Backward` stream slicing, post-filter `BatchSize` global slicing, and
  transactional `applyStagedUpdates`) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/LogIndex.scala`.

## 2. `JsonlStore`, `JsonlEventStore`, `JsonlCheckpointStore`, and `JsonlSnapshotStore`

- [x] 2.1 Implement `JsonlStore[FS <: JsonlFileSystem]` (`open`, manifest creation &
  version-before-layout `UnsupportedFormatVersion`/`LayoutMismatch`/`CorruptManifest` guards,
  `SingleLog` and `PerStream` incremental tail sync using `FileStat` watermarks, full candidate
  index validation BEFORE any `repairPrefix`, publication ONLY after repairs succeed,
  `RepairTornTail` vs `Strict` recovery preserving complete EOF `v: 2` records, `Shared` ->
  `Exclusive` repair upgrade, body-first lock error precedence, reliable uninterruptible idempotent
  `close: Unit < (Async & Abort[EventStoreError])`, and store handle accessors) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlStore.scala`.
- [x] 2.2 Implement `JsonlEventStore[FS]`, `JsonlCheckpointStore[FS]`, and `JsonlSnapshotStore[FS]`
  in `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlStore.scala` (or dedicated sibling
  files) with pre-write persistable-JSON/scalar-ID/checked-offset/candidate-index validation,
  overflow preflight before `clock.now`, single-buffer atomic batch writes, lazy `readRange`
  payload loading with decoded record-identity verification, and per-key atomic
  checkpoints/snapshots with full key-identity verification.

## 3. Unit tests and shared conformance over `InMemoryFileSystem`

- [x] 3.1 Add `JsonlStoreTest.scala` covering manifest creation and mismatch/future-version
  (known AND unknown layout token)/corrupt rejection, `SingleLog` and `PerStream` layout isolation
  (no redundant global index file; rejecting out-of-order `SingleLog` positions and misfiled
  `PerStream` streams), separate warm-index lazy `readRangeCalls` vs cold-sync reads, cross-handle
  incremental tail sync, shrink/disappearance/equal-size/larger-changed-prefix replacement detection
  and record-identity mismatch rejection, validate-before-repair (zero repairs on cross-file
  duplicate/gap; failed second-of-two repairs leaves published index untouched), torn-tail
  `RepairTornTail` vs `Strict` (including stale/retry/empty with pre-existing torn tail and
  counting clock), complete LF-terminated `v: 2` EOF preservation under both policies, injected
  pre-write/partial-write/post-write-flush/offset-overflow failures, nested `Structure.Value.Bytes`
  rejection alongside legitimate `"AQI="` string, injected lock acquisition and release failures
  preserving body `EventStoreError` and `Result.Panic`, checkpoint/snapshot persistence and
  key-mismatch/stem-collision rejection, 64-bit boundary reads/retries, and `close` concurrency
  latches (active holder drain, queued caller rejection, interrupted closer, and gate failure).
- [x] 3.2 Add `JsonlInMemoryConformanceTest.scala` extending `EventStoreConformanceSuite`,
  wiring `store.close` into fixture cleanup, and executing all 7 shared conformance checks with 7
  verified closes for BOTH `JsonlLayout.SingleLog` and `JsonlLayout.PerStream` (14 checks, 14
  closes) over `InMemoryFileSystem` on JVM, Scala.js, and Scala Native.

## 4. Verification and review

- [x] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native across all workspace modules.
- [x] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-jsonl-event-store`,
  and fix all confirmed findings before merging into `campaign/wave-c`.
