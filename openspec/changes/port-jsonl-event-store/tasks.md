# Tasks

Bead: `eventing-scala-9gj.3.2`

## 1. Tracer bullet: pure immutable byte-offset index

- [ ] 1.1 Implement immutable `IndexedRecord`, `StreamIndex`, `StagedFileUpdate`, and `LogIndex`
  (invariant checks for duplicate `EventId`, duplicate `GlobalPosition`, immutable `StreamType`,
  contiguous `StreamVersion`, 64-bit-safe idempotent retry index lookup, `Forward`/`Backward`
  stream slicing, post-filter `BatchSize` global slicing, and transactional `applyStagedUpdates`)
  in `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/LogIndex.scala`.

## 2. `JsonlStore`, `JsonlEventStore`, `JsonlCheckpointStore`, and `JsonlSnapshotStore`

- [ ] 2.1 Implement `JsonlStore[FS <: JsonlFileSystem]` (`open`, manifest creation &
  `LayoutMismatch`/`UnsupportedFormatVersion`/`CorruptManifest` guards, `SingleLog` and `PerStream`
  incremental tail sync, `RepairTornTail` vs `Strict` recovery, `Shared` -> `Exclusive` repair
  upgrade, uninterruptible idempotent `close`, and store handle accessors) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlStore.scala`.
- [ ] 2.2 Implement `JsonlEventStore[FS]`, `JsonlCheckpointStore[FS]`, and `JsonlSnapshotStore[FS]`
  in `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlStore.scala` (or dedicated sibling
  files) with exact append validation order, overflow preflight before `clock.now`, single-buffer
  atomic batch writes, lazy `readRange` payload loading, and per-key atomic checkpoints/snapshots.

## 3. Unit tests and shared conformance over `InMemoryFileSystem`

- [ ] 3.1 Add `JsonlStoreTest.scala` covering manifest creation and mismatch/future-version/corrupt
  rejection, `SingleLog` and `PerStream` layout isolation (asserting no redundant global index file
  on disk in `PerStream`), lazy `readRangeCalls` accounting, cross-handle incremental tail sync,
  shrink/replacement rebuild, torn-tail `RepairTornTail` vs `Strict`, mid-file corruption rejection,
  checkpoint/snapshot persistence and key-mismatch rejection, `LockTimeoutExceeded` mapping,
  64-bit boundary reads/retries, and `close` lifecycle idempotency and post-close `StorageError`.
- [ ] 3.2 Add `JsonlInMemoryConformanceTest.scala` extending `EventStoreConformanceSuite` and
  executing all 7 shared conformance checks for BOTH `JsonlLayout.SingleLog` and
  `JsonlLayout.PerStream` over `InMemoryFileSystem` on JVM, Scala.js, and Scala Native.

## 4. Verification and review

- [ ] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native across all workspace modules.
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-jsonl-event-store`,
  and fix all confirmed findings before merging into `campaign/wave-c`.
