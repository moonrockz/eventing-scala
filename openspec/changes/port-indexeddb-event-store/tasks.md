# Tasks: `port-indexeddb-event-store`

Bead: eventing-scala-9gj.7.2

## 1. Pure `IndexedDbEngine` and store implementations (`modules/indexeddb-core`)

- [ ] 1.1 Implement `IndexedDbEngine[B <: IdbBackend]`, `IndexedDbEventStore[B]`, `IndexedDbCheckpointStore[B]`, and `IndexedDbSnapshotStore[B]` in `modules/indexeddb-core/src/main/scala/moonrockz/eventing/indexeddb/core/IndexedDbEngine.scala` (atomic `append`, `ExpectedVersion`, `StreamType` immutability, empty-batch precondition check, global `EventId` uniqueness, idempotent retry, `readStream` Forward/Backward, `readAll` typed/untyped + `Long.MaxValue` guard, `streamVersion`, checkpoints, snapshots, close lifecycle).
- [ ] 1.2 Add focused unit tests in `modules/indexeddb-core/src/test/scala/` covering optimistic concurrency, `StreamType` conflicts, empty batches, idempotent retry after subsequent appends, cross-stream `EventId` collisions, `Long.MaxValue` boundaries, binary slice isolation, and close lifecycle (`Explicit`, `VersionChange`, `Abnormal`).

## 2. Scala.js `IndexedDbStore` facade (`modules/indexeddb`)

- [ ] 2.1 Implement `IndexedDbStore`, `IndexedDbEventStore`, `IndexedDbCheckpointStore`, and `IndexedDbSnapshotStore` in `modules/indexeddb/src/main/scala/moonrockz/eventing/indexeddb/IndexedDbStore.scala` (`open`, `scoped`, `close`, `isClosed`, `closeReason`, store accessors).
- [ ] 2.2 Verify `BrowserIdbBackend` omits absent `stream_type` on JS event objects, copies binary slices into standalone `Uint8Array` instances, and normalizes `ConstraintError` on `eventing_events` to `EventStoreError.DuplicateEventId`.

## 3. Shared Phase 1 `EventStore` conformance suites

- [ ] 3.1 Implement `InMemoryIdbConformanceTest.scala` in `modules/indexeddb-core/src/test/scala/` executing all 7 shared `ConformanceChecks` (plus untyped-stream `StreamType`-filtered `readAll` and fixture close verification) across JVM, Scala.js, and Scala Native.
- [ ] 3.2 Implement `FakeIdbConformanceTest.scala` in `modules/indexeddb/src/test/scala/` executing all 7 shared `ConformanceChecks` against `fake-indexeddb`, plus close-and-reopen persistence of JSON/binary events, checkpoints, binary-slice snapshots, and `Explicit`/`VersionChange`/`Abnormal` close lifecycle checks.
- [ ] 3.3 Run focused verification across `indexeddbCoreJVM`, `indexeddbCoreJS`, `indexeddbCoreNative`, and `indexeddb`, then run Code Review and fix all findings before merging into `campaign/wave-e-indexeddb`.
