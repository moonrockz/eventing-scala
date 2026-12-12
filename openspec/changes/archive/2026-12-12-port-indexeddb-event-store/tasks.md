# Tasks: `port-indexeddb-event-store`

Bead: eventing-scala-9gj.7.2

## 1. Pure `IndexedDbEngine` and store implementations (`modules/indexeddb-core`)

- [x] 1.1 Implement `IndexedDbEngine[B <: IdbBackend]`, `IndexedDbEventStore[B]`, `IndexedDbCheckpointStore[B]`, and `IndexedDbSnapshotStore[B]` in `modules/indexeddb-core/src/main/scala/moonrockz/eventing/indexeddb/core/IndexedDbEngine.scala` with closed-first guards (including `readAll(afterPosition = Long.MaxValue)`), intra-batch duplicate check, settled positional retry precedence (ignoring changed payload/metadata/type/schemaVersion while enforcing `StreamType`), empty-batch handling, checked `Long.MaxValue` coordinate arithmetic, admitted-only `IdbTxStep.SampleClock`, canonical `AppendResult`, insert-only `Add` for events, `readStream` Forward/Backward, `readAll` typed/untyped, `streamVersion`, checkpoints, snapshots, and first-close-reason lifecycle.
- [x] 1.2 Add table-driven unit tests in `modules/indexeddb-core/src/test/scala/` covering every append/retry precedence case (including changed-content positional retry, tip duplicates under `Any`/`StreamExists`/`Exact`, `StreamType` conflicts, empty batches, `Long.MaxValue` ceilings and ahead-of-head `Exact(Long.MaxValue)`), `BigNum(1)`/`BigNum(1.25)` canonical `AppendResult` equality, counting/panicking/`EventClock.fromKyoClock` clock tests, concurrent `InMemoryIdbBackend` writes (overlapping appends, disjoint event/checkpoint writers, rollback, cancelled waiter, two-writer timestamp commit ordering), binary slice isolation, and all operations after `Explicit`/`VersionChange`/`Abnormal` close (including `readAll(afterPosition = Long.MaxValue)` and first-reason preservation).

## 2. Scala.js `IndexedDbStore` facade (`modules/indexeddb`)

- [x] 2.1 Implement `IndexedDbStore`, `IndexedDbEventStore`, `IndexedDbCheckpointStore`, and `IndexedDbSnapshotStore` in `modules/indexeddb/src/main/scala/moonrockz/eventing/indexeddb/IndexedDbStore.scala` (`open`, `scoped`, `close`, `isClosed`, `closeReason`, store accessors).
- [x] 2.2 Verify `BrowserIdbBackend` omits absent `stream_type` on JS event objects, copies binary slices into standalone `Uint8Array` instances, uses insert-only `Add` with evidence-based `by_event_id` constraint classification (`DuplicateEventId` vs `StorageError`), samples `SampleClock` only on admitted appends while preserving scoped `EventClock.fromKyoClock`, and rejects drifted format-1 schemas (with a valid MoonBit v0.5.0 schema fixture as positive control).

## 3. Shared Phase 1 `EventStore` conformance suites

- [x] 3.1 Implement `InMemoryIdbConformanceTest.scala` in `modules/indexeddb-core/src/test/scala/` executing all 7 shared `ConformanceChecks` (plus untyped-stream `StreamType`-filtered `readAll` and fixture close verification) across JVM, Scala.js, and Scala Native.
- [x] 3.2 Implement `FakeIdbConformanceTest.scala` in `modules/indexeddb/src/test/scala/` executing all 7 shared `ConformanceChecks` against `fake-indexeddb`, plus close-and-reopen persistence of canonical JSON/binary events, checkpoints, binary-slice snapshots, counting/panicking/`fromKyoClock` clock tests, `Explicit`/`VersionChange`/`Abnormal` close lifecycle checks across all store operations (including `readAll(afterPosition = Long.MaxValue)`), and interrupted-append positional retry recovery (with raw primary-key / `by_stream_version` / `by_event_id` collision injection rollback verified in `BrowserIdbBackendTest`).
- [x] 3.3 Run focused verification across `indexeddbCoreJVM`, `indexeddbCoreJS`, `indexeddbCoreNative`, and `indexeddb`, then run Code Review and fix all findings before merging into `campaign/wave-e-indexeddb` (graduating to full `Strict` + Chromium gate in Change 3 before marking parity).
