# Tasks

Bead: `eventing-scala-9gj.4.6`

## 1. Pure notification wire codec and sequence-gap watermark tracker

- [ ] 1.1 Implement `EventNotification.scala` (`EventNotification`, `EventNotificationError`,
  semantic 4-field JSON serialization and strict RFC 8259 parsing accepting missing/null
  `stream_type`, exact positive signed 64-bit `last_seq_id` and 32-bit `event_count`, and rejecting
  malformed leading-zero numbers like `01`).
- [ ] 1.2 Implement `SequenceGapTracker.scala` (`PgXid8` unsigned 64-bit, `PgTxSnapshot`,
  `PgSnapshotError`, `PendingGap` with fresh reader `fenceXid`, `SkippedGap`, `CatchUpStatus`,
  `GapStepResult`, and pure immutable `SequenceGapTracker` state machine with explicit `now`,
  `Long.MaxValue` guard, backwards elapsed-time clamping, and `<= checkpoint` filtering).

## 2. Dedicated-connection listener, gap-aware catch-up, and leader coordinator

- [ ] 2.1 Implement `PgNotificationListener.scala` (`NotificationPollResult`, `PgListenerError`,
  bracketed dedicated `PostgresConnection`, pre-return `LISTEN`, `backendPid`, background
  `conn.receive` pump publishing `Frame | Failed | Closed`, single-waiter `ConcurrentWait`,
  non-consuming timeout arbitration off the wire reader, malformed-frame recovery, concurrent
  uninterruptible `close`, and `scoped`).
- [ ] 2.2 Implement `GapAwareCatchUp.scala` (`GapCatchUpSummary`, MVCC-consistent
  `readAllWithSnapshot`, fresh reader `pg_current_xact_id()` fence reservation on gap detection,
  serialized `load -> read -> handle -> save -> tracker`, `StreamType` post-gap filtering,
  `catchUpOnce`, and `catchUpAll`).
- [ ] 2.3 Implement `PgLeaderCoordinator.scala` (`PgCoordinatorError`, `LeaseAcquisition`,
  `PgLeaderLease` with bracketed dedicated `PostgresConnection`, quoted signed 64-bit `bigint`
  lock keys supporting `Long.MinValue`, `backendPid`, `verifyHeld`, checked `release`,
  I/O-interrupting `close`, `isReleased`, `tryAcquire`, and `tryAcquireForProjection`).

## 3. Pure unit/law tests and review

- [ ] 3.1 Add `EventNotificationTest.scala` (including `01` rejection, `Long.MaxValue` / `Int.MaxValue`
  boundaries, missing/null `stream_type`, and PostgreSQL `jsonb::text` reordered formatting),
  `SequenceGapTrackerTest.scala` (including reversed-XID fence counterexample regression,
  `Long.MaxValue` boundary, backwards elapsed time clamp, and `<= checkpoint` ignoring), and
  `SequenceGapTrackerLaws.scala` passing on JVM, Scala.js, and Scala Native without Docker.
- [ ] 3.2 Run full `mise run check` (`Strict`), plus read-only `code-review`, fixing all confirmed
  findings before merging into `campaign/wave-d-postgres`.
