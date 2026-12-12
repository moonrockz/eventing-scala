# Tasks

Bead: `eventing-scala-9gj.4.6`

## 1. Pure notification wire codec and sequence-gap watermark tracker

- [ ] 1.1 Implement `EventNotification.scala` (`EventNotification`, `EventNotificationError`, exact
  64-bit JSON parsing and serialization matching `append_events` `pg_notify`).
- [ ] 1.2 Implement `SequenceGapTracker.scala` (`PgXid8` unsigned 64-bit, `PgTxSnapshot`,
  `PgSnapshotError`, `PendingGap`, `SkippedGap`, `CatchUpStatus`, `GapStepResult`, and pure
  immutable `SequenceGapTracker` state machine).

## 2. Dedicated-connection listener, gap-aware catch-up, and leader coordinator

- [ ] 2.1 Implement `PgNotificationListener.scala` (`NotificationPollResult`, `PgListenerError`,
  dedicated `PostgresConnection`, pre-return `LISTEN`, `backendPid`, single-waiter `ConcurrentWait`,
  timeout, concurrent `close`, and `scoped`).
- [ ] 2.2 Implement `GapAwareCatchUp.scala` (`GapCatchUpSummary`, MVCC-consistent
  `readAllWithSnapshot`, `StreamType` post-gap filtering, `catchUpOnce`, `catchUpAll`).
- [ ] 2.3 Implement `PgLeaderCoordinator.scala` (`PgCoordinatorError`, `LeaseAcquisition`,
  `PgLeaderLease` with dedicated `PostgresConnection`, `backendPid`, `verifyHeld`, `release`,
  `close`, `isReleased`, `tryAcquire`, `tryAcquireForProjection`).

## 3. Pure unit/law tests and review

- [ ] 3.1 Add `EventNotificationTest.scala`, `SequenceGapTrackerTest.scala`, and
  `SequenceGapTrackerLaws.scala` passing on JVM, Scala.js, and Scala Native without Docker.
- [ ] 3.2 Run `mise run lint`, `mise run validate`, and `postgresJVM/testFull`, `postgresJS/testFull`,
  `postgresNative/testFull` (`Strict`), plus read-only `code-review`, fixing all confirmed findings
  before merging into `campaign/wave-d-postgres`.
