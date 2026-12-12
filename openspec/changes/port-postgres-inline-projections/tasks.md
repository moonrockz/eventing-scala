# Tasks

Bead: `eventing-scala-9gj.4.7`

## 1. `PgSqlGuard`, `PgTx`, and `PgInlineProjection`

- [ ] 1.1 Implement pure `@tailrec` `PgSqlGuard.scala` (PostgreSQL lexer blocking BOM-prefixed or
  plain transaction/session-control statements and multi-statement `;` before reaching PostgreSQL).
- [ ] 1.2 Implement `PgTx.scala` (atomic `Open`/`Draining`/`Closed` admission/drain state machine,
  per-handle `FifoGate`, `execute`/`query`/`queryOne` across `PgQuery`/`PgSql`/`RawSql`,
  `loadCheckpoint`/`saveCheckpoint`, `appendInTx` with savepoint recovery and recursion guard inside
  inline hooks) and `PgInlineProjection.scala` (open trait + companion factory).
- [ ] 1.3 Wire `withInlineProjection`, `inlineProjectionNames`, transactional `append` with deferred
  `pg_notify`, and `withTransaction` onto `PgEventStore.scala`, ensuring uninterruptible rollback
  and zero pooled-connection leaks on abort, panic, or caller interruption.

## 2. Pure unit tests and review

- [ ] 2.1 Add `PgSqlGuardTest.scala` covering all PostgreSQL lexer edge cases (BOM, `E'...'`,
  dollar quotes, nested `/* /* */ */` comments, forbidden leading keywords, multi-statement `;`,
  JSONB `?`/`?|`/`?&`) running on JVM, Scala.js, and Scala Native without Docker.
- [ ] 2.2 Run `mise run lint`, `mise run validate`, and `postgresJVM/testFull`, `postgresJS/testFull`,
  `postgresNative/testFull` (`Strict`), plus read-only `code-review`, fixing all confirmed findings
  before merging into `campaign/wave-d-postgres`.
