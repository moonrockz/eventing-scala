# Tasks

Bead: `eventing-scala-9gj.4.7`

## 1. `PgSqlGuard`, `PgTx`, and `PgInlineProjection`

- [ ] 1.1 Implement pure `@tailrec` `PgSqlGuard.scala` (rejecting leading UTF-8 BOM, scanning CR/LF
  `--` comments, nested `/* /* */ */` block comments, full identifiers with `$`, case-sensitive
  Unicode `$tag$...$tag$` dollar quotes, `'...'`/`E'...'` strings, doubled `""` identifiers, and
  blocking empty/multi-statement `;` and leading `BEGIN`/`START`/`COMMIT`/`END`/`ROLLBACK`/`ABORT`/
  `SAVEPOINT`/`RELEASE`/`PREPARE`/`COMMIT PREPARED`/`ROLLBACK PREPARED`/`DISCARD`/`RESET`/
  `SET TRANSACTION`/`SET SESSION`/`SET LOCAL`).
- [ ] 1.2 Implement `PgTx.scala` (explicit `useIndependentConnection` transaction session with
  `rollbackOnly`, `SET LOCAL standard_conforming_strings = on` and `SET LOCAL array_nulls = on`,
  connection-wide admission control granting `appendInTx` exclusive ownership, per-handle
  `Open`/`Draining`/`Closed` revocation and uninterruptible `revokeAndDrain`, `PgSqlGuard` applied
  on every SQL overload, `execute`/`query`/`queryOne`, `loadCheckpoint`/`saveCheckpoint`, and
  `appendInTx` with recursion guard inside inline hooks) and `PgInlineProjection.scala`.
- [ ] 1.3 Wire `withInlineProjection`, `inlineProjectionNames`, transactional `append` (with
  deferred `pg_notify` after all hooks succeed, and direct `append_events` notify when no hooks are
  registered), and `withTransaction` (with full `appendInTx` savepoint covering insert, decode,
  hooks, hook drain, and `pg_notify`, confirmed `ROLLBACK TO` + `RELEASE` on recoverable errors,
  and whole-tx `rollbackOnly` on `40001`/`40P01`) onto `PgEventStore.scala`.

## 2. Pure unit tests and review

- [ ] 2.1 Add `PgSqlGuardTest.scala` covering all PostgreSQL lexical and control-statement cases
  (leading BOM, CR and LF `--` comments, nested `/* /* */ */` comments, identifiers containing
  `$tag$`, case-sensitive Unicode `$tag$`, `'...'`/`E'...'`, doubled `""`, multi-statement `;`,
  JSONB `?`/`?|`/`?&`, and every forbidden leading statement keyword) running on JVM, Scala.js,
  and Scala Native without Docker.
- [ ] 2.2 Run full `mise run check` (`Strict`), plus read-only `code-review`, fixing all confirmed
  findings before merging into `campaign/wave-d-postgres`.
