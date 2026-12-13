package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Fiber
import kyo.Latch
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Span
import kyo.SqlClient
import kyo.SqlConfig
import kyo.SqlException
import kyo.Sync
import kyo.`<`
import kyo.ffi.FfiLoadError
import kyo.internal.sqlite.SqliteBackendFactory
import kyo.millis
import kyo.seconds
import kyo.test.*
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

class SqliteDatabaseTest extends Test:
  private val fixedClock: EventClock =
    EventClock.fixed(
      Timestamp
        .parse(1_700_000_000_000L)
        .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
    )

  private def mustPath(raw: String): SqliteFilePath =
    SqliteFilePath
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimeout(ms: Int): BusyTimeout =
    BusyTimeout
      .parse(ms)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def withTempDir[A, S](prefix: String)(body: String => A < (Async & S)): A < (Async & S) =
    Scope.run {
      for
        dir <- Sync.defer(SqliteTestFs.createTempDir(prefix))
        _ <- Scope.ensure(Async.uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir))))
        out <- body(dir)
      yield out
    }

  private def queryInt(
      db: SqliteDatabase,
      sql: String
  ): Int < (Async & Abort[EventStoreError]) =
    for
      rowOpt <- db.queryOne(sql)
      v <- rowOpt match
        case Maybe.Present(row) =>
          Abort
            .run[SqlException](row.decode[Int](0))
            .map {
              case Result.Success(n)   => n
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
            }
        case Maybe.Absent =>
          Abort.fail(EventStoreError.StorageError(s"Expected row for '$sql'"))
    yield v

  private def queryText(
      db: SqliteDatabase,
      sql: String
  ): String < (Async & Abort[EventStoreError]) =
    for
      rowOpt <- db.queryOne(sql)
      v <- rowOpt match
        case Maybe.Present(row) =>
          Abort
            .run[SqlException](row.decode[String](0))
            .map {
              case Result.Success(s)   => s
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
            }
        case Maybe.Absent =>
          Abort.fail(EventStoreError.StorageError(s"Expected row for '$sql'"))
    yield v

  /** Writes a raw SQLite file directly via `SqliteBackendFactory` (bypassing `SqliteDatabase`) to
    * construct legacy/external database fixtures for preflight and interoperability tests.
    */
  private def awaitSidecarsRemoved(filePath: String, attemptsLeft: Int = 500): Unit < Async =
    Sync
      .defer(!SqliteTestFs.exists(s"$filePath-wal") && !SqliteTestFs.exists(s"$filePath-shm"))
      .map { gone =>
        if gone || attemptsLeft <= 0 then ()
        else Async.sleep(2.millis).andThen(awaitSidecarsRemoved(filePath, attemptsLeft - 1))
      }

  private def createExternalFixture(
      filePath: String,
      statements: List[String]
  ): Unit < (Async & Abort[SqlException]) =
    for
      _ <- Scope.run {
        val url = SqlConfig.Url(
          SqlConfig.Address.Local("sqlite", filePath),
          Absent,
          SqlConfig.Url.Options.default
        )
        val cfg = SqlConfig.default.maxConnections(1).minConnections(1).acquireTimeout(10.seconds)
        for
          client <- new SqliteBackendFactory().open(url, cfg)
          _ <- client.useIndependentConnection { conn =>
            def runAll(rest: List[String]): Unit < (Async & Abort[SqlException]) =
              rest match
                case Nil         => ()
                case sql :: tail =>
                  conn.simpleExecute(sql).andThen(runAll(tail))
            runAll(statements).andThen(conn.simpleQuery("PRAGMA wal_checkpoint(TRUNCATE)").unit)
          }
        yield ()
      }
      _ <- awaitSidecarsRemoved(filePath)
    yield ()

  /** Synthesizes a valid SQLite WAL file containing a page-1 frame with `walUserVersion` (and
    * configurable endianness, commit status, and salt/checksum corruption) from an existing valid
    * SQLite main database file.
    */
  private def buildWalPage1Bytes(
      mainBytes: Chunk[Byte],
      walUserVersion: Int,
      bigEndian: Boolean,
      committed: Boolean = true,
      corruptSalt: Boolean = false,
      corruptChecksum: Boolean = false
  ): Chunk[Byte] =
    val (pageSize, _) = SqliteHeaderGuard
      .parseMainHeader(mainBytes.length.toLong, mainBytes)
      .getOrElse(throw new AssertionError("Expected valid SQLite main DB"))
    val totalLen = 32 + 24 + pageSize
    val out = new Array[Byte](totalLen)
    def putIntBE(arr: Array[Byte], off: Int, v: Int): Unit =
      arr(off) = ((v >>> 24) & 0xff).toByte
      arr(off + 1) = ((v >>> 16) & 0xff).toByte
      arr(off + 2) = ((v >>> 8) & 0xff).toByte
      arr(off + 3) = (v & 0xff).toByte
    def checksum(arr: Array[Byte], start: Int, len: Int, init0: Int, init1: Int): (Int, Int) =
      @tailrec
      def loop(off: Int, s0: Int, s1: Int): (Int, Int) =
        if off + 8 > start + len then (s0, s1)
        else
          val x0 =
            if bigEndian then
              ((arr(off) & 0xff) << 24) |
                ((arr(off + 1) & 0xff) << 16) |
                ((arr(off + 2) & 0xff) << 8) |
                (arr(off + 3) & 0xff)
            else
              (arr(off) & 0xff) |
                ((arr(off + 1) & 0xff) << 8) |
                ((arr(off + 2) & 0xff) << 16) |
                ((arr(off + 3) & 0xff) << 24)
          val x1 =
            if bigEndian then
              ((arr(off + 4) & 0xff) << 24) |
                ((arr(off + 5) & 0xff) << 16) |
                ((arr(off + 6) & 0xff) << 8) |
                (arr(off + 7) & 0xff)
            else
              (arr(off + 4) & 0xff) |
                ((arr(off + 5) & 0xff) << 8) |
                ((arr(off + 6) & 0xff) << 16) |
                ((arr(off + 7) & 0xff) << 24)
          val n0 = s0 + x0 + s1
          val n1 = s1 + x1 + n0
          loop(off + 8, n0, n1)
      loop(start, init0, init1)

    putIntBE(out, 0, if bigEndian then 0x377f0683 else 0x377f0682)
    putIntBE(out, 4, 3007000)
    putIntBE(out, 8, pageSize)
    putIntBE(out, 12, 1)
    putIntBE(out, 16, 0x11223344)
    putIntBE(out, 20, 0x55667788)
    val (h0, h1) = checksum(out, 0, 24, 0, 0)
    putIntBE(out, 24, h0)
    putIntBE(out, 28, h1)

    val frameOff = 32
    putIntBE(out, frameOff, 1)
    putIntBE(out, frameOff + 4, if committed then mainBytes.length / pageSize else 0)
    putIntBE(out, frameOff + 8, if corruptSalt then 0xdeadbeef else 0x11223344)
    putIntBE(out, frameOff + 12, 0x55667788)
    val dataOff = frameOff + 24
    @tailrec
    def copyPage1(i: Int): Unit =
      if i < pageSize then
        out(dataOff + i) = mainBytes(i)
        copyPage1(i + 1)
    copyPage1(0)
    putIntBE(out, dataOff + 60, walUserVersion)
    val (m0, m1) = checksum(out, frameOff, 8, h0, h1)
    val (f0, f1) = checksum(out, dataOff, pageSize, m0, m1)
    putIntBE(out, frameOff + 16, if corruptChecksum then f0 ^ 1 else f0)
    putIntBE(out, frameOff + 20, f1)
    Chunk.from(out)

  private def buildHotJournalPage1Bytes(
      mainBytes: Chunk[Byte],
      journalUserVersion: Int,
      corruptChecksum: Boolean = false
  ): Chunk[Byte] =
    val (pageSize, _) = SqliteHeaderGuard
      .parseMainHeader(mainBytes.length.toLong, mainBytes)
      .getOrElse(throw new AssertionError("Expected valid SQLite main DB"))
    val sectorSize = 512
    val recordSize = 4 + pageSize + 4
    val out = new Array[Byte](sectorSize + recordSize)
    def putIntBE(arr: Array[Byte], off: Int, v: Int): Unit =
      arr(off) = ((v >>> 24) & 0xff).toByte
      arr(off + 1) = ((v >>> 16) & 0xff).toByte
      arr(off + 2) = ((v >>> 8) & 0xff).toByte
      arr(off + 3) = (v & 0xff).toByte
    val magic = Array[Byte](
      0xd9.toByte,
      0xd5.toByte,
      0x05.toByte,
      0xf9.toByte,
      0x20.toByte,
      0xa1.toByte,
      0x63.toByte,
      0xd7.toByte
    )
    magic.copyToArray(out, 0)
    putIntBE(out, 8, 1)
    val cksumInit = 0x12345678
    putIntBE(out, 12, cksumInit)
    putIntBE(out, 16, mainBytes.length / pageSize)
    putIntBE(out, 20, sectorSize)
    putIntBE(out, 24, pageSize)

    putIntBE(out, sectorSize, 1)
    val dataOff = sectorSize + 4
    @tailrec
    def copyPage1(i: Int): Unit =
      if i < pageSize then
        out(dataOff + i) = mainBytes(i)
        copyPage1(i + 1)
    copyPage1(0)
    putIntBE(out, dataOff + 60, journalUserVersion)
    val cksum =
      SqliteHeaderGuard.journalPageChecksum(Chunk.from(out), dataOff, pageSize, cksumInit)
    putIntBE(out, dataOff + pageSize, if corruptChecksum then cksum ^ 1 else cksum)
    Chunk.from(out)

  private def buildMultiSegmentHotJournalBytes(
      mainBytes: Chunk[Byte],
      seg2UserVersion: Int,
      corruptSeg1Checksum: Boolean = false,
      corruptSeg2Checksum: Boolean = false
  ): Chunk[Byte] =
    val (pageSize, _) = SqliteHeaderGuard
      .parseMainHeader(mainBytes.length.toLong, mainBytes)
      .getOrElse(throw new AssertionError("Expected valid SQLite main DB"))
    val sectorSize = 512
    val recordSize = 4 + pageSize + 4
    val seg1After = sectorSize + recordSize
    val seg2HeaderOff =
      val rem = seg1After % sectorSize
      if rem == 0 then seg1After else seg1After + (sectorSize - rem)
    val totalLen = seg2HeaderOff + sectorSize + recordSize
    val out = new Array[Byte](totalLen)
    def putIntBE(arr: Array[Byte], off: Int, v: Int): Unit =
      arr(off) = ((v >>> 24) & 0xff).toByte
      arr(off + 1) = ((v >>> 16) & 0xff).toByte
      arr(off + 2) = ((v >>> 8) & 0xff).toByte
      arr(off + 3) = (v & 0xff).toByte
    val magic = Array[Byte](
      0xd9.toByte,
      0xd5.toByte,
      0x05.toByte,
      0xf9.toByte,
      0x20.toByte,
      0xa1.toByte,
      0x63.toByte,
      0xd7.toByte
    )
    val dbPageCount = mainBytes.length / pageSize
    // Segment 1: page 2 with seed 0x11112222
    magic.copyToArray(out, 0)
    putIntBE(out, 8, 1)
    val seed1 = 0x11112222
    putIntBE(out, 12, seed1)
    putIntBE(out, 16, dbPageCount)
    putIntBE(out, 20, sectorSize)
    putIntBE(out, 24, pageSize)
    putIntBE(out, sectorSize, 2)
    val seg1DataOff = sectorSize + 4
    val cksum1 =
      SqliteHeaderGuard.journalPageChecksum(Chunk.from(out), seg1DataOff, pageSize, seed1)
    putIntBE(out, seg1DataOff + pageSize, if corruptSeg1Checksum then cksum1 ^ 1 else cksum1)

    // Segment 2 at sector-aligned offset: page 1 with seg2UserVersion and distinct seed 0x33334444
    magic.copyToArray(out, seg2HeaderOff)
    putIntBE(out, seg2HeaderOff + 8, 1)
    val seed2 = 0x33334444
    putIntBE(out, seg2HeaderOff + 12, seed2)
    putIntBE(out, seg2HeaderOff + 16, dbPageCount)
    putIntBE(out, seg2HeaderOff + 20, sectorSize)
    putIntBE(out, seg2HeaderOff + 24, pageSize)
    val seg2RecOff = seg2HeaderOff + sectorSize
    putIntBE(out, seg2RecOff, 1)
    val seg2DataOff = seg2RecOff + 4
    @tailrec
    def copyPage1(i: Int): Unit =
      if i < pageSize then
        out(seg2DataOff + i) = mainBytes(i)
        copyPage1(i + 1)
    copyPage1(0)
    putIntBE(out, seg2DataOff + 60, seg2UserVersion)
    val cksum2 =
      SqliteHeaderGuard.journalPageChecksum(Chunk.from(out), seg2DataOff, pageSize, seed2)
    putIntBE(out, seg2DataOff + pageSize, if corruptSeg2Checksum then cksum2 ^ 1 else cksum2)
    Chunk.from(out)

  private def awaitWaiterCount(
      db: SqliteDatabase,
      expected: Int,
      attemptsLeft: Int = 500
  ): Unit < Async =
    db.gateWaiterCount.map { count =>
      if count >= expected || attemptsLeft <= 0 then ()
      else Async.sleep(2.millis).andThen(awaitWaiterCount(db, expected, attemptsLeft - 1))
    }

  "SqliteDatabase in-memory lifecycle and pragmas" - {
    "applies foreign_keys=1, custom busy_timeout (including 0), and user_version=1" in {
      val cfg2000 = SqliteConfig.inMemory(fixedClock).withBusyTimeout(mustTimeout(2_000))
      val cfgZero = SqliteConfig.inMemory(fixedClock).withBusyTimeout(mustTimeout(0))
      for
        r1 <- Scope.run {
          for
            db <- SqliteDatabase.scoped(cfg2000)
            fk <- queryInt(db, "PRAGMA foreign_keys")
            bt <- queryInt(db, "PRAGMA busy_timeout")
            uv <- queryInt(db, "PRAGMA user_version")
          yield (fk, bt, uv)
        }
        r2 <- Scope.run {
          for
            db <- SqliteDatabase.scoped(cfgZero)
            fk <- queryInt(db, "PRAGMA foreign_keys")
            bt <- queryInt(db, "PRAGMA busy_timeout")
            uv <- queryInt(db, "PRAGMA user_version")
          yield (fk, bt, uv)
        }
      yield
        assert(r1 == (1, 2_000, 1))
        assert(r2 == (1, 0, 1))
    }

    "preserves in-memory tables, rows, and pragmas after ordinary SQL errors" in {
      val cfg = SqliteConfig.inMemory(fixedClock).withBusyTimeout(mustTimeout(2_500))
      Scope.run {
        for
          db <- SqliteDatabase.scoped(cfg)
          _ <- db.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY, label TEXT NOT NULL) STRICT")
          _ <- db.execute(
            "INSERT INTO probe (id, label) VALUES (?, ?)",
            Chunk(SqliteValue.Integer(1L), SqliteValue.Text("kept"))
          )
          dupRes <- Abort.run[EventStoreError] {
            db.execute(
              "INSERT INTO probe (id, label) VALUES (?, ?)",
              Chunk(SqliteValue.Integer(1L), SqliteValue.Text("dup"))
            )
          }
          syntaxRes <- Abort.run[EventStoreError] {
            db.query("SELECT * FROM nonexistent_table_xyz")
          }
          label <- queryText(db, "SELECT label FROM probe WHERE id = 1")
          fk <- queryInt(db, "PRAGMA foreign_keys")
          bt <- queryInt(db, "PRAGMA busy_timeout")
        yield
          assert(dupRes.isFailure)
          assert(syntaxRes.isFailure)
          assert(label == "kept")
          assert(fk == 1)
          assert(bt == 2_500)
      }
    }

    "rolls back withImmediateTransaction on EventStoreError, ImmediateTxOutcome.Rollback, and Panic while preserving :memory: session" in {
      Scope.run {
        for
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(fixedClock))
          _ <- db.execute("CREATE TABLE tx_probe (id INTEGER PRIMARY KEY, label TEXT) STRICT")
          _ <- db.execute("INSERT INTO tx_probe (id, label) VALUES (1, 'initial')")
          errOutcome <- Abort.run[EventStoreError] {
            db.withImmediateTransaction { conn =>
              Abort
                .run[SqlException](
                  conn.simpleExecute("INSERT INTO tx_probe (id, label) VALUES (2, 'err')")
                )
                .andThen(Abort.fail(EventStoreError.StorageError("forced failure")))
            }
          }
          rbOutcome <- db.withImmediateTransaction { conn =>
            Abort
              .run[SqlException](
                conn.simpleExecute("INSERT INTO tx_probe (id, label) VALUES (3, 'rb')")
              )
              .map(_ => ImmediateTxOutcome.Rollback("rolled-back"))
          }
          panicOutcome <- Abort.run[EventStoreError] {
            db.withImmediateTransaction { conn =>
              Abort
                .run[SqlException](
                  conn.simpleExecute("INSERT INTO tx_probe (id, label) VALUES (4, 'panic')")
                )
                .andThen(Abort.panic(new IllegalStateException("boom-tx")))
            }
          }
          countAfter <- queryInt(db, "SELECT COUNT(*) FROM tx_probe")
          labelAfter <- queryText(db, "SELECT label FROM tx_probe WHERE id = 1")
        yield
          assert(errOutcome == Result.fail(EventStoreError.StorageError("forced failure")))
          assert(rbOutcome == "rolled-back")
          assert(panicOutcome match
            case Result.Panic(ex: IllegalStateException) => ex.getMessage == "boom-tx"
            case _                                       => false)
          assert(countAfter == 1)
          assert(labelAfter == "initial")
      }
    }

    "binds and decodes all SqliteValue kinds including empty BLOB and 64-bit integers" in {
      Scope.run {
        for
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(fixedClock))
          _ <- db.execute(
            "CREATE TABLE vals (id INTEGER PRIMARY KEY, n INTEGER, r REAL, t TEXT, b BLOB, opt TEXT) STRICT"
          )
          _ <- db.execute(
            "INSERT INTO vals (id, n, r, t, b, opt) VALUES (?, ?, ?, ?, ?, ?)",
            Chunk(
              SqliteValue.Integer(1L),
              SqliteValue.Integer(Long.MinValue),
              SqliteValue.Real(3.25),
              SqliteValue.Text("hello-🌙"),
              SqliteValue.Blob(Chunk.empty),
              SqliteValue.Null
            )
          )
          _ <- db.execute(
            "INSERT INTO vals (id, n, r, t, b, opt) VALUES (?, ?, ?, ?, ?, ?)",
            Chunk(
              SqliteValue.Integer(2L),
              SqliteValue.Integer(Long.MaxValue),
              SqliteValue.Real(Double.PositiveInfinity),
              SqliteValue.Text("bytes"),
              SqliteValue.Blob(Chunk(1.toByte, 2.toByte, 255.toByte)),
              SqliteValue.Text("present")
            )
          )
          row1Opt <- db.queryOne(
            "SELECT n, r, t, typeof(b), length(b), b, opt FROM vals WHERE id = 1"
          )
          row2Opt <- db.queryOne("SELECT n, b, opt FROM vals WHERE id = 2")
          nanRes <- Abort.run[EventStoreError] {
            db.execute(
              "INSERT INTO vals (id, n, r, t, b, opt) VALUES (3, 0, ?, '', X'', NULL)",
              Chunk(SqliteValue.Real(Double.NaN))
            )
          }
          parsed1 <- row1Opt match
            case Maybe.Present(row) =>
              Abort.run[SqlException] {
                for
                  n <- row.decode[Long](0)
                  r <- row.decode[Double](1)
                  t <- row.decode[String](2)
                  tb <- row.decode[String](3)
                  lb <- row.decode[Int](4)
                  b <- row.decode[Option[Span[Byte]]](5)
                  opt <- row.decode[Option[String]](6)
                yield (n, r, t, tb, lb, b.map(s => Chunk.from(s.toArray)), opt)
              }
            case Maybe.Absent => Abort.fail(EventStoreError.StorageError("missing row 1"))
          parsed2 <- row2Opt match
            case Maybe.Present(row) =>
              Abort.run[SqlException] {
                for
                  n <- row.decode[Long](0)
                  b <- row.decode[Option[Span[Byte]]](1)
                  opt <- row.decode[Option[String]](2)
                yield (n, b.map(s => Chunk.from(s.toArray)), opt)
              }
            case Maybe.Absent => Abort.fail(EventStoreError.StorageError("missing row 2"))
        yield
          assert(nanRes.isFailure)
          assert(
            parsed1 == Result.succeed(
              (Long.MinValue, 3.25, "hello-🌙", "blob", 0, Some(Chunk.empty), None)
            )
          )
          assert(
            parsed2 == Result.succeed(
              (Long.MaxValue, Some(Chunk(1.toByte, 2.toByte, 255.toByte)), Some("present"))
            )
          )
      }
    }

    "closes idempotently and rejects subsequent execute/query/queryOne with StorageError" in {
      for
        db <- SqliteDatabase.open(SqliteConfig.inMemory(fixedClock))
        before <- db.isClosed
        _ <- db.close
        after1 <- db.isClosed
        _ <- db.close
        after2 <- db.isClosed
        exRes <- Abort.run[EventStoreError](db.execute("SELECT 1"))
        qRes <- Abort.run[EventStoreError](db.query("SELECT 1"))
        q1Res <- Abort.run[EventStoreError](db.queryOne("SELECT 1"))
      yield
        assert(!before)
        assert(after1)
        assert(after2)
        assert(exRes match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(qRes match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(q1Res match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
    }
  }

  "SqliteDatabase file modes, preflight guards, and contention" - {
    "activates WAL (synchronous=1) and DELETE pragmas and opens literal paths containing ?, #, %" in {
      withTempDir("eventing-sqlite-modes-") { dir =>
        val walPath = mustPath(SqliteTestFs.join(dir, "wal?query#hash%20.sqlite"))
        val delPath = mustPath(SqliteTestFs.join(dir, "delete-mode.sqlite"))
        for
          walPragmas <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(walPath, fixedClock, FileJournalMode.Wal)
              )
              fk <- queryInt(db, "PRAGMA foreign_keys")
              bt <- queryInt(db, "PRAGMA busy_timeout")
              jm <- queryText(db, "PRAGMA journal_mode")
              sync <- queryInt(db, "PRAGMA synchronous")
              uv <- queryInt(db, "PRAGMA user_version")
              _ <- db.execute("CREATE TABLE keep_me (id INTEGER PRIMARY KEY) STRICT")
              _ <- db.execute("INSERT INTO keep_me (id) VALUES (7)")
            yield (fk, bt, jm.toLowerCase, sync, uv)
          }
          reopenedVal <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(walPath, fixedClock, FileJournalMode.Wal)
              )
              v <- queryInt(db, "SELECT id FROM keep_me WHERE id = 7")
            yield v
          }
          delPragmas <- Scope.run {
            val cfg = SqliteConfig
              .file(delPath, fixedClock, FileJournalMode.Delete)
              .withBusyTimeout(mustTimeout(1_200))
            for
              db <- SqliteDatabase.scoped(cfg)
              fk <- queryInt(db, "PRAGMA foreign_keys")
              bt <- queryInt(db, "PRAGMA busy_timeout")
              jm <- queryText(db, "PRAGMA journal_mode")
              uv <- queryInt(db, "PRAGMA user_version")
            yield (fk, bt, jm.toLowerCase, uv)
          }
        yield
          assert(walPragmas == (1, 5_000, "wal", 1, 1))
          assert(reopenedVal == 7)
          assert(delPragmas == (1, 1_200, "delete", 1))
      }
    }

    "enforces BusyTimeout(0) against an external lock holder" in {
      withTempDir("eventing-sqlite-busy0-") { dir =>
        val dbPath = mustPath(SqliteTestFs.join(dir, "busy0.sqlite"))
        Scope.run {
          for
            holderEntered <- Latch.init(1)
            releaseHolder <- Latch.init(1)
            _ <- Scope.ensure(Async.uninterruptible(releaseHolder.release))
            db1 <- SqliteDatabase.scoped(
              SqliteConfig
                .file(dbPath, fixedClock, FileJournalMode.Wal)
                .withBusyTimeout(mustTimeout(0))
            )
            db2 <- SqliteDatabase.scoped(
              SqliteConfig
                .file(dbPath, fixedClock, FileJournalMode.Wal)
                .withBusyTimeout(mustTimeout(0))
            )
            _ <- db1.execute("CREATE TABLE lock_test (id INTEGER PRIMARY KEY) STRICT")
            holder <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                db1.withImmediateTransaction { conn =>
                  for
                    _ <- Abort
                      .run[SqlException](
                        conn.simpleExecute("INSERT INTO lock_test (id) VALUES (1)")
                      )
                      .map {
                        case Result.Success(_)   => ()
                        case Result.Failure(err) =>
                          Abort.fail(EventStoreError.StorageError(err.message))
                        case Result.Panic(err) => Abort.panic(err)
                      }
                    _ <- holderEntered.release
                    _ <- releaseHolder.await
                  yield ImmediateTxOutcome.Commit(())
                }
              }
            }
            _ <- holderEntered.await
            contended <- Abort.run[EventStoreError] {
              db2.execute("INSERT INTO lock_test (id) VALUES (2)")
            }
            _ <- releaseHolder.release
            _ <- holder.get
          yield assert(contended match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
        }
      }
    }

    "rejects legacy delete-mode user_version=2 and -1 without modifying file bytes or sidecars" in {
      withTempDir("eventing-sqlite-ver-") { dir =>
        val legacyPath = SqliteTestFs.join(dir, "legacy-v2.sqlite")
        val negPath = SqliteTestFs.join(dir, "legacy-neg.sqlite")
        for
          _ <- createExternalFixture(
            legacyPath,
            List(
              "PRAGMA journal_mode = DELETE",
              "CREATE TABLE legacy_marker (id INTEGER PRIMARY KEY, note TEXT)",
              "INSERT INTO legacy_marker (id, note) VALUES (1, 'untouched')",
              "PRAGMA user_version = 2"
            )
          )
          _ <- createExternalFixture(
            negPath,
            List(
              "PRAGMA journal_mode = DELETE",
              "CREATE TABLE legacy_neg (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = -1"
            )
          )
          beforeV2 <- Sync.defer(SqliteTestFs.readBytes(legacyPath))
          beforeNeg <- Sync.defer(SqliteTestFs.readBytes(negPath))
          v2Res <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(legacyPath), fixedClock, FileJournalMode.Wal)
            )
          }
          negRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(negPath), fixedClock, FileJournalMode.Wal)
            )
          }
          afterV2 <- Sync.defer(SqliteTestFs.readBytes(legacyPath))
          afterNeg <- Sync.defer(SqliteTestFs.readBytes(negPath))
          hasWal <- Sync.defer(SqliteTestFs.exists(s"$legacyPath-wal"))
          hasShm <- Sync.defer(SqliteTestFs.exists(s"$legacyPath-shm"))
        yield
          assert(v2Res == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(2, 1)))
          assert(negRes == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(-1, 1)))
          assert(beforeV2 == afterV2)
          assert(beforeNeg == afterNeg)
          assert(!hasWal)
          assert(!hasShm)
      }
    }

    "rejects orphan WAL (main=0, wal=2) without mutating bytes or sidecars and admits (main=2, wal=1) end-to-end" in {
      withTempDir("eventing-sqlite-orphan-wal-") { dir =>
        val badPath = SqliteTestFs.join(dir, "orphan-v2.sqlite")
        val okPath = SqliteTestFs.join(dir, "orphan-v1.sqlite")
        for
          _ <- createExternalFixture(
            badPath,
            List(
              "PRAGMA journal_mode = WAL",
              "CREATE TABLE t (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = 0"
            )
          )
          _ <- createExternalFixture(
            okPath,
            List(
              "PRAGMA journal_mode = WAL",
              "CREATE TABLE t (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = 2"
            )
          )
          badMainBefore <- Sync.defer(SqliteTestFs.readBytes(badPath))
          badWalBefore <- Sync.defer {
            val wal = buildWalPage1Bytes(badMainBefore, walUserVersion = 2, bigEndian = false)
            SqliteTestFs.writeBytes(s"$badPath-wal", wal)
            wal
          }
          okMainBefore <- Sync.defer(SqliteTestFs.readBytes(okPath))
          _ <- Sync.defer {
            val wal = buildWalPage1Bytes(okMainBefore, walUserVersion = 1, bigEndian = false)
            SqliteTestFs.writeBytes(s"$okPath-wal", wal)
          }
          badRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(badPath), fixedClock, FileJournalMode.Wal)
            )
          }
          badMainAfter <- Sync.defer(SqliteTestFs.readBytes(badPath))
          badWalAfter <- Sync.defer(SqliteTestFs.readBytes(s"$badPath-wal"))
          badHasShm <- Sync.defer(SqliteTestFs.exists(s"$badPath-shm"))
          admittedVersion <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(mustPath(okPath), fixedClock, FileJournalMode.Wal)
              )
              uv <- queryInt(db, "PRAGMA user_version")
            yield uv
          }
        yield
          assert(badRes == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(2, 1)))
          assert(badMainBefore == badMainAfter)
          assert(badWalBefore == badWalAfter)
          assert(!badHasShm)
          assert(admittedVersion == 1)
      }
    }

    "resolves symlink targets before inspecting WAL sidecars without mutating target files" in {
      withTempDir("eventing-sqlite-symlink-") { dir =>
        val targetPath = SqliteTestFs.join(SqliteTestFs.join(dir, "real"), "target.sqlite")
        val linkPath = SqliteTestFs.join(SqliteTestFs.join(dir, "alias"), "link.sqlite")
        for
          _ <- Sync.defer(
            SqliteTestFs.writeBytes(SqliteTestFs.join(dir, "real/.keep"), Chunk.empty)
          )
          _ <- createExternalFixture(
            targetPath,
            List(
              "PRAGMA journal_mode = WAL",
              "CREATE TABLE t (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = 1"
            )
          )
          mainBefore <- Sync.defer(SqliteTestFs.readBytes(targetPath))
          walBefore <- Sync.defer {
            val wal = buildWalPage1Bytes(mainBefore, walUserVersion = 2, bigEndian = false)
            SqliteTestFs.writeBytes(s"$targetPath-wal", wal)
            wal
          }
          _ <- Sync.defer(SqliteTestFs.createSymlink(linkPath, targetPath))
          openRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(linkPath), fixedClock, FileJournalMode.Wal)
            )
          }
          mainAfter <- Sync.defer(SqliteTestFs.readBytes(targetPath))
          walAfter <- Sync.defer(SqliteTestFs.readBytes(s"$targetPath-wal"))
          targetHasShm <- Sync.defer(SqliteTestFs.exists(s"$targetPath-shm"))
          linkHasShm <- Sync.defer(SqliteTestFs.exists(s"$linkPath-shm"))
        yield
          assert(openRes == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(2, 1)))
          assert(mainBefore == mainAfter)
          assert(walBefore == walAfter)
          assert(!targetHasShm)
          assert(!linkHasShm)
      }
    }

    "verifies little-endian/big-endian WAL checksums, uncommitted WAL frames, and hot rollback-journal checksums" in {
      withTempDir("eventing-sqlite-preflight-unit-") { dir =>
        val basePath = SqliteTestFs.join(dir, "base.sqlite")
        for
          _ <- createExternalFixture(
            basePath,
            List(
              "PRAGMA journal_mode = WAL",
              "CREATE TABLE t (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = 0"
            )
          )
          mainBytes <- Sync.defer(SqliteTestFs.readBytes(basePath))
          pageSize = SqliteHeaderGuard
            .parseMainHeader(mainBytes.length.toLong, mainBytes)
            .map(_._1)
            .getOrElse(4096)
          leWal = buildWalPage1Bytes(mainBytes, walUserVersion = 3, bigEndian = false)
          beWal = buildWalPage1Bytes(mainBytes, walUserVersion = 4, bigEndian = true)
          uncommittedWal =
            buildWalPage1Bytes(mainBytes, walUserVersion = 9, bigEndian = false, committed = false)
          badSaltWal =
            buildWalPage1Bytes(mainBytes, walUserVersion = 9, bigEndian = false, corruptSalt = true)
          badCksumWal = buildWalPage1Bytes(
            mainBytes,
            walUserVersion = 9,
            bigEndian = false,
            corruptChecksum = true
          )
          validJournal = buildHotJournalPage1Bytes(mainBytes, journalUserVersion = 5)
          corruptJournal =
            buildHotJournalPage1Bytes(mainBytes, journalUserVersion = 5, corruptChecksum = true)
          multiSegJournal = buildMultiSegmentHotJournalBytes(mainBytes, seg2UserVersion = 6)
          corruptSeg1Journal = buildMultiSegmentHotJournalBytes(
            mainBytes,
            seg2UserVersion = 6,
            corruptSeg1Checksum = true
          )
          corruptSeg2Journal = buildMultiSegmentHotJournalBytes(
            mainBytes,
            seg2UserVersion = 6,
            corruptSeg2Checksum = true
          )
        yield
          assert(SqliteHeaderGuard.extractWalUserVersion(leWal, pageSize) == Some(3))
          assert(SqliteHeaderGuard.extractWalUserVersion(beWal, pageSize) == Some(4))
          assert(SqliteHeaderGuard.extractWalUserVersion(uncommittedWal, pageSize) == None)
          assert(SqliteHeaderGuard.extractWalUserVersion(badSaltWal, pageSize) == None)
          assert(SqliteHeaderGuard.extractWalUserVersion(badCksumWal, pageSize) == None)
          assert(SqliteHeaderGuard.extractJournalUserVersion(validJournal, pageSize) == Some(5))
          assert(SqliteHeaderGuard.extractJournalUserVersion(corruptJournal, pageSize) == None)
          assert(SqliteHeaderGuard.extractJournalUserVersion(multiSegJournal, pageSize) == Some(6))
          assert(SqliteHeaderGuard.extractJournalUserVersion(corruptSeg1Journal, pageSize) == None)
          assert(SqliteHeaderGuard.extractJournalUserVersion(corruptSeg2Journal, pageSize) == None)
      }
    }

    "rejects multi-segment hot rollback journal with page 1 version 2 in a later segment without mutating files" in {
      withTempDir("eventing-sqlite-multi-jrnl-") { dir =>
        val dbPath = SqliteTestFs.join(dir, "multi-seg.sqlite")
        for
          _ <- createExternalFixture(
            dbPath,
            List(
              "PRAGMA journal_mode = DELETE",
              "CREATE TABLE t (id INTEGER PRIMARY KEY)",
              "PRAGMA user_version = 1"
            )
          )
          mainBefore <- Sync.defer(SqliteTestFs.readBytes(dbPath))
          jrnlBefore <- Sync.defer {
            val jrnl = buildMultiSegmentHotJournalBytes(mainBefore, seg2UserVersion = 2)
            SqliteTestFs.writeBytes(s"$dbPath-journal", jrnl)
            jrnl
          }
          openRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(dbPath), fixedClock, FileJournalMode.Delete)
            )
          }
          mainAfter <- Sync.defer(SqliteTestFs.readBytes(dbPath))
          jrnlAfter <- Sync.defer(SqliteTestFs.readBytes(s"$dbPath-journal"))
        yield
          assert(openRes == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(2, 1)))
          assert(mainBefore == mainAfter)
          assert(jrnlBefore == jrnlAfter)
      }
    }

    "fails with DriverError (not UnsupportedSchemaVersion) on fake 100-byte header, non-SQLite file, or directory" in {
      withTempDir("eventing-sqlite-corrupt-") { dir =>
        val fakePath = SqliteTestFs.join(dir, "fake-100b.sqlite")
        val textPath = SqliteTestFs.join(dir, "not-a-db.sqlite")
        val fakeBytes = new Array[Byte](100)
        "SQLite format 3\u0000".getBytes("UTF-8").copyToArray(fakeBytes, 0)
        fakeBytes(16) = 0x10.toByte
        fakeBytes(17) = 0x00.toByte
        fakeBytes(18) = 1.toByte
        fakeBytes(19) = 1.toByte
        fakeBytes(63) = 2.toByte
        for
          _ <- Sync.defer(SqliteTestFs.writeBytes(fakePath, Chunk.from(fakeBytes)))
          _ <- Sync.defer(
            SqliteTestFs.writeBytes(textPath, Chunk.from("not sqlite".getBytes("UTF-8")))
          )
          fakeRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(fakePath), fixedClock, FileJournalMode.Wal)
            )
          }
          textRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(textPath), fixedClock, FileJournalMode.Wal)
            )
          }
          dirRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(SqliteConfig.file(mustPath(dir), fixedClock, FileJournalMode.Wal))
          }
        yield
          assert(fakeRes match
            case Result.Failure(SqliteOpenError.DriverError(_)) => true
            case _                                              => false)
          assert(textRes match
            case Result.Failure(SqliteOpenError.DriverError(_)) => true
            case _                                              => false)
          assert(dirRes match
            case Result.Failure(SqliteOpenError.DriverError(_)) => true
            case _                                              => false)
      }
    }

    "reopens a MoonBit v0.5.0 schema v1 fixture preserving events, checkpoints, and snapshots" in {
      withTempDir("eventing-sqlite-moonbit-v1-") { dir =>
        val dbPath = SqliteTestFs.join(dir, "moonbit-v1.sqlite")
        for
          _ <- createExternalFixture(
            dbPath,
            List(
              "PRAGMA journal_mode = WAL",
              SqliteSchema.createEventsTableSql,
              SqliteSchema.createEventsStreamTypeIndexSql,
              SqliteSchema.createCheckpointsTableSql,
              SqliteSchema.createSnapshotsTableSql,
              "INSERT INTO eventing_events (event_id, stream_id, stream_type, stream_version, event_type, schema_version, recorded_at, correlation_id, causation_id, metadata_json, payload_kind, content_type, payload_json, payload_blob) VALUES ('evt-1', 'acc-1', 'account', 1, 'Opened', 1, 1700000000000, 'corr-1', NULL, '{\"actor\":\"moonbit\"}', 'json', NULL, '{\"amount\":500}', NULL)",
              "INSERT INTO eventing_checkpoints (projection_name, global_position, updated_at) VALUES ('balances', 1, 1700000000000)",
              "INSERT INTO eventing_snapshots (stream_id, stream_version, schema_version, payload_kind, content_type, payload_json, payload_blob, recorded_at) VALUES ('acc-1', 1, 1, 'json', NULL, '{\"balance\":500}', NULL, 1700000000000)",
              "PRAGMA user_version = 1"
            )
          )
          counts <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(mustPath(dbPath), fixedClock, FileJournalMode.Wal)
              )
              evCount <- queryInt(db, "SELECT COUNT(*) FROM eventing_events")
              cpCount <- queryInt(db, "SELECT COUNT(*) FROM eventing_checkpoints")
              snCount <- queryInt(db, "SELECT COUNT(*) FROM eventing_snapshots")
            yield (evCount, cpCount, snCount)
          }
        yield assert(counts == (1, 1, 1))
      }
    }
  }

  "SqliteDatabase FIFO gate and UnsupportedTargetStorage guard" - {
    "transfers ownership strictly FIFO across holder A, waiter B, cancelled waiter C, queued close, and late arrival D" in {
      for
        db <- SqliteDatabase.open(SqliteConfig.inMemory(fixedClock))
        timeline <- AtomicRef.init(Chunk.empty[String])
        holderEntered <- Latch.init(1)
        releaseHolder <- Latch.init(1)
        record = (label: String) => timeline.updateAndGet(_.append(label)).unit
        fiberA <- Fiber.initUnscoped {
          Abort.run[EventStoreError] {
            db.withConnection { _ =>
              for
                _ <- record("A-enter")
                _ <- holderEntered.release
                _ <- releaseHolder.await
                _ <- record("A-exit")
              yield ()
            }
          }
        }
        _ <- holderEntered.await
        fiberB <- Fiber.initUnscoped {
          Abort.run[EventStoreError] {
            db.withConnection { _ =>
              record("B-run")
            }
          }
        }
        _ <- awaitWaiterCount(db, 1)
        fiberC <- Fiber.initUnscoped {
          Abort.run[EventStoreError] {
            db.withConnection { _ =>
              record("C-run")
            }
          }
        }
        _ <- awaitWaiterCount(db, 2)
        closeFiber <- Fiber.initUnscoped {
          for
            _ <- db.close
            _ <- record("close-done")
          yield ()
        }
        _ <- awaitWaiterCount(db, 3)
        fiberD <- Fiber.initUnscoped {
          Abort.run[EventStoreError] {
            db.execute("SELECT 1")
          }
        }
        _ <- awaitWaiterCount(db, 4)
        _ <- fiberC.interrupt
        _ <- fiberC.getResult
        _ <- releaseHolder.release
        resA <- fiberA.get
        resB <- fiberB.get
        _ <- closeFiber.get
        resD <- fiberD.get
        events <- timeline.get
      yield
        assert(resA.isSuccess)
        assert(resB.isSuccess)
        assert(resD match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(events == Chunk("A-enter", "A-exit", "B-run", "close-done"))
    }

    "maps FfiLoadError.Unsupported on open to UnsupportedTargetStorage for WAL and DELETE" in {
      val unsupportedBackend: SqliteBackendPort = new SqliteBackendPort:
        override def open(
            url: SqlConfig.Url,
            config: SqlConfig
        ): SqlClient < (Async & Scope & Abort[SqlException]) =
          Sync.defer(throw new FfiLoadError.Unsupported("browser runtime has no native FFI"))

      withTempDir("eventing-sqlite-unsupported-") { dir =>
        val path = mustPath(SqliteTestFs.join(dir, "bank.sqlite"))
        for
          walRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.openWith(
              SqliteConfig.file(path, fixedClock, FileJournalMode.Wal),
              unsupportedBackend
            )
          }
          delRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.openWith(
              SqliteConfig.file(path, fixedClock, FileJournalMode.Delete),
              unsupportedBackend
            )
          }
        yield
          assert(walRes match
            case Result.Failure(SqliteOpenError.UnsupportedTargetStorage("js", _)) => true
            case _                                                                 => false)
          assert(delRes match
            case Result.Failure(SqliteOpenError.UnsupportedTargetStorage("js", _)) => true
            case _                                                                 => false)
      }
    }
  }
end SqliteDatabaseTest
