package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Result
import scala.annotation.tailrec

/** Pure read-only SQLite 3 database header, WAL (`-wal`), and hot rollback-journal (`-journal`)
  * preflight inspector.
  *
  * Validates the SQLite 3 magic header, power-of-two page size, and file size before inspecting
  * `user_version` (bytes `60..63`), then walks any companion `-wal` frames (verifying salt and
  * cumulative 64-bit SQLite checksums) or hot `-journal` pages (verifying the SQLite rollback
  * journal record checksum) to determine the exact effective `PRAGMA user_version` without ever
  * opening SQLite or mutating any file or sidecar.
  */
private[sqlite] object SqliteHeaderGuard:
  private val sqliteMagic: Array[Byte] =
    Array[Byte](
      'S', 'Q', 'L', 'i', 't', 'e', ' ', 'f', 'o', 'r', 'm', 'a', 't', ' ', '3', 0
    )

  private val walMagicLittleEndian: Int = 0x377f0682
  private val walMagicBigEndian: Int = 0x377f0683
  private val walFormatVersion: Int = 3007000
  private val walHeaderSize: Int = 32
  private val walFrameHeaderSize: Int = 24

  private val journalMagic: Array[Byte] =
    Array[Byte](
      0xd9.toByte,
      0xd5.toByte,
      0x05.toByte,
      0xf9.toByte,
      0x20.toByte,
      0xa1.toByte,
      0x63.toByte,
      0xd7.toByte
    )

  /** Outcome of read-only preflight inspection. */
  enum PreflightOutcome:
    /** File is absent, empty, corrupt/non-SQLite, or has supported `user_version` in `0..1`. */
    case Proceed

    /** Authoritatively determined unsupported effective `PRAGMA user_version`. */
    case UnsupportedVersion(found: Int)
  end PreflightOutcome

  /** Inspects a SQLite file and optional `-wal` / `-journal` companion files read-only.
    *
    * Resolves symlink targets before inspecting companion sidecars so preflight checks match
    * SQLite's own canonical database path resolution (`unixFullPathname`).
    */
  def inspect(path: SqliteFilePath): Result[SqliteOpenError, PreflightOutcome] =
    PlatformSqliteFiles.resolveRealPath(path.value).flatMap {
      case None =>
        Result.succeed(PreflightOutcome.Proceed)
      case Some(resolvedPath) =>
        PlatformSqliteFiles.readPrefix(resolvedPath, 100).flatMap {
          case PlatformSqliteFiles.FileRead.Missing =>
            Result.succeed(PreflightOutcome.Proceed)
          case PlatformSqliteFiles.FileRead.NotRegular =>
            Result.succeed(PreflightOutcome.Proceed)
          case PlatformSqliteFiles.FileRead.Regular(totalSize, headerBytes) =>
            if totalSize == 0L || headerBytes.length < 100 then
              Result.succeed(PreflightOutcome.Proceed)
            else
              parseMainHeader(totalSize, headerBytes) match
                case None =>
                  // Not a valid SQLite 3 database header (e.g. corrupt or fake 100-byte file): let
                  // SQLite open and report `DriverError` (`SQLITE_NOTADB`).
                  Result.succeed(PreflightOutcome.Proceed)
                case Some((pageSize, mainUserVersion)) =>
                  inspectEffectiveVersion(resolvedPath, pageSize, mainUserVersion).map {
                    effective =>
                      if effective < 0 || effective > SqliteSchema.currentSchemaVersion then
                        PreflightOutcome.UnsupportedVersion(effective)
                      else PreflightOutcome.Proceed
                  }
        }
    }

  private def inspectEffectiveVersion(
      basePath: String,
      pageSize: Int,
      mainUserVersion: Int
  ): Result[SqliteOpenError, Int] =
    for
      walOpt <- inspectWalUserVersion(s"$basePath-wal", pageSize)
      journalOpt <-
        if walOpt.isDefined then Result.succeed(None)
        else inspectJournalUserVersion(s"$basePath-journal", pageSize)
    yield walOpt.orElse(journalOpt).getOrElse(mainUserVersion)

  /** Validates the 100-byte SQLite 3 main database header and extracts `(pageSize, userVersion)`.
    */
  private[sqlite] def parseMainHeader(totalSize: Long, bytes: Chunk[Byte]): Option[(Int, Int)] =
    if bytes.length < 100 || !matchesBytes(bytes, 0, sqliteMagic) then None
    else
      val rawPageSize = readUInt16BE(bytes, 16)
      val pageSize = if rawPageSize == 1 then 65536 else rawPageSize
      val validPageSize =
        pageSize >= 512 && pageSize <= 65536 && (pageSize & (pageSize - 1)) == 0
      // Header format write/read versions at offsets 18 and 19 must be 1 (legacy) or 2 (WAL).
      val writeVer = bytes(18) & 0xff
      val readVer = bytes(19) & 0xff
      val validFormatVersions = (writeVer == 1 || writeVer == 2) && (readVer == 1 || readVer == 2)
      if !validPageSize || !validFormatVersions || totalSize < pageSize.toLong then None
      else Some((pageSize, readInt32BE(bytes, 60)))

  /** Walks a SQLite `-wal` file read-only to find the latest valid committed page-1 `user_version`.
    */
  private[sqlite] def inspectWalUserVersion(
      walPath: String,
      expectedPageSize: Int
  ): Result[SqliteOpenError, Option[Int]] =
    PlatformSqliteFiles.readAll(walPath).map {
      case PlatformSqliteFiles.FileRead.Missing | PlatformSqliteFiles.FileRead.NotRegular =>
        None
      case PlatformSqliteFiles.FileRead.Regular(_, walBytes) =>
        extractWalUserVersion(walBytes, expectedPageSize)
    }

  private[sqlite] def extractWalUserVersion(
      walBytes: Chunk[Byte],
      expectedPageSize: Int
  ): Option[Int] =
    if walBytes.length < walHeaderSize then None
    else
      val magic = readInt32BE(walBytes, 0)
      val bigEndianChecksumOpt =
        if magic == walMagicLittleEndian then Some(false)
        else if magic == walMagicBigEndian then Some(true)
        else None
      bigEndianChecksumOpt.flatMap { bigEndian =>
        val formatVer = readInt32BE(walBytes, 4)
        val walPageSize = readInt32BE(walBytes, 8)
        val salt1 = readInt32BE(walBytes, 16)
        val salt2 = readInt32BE(walBytes, 20)
        val headerCksum1 = readInt32BE(walBytes, 24)
        val headerCksum2 = readInt32BE(walBytes, 28)
        val (calc1, calc2) = walChecksum(walBytes, 0, 24, 0, 0, bigEndian)
        if formatVer != walFormatVersion ||
          walPageSize != expectedPageSize ||
          calc1 != headerCksum1 ||
          calc2 != headerCksum2
        then None
        else
          val frameSize = walFrameHeaderSize + walPageSize

          @tailrec
          def walkFrames(
              offset: Int,
              s0: Int,
              s1: Int,
              pendingPage1UserVer: Option[Int],
              committedPage1UserVer: Option[Int]
          ): Option[Int] =
            if offset < 0 || walBytes.length - offset < frameSize then committedPage1UserVer
            else
              val framePageNo = readInt32BE(walBytes, offset)
              val dbSizeAfterCommit = readInt32BE(walBytes, offset + 4)
              val frameSalt1 = readInt32BE(walBytes, offset + 8)
              val frameSalt2 = readInt32BE(walBytes, offset + 12)
              val frameCksum1 = readInt32BE(walBytes, offset + 16)
              val frameCksum2 = readInt32BE(walBytes, offset + 20)
              if frameSalt1 != salt1 || frameSalt2 != salt2 then committedPage1UserVer
              else
                val (mid0, mid1) = walChecksum(walBytes, offset, 8, s0, s1, bigEndian)
                val dataOffset = offset + walFrameHeaderSize
                val (next0, next1) =
                  walChecksum(walBytes, dataOffset, walPageSize, mid0, mid1, bigEndian)
                if next0 != frameCksum1 || next1 != frameCksum2 then committedPage1UserVer
                else
                  val updatedPending =
                    if framePageNo == 1 && walPageSize >= 100 then
                      Some(readInt32BE(walBytes, dataOffset + 60))
                    else pendingPage1UserVer
                  if dbSizeAfterCommit != 0 then
                    val nextCommitted = updatedPending.orElse(committedPage1UserVer)
                    walkFrames(offset + frameSize, next0, next1, None, nextCommitted)
                  else
                    walkFrames(
                      offset + frameSize,
                      next0,
                      next1,
                      updatedPending,
                      committedPage1UserVer
                    )

          walkFrames(walHeaderSize, calc1, calc2, None, None)
      }

  /** Inspects a hot SQLite rollback journal (`-journal`) for a checksum-verified backed-up page 1.
    */
  private[sqlite] def inspectJournalUserVersion(
      journalPath: String,
      expectedPageSize: Int
  ): Result[SqliteOpenError, Option[Int]] =
    PlatformSqliteFiles.readAll(journalPath).map {
      case PlatformSqliteFiles.FileRead.Missing | PlatformSqliteFiles.FileRead.NotRegular =>
        None
      case PlatformSqliteFiles.FileRead.Regular(_, journalBytes) =>
        extractJournalUserVersion(journalBytes, expectedPageSize)
    }

  private enum JournalScanStep:
    case Found(userVersion: Int)
    case SegmentComplete
    case Stop

  private[sqlite] def extractJournalUserVersion(
      journalBytes: Chunk[Byte],
      expectedPageSize: Int
  ): Option[Int] =
    val totalLen = journalBytes.length

    @tailrec
    def walkSegments(headerOffset: Int): Option[Int] =
      if headerOffset < 0 || totalLen - headerOffset < 512 ||
        !matchesBytes(journalBytes, headerOffset, journalMagic)
      then None
      else
        val pageCount = readInt32BE(journalBytes, headerOffset + 8)
        val cksumInit = readInt32BE(journalBytes, headerOffset + 12)
        val sectorSizeRaw = readInt32BE(journalBytes, headerOffset + 20)
        val rawJournalPageSize = readInt32BE(journalBytes, headerOffset + 24)
        val journalPageSize =
          if rawJournalPageSize == 0 then expectedPageSize else rawJournalPageSize
        val sectorSize =
          if sectorSizeRaw >= 512 && (sectorSizeRaw & (sectorSizeRaw - 1)) == 0 then sectorSizeRaw
          else 512
        val recordsStartLong = headerOffset.toLong + sectorSize.toLong
        if journalPageSize != expectedPageSize || journalPageSize < 100 ||
          recordsStartLong > totalLen.toLong
        then None
        else
          val recordsStart = recordsStartLong.toInt
          val recordSize = 4 + journalPageSize + 4
          val remainingRecords = (totalLen - recordsStart) / recordSize
          val (maxRecords, hasNextSegment) =
            if pageCount > 0 then (math.min(pageCount, remainingRecords), true)
            else if pageCount == 0 || pageCount == -1 then (remainingRecords, false)
            else (0, false)

          @tailrec
          def scanRecords(index: Int, offset: Int): JournalScanStep =
            if index >= maxRecords then
              if pageCount > 0 && maxRecords < pageCount then JournalScanStep.Stop
              else JournalScanStep.SegmentComplete
            else if offset < 0 || totalLen - offset < recordSize then JournalScanStep.Stop
            else
              val pageNo = readInt32BE(journalBytes, offset)
              val dataOffset = offset + 4
              val storedCksum = readInt32BE(journalBytes, dataOffset + journalPageSize)
              val computedCksum =
                journalPageChecksum(journalBytes, dataOffset, journalPageSize, cksumInit)
              if computedCksum != storedCksum then JournalScanStep.Stop
              else if pageNo == 1 then
                JournalScanStep.Found(readInt32BE(journalBytes, dataOffset + 60))
              else scanRecords(index + 1, offset + recordSize)

          if maxRecords <= 0 then None
          else
            scanRecords(0, recordsStart) match
              case JournalScanStep.Found(userVer)  => Some(userVer)
              case JournalScanStep.Stop            => None
              case JournalScanStep.SegmentComplete =>
                if !hasNextSegment then None
                else
                  val afterRecords = recordsStartLong + pageCount.toLong * recordSize.toLong
                  val rem = afterRecords % sectorSize.toLong
                  val nextHeader =
                    if rem == 0L then afterRecords else afterRecords + (sectorSize.toLong - rem)
                  if nextHeader <= headerOffset.toLong || nextHeader > totalLen.toLong then None
                  else walkSegments(nextHeader.toInt)

    walkSegments(0)

  /** Official SQLite rollback journal page checksum (`pager_cksum`): sums every 200th unsigned byte
    * walking backwards from `pageSize - 200` down to `>= 0` starting from `cksumInit`.
    */
  private[sqlite] def journalPageChecksum(
      bytes: Chunk[Byte],
      pageOffset: Int,
      pageSize: Int,
      cksumInit: Int
  ): Int =
    @tailrec
    def loop(x: Int, cksum: Int): Int =
      if x < 0 then cksum
      else loop(x - 200, cksum + (bytes(pageOffset + x) & 0xff))
    loop(pageSize - 200, cksumInit)

  /** Official SQLite cumulative 64-bit WAL checksum over 8-byte aligned slices. */
  private def walChecksum(
      bytes: Chunk[Byte],
      start: Int,
      length: Int,
      initS0: Int,
      initS1: Int,
      bigEndian: Boolean
  ): (Int, Int) =
    val end = start + length
    @tailrec
    def loop(offset: Int, s0: Int, s1: Int): (Int, Int) =
      if offset < 0 || end - offset < 8 then (s0, s1)
      else
        val x0 = if bigEndian then readInt32BE(bytes, offset) else readInt32LE(bytes, offset)
        val x1 =
          if bigEndian then readInt32BE(bytes, offset + 4) else readInt32LE(bytes, offset + 4)
        val next0 = s0 + x0 + s1
        val next1 = s1 + x1 + next0
        loop(offset + 8, next0, next1)
    loop(start, initS0, initS1)

  private def matchesBytes(bytes: Chunk[Byte], offset: Int, expected: Array[Byte]): Boolean =
    @tailrec
    def loop(i: Int): Boolean =
      if i >= expected.length then true
      else if bytes(offset + i) != expected(i) then false
      else loop(i + 1)
    offset >= 0 && bytes.length - offset >= expected.length && loop(0)

  private def readUInt16BE(bytes: Chunk[Byte], offset: Int): Int =
    ((bytes(offset) & 0xff) << 8) | (bytes(offset + 1) & 0xff)

  private def readInt32BE(bytes: Chunk[Byte], offset: Int): Int =
    ((bytes(offset) & 0xff) << 24) |
      ((bytes(offset + 1) & 0xff) << 16) |
      ((bytes(offset + 2) & 0xff) << 8) |
      (bytes(offset + 3) & 0xff)

  private def readInt32LE(bytes: Chunk[Byte], offset: Int): Int =
    (bytes(offset) & 0xff) |
      ((bytes(offset + 1) & 0xff) << 8) |
      ((bytes(offset + 2) & 0xff) << 16) |
      ((bytes(offset + 3) & 0xff) << 24)
end SqliteHeaderGuard
