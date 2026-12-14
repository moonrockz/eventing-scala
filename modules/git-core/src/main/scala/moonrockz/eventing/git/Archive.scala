package moonrockz.eventing.git

import kyo.{Chunk, Maybe, Result}
import moonrockz.eventing.{EventId, StreamId, StreamVersion, SchemaVersion, IdentifierText}
import java.nio.charset.StandardCharsets.UTF_8
import ArchiveError.*

/** Reasons that a record, retained prefix or cleanup request cannot be used. */
enum ArchiveError:
  case InvalidRecord, UnsupportedFormat, InvalidSource, InvalidLocator, InvalidRevision,
    InvalidDigest,
    InvalidPrefix, PrefixMismatch, ManifestMismatch, UnsupportedSchema, DetailUnavailable,
    ReportMismatch, RetentionHold, PendingEvents, UnresolvedConflict, RevisionChanged

/** Stable identity and opaque locator for a retained copy. */
final case class Source private (identity: String, locator: String)
object Source:
  private[git] def usable(s: String): Boolean =
    Framing.wellFormed(s) && s.exists(c => !IdentifierText.isSourceWhitespace(c.toInt))

  /** Reject blank or lossy identifiers. */
  def parse(identity: String, locator: String): Result[ArchiveError, Source] =
    if !usable(identity) then Result.fail(InvalidSource)
    else if !usable(locator) then Result.fail(InvalidLocator)
    else Result.succeed(Source(identity, locator))

/** The host's nonblank publication revision. */
opaque type ArchiveRevision = String
object ArchiveRevision:
  /** Parse a token supplied by the host. */
  def parse(value: String): Result[ArchiveError, ArchiveRevision] =
    if Source.usable(value) then Result.succeed(value) else Result.fail(InvalidRevision)

/** The authority supplies the state of the whole stream and the trusted manifest identity. */
enum Publication:
  case Pending, Conflicted
  case Published(revision: ArchiveRevision, archiveId: Digest)

/** Explicit host retention decision at the point of eviction. */
enum Retention:
  case Hold, EvictLocalCopy

/** Outcome of rebuilding every required report. */
enum Reports:
  case Reproduced, Mismatch

/** Canonical bytes and assigned placement of one event. */
final case class ArchiveEntry(
    stream: StreamId,
    version: StreamVersion,
    id: EventId,
    canonical: Chunk[Byte]
)

/** Immutable report over versions one through the inclusive boundary. */
final case class Archive private (
    source: Source,
    stream: StreamId,
    through: StreamVersion,
    schema: SchemaVersion,
    private[git] val bytes: Chunk[Byte],
    prefixDigest: Digest,
    summaryDigest: Digest,
    identity: Digest
):
  /** The prefix starts at one and has no gaps. */
  def count: Long = through.toLong

  /** Test coverage of one placement. */
  def covers(id: StreamId, version: StreamVersion): Boolean =
    id == stream && version.toLong <= count

  /** Canonical format 1 record. */
  def encode: String = Wire.archive(this)

  /** Expose a report only to readers of its schema. */
  def summary(supported: SchemaVersion): Result[ArchiveError, Chunk[Byte]] =
    if schema == supported then Result.succeed(bytes) else Result.fail(UnsupportedSchema)

  /** Combine the summary once with consecutive events from the verified journal. */
  def report[A](supported: SchemaVersion, boundary: Digest, tail: Vector[ArchiveEntry])(
      combine: (Chunk[Byte], Vector[ArchiveEntry]) => A
  ): Result[ArchiveError, A] =
    summary(supported).flatMap { data =>
      if boundary != prefixDigest then Result.fail(PrefixMismatch)
      else if !Archive.ordered(stream, tail, count) then Result.fail(InvalidPrefix)
      else Result.succeed(combine(data, tail))
    }

  /** Build a complete replacement before the host swaps the cache. */
  def restore(retained: Maybe[Vector[ArchiveEntry]]): Result[ArchiveError, Cache] =
    retained match
      case Maybe.Present(entries) =>
        if entries.size.toLong != count then Result.fail(PrefixMismatch)
        else
          Archive.prefix(stream, entries).flatMap { digest =>
            if digest != prefixDigest then Result.fail(PrefixMismatch)
            else Result.succeed(Cache(this, retained))
          }
      case _ => Result.fail(DetailUnavailable)

  private[git] def published(state: Publication): Result[ArchiveError, ArchiveRevision] =
    state match
      case Publication.Pending            => Result.fail(PendingEvents)
      case Publication.Conflicted         => Result.fail(UnresolvedConflict)
      case Publication.Published(rev, id) =>
        if id == identity then Result.succeed(rev) else Result.fail(ManifestMismatch)

  /** Compare reports only after checking a fresh read against the trusted manifest. */
  def verify(state: Publication, supported: SchemaVersion)(
      read: (Source, StreamId, StreamVersion) => Maybe[Vector[ArchiveEntry]],
      compare: (Chunk[Byte], Vector[ArchiveEntry]) => Reports
  ): Result[ArchiveError, VerifiedArchive] =
    for
      rev <- published(state)
      data <- summary(supported)
      cache <- restore(read(source, stream, through))
      entries <- cache.detail
      proof <-
        if compare(data, entries) == Reports.Reproduced then
          Result.succeed(VerifiedArchive(identity, rev))
        else Result.fail(ReportMismatch)
    yield proof

object Archive:
  import Framing.*
  private def ordered(stream: StreamId, entries: Vector[ArchiveEntry], after: Long): Boolean =
    entries.iterator.zipWithIndex.forall { (e, i) =>
      e.stream == stream && e.version.toLong - after == i.toLong + 1 && wellFormed(e.id.value)
    } && entries.distinctBy(_.id).size == entries.size

  private def prefix(
      stream: StreamId,
      entries: Vector[ArchiveEntry]
  ): Result[ArchiveError, Digest] =
    if entries.isEmpty || !wellFormed(stream.value) || !ordered(stream, entries, 0L) then
      Result.fail(InvalidPrefix)
    else
      Result.succeed(
        hash(
          Iterator("eventing/prefix/v1".getBytes(UTF_8), frame(stream.value), int(entries.size)) ++
            entries.iterator.flatMap(e => Iterator(frame(e.id.value), frame(e.canonical)))
        )
      )

  private def record(
      source: Source,
      stream: StreamId,
      through: StreamVersion,
      schema: SchemaVersion,
      summary: Chunk[Byte],
      prefixDigest: Digest
  ): Archive =
    val digest = Digest.of(summary.toArray)
    val id = hash(
      Iterator(
        "eventing/archive/v1".getBytes(UTF_8),
        frame(source.identity),
        frame(source.locator),
        frame(stream.value),
        long(through.toLong),
        int(schema.toInt),
        frame(prefixDigest.hex),
        frame(digest.hex)
      )
    )
    Archive(source, stream, through, schema, summary, prefixDigest, digest, id)

  /** Seal a full stream prefix and the exact bytes of the consumer's report. */
  def seal(
      source: Source,
      stream: StreamId,
      entries: Vector[ArchiveEntry],
      schema: SchemaVersion,
      summary: Chunk[Byte]
  ): Result[ArchiveError, Archive] =
    for
      digest <- prefix(stream, entries)
      through <- StreamVersion.parse(entries.size.toLong).mapFailure(_ => InvalidPrefix)
    yield record(source, stream, through, schema, summary, digest)

  /** Reopen without detail using an identity supplied independently by a trusted manifest. */
  def open(
      source: Source,
      stream: StreamId,
      through: StreamVersion,
      schema: SchemaVersion,
      summary: Chunk[Byte],
      prefixDigest: Digest,
      trustedId: Digest
  ): Result[ArchiveError, Archive] =
    if !wellFormed(stream.value) then Result.fail(InvalidRecord)
    else
      val result = record(source, stream, through, schema, summary, prefixDigest)
      if result.identity == trustedId then Result.succeed(result) else Result.fail(ManifestMismatch)

  /** Check canonical storage bytes and internal identity. Verification still needs a trusted
    * manifest.
    */
  def decode(text: String): Result[ArchiveError, Archive] = Wire.readArchive(text)

/** Evidence is valid only for the record and host revision that passed verification. */
final case class VerifiedArchive private[git] (
    private[git] val id: Digest,
    private[git] val revision: ArchiveRevision
)

/** Disposable prefix only. The host retains the journal, archive and subsequent events. */
final case class Cache private[git] (
    archive: Archive,
    private val entries: Maybe[Vector[ArchiveEntry]]
):
  /** An evicted prefix is explicitly unavailable. */
  def detail: Result[ArchiveError, Vector[ArchiveEntry]] = entries match
    case Maybe.Present(data) => Result.succeed(data)
    case _                   => Result.fail(DetailUnavailable)

  /** Supply fresh state under the host lock and install the result atomically. */
  def evict(
      proof: VerifiedArchive,
      retention: Retention,
      current: Publication
  ): Result[ArchiveError, Cache] =
    if retention == Retention.Hold then Result.fail(RetentionHold)
    else if proof.id != archive.identity then Result.fail(ManifestMismatch)
    else
      archive.published(current).flatMap { rev =>
        if rev != proof.revision then Result.fail(RevisionChanged)
        else Result.succeed(Cache(archive, Maybe.empty))
      }
