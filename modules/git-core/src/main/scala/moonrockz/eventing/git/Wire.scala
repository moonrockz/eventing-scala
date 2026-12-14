package moonrockz.eventing.git

import java.util.Base64
import kyo.{Chunk, Json, Maybe, Result}
import kyo.Structure.Value
import kyo.Structure.Value.{Integer, Record, Sequence, Str}
import moonrockz.eventing.{EventId, SchemaVersion, StreamId, StreamVersion}

/** Format 1 uses decimal strings for Int64 and JSON numbers for Int32. Re-encoding rejects
  * duplicate fields, alternative spellings and noncanonical ordering.
  */
private[git] object Wire:
  def obj(fields: (String, Value)*): Value = Record(Chunk.from(fields))
  def array(items: Vector[Value]): Value = Sequence(Chunk.from(items))
  def pair(a: String, b: String): Value = array(Vector(Str(a), Str(b)))
  private def binary(bytes: Chunk[Byte]): Value = Str(
    Base64.getEncoder.encodeToString(bytes.toArray)
  )
  private def bytes(raw: String): Option[Chunk[Byte]] =
    val data = raw.reverse.dropWhile(_ == '=').length
    if raw.length % 4 != 0 || raw.length - data > 2 || !raw
        .take(data)
        .forall(c =>
          c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '+' || c == '/'
        )
    then None
    else Some(Chunk.from(Base64.getDecoder.decode(raw)))

  def parse(text: String): Option[Value] =
    Json.decode[Value](text) match
      case Result.Success(value) => Some(value)
      case _                     => None

  def fields(value: Value): Option[Map[String, Value]] = value match
    case Record(items) => Some(items.toMap)
    case _             => None

  def elements(value: Value): Option[Vector[Value]] = value match
    case Sequence(items) => Some(items.iterator.toVector)
    case _               => None

  def traverse[A, B](items: Vector[A])(read: A => Option[B]): Option[Vector[B]] =
    items.foldLeft(Option(Vector.empty[B]))((acc, item) =>
      acc.flatMap(xs => read(item).map(xs :+ _))
    )

  def success[E, A](result: Result[E, A]): Option[A] = result match
    case Result.Success(value) => Some(value)
    case _                     => None

  private def checked[A](result: Option[A]): Result[JournalError, A] = result match
    case Some(value) => Result.succeed(value)
    case None        => Result.fail(JournalError.InvalidRecord)

  private def proposal(b: Batch): Value =
    obj(
      "id" -> Str(b.id.value),
      "stream" -> Str(b.stream.value),
      "version" -> Str(b.base.count.toString),
      "prefix" -> Str(b.base.digest.hex),
      "events" -> array(b.events.map(e => array(Vector(Str(e.id.value), binary(e.payload)))))
    )

  def log(batches: Vector[Batch]): String =
    Json.encode(obj("format" -> Integer(1L), "batches" -> array(batches.map(proposal))))

  private def readEvent(v: Value): Option[Event] = elements(v).flatMap {
    case Vector(Str(key), Str(payload)) =>
      for
        id <- success(EventId.parse(key))
        data <- bytes(payload)
      yield Event(id, data)
    case _ => None
  }

  private def prefix(version: String, hex: String): Option[Prefix] =
    if version == "0" then Option.when(hex == Prefix.empty.digest.hex)(Prefix.empty)
    else
      for
        n <- version.toLongOption
        v <- success(StreamVersion.parse(n))
        digest <- success(Digest.parse(hex))
      yield Prefix(Maybe.Present(v), digest)

  private def readBatch(value: Value): Option[Batch] =
    for
      f <- fields(value)
      case Str(key) <- f.get("id")
      case Str(name) <- f.get("stream")
      case Str(version) <- f.get("version")
      case Str(hex) <- f.get("prefix")
      id <- success(BatchId.parse(key))
      stream <- success(StreamId.parse(name))
      base <- prefix(version, hex)
      items <- f.get("events").flatMap(elements) if items.size <= 4096
      events <- traverse(items)(readEvent)
      b <- success(Batch.create(id, stream, base, events))
    yield b

  def readLog(text: String): Result[JournalError, Vector[Batch]] = checked {
    for
      f <- parse(text).flatMap(fields) if f.get("format").contains(Integer(1L))
      items <- f.get("batches").flatMap(elements)
      result <- traverse(items)(readBatch) if log(result) == text
    yield result
  }

  def cursor(c: Cursor): String =
    val points = c.prefixes.toVector.sortBy(_._1).map { (stream, p) =>
      array(Vector(Str(stream.value), Str(p.count.toString), Str(p.digest.hex)))
    }
    Json.encode(array(Vector(Integer(1L), array(points))))

  private def point(value: Value): Option[(StreamId, Prefix)] = elements(value).flatMap {
    case Vector(Str(name), Str(n), Str(hex)) if Framing.wellFormed(name) =>
      for
        id <- success(StreamId.parse(name))
        p <- prefix(n, hex) if p.count > 0
      yield id -> p
    case _ => None
  }

  def readCursor(text: String): Result[JournalError, Cursor] = checked {
    for
      case Vector(Integer(1L), points) <- parse(text).flatMap(elements)
      values <- elements(points)
      pairs <- traverse(values)(point)
      result = Cursor(pairs.toMap) if result.encode == text
    yield result
  }

  def archive(a: Archive): String = Json.encode(
    obj(
      "format" -> Integer(1L),
      "source" -> Str(a.source.identity),
      "locator" -> Str(a.source.locator),
      "stream" -> Str(a.stream.value),
      "through" -> Str(a.count.toString),
      "schema" -> Integer(a.schema.toInt.toLong),
      "summary" -> binary(a.bytes),
      "prefix_digest" -> Str(a.prefixDigest.hex),
      "identity" -> Str(a.identity.hex)
    )
  )

  def readArchive(text: String): Result[ArchiveError, Archive] =
    import ArchiveError.*
    val wire = for
      f <- parse(text).flatMap(fields)
      case Integer(format) <- f.get("format")
      case Str(source) <- f.get("source")
      case Str(locator) <- f.get("locator")
      case Str(stream) <- f.get("stream")
      case Str(through) <- f.get("through")
      n <- through.toLongOption
      case Integer(schema) <- f.get("schema") if schema.isValidInt
      case Str(summary) <- f.get("summary")
      data <- bytes(summary)
      case Str(digest) <- f.get("prefix_digest")
      case Str(identity) <- f.get("identity")
    yield (format, source, locator, stream, n, schema.toInt, data, digest, identity)
    wire match
      case None                                                  => Result.fail(InvalidRecord)
      case Some((format, _, _, _, _, _, _, _, _)) if format != 1 => Result.fail(UnsupportedFormat)
      case Some((_, name, locator, stream, n, schema, data, digest, identity)) =>
        for
          source <- Source.parse(name, locator)
          id <- StreamId.parse(stream).mapFailure(_ => InvalidRecord)
          through <- StreamVersion.parse(n).mapFailure(_ => InvalidPrefix)
          version <- SchemaVersion.parse(schema).mapFailure(_ => UnsupportedSchema)
          boundary <- Digest.parse(digest)
          trusted <- Digest.parse(identity)
          record <- Archive.open(source, id, through, version, data, boundary, trusted)
          canonical <-
            if record.encode == text then Result.succeed(record) else Result.fail(InvalidRecord)
        yield canonical
