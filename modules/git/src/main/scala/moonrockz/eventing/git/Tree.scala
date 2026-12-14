package moonrockz.eventing.git

import kyo.{Abort, Json, Maybe, Result}
import kyo.Structure.Value.{Integer, Str}
import moonrockz.eventing.StreamId
import java.nio.charset.StandardCharsets.UTF_8
import GitError.{InvalidObject, HistoryReplaced}
import Git.*

/** A pinned published view. A fresh offline journal has no commit. */
final case class Revision private[git] (
    private[git] val tip: Option[Oid],
    history: History,
    archives: Vector[Archive]
):
  /** The commit that supplied this view. */
  def commitId: Maybe[String] = tip.fold(Maybe.empty[String])(id => Maybe.Present(id.hex))

  /** Apply every entry before saving the returned cursor. */
  def scan(after: Cursor = Cursor.start): Result[JournalError, (Vector[Entry], Cursor)] =
    history.since(after).map(entries => (entries, history.cursor))

private[git] object Tree:
  val maxFiles = 1024
  val maxBlob = 8388608
  val maxTotal = 33554432
  def size(s: String): Int = s.getBytes(UTF_8).length
  private val wrapper = size(Batch.encode(Vector.empty))

  /** Each existing stream grows by one comma and the batch. A new stream also needs a manifest
    * pair. Digests have fixed width, so a replay cannot change the size of a pair.
    */
  private final case class Space(sizes: Map[String, Int], total: Int, manifest: Int, streams: Int):
    def reserve(batch: Batch): Option[Space] =
      val name = Batch.fileName(batch.stream)
      val n = size(Batch.encode(Vector(batch)))
      sizes.get(name) match
        case Some(previous) =>
          val growth = n - wrapper + 1
          Option.when(previous + growth <= maxBlob && total + growth <= maxTotal)(
            copy(sizes = sizes.updated(name, previous + growth), total = total + growth)
          )
        case None =>
          val row = size(
            Json.encode(Wire.pair(batch.stream.value, Prefix.empty.digest.hex))
          ) + (if streams == 0 then 0 else 1)
          Option.when(
            sizes.size < maxFiles && n <= maxBlob && manifest + row <= maxBlob && total + n + row <= maxTotal
          )(Space(sizes.updated(name, n), total + n + row, manifest + row, streams + 1))

  def files(
      branch: Branch,
      h: History,
      archives: Vector[Archive]
  ): Result[JournalError, Map[String, String]] =
    val streams = h.streams
    val logs = streams.map(s => Batch.fileName(s) -> Batch.encode(h.read(s).map(_.batch)))
    val records = archives.map(a => s"a-${a.identity.hex}.json" -> a.encode)
    val manifest = Json.encode(
      Wire.obj(
        "format" -> Integer(1L),
        "branch" -> Str(branch.value),
        "streams" -> Wire.array(streams.map(s => Wire.pair(s.value, h.tail(s).digest.hex))),
        "archives" -> Wire.array(archives.map(_.identity.hex).sorted.map(Str(_)))
      )
    )
    val all = (logs ++ records).toMap.updated("manifest.json", manifest)
    if all.size != streams.size + archives.size + 1 then Result.fail(JournalError.InvalidRecord)
    else if all.size > maxFiles || all.valuesIterator.exists(s => size(s) > maxBlob) ||
      all.valuesIterator.map(s => size(s).toLong).sum > maxTotal
    then Result.fail(JournalError.LimitExceeded("journal size"))
    else Result.succeed(all)

  def plan(
      branch: Branch,
      base: Revision,
      batches: Vector[Batch],
      replay: History.Replay
  ): Op[Plan] =
    checked(files(branch, base.history, base.archives).flatMap { contents =>
      val sizes = contents.view.mapValues(size).toMap
      val space = Space(
        sizes,
        sizes.values.sum,
        sizes.getOrElse("manifest.json", 0),
        base.history.streams.size
      )
      base.history.planWith(batches, replay, space)((s, _, b) => s.reserve(b))
    })

  private def decode(
      branch: Branch,
      files: Map[String, String]
  ): Option[(Vector[Batch], Vector[Archive])] =
    for
      f <- files.get("manifest.json").flatMap(Wire.parse).flatMap(Wire.fields)
      if f.get("format").contains(Integer(1L)) && f.get("branch").contains(Str(branch.value))
      streams <- f.get("streams").flatMap(Wire.elements)
      keys <- f.get("archives").flatMap(Wire.elements) if streams.size + keys.size + 1 == files.size
      ids <- Wire.traverse(streams) { row =>
        for
          case Vector(Str(name), Str(_)) <- Wire.elements(row) if Framing.wellFormed(name)
          id <- Wire.success(StreamId.parse(name))
        yield id
      }
      if ids.distinct.size == ids.size && keys.distinct.size == keys.size
      logs <- Wire.traverse(ids) { id =>
        for
          raw <- files.get(Batch.fileName(id))
          batches <- Wire.success(Batch.decode(raw))
          if batches.nonEmpty && batches.forall(_.stream == id)
        yield batches
      }
      archives <- Wire.traverse(keys) {
        case Str(key) =>
          for
            id <- Wire.success(Digest.parse(key))
            raw <- files.get(s"a-$key.json")
            a <- Wire.success(Archive.decode(raw))
            if a.identity == id && a.source.identity == branch.value
          yield a
        case _ => None
      }
    yield (logs.flatten, archives)

  def verify(h: History, a: Archive): Op[Unit] =
    checked(h.archiveEntries(a.stream, a.through)).map { entries =>
      Abort.get(a.restore(Maybe.Present(entries)).mapFailure(GitError.Archive(_))).unit
    }

  def loadTree(git: Git, branch: Branch, tip: Option[Oid]): Op[Revision] = tip match
    case None     => Revision(None, History.empty, Vector.empty)
    case Some(id) =>
      for
        _ <- git.parent(id)
        actual <- git.files(id)
        decoded <- decode(branch, actual) match
          case Some(value) => pure(value)
          case None        => Abort.fail(InvalidObject("journal tree"))
        h <- checked(History.fromCommitted(decoded._1))
        canonical <- checked(files(branch, h, decoded._2))
        _ <- ensure(canonical == actual, InvalidObject("noncanonical tree"))
        _ <- traverse(decoded._2)(a => verify(h, a))
      yield Revision(tip, h, decoded._2)

  def extensionOf(git: Git, previous: Revision, next: Revision): Op[Unit] =
    (previous.tip, next.tip) match
      case (None, _)                          => ()
      case (Some(_), None)                    => Abort.fail(HistoryReplaced)
      case (Some(old), Some(id)) if old == id => ()
      case (Some(old), Some(id))              =>
        for
          result <- git.run(Seq("merge-base", "--is-ancestor", old.hex, id.hex))
          _ <- ensure(
            result._1 == 0 && previous.archives.forall(next.archives.contains),
            HistoryReplaced
          )
          _ <- checked(next.history.since(previous.history.cursor))
        yield ()

  def fetch(git: Git, branch: Branch, previous: Revision): Op[Revision] =
    for
      tip <- git.fetch
      view <- loadTree(git, branch, tip)
      _ <- extensionOf(git, previous, view)
      _ <- traverse(view.archives.groupBy(_.source.locator).toVector) { (locator, records) =>
        for
          source <- Oid.parse(locator)
          _ <- ensure(!tip.contains(source), InvalidObject("archive source"))
          original <- loadTree(git, branch, Some(source))
          _ <- extensionOf(git, original, view)
          _ <- traverse(records)(a => verify(original.history, a))
        yield ()
      }
    yield view
