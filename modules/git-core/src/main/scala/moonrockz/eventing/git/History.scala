package moonrockz.eventing.git

import kyo.{Chunk, Maybe, Result}
import moonrockz.eventing.{EventId, IdentifierError, StreamId, StreamVersion}
import JournalError.*

/** A failed journal operation never changes the caller's history. */
enum JournalError:
  case EmptyBatch, InvalidRecord, Diverged
  case LimitExceeded(field: String)
  case IdentityConflict(key: String)
  case ChangedPrefix(stream: StreamId)

/** Stable proposal identity with EventId syntax. */
opaque type BatchId = EventId
object BatchId:
  /** Parse a stable retry key. */
  def parse(text: String): Result[IdentifierError, BatchId] = EventId.parse(text)
  extension (id: BatchId)
    /** Original key. */
    def value: String = EventId.value(id)

/** Opaque application bytes with a stable identity. */
final case class Event(id: EventId, payload: Chunk[Byte])

/** A stream boundary commits to all preceding batches, including their original bases. */
final case class Prefix private[git] (version: Maybe[StreamVersion], digest: Digest):
  /** Number of events through this boundary. */
  def count: Long = version.map(_.toLong).getOrElse(0L)
  private[git] def advance(batch: Batch): Result[JournalError, Prefix] =
    import Framing.*
    StreamVersion
      .parse(count + batch.events.size)
      .mapFailure(_ => LimitExceeded("stream version"))
      .map { next =>
        val parts = Iterator(
          frame(digest.hex),
          frame(batch.id.value),
          frame(batch.stream.value),
          long(batch.base.count),
          frame(batch.base.digest.hex)
        ) ++
          batch.events.iterator.flatMap(e => Iterator(frame(e.id.value), frame(e.payload)))
        Prefix(Maybe.Present(next), hash(parts))
      }

object Prefix:
  /** Unique empty stream boundary. */
  val empty: Prefix = Prefix(Maybe.empty, Digest.text("eventing-git-v1"))

/** A frozen proposal. Replay changes placement only. */
final case class Batch private (id: BatchId, stream: StreamId, base: Prefix, events: Vector[Event])
object Batch:
  /** Check all identities and the total payload size before accepting the proposal. */
  def create(
      id: BatchId,
      stream: StreamId,
      base: Prefix,
      events: Vector[Event]
  ): Result[JournalError, Batch] =
    if events.isEmpty then Result.fail(EmptyBatch)
    else if events.size > 4096 then Result.fail(LimitExceeded("event count"))
    else if events.iterator.map(_.payload.size.toLong).sum > 4194304L then
      Result.fail(LimitExceeded("payload"))
    else if !Framing.wellFormed(id.value) || !Framing.wellFormed(stream.value) ||
      events.exists(e => !Framing.wellFormed(e.id.value))
    then Result.fail(InvalidRecord)
    else
      events.groupBy(_.id).collectFirst { case (key, es) if es.size > 1 => key } match
        case Some(key) => Result.fail(IdentityConflict(key.value))
        case None      => Result.succeed(Batch(id, stream, base, events))

  /** Encode an ordered log or pending queue. */
  def encode(batches: Vector[Batch]): String = Wire.log(batches)

  /** Accept only canonical format 1. */
  def decode(text: String): Result[JournalError, Vector[Batch]] = Wire.readLog(text)

  /** Fixed path component independent of the stream spelling. */
  def fileName(stream: StreamId): String = "s-" + Digest.text(stream.value).hex + ".json"

/** Original proposal and the actual terminal boundary at its placement. */
final case class Entry private[git] (batch: Batch, tail: Prefix)

/** Application decision for one proposal against a changed stream. */
enum Decision:
  case AcceptReplay, RejectReplay

/** Reason a proposal must remain pending. */
enum Block:
  case Incompatible, Capacity
  case Identity(key: String)
  case Dependency(id: BatchId)

/** Original proposal and the observed prefix that blocked it. */
final case class Conflict(proposal: Batch, observed: Prefix, reason: Block)

/** A candidate history with the accepted changes and remaining conflicts. */
final case class Plan private[git] (
    history: History,
    additions: Vector[Batch],
    conflicts: Vector[Conflict]
):
  // Readback can prove that another writer published a proposal we blocked.
  private[git] def remainingConflicts(pending: Vector[Batch]): Vector[Conflict] =
    val pendingSet = pending.toSet
    conflicts.filter(c => pendingSet(c.proposal))

/** Progress at complete batch boundaries, one per stream. */
final case class Cursor private[git] (private[git] val prefixes: Map[StreamId, Prefix]):
  /** Persist only after processing the full scan. */
  def encode: String = Wire.cursor(this)

object Cursor:
  /** Start before all streams. */
  val start: Cursor = Cursor(Map.empty)

  /** Recover a checkpoint. History.since checks each digest against its stream. */
  def decode(text: String): Result[JournalError, Cursor] = Wire.readCursor(text)

/** Immutable per-stream placement and journal-wide identity indexes. */
final case class History private (
    private val logs: Map[StreamId, Vector[Entry]],
    private val index: Map[BatchId, Entry],
    private val ids: Set[EventId]
):
  /** Stream identifiers in source order. */
  def streams: Vector[StreamId] = logs.keysIterator.toVector.sorted

  /** All placements of one stream. */
  def read(stream: StreamId): Vector[Entry] = logs.getOrElse(stream, Vector.empty)

  /** Required boundary for a new append. */
  def tail(stream: StreamId): Prefix = read(stream).lastOption.fold(Prefix.empty)(_.tail)

  /** Return only an exact retry. Reject any other use of an existing identity. */
  def find(batch: Batch): Result[JournalError, Maybe[Entry]] =
    index.get(batch.id) match
      case Some(e) if e.batch == batch => Result.succeed(Maybe.Present(e))
      case Some(_)                     => Result.fail(IdentityConflict(batch.id.value))
      case None                        =>
        batch.events.find(e => ids.contains(e.id)) match
          case Some(e) => Result.fail(IdentityConflict(e.id.value))
          case None    => Result.succeed(Maybe.empty)

  private def place(b: Batch): Result[JournalError, History] =
    val prior = tail(b.stream)
    if b.base != prior && b.base.count >= prior.count then Result.fail(ChangedPrefix(b.stream))
    else
      prior.advance(b).map { next =>
        val entry = Entry(b, next)
        History(
          logs.updated(b.stream, read(b.stream) :+ entry),
          index.updated(b.id, entry),
          ids ++ b.events.map(_.id)
        )
      }

  /** Append once at exactly the proposed boundary. */
  def append(batch: Batch): Result[JournalError, History] =
    find(batch).flatMap { existing =>
      if existing.nonEmpty then Result.succeed(this)
      else if batch.base != tail(batch.stream) then Result.fail(ChangedPrefix(batch.stream))
      else place(batch)
    }

  /** Capture all stream boundaries of this view. */
  def cursor: Cursor = Cursor(streams.map(s => s -> tail(s)).toMap)

  /** Return unseen batches, grouped by stream. Reject missing or replaced prefixes. */
  def since(after: Cursor): Result[JournalError, Vector[Entry]] =
    if !after.prefixes.forall((s, p) => read(s).exists(_.tail == p)) then Result.fail(Diverged)
    else
      Result.succeed(
        streams.flatMap(s =>
          read(s).dropWhile(_.tail.count <= after.prefixes.getOrElse(s, Prefix.empty).count)
        )
      )

  /** Extract consecutive placements, including a boundary inside a batch. */
  def archiveEntries(
      stream: StreamId,
      through: StreamVersion
  ): Result[JournalError, Vector[ArchiveEntry]] =
    if through.toLong > tail(stream).count || through.toLong > Int.MaxValue then
      Result.fail(ChangedPrefix(stream))
    else
      val events = read(stream).iterator.flatMap(_.batch.events).take(through.toLong.toInt)
      events.zipWithIndex.foldLeft(
        Result.succeed(Vector.empty[ArchiveEntry]): Result[JournalError, Vector[ArchiveEntry]]
      ) { case (acc, (event, i)) =>
        for
          entries <- acc
          version <- StreamVersion
            .parse(i.toLong + 1)
            .mapFailure(_ => LimitExceeded("archive version"))
        yield entries :+ ArchiveEntry(stream, version, event.id, event.payload)
      }

  /** Ask for replay only on an older base. Reserve space only after approval. */
  def plan(
      pending: Vector[Batch],
      replay: History.Replay = History.reject,
      reserve: (History, Batch) => Boolean = (_, _) => true
  ): Result[JournalError, Plan] =
    planWith(pending, replay, ())((_, h, b) => Option.when(reserve(h, b))(()))

  private[git] def planWith[S](pending: Vector[Batch], replay: History.Replay, initial: S)(
      reserve: (S, History, Batch) => Option[S]
  ): Result[JournalError, Plan] =
    final case class Draft(plan: Plan, blocked: Map[StreamId, BatchId], space: S)
    val start: Result[JournalError, Draft] =
      Result.succeed(Draft(Plan(this, Vector.empty, Vector.empty), Map.empty, initial))
    pending
      .foldLeft(start) { (acc, b) =>
        acc.flatMap { draft =>
          val current = draft.plan
          val h = current.history
          val observed = h.tail(b.stream)
          def block(reason: Block): Result[JournalError, Draft] =
            val blocked = draft.blocked.updated(b.stream, draft.blocked.getOrElse(b.stream, b.id))
            Result.succeed(
              Draft(
                current.copy(conflicts = current.conflicts :+ Conflict(b, observed, reason)),
                blocked,
                draft.space
              )
            )
          h.find(b) match
            case Result.Failure(IdentityConflict(key))   => block(Block.Identity(key))
            case Result.Failure(error)                   => Result.fail(error)
            case Result.Panic(error)                     => Result.panic(error)
            case Result.Success(found) if found.nonEmpty => Result.succeed(draft)
            case Result.Success(_)                       =>
              draft.blocked.get(b.stream) match
                case Some(id) => block(Block.Dependency(id))
                case None
                    if b.base != observed && (b.base.count >= observed.count || replay(
                      b,
                      h.read(b.stream)
                    ) != Decision.AcceptReplay) =>
                  block(Block.Incompatible)
                case None =>
                  reserve(draft.space, h, b) match
                    case None        => block(Block.Capacity)
                    case Some(space) =>
                      h.place(b)
                        .map(next =>
                          Draft(
                            current.copy(history = next, additions = current.additions :+ b),
                            draft.blocked,
                            space
                          )
                        )
        }
      }
      .map(_.plan)

object History:
  /** An application can approve one replay against an immutable stream view. */
  type Replay = (Batch, Vector[Entry]) => Decision

  /** Conservative default for a changed prefix. */
  val reject: Replay = (_, _) => Decision.RejectReplay

  /** No streams or recorded identities. */
  val empty: History = History(Map.empty, Map.empty, Set.empty)

  /** Recover committed order, retaining the original base even after an approved replay. */
  def fromCommitted(batches: Vector[Batch]): Result[JournalError, History] =
    batches.foldLeft(Result.succeed(empty): Result[JournalError, History]) { (acc, b) =>
      acc.flatMap { h =>
        h.find(b).flatMap { existing =>
          if existing.nonEmpty then Result.fail(IdentityConflict(b.id.value)) else h.place(b)
        }
      }
    }
