package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Kyo
import kyo.Maybe
import kyo.Result

/** Parse failure returned when constructing a `RetryPolicy` with a non-positive attempt ceiling. */
enum RetryPolicyError:
  /** The supplied maximum attempt count is zero or negative. */
  case NonPositiveMaxAttempts(maxAttempts: Int)

/** Validated bounded retry ceiling (`maxAttempts >= 1`) for optimistic-concurrency retries in
  * `DeciderRunner`.
  */
opaque type RetryPolicy = Int

object RetryPolicy:
  /** Policy that executes one attempt with no conflict retries (`maxAttempts = 1`). */
  val noRetry: RetryPolicy = 1

  /** Default policy (`maxAttempts = 3`: one initial attempt plus two conflict retries). */
  val default: RetryPolicy = 3

  /** Parses a positive `maxAttempts` count (`>= 1`) into a `RetryPolicy`. */
  def parse(maxAttempts: Int): Result[RetryPolicyError, RetryPolicy] =
    if maxAttempts <= 0 then Result.fail(RetryPolicyError.NonPositiveMaxAttempts(maxAttempts))
    else Result.succeed(maxAttempts)

  extension (policy: RetryPolicy)
    /** Returns the validated positive maximum attempt count (`>= 1`). */
    def maxAttempts: Int = policy

  /** Orders `RetryPolicy` values by ascending `maxAttempts`. */
  given Ordering[RetryPolicy] = Ordering.Int
end RetryPolicy

/** Typed outcome returned by `DeciderRunner.execute`.
  *
  * `DeciderRunner.execute` returns `NoOp` for empty emissions and `Accepted` only for non-empty
  * committed batches.
  */
enum CommandOutcome[+S, +E, +R]:
  /** The command emitted events that were committed to the `EventStore`. */
  case Accepted(state: S, events: Chunk[StoredEvent[E]])

  /** The command succeeded as an idempotent no-op and skipped `EventStore.append`. */
  case NoOp(state: S)

  /** The command was rejected by domain rules and left the `EventStore` unchanged. */
  case Rejected(rejection: R)

object CommandOutcome:
  extension [S, E, R](outcome: CommandOutcome[S, E, R])
    /** Reports whether this outcome is `CommandOutcome.Accepted`. */
    def isAccepted: Boolean = outcome match
      case CommandOutcome.Accepted(_, _) => true
      case CommandOutcome.NoOp(_)        => false
      case CommandOutcome.Rejected(_)    => false

    /** Reports whether this outcome is `CommandOutcome.NoOp`. */
    def isNoOp: Boolean = outcome match
      case CommandOutcome.NoOp(_)        => true
      case CommandOutcome.Accepted(_, _) => false
      case CommandOutcome.Rejected(_)    => false

    /** Reports whether this outcome is `CommandOutcome.Rejected`. */
    def isRejected: Boolean = outcome match
      case CommandOutcome.Rejected(_)    => true
      case CommandOutcome.Accepted(_, _) => false
      case CommandOutcome.NoOp(_)        => false

    /** Returns the resulting state for `Accepted` or `NoOp`, or `Maybe.empty` for `Rejected`. */
    def state: Maybe[S] = outcome match
      case CommandOutcome.Accepted(s, _) => Maybe.Present(s)
      case CommandOutcome.NoOp(s)        => Maybe.Present(s)
      case CommandOutcome.Rejected(_)    => Maybe.empty

    /** Returns the committed events for `Accepted`, or `Chunk.empty` for `NoOp` and `Rejected`. */
    def events: Chunk[StoredEvent[E]] = outcome match
      case CommandOutcome.Accepted(_, evts) => evts
      case CommandOutcome.NoOp(_)           => Chunk.empty
      case CommandOutcome.Rejected(_)       => Chunk.empty

    /** Returns the domain rejection for `Rejected`, or `Maybe.empty` for `Accepted` and `NoOp`. */
    def rejection: Maybe[R] = outcome match
      case CommandOutcome.Rejected(r)    => Maybe.Present(r)
      case CommandOutcome.Accepted(_, _) => Maybe.empty
      case CommandOutcome.NoOp(_)        => Maybe.empty
end CommandOutcome

private[eventing] object StreamFolding:
  def decodeEventBatch[E](
      codec: EventCodec[E],
      rawBatch: Chunk[StoredEvent[Payload]]
  ): Result[EventStoreError, Chunk[StoredEvent[E]]] =
    rawBatch
      .foldLeft[Result[EventStoreError, List[StoredEvent[E]]]](Result.succeed(Nil)) { (acc, raw) =>
        acc.flatMap { rev =>
          codec.decodeStored(raw).map(_ :: rev).mapFailure(EventStoreError.CodecError(_))
        }
      }
      .map(rev => Chunk.from(rev.reverse))

  def foldStreamWithStore[S, E](
      store: EventStore,
      streamId: StreamId,
      initialState: S,
      evolve: (S, E) => S,
      codec: EventCodec[E],
      batchSize: Maybe[BatchSize],
      snapshots: Maybe[SnapshotSource[S]]
  ): (S, Maybe[StreamVersion], Maybe[StreamVersion]) < (Async & Abort[EventStoreError]) =
    val restored: Maybe[(S, StreamVersion)] < (Async & Abort[EventStoreError]) =
      snapshots.fold[Maybe[(S, StreamVersion)] < (Async & Abort[EventStoreError])](Maybe.empty)(
        _.tryRestore(streamId)
      )

    restored.flatMap { snap =>
      val initSetup: (
          S,
          Maybe[StreamVersion],
          Maybe[StreamVersion],
          Maybe[StreamVersion],
          Boolean
      ) < (Async & Abort[EventStoreError]) =
        snap.fold[
          (S, Maybe[StreamVersion], Maybe[StreamVersion], Maybe[StreamVersion], Boolean) <
            (Async & Abort[EventStoreError])
        ](
          (
            initialState,
            Maybe.empty[StreamVersion],
            Maybe.empty[StreamVersion],
            Maybe.empty[StreamVersion],
            false
          )
        ) { case (snapState, snapVersion) =>
          snapVersion.next match
            case Result.Success(afterSnap) =>
              (
                snapState,
                Maybe.Present(snapVersion),
                Maybe.Present(snapVersion),
                Maybe.Present(afterSnap),
                false
              )
            case Result.Failure(_) =>
              (
                snapState,
                Maybe.Present(snapVersion),
                Maybe.Present(snapVersion),
                Maybe.empty[StreamVersion],
                true
              )
            case Result.Panic(cause) =>
              Abort.panic(cause)
        }

      initSetup.flatMap {
        case (startState, startLastVersion, loadedSnapVersion, nextFrom, skipRead) =>
          if skipRead then (startState, startLastVersion, loadedSnapVersion)
          else
            batchSize.fold {
              val options = ReadStreamOptions.default.withFromVersion(nextFrom)
              for
                rawEvents <- store.readStream(streamId, options)
                decoded <- Abort.get(decodeEventBatch(codec, rawEvents))
              yield
                val (finalState, finalVer) =
                  foldDecoded(startState, startLastVersion, decoded, evolve)
                (finalState, finalVer, loadedSnapVersion)
            } { bs =>
              val pageLimit = bs.toInt
              def loop(
                  state: S,
                  lastVer: Maybe[StreamVersion],
                  cursor: Maybe[StreamVersion]
              ): (S, Maybe[StreamVersion], Maybe[StreamVersion]) <
                (Async & Abort[EventStoreError]) =
                val options = ReadStreamOptions.default
                  .withFromVersion(cursor)
                  .withBatchSize(Maybe.Present(bs))
                store.readStream(streamId, options).flatMap { page =>
                  if page.isEmpty then (state, lastVer, loadedSnapVersion)
                  else
                    Abort.get(decodeEventBatch(codec, page)).flatMap { decoded =>
                      val (nextState, nextVer) = foldDecoded(state, lastVer, decoded, evolve)
                      if page.size < pageLimit then (nextState, nextVer, loadedSnapVersion)
                      else
                        nextVer.fold[
                          (S, Maybe[StreamVersion], Maybe[StreamVersion]) <
                            (Async & Abort[EventStoreError])
                        ]((nextState, nextVer, loadedSnapVersion)) { pageLast =>
                          pageLast.next match
                            case Result.Success(afterPage) =>
                              loop(nextState, nextVer, Maybe.Present(afterPage))
                            case Result.Failure(_) =>
                              (nextState, nextVer, loadedSnapVersion)
                            case Result.Panic(cause) =>
                              Abort.panic(cause)
                        }
                    }
                }

              loop(startState, startLastVersion, nextFrom)
            }
      }
    }

  private def foldDecoded[S, E](
      initial: S,
      initialVersion: Maybe[StreamVersion],
      events: Chunk[StoredEvent[E]],
      evolve: (S, E) => S
  ): (S, Maybe[StreamVersion]) =
    events.foldLeft((initial, initialVersion)) { case ((st, _), event) =>
      (evolve(st, event.data), Maybe.Present(event.streamVersion))
    }
end StreamFolding

/** Orchestrates command execution for a pure `Decider[C, S, E, R]` against an `EventStore`.
  *
  * Coordinates optional snapshot reload and tail reading, read-time upcasting and decoding, state
  * folding, command decision, skipping appends on `Result.Success(Chunk.empty)` and
  * `Result.Failure(rejection)`, optimistic-concurrency append with bounded retry on
  * `EventStoreError.ConcurrencyConflict`, replay-consistent post-append decoding, and optional
  * snapshot persistence after commit.
  */
final case class DeciderRunner[C, S, E, R] private (
    store: EventStore,
    decider: Decider[C, S, E, R],
    codec: EventCodec[E],
    idGenerator: IdGenerator,
    streamType: Maybe[StreamType],
    readBatchSize: Maybe[BatchSize],
    retryPolicy: RetryPolicy,
    snapshots: Maybe[SnapshotConfig[S]]
):
  /** Executes `command` against `streamId` with optional `metadata` (`EventMetadata.empty` by
    * default).
    *
    * Reloads the stream (and optional snapshot) and retries on
    * `EventStoreError.ConcurrencyConflict` up to `retryPolicy.maxAttempts`. Non-conflict
    * `EventStoreError` failures and adapter panics propagate immediately without retrying.
    */
  def execute(
      streamId: StreamId,
      command: C,
      metadata: EventMetadata = EventMetadata.empty
  ): CommandOutcome[S, E, R] < (Async & Abort[EventStoreError]) =
    val maxAttempts = retryPolicy.maxAttempts
    val snapshotSource = snapshots.map(_.toSource)

    def attemptLoop(attempt: Int): CommandOutcome[S, E, R] < (Async & Abort[EventStoreError]) =
      StreamFolding
        .foldStreamWithStore(
          store = store,
          streamId = streamId,
          initialState = decider.initial,
          evolve = decider.evolve,
          codec = codec,
          batchSize = readBatchSize,
          snapshots = snapshotSource
        )
        .flatMap { case (currentState, lastVersion, loadedSnapVersion) =>
          decider.decide(command, currentState) match
            case Result.Failure(rejection) =>
              CommandOutcome.Rejected(rejection)
            case Result.Panic(cause) =>
              Abort.panic(cause)
            case Result.Success(emitted) if emitted.isEmpty =>
              CommandOutcome.NoOp(currentState)
            case Result.Success(emitted) =>
              (for
                proposed <- Kyo.foreach(emitted) { event =>
                  for
                    encoded <- Abort.get(
                      codec.encode(event).mapFailure(EventStoreError.CodecError(_))
                    )
                    eventId <- idGenerator.next
                  yield encoded.toProposedEvent(eventId = eventId, metadata = metadata)
                }
                expected = lastVersion.fold[ExpectedVersion](ExpectedVersion.NoStream)(
                  ExpectedVersion.Exact(_)
                )
                appendAttempt <- Abort.run[EventStoreError](
                  store.append(streamId, expected, proposed, streamType)
                )
              yield appendAttempt).flatMap {
                case Result.Success(appendResult) =>
                  for
                    storedEvents <- Abort.get(
                      StreamFolding.decodeEventBatch(codec, appendResult.recordedEvents)
                    )
                    newState = decider.foldFrom(currentState, storedEvents.map(_.data))
                    _ <- maybeSaveSnapshot(
                      streamId,
                      loadedSnapVersion,
                      appendResult.nextExpectedVersion,
                      newState
                    )
                  yield CommandOutcome.Accepted(newState, storedEvents)
                case Result.Failure(_: EventStoreError.ConcurrencyConflict)
                    if attempt < maxAttempts =>
                  attemptLoop(attempt + 1)
                case Result.Failure(err) =>
                  Abort.fail(err)
                case Result.Panic(cause) =>
                  Abort.panic(cause)
              }
        }

    attemptLoop(1)

  private def maybeSaveSnapshot(
      streamId: StreamId,
      loadedSnapVersion: Maybe[StreamVersion],
      nextVersion: Maybe[StreamVersion],
      newState: S
  ): Unit < (Async & Abort[EventStoreError]) =
    (snapshots, nextVersion) match
      case (Maybe.Present(cfg), Maybe.Present(newVersion)) =>
        cfg.maybeSave(streamId, loadedSnapVersion, newVersion, newState)
      case _ => ()
end DeciderRunner

object DeciderRunner:
  /** Constructs a `DeciderRunner[C, S, E, R]` bound to `store`, `decider`, `idGenerator`, and
    * `codec`.
    *
    * When `upcaster` is present, read-time upcasting runs before `codec.decode` while
    * `codec.encode` remains unchanged.
    */
  def apply[C, S, E, R](
      store: EventStore,
      decider: Decider[C, S, E, R],
      idGenerator: IdGenerator,
      upcaster: Maybe[Upcaster] = Maybe.empty,
      streamType: Maybe[StreamType] = Maybe.empty,
      readBatchSize: Maybe[BatchSize] = Maybe.empty,
      retryPolicy: RetryPolicy = RetryPolicy.default,
      snapshots: Maybe[SnapshotConfig[S]] = Maybe.empty[SnapshotConfig[S]]
  )(using codec: EventCodec[E]): DeciderRunner[C, S, E, R] =
    val effectiveCodec = upcaster.fold(codec)(codec.withUpcaster)
    new DeciderRunner(
      store = store,
      decider = decider,
      codec = effectiveCodec,
      idGenerator = idGenerator,
      streamType = streamType,
      readBatchSize = readBatchSize,
      retryPolicy = retryPolicy,
      snapshots = snapshots
    )
end DeciderRunner
