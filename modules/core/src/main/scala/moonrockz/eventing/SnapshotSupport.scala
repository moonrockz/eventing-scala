package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Maybe
import kyo.Result

/** Parse failure returned when constructing a `SnapshotPolicy` with a non-positive interval. */
enum SnapshotPolicyError:
  /** The supplied snapshot event interval is zero or negative. */
  case NonPositiveInterval(interval: Int)

/** Validated policy deciding when `DeciderRunner` persists a new `Snapshot` after a commit. */
final case class SnapshotPolicy private (interval: Maybe[Int])

object SnapshotPolicy:
  /** Policy that never saves snapshots automatically. */
  val never: SnapshotPolicy = new SnapshotPolicy(Maybe.empty)

  /** Policy that saves a snapshot after every committed append (`interval = 1`). */
  val always: SnapshotPolicy = new SnapshotPolicy(Maybe.Present(1))

  /** Parses a positive `interval` (`>= 1`) into a `SnapshotPolicy`. */
  def every(interval: Int): Result[SnapshotPolicyError, SnapshotPolicy] =
    if interval <= 0 then Result.fail(SnapshotPolicyError.NonPositiveInterval(interval))
    else Result.succeed(new SnapshotPolicy(Maybe.Present(interval)))

  extension (policy: SnapshotPolicy)
    /** Reports whether a new snapshot should be saved at `newVersion` given the last loaded
      * `previousSnapshotVersion` (`Maybe.empty` when no compatible snapshot was used).
      */
    def shouldSnapshot(
        previousSnapshotVersion: Maybe[StreamVersion],
        newVersion: StreamVersion
    ): Boolean =
      policy.interval.fold(false) { step =>
        val base = previousSnapshotVersion.fold(0L)(_.toLong)
        val current = newVersion.toLong
        if current <= base then false
        else current - base >= step.toLong
      }
end SnapshotPolicy

/** Pure bidirectional type class mapping folded state `S` to and from a versioned `Snapshot`
  * payload.
  *
  * Pairs every encoded snapshot with an explicit `SchemaVersion` so callers and runners detect
  * schema drift and fall back cleanly to a full stream fold.
  */
trait SnapshotCodec[S]:
  /** Returns the `SchemaVersion` produced and accepted by this codec. */
  def schemaVersion: SchemaVersion = SchemaVersion.first

  /** Encodes folded state `S` into a `Payload`. */
  def encode(state: S): Result[CodecError, Payload]

  /** Decodes a `Payload` back into folded state `S`. */
  def decode(payload: Payload): Result[CodecError, S]

object SnapshotCodec:
  /** Summons the `SnapshotCodec[S]` instance in scope. */
  def apply[S](using codec: SnapshotCodec[S]): SnapshotCodec[S] = codec

  /** Constructs a `SnapshotCodec[S]` from pure `encode` and `decode` functions. */
  def instance[S](
      schemaVersion: SchemaVersion = SchemaVersion.first
  )(
      encode: S => Result[CodecError, Payload],
      decode: Payload => Result[CodecError, S]
  ): SnapshotCodec[S] =
    val version = schemaVersion
    val encodeFn = encode
    val decodeFn = decode
    new SnapshotCodec[S]:
      override def schemaVersion: SchemaVersion = version
      def encode(state: S): Result[CodecError, Payload] = encodeFn(state)
      def decode(payload: Payload): Result[CodecError, S] = decodeFn(payload)

  extension [S](codec: SnapshotCodec[S])
    /** Encodes `state` directly into a `Snapshot` carrying this codec's `schemaVersion`. */
    def encodeSnapshot(
        streamId: StreamId,
        streamVersion: StreamVersion,
        state: S,
        recordedAt: Timestamp
    ): Result[CodecError, Snapshot] =
      codec.encode(state).map { payload =>
        Snapshot(
          streamId = streamId,
          streamVersion = streamVersion,
          schemaVersion = codec.schemaVersion,
          payload = payload,
          recordedAt = recordedAt
        )
      }

    /** Decodes `snapshot` when its `schemaVersion` matches this codec's `schemaVersion`.
      *
      * Returns `Result.Success(Maybe.empty)` on schema version mismatch so callers fall back to
      * folding from `initialState`, and `Result.Failure(CodecError)` when the schema version
      * matches but the payload is malformed or incompatible.
      */
    def decodeSnapshot(snapshot: Snapshot): Result[CodecError, Maybe[S]] =
      if snapshot.schemaVersion != codec.schemaVersion then Result.succeed(Maybe.empty)
      else codec.decode(snapshot.payload).map(Maybe.Present(_))
end SnapshotCodec

/** Read-only snapshot source pairing a `SnapshotStore` with a `SnapshotCodec[S]` for Live stream
  * projections and `DeciderRunner` reloads.
  */
final case class SnapshotSource[S] private (
    store: SnapshotStore,
    codec: SnapshotCodec[S]
):
  private[eventing] def tryRestore(
      streamId: StreamId
  ): Maybe[(S, StreamVersion)] < (Async & Abort[EventStoreError]) =
    store.load(streamId).flatMap { loaded =>
      loaded.fold[Maybe[(S, StreamVersion)] < (Async & Abort[EventStoreError])](Maybe.empty) {
        snapshot =>
          if snapshot.streamId != streamId then Maybe.empty
          else
            codec.decodeSnapshot(snapshot) match
              case Result.Success(decoded) =>
                decoded.fold(Maybe.empty[(S, StreamVersion)])(state =>
                  Maybe.Present((state, snapshot.streamVersion))
                )
              case Result.Failure(_)   => Maybe.empty
              case Result.Panic(cause) => Abort.panic(cause)
      }
    }
end SnapshotSource

object SnapshotSource:
  /** Constructs a read-only `SnapshotSource[S]` backed by `store` and `codec`. */
  @scala.annotation.targetName("fromStore")
  def apply[S](store: SnapshotStore)(using codec: SnapshotCodec[S]): SnapshotSource[S] =
    new SnapshotSource(store, codec)
end SnapshotSource

/** Write mode for a `SnapshotConfig`, making invalid read-only + active-policy states
  * unrepresentable.
  */
enum SnapshotWriteMode:
  /** Reads existing snapshots without persisting new snapshots. */
  case ReadOnly

  /** Persists new snapshots according to `policy`, stamped with `clock`. */
  case ReadWrite(clock: EventClock, policy: SnapshotPolicy)

/** Snapshot read and optional write configuration attached to a `DeciderRunner`. */
final case class SnapshotConfig[S] private (
    source: SnapshotSource[S],
    writeMode: SnapshotWriteMode
):
  private[eventing] def maybeSave(
      streamId: StreamId,
      previousSnapshotVersion: Maybe[StreamVersion],
      newVersion: StreamVersion,
      state: S
  ): Unit < (Async & Abort[EventStoreError]) =
    writeMode match
      case SnapshotWriteMode.ReadOnly               => ()
      case SnapshotWriteMode.ReadWrite(clock, rule) =>
        if !rule.shouldSnapshot(previousSnapshotVersion, newVersion) then ()
        else
          for
            recordedAt <- clock.now
            snapshot <- Abort.get(
              source.codec
                .encodeSnapshot(streamId, newVersion, state, recordedAt)
                .mapFailure(EventStoreError.CodecError(_))
            )
            _ <- source.store.save(snapshot)
          yield ()
end SnapshotConfig

object SnapshotConfig:
  /** Constructs a `SnapshotConfig[S]` that loads from `store` and saves new snapshots according to
    * `policy` (default `SnapshotPolicy.never`) stamped with `clock`.
    */
  def apply[S](
      store: SnapshotStore,
      clock: EventClock,
      policy: SnapshotPolicy = SnapshotPolicy.never
  )(using codec: SnapshotCodec[S]): SnapshotConfig[S] =
    new SnapshotConfig(
      source = SnapshotSource(store)(using codec),
      writeMode = SnapshotWriteMode.ReadWrite(clock, policy)
    )

  /** Constructs a read-only `SnapshotConfig[S]` that accelerates reloads without writing snapshots.
    */
  def readOnly[S](store: SnapshotStore)(using codec: SnapshotCodec[S]): SnapshotConfig[S] =
    new SnapshotConfig(
      source = SnapshotSource(store)(using codec),
      writeMode = SnapshotWriteMode.ReadOnly
    )

  extension [S](config: SnapshotConfig[S])
    /** Returns the `SnapshotPolicy` governing automatic snapshot persistence
      * (`SnapshotPolicy.never` when read-only).
      */
    def policy: SnapshotPolicy = config.writeMode match
      case SnapshotWriteMode.ReadOnly           => SnapshotPolicy.never
      case SnapshotWriteMode.ReadWrite(_, rule) => rule

    /** Returns the read-only `SnapshotSource[S]` backing this configuration. */
    def toSource: SnapshotSource[S] = config.source
end SnapshotConfig
