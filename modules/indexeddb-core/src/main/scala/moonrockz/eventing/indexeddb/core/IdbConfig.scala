package moonrockz.eventing.indexeddb.core

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import moonrockz.eventing.EventClock
import scala.annotation.tailrec

/** Constants and validated configuration/lifecycle domain types for IndexedDB event stores. */
object IdbSchemaConstants:
  /** Reserved internal object store holding schema format metadata. */
  val metaStoreName: String = "eventing_meta"

  /** Reserved internal object store holding persisted event records. */
  val eventsStoreName: String = "eventing_events"

  /** Reserved internal object store holding catch-up projection checkpoints. */
  val checkpointsStoreName: String = "eventing_checkpoints"

  /** Reserved internal object store holding stream snapshots. */
  val snapshotsStoreName: String = "eventing_snapshots"

  /** Metadata key inside `eventing_meta` storing `{ schema_format_version: Int }`. */
  val schemaMetaKey: String = "schema"

  /** Maximum internal schema format version supported by this release. */
  val currentSchemaFormatVersion: Int = 1

  /** Maximum W3C IndexedDB integer schema version (`2^53 - 1`). */
  val maxIndexedDbSchemaVersion: Long = 9_007_199_254_740_991L

  /** Ordered list of all four reserved internal eventing object store names. */
  val internalStoreNames: Chunk[String] =
    Chunk(metaStoreName, eventsStoreName, checkpointsStoreName, snapshotsStoreName)

  /** Returns whether `name` is reserved for an internal eventing object store. */
  def isReservedStoreName(name: String): Boolean =
    name == metaStoreName ||
      name == eventsStoreName ||
      name == checkpointsStoreName ||
      name == snapshotsStoreName
end IdbSchemaConstants

/** Typed validation errors returned when parsing IndexedDB configuration values. */
enum IndexedDbConfigError:
  case EmptyName(field: String)
  case ControlCharacter(field: String, input: String)
  case ReservedStoreName(name: String)
  case InvalidSchemaVersion(value: Long)
  case DuplicateStoreName(name: String)

/** Typed lifecycle errors raised through `Abort[IndexedDbOpenError]` when opening IndexedDB. */
enum IndexedDbOpenError:
  case Unavailable(reason: String)
  case UnsupportedSchemaVersion(found: Int, maxSupported: Int)
  case VersionTooLow(requested: Long, existing: Maybe[Long])
  case Blocked(reason: String)
  case UpgradeAborted(reason: String)
  case MissingProjectionStore(name: ObjectStoreName)
  case MissingEventingStores(reason: String)
  case StorageError(reason: String)

/** Reason why an IndexedDB store connection transitioned to the closed state. */
enum IndexedDbCloseReason:
  case Explicit
  case VersionChange
  case Abnormal

/** IndexedDB `readwrite` transaction durability mode. */
enum IdbDurability:
  /** Flush writes to durable storage before `oncomplete` fires (default). */
  case Strict

  /** Allow browser-buffered commits for lower latency. */
  case Relaxed

  /** Defer to the browser's default durability policy. */
  case Default

  /** Returns the W3C IndexedDB durability string for this mode. */
  def asString: String =
    this match
      case IdbDurability.Strict  => "strict"
      case IdbDurability.Relaxed => "relaxed"
      case IdbDurability.Default => "default"
end IdbDurability

private[core] object IdbNameValidation:
  def validateNonEmptyIdentifier(
      field: String,
      text: String
  ): Result[IndexedDbConfigError, String] =
    if text.isEmpty then Result.fail(IndexedDbConfigError.EmptyName(field))
    else
      @tailrec
      def loop(idx: Int): Result[IndexedDbConfigError, String] =
        if idx >= text.length then Result.succeed(text)
        else
          val code = text.charAt(idx).toInt
          if code < 0x20 || code == 0x7f then
            Result.fail(IndexedDbConfigError.ControlCharacter(field, text))
          else loop(idx + 1)
      loop(0)
end IdbNameValidation

/** Validated non-empty IndexedDB database name without ASCII control characters. */
opaque type IndexedDbName = String

object IndexedDbName:
  /** Parses an IndexedDB database name. */
  def parse(text: String): Result[IndexedDbConfigError, IndexedDbName] =
    IdbNameValidation.validateNonEmptyIdentifier("database", text)

  given Ordering[IndexedDbName] = Ordering.String

  extension (self: IndexedDbName)
    /** Returns the underlying database name string. */
    def value: String = self

    /** Returns the underlying database name string. */
    def asString: String = self
end IndexedDbName

/** Validated custom projection object store name excluding reserved internal store names. */
opaque type ObjectStoreName = String

object ObjectStoreName:
  /** Parses a custom projection object store name. */
  def parse(text: String): Result[IndexedDbConfigError, ObjectStoreName] =
    IdbNameValidation.validateNonEmptyIdentifier("object_store", text).flatMap { valid =>
      if IdbSchemaConstants.isReservedStoreName(valid) then
        Result.fail(IndexedDbConfigError.ReservedStoreName(valid))
      else Result.succeed(valid)
    }

  given Ordering[ObjectStoreName] = Ordering.String

  extension (self: ObjectStoreName)
    /** Returns the underlying object store name string. */
    def value: String = self

    /** Returns the underlying object store name string. */
    def asString: String = self
end ObjectStoreName

/** Validated positive IndexedDB schema version in the W3C range `1..=2^53 - 1`. */
opaque type IndexedDbSchemaVersion = Long

object IndexedDbSchemaVersion:
  /** Initial schema version (`1L`). */
  val first: IndexedDbSchemaVersion = 1L

  /** Parses an IndexedDB schema version in `1L..=9_007_199_254_740_991L`. */
  def parse(value: Long): Result[IndexedDbConfigError, IndexedDbSchemaVersion] =
    if value >= 1L && value <= IdbSchemaConstants.maxIndexedDbSchemaVersion then
      Result.succeed(value)
    else Result.fail(IndexedDbConfigError.InvalidSchemaVersion(value))

  given Ordering[IndexedDbSchemaVersion] = Ordering.Long

  extension (self: IndexedDbSchemaVersion)
    /** Returns the integer schema version. */
    def toLong: Long = self
end IndexedDbSchemaVersion

/** Validated `BroadcastChannel` name for optional same-tab and cross-tab commit notifications. */
opaque type BroadcastChannelName = String

object BroadcastChannelName:
  /** Parses a `BroadcastChannel` name. */
  def parse(text: String): Result[IndexedDbConfigError, BroadcastChannelName] =
    IdbNameValidation.validateNonEmptyIdentifier("broadcast_channel", text)

  given Ordering[BroadcastChannelName] = Ordering.String

  extension (self: BroadcastChannelName)
    /** Returns the underlying channel name string. */
    def value: String = self

    /** Returns the underlying channel name string. */
    def asString: String = self
end BroadcastChannelName

/** Declaration of a custom user read-model object store (out-of-line string keys). */
final case class ProjectionStoreSpec(name: ObjectStoreName)

/** Immutable validated configuration for an IndexedDB event store instance. */
final case class IndexedDbConfig private (
    database: IndexedDbName,
    clock: EventClock,
    schemaVersion: IndexedDbSchemaVersion,
    durability: IdbDurability,
    projectionStores: Chunk[ProjectionStoreSpec],
    broadcastChannel: Maybe[BroadcastChannelName]
):
  /** Returns whether `store` is declared in this configuration's projection stores. */
  def hasProjectionStore(store: ObjectStoreName): Boolean =
    projectionStores.exists(_.name == store)

  /** Returns whether raw store name `name` is declared as a projection store. */
  private[core] def hasProjectionStoreName(name: String): Boolean =
    projectionStores.exists(_.name.asString == name)
end IndexedDbConfig

object IndexedDbConfig:
  /** Parses and validates an `IndexedDbConfig`, rejecting duplicate projection store names. */
  def parse(
      database: IndexedDbName,
      clock: EventClock,
      schemaVersion: IndexedDbSchemaVersion = IndexedDbSchemaVersion.first,
      durability: IdbDurability = IdbDurability.Strict,
      projectionStores: Chunk[ProjectionStoreSpec] = Chunk.empty,
      broadcastChannel: Maybe[BroadcastChannelName] = Maybe.empty
  ): Result[IndexedDbConfigError, IndexedDbConfig] =
    @tailrec
    def checkDuplicates(
        idx: Int,
        seen: Set[String]
    ): Result[IndexedDbConfigError, IndexedDbConfig] =
      if idx >= projectionStores.length then
        Result.succeed(
          new IndexedDbConfig(
            database = database,
            clock = clock,
            schemaVersion = schemaVersion,
            durability = durability,
            projectionStores = projectionStores,
            broadcastChannel = broadcastChannel
          )
        )
      else
        val key = projectionStores(idx).name.asString
        if seen.contains(key) then Result.fail(IndexedDbConfigError.DuplicateStoreName(key))
        else checkDuplicates(idx + 1, seen + key)

    checkDuplicates(0, Set.empty)
end IndexedDbConfig
