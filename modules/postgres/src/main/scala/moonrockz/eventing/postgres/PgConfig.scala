package moonrockz.eventing.postgres

import java.nio.charset.StandardCharsets
import kyo.Chunk
import kyo.Duration
import kyo.Maybe
import kyo.Result
import kyo.SqlConfig
import kyo.millis
import moonrockz.eventing.BatchSize
import moonrockz.eventing.EventClock
import moonrockz.eventing.ProjectionName
import scala.annotation.tailrec

/** Identifies which validated PostgreSQL identifier configuration field failed parsing. */
enum PgIdentifierField derives CanEqual:
  case Schema
  case Prefix
  case Channel
end PgIdentifierField

/** Parse failure returned when constructing validated PostgreSQL configuration values. */
enum PgConfigError derives CanEqual:
  case EmptyIdentifier(field: PgIdentifierField, input: String)
  case IdentifierTooLong(
      field: PgIdentifierField,
      input: String,
      maxBytes: Int,
      actualBytes: Int
  )
  case InvalidIdentifierStart(field: PgIdentifierField, input: String)
  case InvalidIdentifierCharacter(field: PgIdentifierField, input: String, ch: Char)
  case NonPositiveDuration(millis: Long)
  case DurationTooLarge(millis: Long, maxMillis: Long)
  case NegativeMinConnections(minConnections: Int)
  case NonPositiveMaxConnections(maxConnections: Int)
  case MinExceedsMaxConnections(minConnections: Int, maxConnections: Int)
end PgConfigError

/** Identifies which validated PostgreSQL connection setting failed parsing. */
enum PgConnectionField derives CanEqual:
  case Host
  case User
  case Database
  case CaCertPath
  case SearchPathEntry
end PgConnectionField

/** Parse failure returned when constructing a `PgConnectionConfig`. */
enum PgConnectionConfigError derives CanEqual:
  case EmptyField(field: PgConnectionField, input: String)
  case SurroundingWhitespace(field: PgConnectionField, input: String)
  case ControlCharacter(field: PgConnectionField, input: String, ch: Char)
  case InvalidPort(port: Int)
end PgConnectionConfigError

private[postgres] object PgConfigValidation:
  val maxPgIdentifierBytes: Int = 63
  val tablePrefixSuffixReserve: Int = 18
  val maxTablePrefixBytes: Int = maxPgIdentifierBytes - tablePrefixSuffixReserve
  val minPgPort: Int = 1
  val maxPgPort: Int = 65535
  val defaultPgPort: Int = 5432

  /** Maximum finite millisecond count that converts cleanly to a finite `kyo.Duration`
    * (`Long.MaxValue / 1_000_000L` without collapsing to `Duration.Infinity`).
    */
  val maxFiniteDurationMillis: Long = (Long.MaxValue - 1L) / 1_000_000L

  val fnv1aOffsetBasis: Long = 0xcbf29ce484222325L
  val fnv1aPrime: Long = 0x00000100000001b3L

  def isAsciiAlphaOrUnderscore(c: Char): Boolean =
    val code = c.toInt
    (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code == 95

  def isAsciiDigit(c: Char): Boolean =
    val code = c.toInt
    code >= 48 && code <= 57

  def isPgIdentifierChar(c: Char): Boolean =
    isAsciiAlphaOrUnderscore(c) || isAsciiDigit(c)

  def isAsciiControlChar(c: Char): Boolean =
    val code = c.toInt
    code <= 31 || code == 127

  def isAsciiWhitespaceChar(c: Char): Boolean =
    val code = c.toInt
    code == 32 || (code >= 9 && code <= 13)

  def parsePgIdentifier(
      field: PgIdentifierField,
      text: String,
      maxBytes: Int
  ): Result[PgConfigError, String] =
    if text.isEmpty then Result.fail(PgConfigError.EmptyIdentifier(field, text))
    else
      val len = text.length
      @tailrec
      def checkChars(idx: Int): Result[PgConfigError, Unit] =
        if idx >= len then Result.unit
        else
          val ch = text.charAt(idx)
          if !isPgIdentifierChar(ch) then
            Result.fail(PgConfigError.InvalidIdentifierCharacter(field, text, ch))
          else checkChars(idx + 1)

      checkChars(0).flatMap { _ =>
        if !isAsciiAlphaOrUnderscore(text.charAt(0)) then
          Result.fail(PgConfigError.InvalidIdentifierStart(field, text))
        else if len > maxBytes then
          Result.fail(PgConfigError.IdentifierTooLong(field, text, maxBytes, len))
        else Result.succeed(text)
      }
  end parsePgIdentifier

  def parseConnectionField(
      field: PgConnectionField,
      text: String
  ): Result[PgConnectionConfigError, String] =
    if text.isEmpty then Result.fail(PgConnectionConfigError.EmptyField(field, text))
    else
      val len = text.length
      @tailrec
      def checkChars(idx: Int): Result[PgConnectionConfigError, Unit] =
        if idx >= len then Result.unit
        else
          val ch = text.charAt(idx)
          if isAsciiControlChar(ch) then
            Result.fail(PgConnectionConfigError.ControlCharacter(field, text, ch))
          else checkChars(idx + 1)

      checkChars(0).flatMap { _ =>
        if isAsciiWhitespaceChar(text.charAt(0)) || isAsciiWhitespaceChar(text.charAt(len - 1))
        then Result.fail(PgConnectionConfigError.SurroundingWhitespace(field, text))
        else Result.succeed(text)
      }
  end parseConnectionField

  def parsePort(port: Int): Result[PgConnectionConfigError, Int] =
    if port < minPgPort || port > maxPgPort then
      Result.fail(PgConnectionConfigError.InvalidPort(port))
    else Result.succeed(port)

  def fnv1aUpdateBytes(hash: Long, bytes: Array[Byte]): Long =
    val len = bytes.length
    @tailrec
    def loop(idx: Int, acc: Long): Long =
      if idx >= len then acc
      else loop(idx + 1, (acc ^ (bytes(idx).toLong & 0xffL)) * fnv1aPrime)
    loop(0, hash)

  def fnv1aUpdateByte(hash: Long, byte: Byte): Long =
    (hash ^ (byte.toLong & 0xffL)) * fnv1aPrime
end PgConfigValidation

/** A validated, strictly positive finite duration measured in milliseconds (`1 <= millis <=
  * DurationMillis.maxMillis`).
  */
final case class DurationMillis private (millis: Long) derives CanEqual:
  /** Converts this validated millisecond count into a guaranteed-finite `kyo.Duration`. */
  def toKyoDuration: Duration = millis.millis

  override def toString: String = s"${millis}ms"
end DurationMillis

object DurationMillis:
  /** Maximum supported finite millisecond count (`9_223_372_036_854L` ms). */
  val maxMillis: Long = PgConfigValidation.maxFiniteDurationMillis

  /** Parses a strictly positive finite millisecond count into a `DurationMillis`. */
  def parse(millis: Long): Result[PgConfigError, DurationMillis] =
    if millis <= 0L then Result.fail(PgConfigError.NonPositiveDuration(millis))
    else if millis > maxMillis then Result.fail(PgConfigError.DurationTooLarge(millis, maxMillis))
    else Result.succeed(new DurationMillis(millis))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(millis: Long): Result[PgConfigError, DurationMillis] = parse(millis)

  private[postgres] def unsafeValidated(millis: Long): DurationMillis = new DurationMillis(millis)

  given Ordering[DurationMillis] = Ordering.by(_.millis)
end DurationMillis

/** A validated PostgreSQL schema identifier (`[A-Za-z_][A-Za-z0-9_]*`, `1..63` ASCII bytes). */
final case class PgSchemaName private (value: String) derives CanEqual:
  /** Returns the unquoted canonical identifier text. */
  def asString: String = value

  /** Returns the double-quoted PostgreSQL SQL identifier (`"<schema>"`). */
  def quoted: String = "\"" + value + "\""

  override def toString: String = value
end PgSchemaName

object PgSchemaName:
  /** The default PostgreSQL `"public"` schema name. */
  val publicSchema: PgSchemaName = new PgSchemaName("public")

  /** Alias for `publicSchema`. */
  val default: PgSchemaName = publicSchema

  /** Parses raw text into a `PgSchemaName`. */
  def parse(text: String): Result[PgConfigError, PgSchemaName] =
    PgConfigValidation
      .parsePgIdentifier(PgIdentifierField.Schema, text, PgConfigValidation.maxPgIdentifierBytes)
      .map(new PgSchemaName(_))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(text: String): Result[PgConfigError, PgSchemaName] = parse(text)

  given Ordering[PgSchemaName] = Ordering.by(_.value)
end PgSchemaName

/** A validated table prefix for Eventing PostgreSQL tables, indexes, and routines.
  *
  * Either empty (via `TablePrefix.none`) or an ASCII identifier matching `[A-Za-z_][A-Za-z0-9_]*`
  * with `1..45` bytes so every generated object identifier fits within PostgreSQL's 63-byte
  * identifier limit.
  */
final case class TablePrefix private (value: String) derives CanEqual:
  /** Returns the raw prefix string (empty when constructed via `TablePrefix.none`). */
  def asString: String = value

  /** Returns whether this prefix is empty. */
  def isEmpty: Boolean = value.isEmpty

  override def toString: String = value
end TablePrefix

object TablePrefix:
  /** Empty table prefix (`""`), valid by construction. */
  val none: TablePrefix = new TablePrefix("")

  /** Default table prefix (`"eventing_"`). */
  val defaultPrefix: TablePrefix = new TablePrefix("eventing_")

  /** Alias for `defaultPrefix`. */
  val default: TablePrefix = defaultPrefix

  /** Parses non-empty raw text into a `TablePrefix`. Use `TablePrefix.none` for an empty prefix. */
  def parse(text: String): Result[PgConfigError, TablePrefix] =
    PgConfigValidation
      .parsePgIdentifier(PgIdentifierField.Prefix, text, PgConfigValidation.maxTablePrefixBytes)
      .map(new TablePrefix(_))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(text: String): Result[PgConfigError, TablePrefix] = parse(text)

  given Ordering[TablePrefix] = Ordering.by(_.value)
end TablePrefix

/** A validated PostgreSQL `LISTEN`/`NOTIFY` channel identifier (`[A-Za-z_][A-Za-z0-9_]*`, `1..63`
  * ASCII bytes).
  */
final case class PgChannelName private (value: String) derives CanEqual:
  /** Returns the unquoted canonical identifier text. */
  def asString: String = value

  /** Returns the double-quoted PostgreSQL SQL identifier (`"<channel>"`). */
  def quoted: String = "\"" + value + "\""

  override def toString: String = value
end PgChannelName

object PgChannelName:
  /** Parses raw text into a `PgChannelName`. */
  def parse(text: String): Result[PgConfigError, PgChannelName] =
    PgConfigValidation
      .parsePgIdentifier(PgIdentifierField.Channel, text, PgConfigValidation.maxPgIdentifierBytes)
      .map(new PgChannelName(_))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(text: String): Result[PgConfigError, PgChannelName] = parse(text)

  given Ordering[PgChannelName] = Ordering.by(_.value)
end PgChannelName

/** An immutable 64-bit PostgreSQL advisory lock key for leader election and schema bootstrap. */
final case class AdvisoryLockKey private (key: Long) derives CanEqual:
  /** Returns the underlying signed 64-bit `Long` passed to PostgreSQL advisory lock functions. */
  def toLong: Long = key

  override def toString: String = key.toString
end AdvisoryLockKey

object AdvisoryLockKey:
  /** Constructs an `AdvisoryLockKey` directly from a signed 64-bit `Long`. */
  def apply(key: Long): AdvisoryLockKey = new AdvisoryLockKey(key)

  /** Alias for `apply`. */
  def fromLong(key: Long): AdvisoryLockKey = new AdvisoryLockKey(key)

  /** Derives a deterministic 64-bit FNV-1a `AdvisoryLockKey` from a `PgSchemaName` and
    * `ProjectionName`, matching `moonrockz/eventing` `v0.5.0` byte-for-byte with a `0x00` UTF-8
    * field separator.
    */
  def forProjection(schema: PgSchemaName, projection: ProjectionName): AdvisoryLockKey =
    val h0 = PgConfigValidation.fnv1aOffsetBasis
    val h1 =
      PgConfigValidation.fnv1aUpdateBytes(h0, schema.asString.getBytes(StandardCharsets.UTF_8))
    val h2 = PgConfigValidation.fnv1aUpdateByte(h1, 0.toByte)
    val h3 =
      PgConfigValidation.fnv1aUpdateBytes(h2, projection.value.getBytes(StandardCharsets.UTF_8))
    new AdvisoryLockKey(h3)

  /** Derives a deterministic 64-bit FNV-1a `AdvisoryLockKey` for serializing idempotent schema
    * bootstrap transactions for `(schema, tablePrefix)`, matching `moonrockz/eventing` `v0.5.0`
    * byte-for-byte.
    */
  def forSchemaBootstrap(schema: PgSchemaName, tablePrefix: TablePrefix): AdvisoryLockKey =
    val h0 = PgConfigValidation.fnv1aOffsetBasis
    val h1 =
      PgConfigValidation.fnv1aUpdateBytes(h0, "eventing:bootstrap".getBytes(StandardCharsets.UTF_8))
    val h2 = PgConfigValidation.fnv1aUpdateByte(h1, 0.toByte)
    val h3 =
      PgConfigValidation.fnv1aUpdateBytes(h2, schema.asString.getBytes(StandardCharsets.UTF_8))
    val h4 = PgConfigValidation.fnv1aUpdateByte(h3, 0.toByte)
    val h5 =
      PgConfigValidation.fnv1aUpdateBytes(h4, tablePrefix.asString.getBytes(StandardCharsets.UTF_8))
    new AdvisoryLockKey(h5)

  /** Derives a deterministic 64-bit FNV-1a `AdvisoryLockKey` for serializing concurrent
    * `CREATE SCHEMA IF NOT EXISTS` calls across distinct prefixes sharing one schema.
    */
  def forSchemaCreation(schema: PgSchemaName): AdvisoryLockKey =
    val h0 = PgConfigValidation.fnv1aOffsetBasis
    val h1 =
      PgConfigValidation.fnv1aUpdateBytes(h0, "eventing:schema".getBytes(StandardCharsets.UTF_8))
    val h2 = PgConfigValidation.fnv1aUpdateByte(h1, 0.toByte)
    val h3 =
      PgConfigValidation.fnv1aUpdateBytes(h2, schema.asString.getBytes(StandardCharsets.UTF_8))
    new AdvisoryLockKey(h3)

  given Ordering[AdvisoryLockKey] = Ordering.by(_.key)
end AdvisoryLockKey

/** Validated connection pool sizing and timeout bounds for PostgreSQL.
  *
  * `minConnections` controls initial warm-up size when `PgPool.open` initializes; idle eviction may
  * later shrink the idle pool below `minConnections`.
  */
final case class PoolConfig private (
    minConnections: Int,
    maxConnections: Int,
    acquireTimeout: DurationMillis
) derives CanEqual

object PoolConfig:
  val defaultMinConnections: Int = 0
  val defaultMaxConnections: Int = 16
  val defaultAcquireTimeout: DurationMillis = DurationMillis.unsafeValidated(30_000L)

  /** Default pool configuration (`minConnections = 0`, `maxConnections = 16`,
    * `acquireTimeout = 30_000ms`).
    */
  val default: PoolConfig = new PoolConfig(
    minConnections = defaultMinConnections,
    maxConnections = defaultMaxConnections,
    acquireTimeout = defaultAcquireTimeout
  )

  /** Parses pool bounds into a validated `PoolConfig`. */
  def parse(
      minConnections: Int = defaultMinConnections,
      maxConnections: Int = defaultMaxConnections,
      acquireTimeout: DurationMillis = defaultAcquireTimeout
  ): Result[PgConfigError, PoolConfig] =
    if minConnections < 0 then Result.fail(PgConfigError.NegativeMinConnections(minConnections))
    else if maxConnections <= 0 then
      Result.fail(PgConfigError.NonPositiveMaxConnections(maxConnections))
    else if minConnections > maxConnections then
      Result.fail(PgConfigError.MinExceedsMaxConnections(minConnections, maxConnections))
    else Result.succeed(new PoolConfig(minConnections, maxConnections, acquireTimeout))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(
      minConnections: Int = defaultMinConnections,
      maxConnections: Int = defaultMaxConnections,
      acquireTimeout: DurationMillis = defaultAcquireTimeout
  ): Result[PgConfigError, PoolConfig] =
    parse(minConnections, maxConnections, acquireTimeout)
end PoolConfig

/** Validated policy controlling sequence-gap stall reporting and per-step gap inspection span.
  *
  * `stallWarningThreshold` controls status reporting only and never skips an unresolved gap.
  */
final case class GapPolicy private (
    stallWarningThreshold: DurationMillis,
    maxGapSpan: BatchSize
) derives CanEqual:
  /** Returns a new `GapPolicy` with `stallWarningThreshold` replaced. */
  def withStallWarningThreshold(threshold: DurationMillis): GapPolicy =
    new GapPolicy(threshold, maxGapSpan)

  /** Returns a new `GapPolicy` with `maxGapSpan` replaced. */
  def withMaxGapSpan(span: BatchSize): GapPolicy =
    new GapPolicy(stallWarningThreshold, span)
end GapPolicy

object GapPolicy:
  val defaultStallWarningThreshold: DurationMillis = DurationMillis.unsafeValidated(5_000L)
  val defaultMaxGapSpan: BatchSize = BatchSize
    .parse(1024)
    .getOrElse(BatchSize.first)

  /** Default gap policy (`stallWarningThreshold = 5_000ms`, `maxGapSpan = 1024`). */
  val default: GapPolicy = new GapPolicy(defaultStallWarningThreshold, defaultMaxGapSpan)

  /** Constructs an immutable `GapPolicy` from validated primitives. */
  def apply(
      stallWarningThreshold: DurationMillis = defaultStallWarningThreshold,
      maxGapSpan: BatchSize = defaultMaxGapSpan
  ): GapPolicy =
    new GapPolicy(stallWarningThreshold, maxGapSpan)
end GapPolicy

/** Validated immutable PostgreSQL connection settings (`host`, `port`, `user`, `password`,
  * `database`, plus optional TLS, connect timeout, query timeout, and `search_path` settings).
  *
  * `password` is opaque and may be empty (for trust authentication); `toString` always redacts
  * `password` as `***`.
  */
final case class PgConnectionConfig private (
    host: String,
    port: Int,
    user: String,
    password: String,
    database: String,
    tlsMode: Maybe[SqlConfig.TlsMode],
    caCertPath: Maybe[String],
    connectTimeout: Maybe[DurationMillis],
    queryTimeout: Maybe[DurationMillis],
    searchPath: Chunk[String]
) derives CanEqual:
  /** Returns a new `PgConnectionConfig` with `host` validated and replaced. */
  def withHost(newHost: String): Result[PgConnectionConfigError, PgConnectionConfig] =
    PgConfigValidation
      .parseConnectionField(PgConnectionField.Host, newHost)
      .map(valid => copy(host = valid))

  /** Returns a new `PgConnectionConfig` with `port` validated and replaced. */
  def withPort(newPort: Int): Result[PgConnectionConfigError, PgConnectionConfig] =
    PgConfigValidation.parsePort(newPort).map(valid => copy(port = valid))

  /** Returns a new `PgConnectionConfig` with `user` validated and replaced. */
  def withUser(newUser: String): Result[PgConnectionConfigError, PgConnectionConfig] =
    PgConfigValidation
      .parseConnectionField(PgConnectionField.User, newUser)
      .map(valid => copy(user = valid))

  /** Returns a new `PgConnectionConfig` with `password` replaced. */
  def withPassword(newPassword: String): PgConnectionConfig =
    copy(password = newPassword)

  /** Returns a new `PgConnectionConfig` with `database` validated and replaced. */
  def withDatabase(newDatabase: String): Result[PgConnectionConfigError, PgConnectionConfig] =
    PgConfigValidation
      .parseConnectionField(PgConnectionField.Database, newDatabase)
      .map(valid => copy(database = valid))

  /** Returns a new `PgConnectionConfig` with `tlsMode` replaced. */
  def withTlsMode(mode: Maybe[SqlConfig.TlsMode]): PgConnectionConfig =
    copy(tlsMode = mode)

  /** Returns a new `PgConnectionConfig` with `caCertPath` validated and replaced. */
  def withCaCertPath(path: Maybe[String]): Result[PgConnectionConfigError, PgConnectionConfig] =
    path match
      case Maybe.Absent       => Result.succeed(copy(caCertPath = Maybe.empty))
      case Maybe.Present(raw) =>
        PgConfigValidation
          .parseConnectionField(PgConnectionField.CaCertPath, raw)
          .map(valid => copy(caCertPath = Maybe.Present(valid)))

  /** Returns a new `PgConnectionConfig` with `connectTimeout` replaced. */
  def withConnectTimeout(timeout: Maybe[DurationMillis]): PgConnectionConfig =
    copy(connectTimeout = timeout)

  /** Returns a new `PgConnectionConfig` with `queryTimeout` replaced. */
  def withQueryTimeout(timeout: Maybe[DurationMillis]): PgConnectionConfig =
    copy(queryTimeout = timeout)

  /** Returns a new `PgConnectionConfig` with `searchPath` entries validated and replaced. */
  def withSearchPath(
      schemas: Chunk[String]
  ): Result[PgConnectionConfigError, PgConnectionConfig] =
    @tailrec
    def validate(idx: Int, acc: List[String]): Result[PgConnectionConfigError, Chunk[String]] =
      if idx >= schemas.length then Result.succeed(Chunk.from(acc.reverse))
      else
        PgConfigValidation.parseConnectionField(
          PgConnectionField.SearchPathEntry,
          schemas(idx)
        ) match
          case Result.Failure(err)   => Result.fail(err)
          case panic: Result.Panic   => panic
          case Result.Success(valid) => validate(idx + 1, valid :: acc)

    validate(0, Nil).map(valid => copy(searchPath = valid))

  /** Renders a connection summary with the password redacted. */
  override def toString: String =
    s"postgres://$user:***@$host:$port/$database"
end PgConnectionConfig

object PgConnectionConfig:
  /** Parses raw PostgreSQL connection settings into a validated `PgConnectionConfig`. */
  def parse(
      host: String,
      port: Int = PgConfigValidation.defaultPgPort,
      user: String,
      password: String = "",
      database: String,
      tlsMode: Maybe[SqlConfig.TlsMode] = Maybe.empty,
      caCertPath: Maybe[String] = Maybe.empty,
      connectTimeout: Maybe[DurationMillis] = Maybe.empty,
      queryTimeout: Maybe[DurationMillis] = Maybe.empty,
      searchPath: Chunk[String] = Chunk.empty
  ): Result[PgConnectionConfigError, PgConnectionConfig] =
    for
      validHost <- PgConfigValidation.parseConnectionField(PgConnectionField.Host, host)
      validPort <- PgConfigValidation.parsePort(port)
      validUser <- PgConfigValidation.parseConnectionField(PgConnectionField.User, user)
      validDatabase <- PgConfigValidation.parseConnectionField(
        PgConnectionField.Database,
        database
      )
      base = new PgConnectionConfig(
        host = validHost,
        port = validPort,
        user = validUser,
        password = password,
        database = validDatabase,
        tlsMode = tlsMode,
        caCertPath = Maybe.empty,
        connectTimeout = connectTimeout,
        queryTimeout = queryTimeout,
        searchPath = Chunk.empty
      )
      withCa <- base.withCaCertPath(caCertPath)
      withPath <- withCa.withSearchPath(searchPath)
    yield withPath

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(
      host: String,
      port: Int = PgConfigValidation.defaultPgPort,
      user: String,
      password: String = "",
      database: String,
      tlsMode: Maybe[SqlConfig.TlsMode] = Maybe.empty,
      caCertPath: Maybe[String] = Maybe.empty,
      connectTimeout: Maybe[DurationMillis] = Maybe.empty,
      queryTimeout: Maybe[DurationMillis] = Maybe.empty,
      searchPath: Chunk[String] = Chunk.empty
  ): Result[PgConnectionConfigError, PgConnectionConfig] =
    parse(
      host = host,
      port = port,
      user = user,
      password = password,
      database = database,
      tlsMode = tlsMode,
      caCertPath = caCertPath,
      connectTimeout = connectTimeout,
      queryTimeout = queryTimeout,
      searchPath = searchPath
    )
end PgConnectionConfig

/** Immutable PostgreSQL event store configuration bundle holding validated schema, table prefix,
  * optional `LISTEN`/`NOTIFY` channel, connection pool bounds, and an explicit `EventClock`.
  */
final class PgStoreConfig private (
    val clock: EventClock,
    val schema: PgSchemaName,
    val tablePrefix: TablePrefix,
    val notifyChannel: Maybe[PgChannelName],
    val pool: PoolConfig
):
  /** Returns a new `PgStoreConfig` with `schema` replaced, leaving `this` unchanged. */
  def withSchema(newSchema: PgSchemaName): PgStoreConfig =
    new PgStoreConfig(clock, newSchema, tablePrefix, notifyChannel, pool)

  /** Returns a new `PgStoreConfig` with `tablePrefix` replaced, leaving `this` unchanged. */
  def withTablePrefix(newTablePrefix: TablePrefix): PgStoreConfig =
    new PgStoreConfig(clock, schema, newTablePrefix, notifyChannel, pool)

  /** Returns a new `PgStoreConfig` with `notifyChannel` replaced, leaving `this` unchanged. */
  def withNotifyChannel(newNotifyChannel: Maybe[PgChannelName]): PgStoreConfig =
    new PgStoreConfig(clock, schema, tablePrefix, newNotifyChannel, pool)

  /** Returns a new `PgStoreConfig` with `pool` replaced, leaving `this` unchanged. */
  def withPool(newPool: PoolConfig): PgStoreConfig =
    new PgStoreConfig(clock, schema, tablePrefix, notifyChannel, newPool)

  /** Returns a new `PgStoreConfig` with `clock` replaced, leaving `this` unchanged. */
  def withClock(newClock: EventClock): PgStoreConfig =
    new PgStoreConfig(newClock, schema, tablePrefix, notifyChannel, pool)
end PgStoreConfig

object PgStoreConfig:
  /** Constructs an immutable `PgStoreConfig` from validated primitives and an explicit
    * `EventClock`.
    */
  def apply(
      clock: EventClock,
      schema: PgSchemaName = PgSchemaName.publicSchema,
      tablePrefix: TablePrefix = TablePrefix.defaultPrefix,
      notifyChannel: Maybe[PgChannelName] = Maybe.empty,
      pool: PoolConfig = PoolConfig.default
  ): PgStoreConfig =
    new PgStoreConfig(clock, schema, tablePrefix, notifyChannel, pool)
end PgStoreConfig
