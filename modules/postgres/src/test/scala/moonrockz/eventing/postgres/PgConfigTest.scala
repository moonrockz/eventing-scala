package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Duration
import kyo.Maybe
import kyo.PostgresConfig
import kyo.Result
import kyo.SqlConfig
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.EventClock
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.Timestamp

class PgConfigTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  private val fixedClock: EventClock =
    EventClock.fixed(unwrap(Timestamp.parse(1_700_000_000_000L)))

  "PgSchemaName, TablePrefix, and PgChannelName" - {
    "accept valid identifiers up to byte limits and quote safely" in {
      assert(PgSchemaName.publicSchema.asString == "public")
      assert(PgSchemaName.publicSchema.quoted == "\"public\"")
      val maxSchema = "a" + ("b" * 62)
      assert(PgSchemaName.parse(maxSchema).map(_.asString) == Result.Success(maxSchema))
      val mixedSchema = unwrap(PgSchemaName.parse("Billing_V2"))
      assert(mixedSchema.quoted == "\"Billing_V2\"")

      assert(TablePrefix.none.asString == "")
      assert(TablePrefix.none.isEmpty)
      assert(TablePrefix.defaultPrefix.asString == "eventing_")
      assert(!TablePrefix.defaultPrefix.isEmpty)
      val maxPrefix = "p" + ("x" * 44)
      assert(TablePrefix.parse(maxPrefix).map(_.asString) == Result.Success(maxPrefix))

      val ch = unwrap(PgChannelName.parse("Eventing_Notify_1"))
      assert(ch.asString == "Eventing_Notify_1")
      assert(ch.quoted == "\"Eventing_Notify_1\"")
      val maxChan = "c" + ("z" * 62)
      assert(PgChannelName.parse(maxChan).map(_.asString) == Result.Success(maxChan))
    }

    "reject empty, digit-leading, over-limit, non-ASCII, and unsafe SQL identifiers" in {
      assert(
        PgSchemaName.parse("") == Result.Failure(
          PgConfigError.EmptyIdentifier(PgIdentifierField.Schema, "")
        )
      )
      assert(
        TablePrefix.parse("") == Result.Failure(
          PgConfigError.EmptyIdentifier(PgIdentifierField.Prefix, "")
        )
      )
      assert(
        PgChannelName.parse("") == Result.Failure(
          PgConfigError.EmptyIdentifier(PgIdentifierField.Channel, "")
        )
      )

      assert(
        PgSchemaName.parse("1bad") == Result.Failure(
          PgConfigError.InvalidIdentifierStart(PgIdentifierField.Schema, "1bad")
        )
      )
      assert(
        TablePrefix.parse("9_tbl") == Result.Failure(
          PgConfigError.InvalidIdentifierStart(PgIdentifierField.Prefix, "9_tbl")
        )
      )
      assert(
        PgChannelName.parse("0chan") == Result.Failure(
          PgConfigError.InvalidIdentifierStart(PgIdentifierField.Channel, "0chan")
        )
      )

      val overSchema = "a" * 64
      assert(
        PgSchemaName.parse(overSchema) == Result.Failure(
          PgConfigError.IdentifierTooLong(PgIdentifierField.Schema, overSchema, 63, 64)
        )
      )
      val overPrefix = "p" * 46
      assert(
        TablePrefix.parse(overPrefix) == Result.Failure(
          PgConfigError.IdentifierTooLong(PgIdentifierField.Prefix, overPrefix, 45, 46)
        )
      )
      val overChan = "c" * 64
      assert(
        PgChannelName.parse(overChan) == Result.Failure(
          PgConfigError.IdentifierTooLong(PgIdentifierField.Channel, overChan, 63, 64)
        )
      )

      List("a;DROP", "a b", "a\"b", "a'b", "a-b", "café", "a\u0000b").foreach { bad =>
        assert(PgSchemaName.parse(bad).isFailure)
        assert(TablePrefix.parse(bad).isFailure)
        assert(PgChannelName.parse(bad).isFailure)
      }
      assert(true)
    }
  }

  "DurationMillis, PoolConfig, and GapPolicy" - {
    "validate positive finite durations and reject zero, negative, and Kyo Infinity overflow" in {
      assert(DurationMillis.parse(0L) == Result.Failure(PgConfigError.NonPositiveDuration(0L)))
      assert(DurationMillis.parse(-5L) == Result.Failure(PgConfigError.NonPositiveDuration(-5L)))
      assert(DurationMillis.parse(1L).map(_.millis) == Result.Success(1L))
      assert(
        DurationMillis.parse(DurationMillis.maxMillis + 1L) == Result.Failure(
          PgConfigError.DurationTooLarge(DurationMillis.maxMillis + 1L, DurationMillis.maxMillis)
        )
      )
      assert(
        DurationMillis.parse(Long.MaxValue) == Result.Failure(
          PgConfigError.DurationTooLarge(Long.MaxValue, DurationMillis.maxMillis)
        )
      )
      val maxValid = unwrap(DurationMillis.parse(DurationMillis.maxMillis))
      assert(maxValid.toKyoDuration != Duration.Infinity)
      val d = unwrap(DurationMillis.parse(250L))
      assert(d.millis == 250L)
      assert(d.toString == "250ms")
    }

    "enforce PoolConfig bounds and immutable GapPolicy builders" in {
      assert(PoolConfig.default.minConnections == 0)
      assert(PoolConfig.default.maxConnections == 16)
      assert(PoolConfig.default.acquireTimeout.millis == 30_000L)
      assert(
        PoolConfig.parse(minConnections = -1) == Result.Failure(
          PgConfigError.NegativeMinConnections(-1)
        )
      )
      assert(
        PoolConfig.parse(maxConnections = 0) == Result.Failure(
          PgConfigError.NonPositiveMaxConnections(0)
        )
      )
      assert(
        PoolConfig.parse(minConnections = 5, maxConnections = 4) == Result.Failure(
          PgConfigError.MinExceedsMaxConnections(5, 4)
        )
      )
      val validPool = unwrap(PoolConfig.parse(minConnections = 2, maxConnections = 8))
      assert(validPool.minConnections == 2 && validPool.maxConnections == 8)

      val baseGap = GapPolicy.default
      assert(baseGap.stallWarningThreshold.millis == 5_000L)
      assert(baseGap.maxGapSpan.toInt == 1024)
      val updatedGap = baseGap
        .withStallWarningThreshold(unwrap(DurationMillis.parse(1_500L)))
        .withMaxGapSpan(unwrap(BatchSize.parse(64)))
      assert(baseGap.stallWarningThreshold.millis == 5_000L)
      assert(updatedGap.stallWarningThreshold.millis == 1_500L)
      assert(updatedGap.maxGapSpan.toInt == 64)
    }
  }

  "AdvisoryLockKey" - {
    "derives deterministic 64-bit FNV-1a keys with 0x00 separator and zero aliasing" in {
      assert(AdvisoryLockKey(42L) == AdvisoryLockKey.fromLong(42L))
      assert(AdvisoryLockKey(42L).toLong == 42L)
      assert(AdvisoryLockKey(Long.MinValue).toLong == Long.MinValue)

      val banking = unwrap(PgSchemaName.parse("banking"))
      val audit = unwrap(ProjectionName.parse("AuditSummaryProjection"))
      val k1 = AdvisoryLockKey.forProjection(banking, audit)
      val k2 = AdvisoryLockKey.forProjection(banking, audit)
      assert(k1 == k2)
      // Pinned 64-bit FNV-1a golden vectors matching moonrockz/eventing v0.5.0.
      assert(k1.toLong == -2684575277137811117L)
      assert(
        AdvisoryLockKey
          .forSchemaBootstrap(PgSchemaName.publicSchema, TablePrefix.defaultPrefix)
          .toLong ==
          -1424722744634240005L
      )
      assert(
        AdvisoryLockKey.forSchemaCreation(PgSchemaName.publicSchema).toLong ==
          -6652944509439328553L
      )

      // Separator byte prevents ("ab", "c") from aliasing ("a", "bc").
      val left =
        AdvisoryLockKey.forProjection(
          unwrap(PgSchemaName.parse("ab")),
          unwrap(ProjectionName.parse("c"))
        )
      val right =
        AdvisoryLockKey.forProjection(
          unwrap(PgSchemaName.parse("a")),
          unwrap(ProjectionName.parse("bc"))
        )
      assert(left != right)

      // Unicode projection names hash UTF-8 bytes deterministically.
      val unicode = AdvisoryLockKey.forProjection(
        banking,
        unwrap(ProjectionName.parse("résumé-🌙"))
      )
      assert(
        unicode == AdvisoryLockKey.forProjection(banking, unwrap(ProjectionName.parse("résumé-🌙")))
      )

      val b1 = AdvisoryLockKey.forSchemaBootstrap(banking, TablePrefix.defaultPrefix)
      val b2 = AdvisoryLockKey.forSchemaBootstrap(banking, TablePrefix.none)
      val sc = AdvisoryLockKey.forSchemaCreation(banking)
      assert(b1 != b2)
      assert(b1 != sc)
      assert(b2 != sc)
    }
  }

  "PgConnectionConfig, PgStoreConfig, and driver settings" - {
    "validate connection fields, redact password in toString, and build structured SqlConfig.Url" in {
      assert(
        PgConnectionConfig.parse(host = "", user = "u", database = "d") == Result.Failure(
          PgConnectionConfigError.EmptyField(PgConnectionField.Host, "")
        )
      )
      assert(
        PgConnectionConfig.parse(host = " local ", user = "u", database = "d") == Result.Failure(
          PgConnectionConfigError.SurroundingWhitespace(PgConnectionField.Host, " local ")
        )
      )
      assert(
        PgConnectionConfig.parse(host = "localhost", user = "u\n", database = "d") == Result
          .Failure(
            PgConnectionConfigError.ControlCharacter(PgConnectionField.User, "u\n", '\n')
          )
      )
      assert(
        PgConnectionConfig.parse(host = "localhost", port = 0, user = "u", database = "d") ==
          Result.Failure(PgConnectionConfigError.InvalidPort(0))
      )
      assert(
        PgConnectionConfig.parse(
          host = "localhost",
          port = 65536,
          user = "u",
          database = "d"
        ) == Result.Failure(PgConnectionConfigError.InvalidPort(65536))
      )
      assert(
        PgConnectionConfig.parse(host = "localhost", port = 1, user = "u", database = "d").isSuccess
      )
      assert(
        PgConnectionConfig
          .parse(host = "localhost", port = 65535, user = "u", database = "d")
          .isSuccess
      )
      assert(
        PgConnectionConfig.parse(
          host = "localhost",
          user = "u",
          database = "d",
          caCertPath = Maybe.Present(" /etc/ca.pem ")
        ) == Result.Failure(
          PgConnectionConfigError.SurroundingWhitespace(
            PgConnectionField.CaCertPath,
            " /etc/ca.pem "
          )
        )
      )
      assert(
        PgConnectionConfig.parse(
          host = "localhost",
          user = "u",
          database = "d",
          searchPath = Chunk("public", "")
        ) == Result.Failure(
          PgConnectionConfigError.EmptyField(PgConnectionField.SearchPathEntry, "")
        )
      )

      val baseConn =
        unwrap(PgConnectionConfig.parse(host = "localhost", user = "u", database = "d"))
      val updatedConn = unwrap(
        for
          c1 <- baseConn.withHost("db.internal")
          c2 <- c1.withPort(6432)
          c3 <- c2.withUser("app")
          c4 <- c3.withDatabase("events")
          c5 <- c4.withCaCertPath(Maybe.Present("/etc/ca.pem"))
          c6 <- c5.withSearchPath(Chunk("ledger", "public"))
        yield c6
          .withPassword("secret")
          .withTlsMode(Maybe.Present(SqlConfig.TlsMode.Require))
          .withConnectTimeout(Maybe.Present(unwrap(DurationMillis.parse(2_000L))))
          .withQueryTimeout(Maybe.Present(unwrap(DurationMillis.parse(8_000L))))
      )
      assert(baseConn.host == "localhost" && baseConn.port == 5432 && baseConn.password == "")
      assert(
        updatedConn.host == "db.internal" && updatedConn.port == 6432 &&
          updatedConn.user == "app" && updatedConn.database == "events" &&
          updatedConn.password == "secret"
      )

      val conn = unwrap(
        PgConnectionConfig.parse(
          host = "127.0.0.1",
          port = 5433,
          user = "role:special@name",
          password = "p@ss/w?rd#1%20!",
          database = "db/name?x=1",
          tlsMode = Maybe.Present(SqlConfig.TlsMode.VerifyFull),
          caCertPath = Maybe.Present("/etc/ssl/ca.pem"),
          connectTimeout = Maybe.Present(unwrap(DurationMillis.parse(5_000L))),
          queryTimeout = Maybe.Present(unwrap(DurationMillis.parse(15_000L))),
          searchPath = Chunk("app", "public")
        )
      )
      assert(!conn.toString.contains("p@ss/w?rd"))
      assert(conn.toString == "postgres://role:special@name:***@127.0.0.1:5433/db/name?x=1")

      val (url, sqlConfig) = PgPool.buildDriverSettings(conn, PoolConfig.default)
      assert(
        url.address == SqlConfig.Address.Network(
          scheme = "postgres",
          host = "127.0.0.1",
          port = 5433,
          database = "db/name?x=1",
          user = Maybe.Present("role:special@name")
        )
      )
      assert(url.password == Maybe.Present("p@ss/w?rd#1%20!"))
      assert(url.options.tlsMode == Maybe.Present(SqlConfig.TlsMode.VerifyFull))
      assert(url.options.sslRootCert == Maybe.Present("/etc/ssl/ca.pem"))
      assert(sqlConfig.tlsMode == SqlConfig.TlsMode.VerifyFull)
      assert(sqlConfig.caCertPath == Maybe.Present("/etc/ssl/ca.pem"))
      assert(
        sqlConfig.extensionFor[PostgresConfig].map(_.searchPath) == Maybe.Present(
          Chunk("app", "public")
        )
      )

      val baseStore = PgStoreConfig(clock = fixedClock)
      val customSchema = unwrap(PgSchemaName.parse("ledger"))
      val customChannel = unwrap(PgChannelName.parse("ledger_events"))
      val updatedStore = baseStore
        .withSchema(customSchema)
        .withTablePrefix(TablePrefix.none)
        .withNotifyChannel(Maybe.Present(customChannel))
      assert(baseStore.schema == PgSchemaName.publicSchema)
      assert(baseStore.tablePrefix == TablePrefix.defaultPrefix)
      assert(baseStore.notifyChannel.isEmpty)
      assert(updatedStore.schema == customSchema)
      assert(updatedStore.tablePrefix == TablePrefix.none)
      assert(updatedStore.notifyChannel == Maybe.Present(customChannel))
    }
  }
end PgConfigTest
