package moonrockz.eventing.contracts

import kyo.Chunk
import kyo.Maybe
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.postgres.*

/** Verifies all 28 PostgreSQL contract sections in `contracts/postgres/v1/wire-vectors.json`
  * (`wireVersion: 1`) across JVM, Scala.js, and Scala Native against `eventing-postgres` domain
  * types.
  */
class PostgresWireContractTest extends Test:
  import ContractJsonHelper.*

  private lazy val root: Map[String, Structure.Value] =
    asObj(
      parseJson(ContractFixtures.postgresWireVectorsJson, "postgres/v1/wire-vectors.json"),
      "postgres-wire"
    )

  private lazy val pg: Map[String, Structure.Value] =
    asObj(field(root, "postgres", "postgres-wire"), "postgres")

  private def must[E, A](res: Either[E, A]): A =
    res.fold(e => throw new AssertionError(s"Unexpected Left($e)"), identity)

  private def encodeCatchUpStatus(status: CatchUpStatus): Structure.Value = status match
    case CatchUpStatus.CaughtUp                          => unitVariant("caughtUp")
    case CatchUpStatus.AdvancedPastPermanentGap(skipped) =>
      wireTag(
        "advancedPastPermanentGap",
        obj(
          "skipped" -> obj(
            "from" -> longStr(skipped.fromPosition.toLong),
            "through" -> longStr(skipped.toPosition.toLong)
          )
        )
      )
    case CatchUpStatus.HoldingGap(pending) =>
      wireTag(
        "holdingGap",
        obj(
          "missingFrom" -> longStr(pending.missingFrom.toLong),
          "observedXmax" -> str(pending.fenceXid.fold("")(_.asString))
        )
      )
    case CatchUpStatus.WaitingForActiveWriters(pending, elapsedMs) =>
      wireTag(
        "waitingForActiveWriters",
        obj(
          "missingFrom" -> longStr(pending.missingFrom.toLong),
          "elapsedMs" -> longStr(elapsedMs)
        )
      )

  private def encodePgParam(p: PgParam): Structure.Value = p match
    case PgParam.Null       => unitVariant("null")
    case PgParam.Bool(b)    => wireTag("bool", boolVal(b))
    case PgParam.Int32(n)   => wireTag("int", intVal(n))
    case PgParam.Int64(n)   => wireTag("int64", longStr(n))
    case PgParam.Float64(d) => wireTag("double", doubleWire(d))
    case PgParam.Text(s)    => wireTag("text", str(s))
    case PgParam.Bytes(_)   => wireTag("bytes", obj("blobIndex" -> intVal(0)))
    case PgParam.Json(raw)  => wireTag("json", parseJson(raw, "PgParam.Json"))

  "contracts/postgres/v1/wire-vectors.json" - {
    "contains wireVersion 1 and all 28 expected PostgreSQL sections" in {
      assert(asInt(field(root, "wireVersion", "root"), "wireVersion") == 1)
      val expectedSections = Set(
        "connectionConfig",
        "poolConfig",
        "clockModes",
        "storeConfig",
        "txSnapshot",
        "eventNotification",
        "gapPolicy",
        "pendingGap",
        "skippedGap",
        "catchUpStatuses",
        "params",
        "rawSql",
        "pgSql",
        "pgQuery",
        "statements",
        "dbValues",
        "dbRow",
        "execResult",
        "leaseAcquisitions",
        "notificationPollResults",
        "gapCatchUpSummary",
        "coordinatorErrors",
        "listenerErrors",
        "configErrors",
        "connectionConfigErrors",
        "snapshotErrors",
        "sqlStateErrors",
        "bridgeErrors"
      )
      assert(pg.keySet == expectedSections)
    }

    "verifies connectionConfig, poolConfig, storeConfig, txSnapshot, eventNotification, gapPolicy, pendingGap, skippedGap, and catchUpStatuses" in {
      // connectionConfig
      val ccObj = asObj(field(pg, "connectionConfig", "pg"), "connectionConfig")
      val connCfg = must(
        PgConnectionConfig.parse(
          host = asStr(field(ccObj, "host", "cc"), "host"),
          port = asInt(field(ccObj, "port", "cc"), "port"),
          user = asStr(field(ccObj, "user", "cc"), "user"),
          password = asStr(field(ccObj, "password", "cc"), "password"),
          database = asStr(field(ccObj, "database", "cc"), "database")
        )
      )
      assert(
        connCfg.host == "127.0.0.1" && connCfg.port == 5432 && connCfg.database == "eventing_test"
      )

      // poolConfig
      val pcObj = asObj(field(pg, "poolConfig", "pg"), "poolConfig")
      val poolCfg = must(
        PoolConfig.parse(
          minConnections = asInt(field(pcObj, "minConnections", "pc"), "minConnections"),
          maxConnections = asInt(field(pcObj, "maxConnections", "pc"), "maxConnections"),
          acquireTimeout = must(
            DurationMillis.parse(
              asDecimalLong(field(pcObj, "acquireTimeoutMillis", "pc"), "acquireTimeoutMillis")
            )
          )
        )
      )
      assert(
        poolCfg.minConnections == 1 && poolCfg.maxConnections == 16 && poolCfg.acquireTimeout.millis == 30000L
      )

      // storeConfig + clockModes
      val clockModes = asObj(field(pg, "clockModes", "pg"), "clockModes")
      assert(clockModes.keySet == Set("system", "fixed", "custom"))
      val scObj = asObj(field(pg, "storeConfig", "pg"), "storeConfig")
      val schemaName = must(PgSchemaName.parse(asStr(field(scObj, "schema", "sc"), "schema")))
      val prefix = must(TablePrefix.parse(asStr(field(scObj, "tablePrefix", "sc"), "tablePrefix")))
      val channel =
        must(PgChannelName.parse(asStr(field(scObj, "notifyChannel", "sc"), "notifyChannel")))
      assert(schemaName.value == "eventing_app")
      assert(prefix.value == "mt_")
      assert(channel.value == "eventing_events")

      // txSnapshot (including UInt64 max 18446744073709551615)
      val snapObj = asObj(field(pg, "txSnapshot", "pg"), "txSnapshot")
      val xmin = must(PgXid8.parse(asStr(field(snapObj, "xmin", "txSnapshot"), "xmin")))
      val xmax = must(PgXid8.parse(asStr(field(snapObj, "xmax", "txSnapshot"), "xmax")))
      val txSnap = must(PgTxSnapshot.parse(xmin, xmax))
      assert(txSnap.xmin.asString == "9007199254740993")
      assert(txSnap.xmax.asString == "18446744073709551615")

      // eventNotification (domain parse + EventNotification.toJsonString/parseJson round-trip)
      val enObj = asObj(field(pg, "eventNotification", "pg"), "eventNotification")
      val notif = EventNotification(
        streamId = must(StreamId.parse(asStr(field(enObj, "streamId", "en"), "streamId"))),
        streamType = Maybe.Present(
          must(StreamType.parse(asStr(field(enObj, "streamType", "en"), "streamType")))
        ),
        lastGlobalPosition = must(
          GlobalPosition.parse(
            asDecimalLong(field(enObj, "lastGlobalPosition", "en"), "lastGlobalPosition")
          )
        ),
        eventCount = must(BatchSize.parse(asInt(field(enObj, "eventCount", "en"), "eventCount")))
      )
      assert(EventNotification.parseJson(notif.toJsonString) == Right(notif))

      // gapPolicy
      val gpObj = asObj(field(pg, "gapPolicy", "pg"), "gapPolicy")
      val gapPolicy = GapPolicy(
        stallWarningThreshold = must(
          DurationMillis.parse(
            asDecimalLong(
              field(gpObj, "stallWarningThresholdMillis", "gp"),
              "stallWarningThresholdMillis"
            )
          )
        ),
        maxGapSpan = must(BatchSize.parse(asInt(field(gpObj, "maxGapSpan", "gp"), "maxGapSpan")))
      )
      assert(gapPolicy.stallWarningThreshold.millis == 5000L && gapPolicy.maxGapSpan.toInt == 500)

      // pendingGap & skippedGap
      val pendingObj = asObj(field(pg, "pendingGap", "pg"), "pendingGap")
      val pendingXid =
        must(PgXid8.parse(asStr(field(pendingObj, "observedXmax", "p"), "observedXmax")))
      val pending = PendingGap(
        missingFrom = must(
          GlobalPosition.parse(asDecimalLong(field(pendingObj, "missingFrom", "p"), "missingFrom"))
        ),
        observedAt = must(
          Timestamp.parse(asDecimalLong(field(pendingObj, "observedAt", "p"), "observedAt"))
        ),
        fenceXid = Maybe.Present(pendingXid)
      )
      assert(pending.missingFrom.toLong == 42L)
      assert(pending.fenceXid.exists(_.asString == "9007199254740995"))

      val skippedObj = asObj(field(pg, "skippedGap", "pg"), "skippedGap")
      val skippedFrom =
        must(GlobalPosition.parse(asDecimalLong(field(skippedObj, "from", "s"), "from")))
      val skippedTo =
        must(GlobalPosition.parse(asDecimalLong(field(skippedObj, "through", "s"), "through")))
      val skipped = SkippedGap(
        fromPosition = skippedFrom,
        toPosition = skippedTo,
        skippedCount = skippedTo.toLong - skippedFrom.toLong + 1L,
        provenByXmin = pendingXid
      )
      assert(skipped.fromPosition.toLong == 42L && skipped.toPosition.toLong == 45L)

      // catchUpStatuses
      val statuses = asObj(field(pg, "catchUpStatuses", "pg"), "catchUpStatuses")
      assert(
        jsonEquals(encodeCatchUpStatus(CatchUpStatus.CaughtUp), field(statuses, "caughtUp", "cs"))
      )
      assert(jsonEquals(unitVariant("delivered"), field(statuses, "delivered", "cs")))
      assert(
        jsonEquals(
          encodeCatchUpStatus(CatchUpStatus.AdvancedPastPermanentGap(skipped)),
          field(statuses, "advancedPastPermanentGap", "cs")
        )
      )
      assert(
        jsonEquals(
          encodeCatchUpStatus(CatchUpStatus.HoldingGap(pending)),
          field(statuses, "holdingGap", "cs")
        )
      )
      assert(
        jsonEquals(
          encodeCatchUpStatus(CatchUpStatus.WaitingForActiveWriters(pending, 5001L)),
          field(statuses, "waitingForActiveWriters", "cs")
        )
      )
    }

    "verifies params, rawSql -> pgSql JSONB escaping, pgQuery, statements, dbValues, dbRow, execResult, leases, polls, and summary" in {
      val params = asObj(field(pg, "params", "pg"), "params")
      assert(jsonEquals(encodePgParam(PgParam.Null), field(params, "null", "params")))
      assert(jsonEquals(encodePgParam(PgParam.Bool(true)), field(params, "bool", "params")))
      assert(jsonEquals(encodePgParam(PgParam.Int32(42)), field(params, "int", "params")))
      assert(
        jsonEquals(
          encodePgParam(PgParam.Int64(9007199254740993L)),
          field(params, "int64", "params")
        )
      )
      assert(
        jsonEquals(encodePgParam(PgParam.Float64(3.5)), field(params, "doubleFinite", "params"))
      )
      assert(
        jsonEquals(encodePgParam(PgParam.Float64(Double.NaN)), field(params, "doubleNaN", "params"))
      )
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(Double.PositiveInfinity)),
          field(params, "doubleInfinity", "params")
        )
      )
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(Double.NegativeInfinity)),
          field(params, "doubleNegInfinity", "params")
        )
      )
      assert(jsonEquals(encodePgParam(PgParam.Text("hello")), field(params, "text", "params")))
      assert(
        jsonEquals(encodePgParam(PgParam.Bytes(Chunk(1.toByte))), field(params, "bytes", "params"))
      )
      assert(
        jsonEquals(
          encodePgParam(PgParam.Json("{\"amount\":42,\"nested\":[true,null]}")),
          field(params, "json", "params")
        )
      )
      assert(params.contains("array"))

      // Exact JSONB `?` -> `??` escaping agreement with MoonBit contract!
      val rawSqlText = asStr(field(pg, "rawSql", "pg"), "rawSql")
      val expectedPgSql = asStr(field(pg, "pgSql", "pg"), "pgSql")
      assert(RawSql(rawSqlText).prepare.asString == expectedPgSql)

      // pgQuery & statements
      val qObj = asObj(field(pg, "pgQuery", "pg"), "pgQuery")
      assert(
        asStr(
          field(qObj, "sql", "pgQuery"),
          "sql"
        ) == "SELECT * FROM docs WHERE id = $1 AND payload ?? $2"
      )
      assert(asSeq(field(qObj, "params", "pgQuery"), "params").length == 2)
      assert(
        asObj(field(pg, "statements", "pg"), "statements").keySet == Set(
          "query",
          "rawSql",
          "prepared"
        )
      )

      // dbValues, dbRow, execResult
      val dbValues = asObj(field(pg, "dbValues", "pg"), "dbValues")
      assert(
        dbValues.contains("null") && dbValues.contains("int64") && dbValues.contains("doubleNaN")
      )
      assert(
        asSeq(
          field(asObj(field(pg, "dbRow", "pg"), "dbRow"), "columns", "dbRow"),
          "columns"
        ).nonEmpty
      )
      val execRes = asObj(field(pg, "execResult", "pg"), "execResult")
      assert(asDecimalLong(field(execRes, "rowsAffected", "execResult"), "rowsAffected") == 3L)

      // leaseAcquisitions (lockKey preserves negative 64-bit integer below -2^53)
      val leases = asObj(field(pg, "leaseAcquisitions", "pg"), "leaseAcquisitions")
      val acq = asObj(
        field(asObj(field(leases, "acquired", "leases"), "acquired"), "acquired", "acq"),
        "acq"
      )
      val lockKey = AdvisoryLockKey.fromLong(asDecimalLong(field(acq, "lockKey", "acq"), "lockKey"))
      assert(lockKey.toLong == -9007199254740993L)
      assert(jsonEquals(field(leases, "alreadyHeld", "leases"), unitVariant("alreadyHeld")))

      // notificationPollResults
      val polls = asObj(field(pg, "notificationPollResults", "pg"), "notificationPollResults")
      assert(polls.keySet == Set("received", "timedOut", "closed"))
      assert(jsonEquals(field(polls, "timedOut", "polls"), unitVariant("timedOut")))
      assert(jsonEquals(field(polls, "closed", "polls"), unitVariant("closed")))

      // gapCatchUpSummary
      val sumObj = asObj(field(pg, "gapCatchUpSummary", "pg"), "gapCatchUpSummary")
      val summary = GapCatchUpSummary(
        eventsProcessed = asInt(field(sumObj, "eventsProcessed", "sum"), "eventsProcessed"),
        lastCheckpoint = Maybe.Present(
          must(
            GlobalPosition.parse(
              asDecimalLong(field(sumObj, "lastPosition", "sum"), "lastPosition")
            )
          )
        ),
        status = CatchUpStatus.AdvancedPastPermanentGap(
          SkippedGap(
            fromPosition = must(GlobalPosition.parse(42L)),
            toPosition = must(GlobalPosition.parse(45L)),
            skippedCount = 4L,
            provenByXmin = must(PgXid8.parse("9007199254740995"))
          )
        )
      )
      assert(summary.eventsProcessed == 7)
      assert(summary.lastCheckpoint.exists(_.toLong == 9007199254740993L))
      assert(jsonEquals(encodeCatchUpStatus(summary.status), field(sumObj, "status", "sum")))
    }

    "verifies all PostgreSQL error contract sections (coordinator, listener, config, connection, snapshot, sqlstate, bridge)" in {
      // coordinatorErrors
      val coordErrs = asObj(field(pg, "coordinatorErrors", "pg"), "coordinatorErrors")
      assert(
        coordErrs.keySet == Set(
          "connectionError",
          "serverErrorWithSqlState",
          "serverErrorNoSqlState",
          "protocolError",
          "leaseAlreadyReleased"
        )
      )
      val _ = PgCoordinatorError.ConnectionError("connection refused")
      val _ = PgCoordinatorError.LeaseAlreadyReleased

      // listenerErrors
      val listErrs = asObj(field(pg, "listenerErrors", "pg"), "listenerErrors")
      assert(
        listErrs.keySet == Set(
          "connectionError",
          "serverError",
          "protocolError",
          "invalidPayload",
          "concurrentWait"
        )
      )
      val _ = PgListenerError.ConcurrentWait
      assert(EventNotification.parseJson("not-json").isLeft)

      // configErrors
      val cfgErrs = asObj(field(pg, "configErrors", "pg"), "configErrors")
      assert(
        PgSchemaName
          .parse("")
          .left
          .exists(_ == PgConfigError.EmptyIdentifier(PgIdentifierField.Schema, ""))
      )
      assert(DurationMillis.parse(0L).left.exists(_ == PgConfigError.NonPositiveDuration(0L)))
      assert(
        PoolConfig
          .parse(minConnections = 5, maxConnections = 2)
          .left
          .exists(_ == PgConfigError.MinExceedsMaxConnections(5, 2))
      )
      assert(
        cfgErrs.keySet == Set("emptyIdentifier", "nonPositiveDuration", "minExceedsMaxConnections")
      )

      // connectionConfigErrors
      val connErrs = asObj(field(pg, "connectionConfigErrors", "pg"), "connectionConfigErrors")
      assert(
        PgConnectionConfig
          .parse(host = "", port = 5432, user = "u", password = "p", database = "d")
          .left
          .exists(_ == PgConnectionConfigError.EmptyField(PgConnectionField.Host, ""))
      )
      assert(
        PgConnectionConfig
          .parse(host = "localhost", port = 70000, user = "u", password = "p", database = "d")
          .left
          .exists(_ == PgConnectionConfigError.InvalidPort(70000))
      )
      assert(connErrs.keySet == Set("emptyField", "invalidPort"))

      // snapshotErrors
      val snapErrs = asObj(field(pg, "snapshotErrors", "pg"), "snapshotErrors")
      assert(PgXid8.parse("0").left.exists(_ == PgSnapshotError.ZeroXid8))
      assert(
        PgTxSnapshot
          .parse(must(PgXid8.parse("10")), must(PgXid8.parse("5")))
          .left
          .exists(
            _ == PgSnapshotError
              .XminExceedsXmax(must(PgXid8.parse("10")), must(PgXid8.parse("5")))
          )
      )
      assert(snapErrs.keySet == Set("zeroXid", "xminExceedsXmax"))

      // sqlStateErrors
      val sqlStateErrs = asObj(field(pg, "sqlStateErrors", "pg"), "sqlStateErrors")
      assert(SqlState.parse("235") == Left(SqlStateError.InvalidLength("235", 3)))
      assert(SqlState.parse("2350!") == Left(SqlStateError.InvalidCharacter("2350!", '!')))
      assert(sqlStateErrs.keySet == Set("invalidLength", "invalidCharacter"))

      // bridgeErrors (MoonBit C-ABI bridge section — structural validation)
      val bridgeErrs = asObj(field(pg, "bridgeErrors", "pg"), "bridgeErrors")
      assert(
        bridgeErrs.keySet == Set(
          "invalidHandle",
          "wrongHandleKind",
          "handleClosed",
          "wireMismatch",
          "sessionClosed",
          "invalidUtf8",
          "internal"
        )
      )
    }
  }
end PostgresWireContractTest
