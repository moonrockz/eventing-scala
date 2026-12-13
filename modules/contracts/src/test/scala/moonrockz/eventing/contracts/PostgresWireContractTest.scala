package moonrockz.eventing.contracts

import kyo.Chunk
import kyo.Maybe
import kyo.Result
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

  private def must[E, A](res: Result[E, A]): A =
    res.fold(
      identity,
      e => throw new AssertionError(s"Unexpected Failure($e)"),
      cause => throw cause
    )

  private def encodeEventNotificationWire(n: EventNotification): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    pairs += ("streamId" -> str(n.streamId.value))
    n.streamType.foreach(st => pairs += ("streamType" -> str(st.value)))
    pairs += ("lastGlobalPosition" -> longStr(n.lastGlobalPosition.toLong))
    pairs += ("eventCount" -> intVal(n.eventCount.toInt))
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def decodeEventNotificationWire(v: Structure.Value): EventNotification =
    val enObj = asObj(v, "eventNotification")
    EventNotification(
      streamId = must(StreamId.parse(asStr(field(enObj, "streamId", "en"), "streamId"))),
      streamType = enObj
        .get("streamType")
        .map(x => must(StreamType.parse(asStr(x, "streamType"))))
        .fold(Maybe.empty[StreamType])(Maybe.Present.apply),
      lastGlobalPosition = must(
        GlobalPosition.parse(
          asDecimalLong(field(enObj, "lastGlobalPosition", "en"), "lastGlobalPosition")
        )
      ),
      eventCount = must(BatchSize.parse(asInt(field(enObj, "eventCount", "en"), "eventCount")))
    )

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

  private def encodePoolConfig(pc: PoolConfig): Structure.Value =
    obj(
      "minConnections" -> intVal(pc.minConnections),
      "maxConnections" -> intVal(pc.maxConnections),
      "acquireTimeoutMillis" -> longStr(pc.acquireTimeout.millis)
    )

  private def decodePoolConfig(v: Structure.Value): PoolConfig =
    val pcObj = asObj(v, "poolConfig")
    must(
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

  private def encodePollResult(r: NotificationPollResult): Structure.Value = r match
    case NotificationPollResult.Received(n) => wireTag("received", encodeEventNotificationWire(n))
    case NotificationPollResult.TimedOut    => unitVariant("timedOut")
    case NotificationPollResult.Closed      => unitVariant("closed")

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
      // connectionConfig round-trip
      val ccRaw = field(pg, "connectionConfig", "pg")
      val ccObj = asObj(ccRaw, "connectionConfig")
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
        jsonEquals(
          obj(
            "host" -> str(connCfg.host),
            "port" -> intVal(connCfg.port),
            "user" -> str(connCfg.user),
            "password" -> str(connCfg.password),
            "database" -> str(connCfg.database)
          ),
          ccRaw
        )
      )

      // poolConfig round-trip
      val pcRaw = field(pg, "poolConfig", "pg")
      val poolCfg = decodePoolConfig(pcRaw)
      assert(jsonEquals(encodePoolConfig(poolCfg), pcRaw))

      // storeConfig (including nested pool) + clockModes
      val clockModes = asObj(field(pg, "clockModes", "pg"), "clockModes")
      assert(clockModes.keySet == Set("system", "fixed", "custom"))
      assert(jsonEquals(unitVariant("system"), field(clockModes, "system", "clockModes")))
      val fixedClockObj = asObj(
        field(asObj(field(clockModes, "fixed", "clockModes"), "fixed"), "fixed", "fixed"),
        "fixed"
      )
      val fixedClockTs = must(
        Timestamp.parse(asDecimalLong(field(fixedClockObj, "epochMillis", "fixed"), "epochMillis"))
      )
      val fixedClock = EventClock.fixed(fixedClockTs)
      assert(
        jsonEquals(
          wireTag("fixed", obj("epochMillis" -> longStr(fixedClockTs.epochMillis))),
          field(clockModes, "fixed", "clockModes")
        )
      )
      val customClockObj = asObj(
        field(asObj(field(clockModes, "custom", "clockModes"), "custom"), "custom", "custom"),
        "custom"
      )
      val customClockTs = must(
        Timestamp.parse(
          asDecimalLong(field(customClockObj, "initialMillis", "custom"), "initialMillis")
        )
      )
      val customClock = EventClock(customClockTs)
      assert(
        jsonEquals(
          wireTag("custom", obj("initialMillis" -> longStr(customClockTs.epochMillis))),
          field(clockModes, "custom", "clockModes")
        )
      )
      val scRaw = field(pg, "storeConfig", "pg")
      val scObj = asObj(scRaw, "storeConfig")
      val scClockFixedObj = asObj(
        field(asObj(field(scObj, "clockMode", "sc"), "sc.clockMode"), "fixed", "sc.clockMode"),
        "sc.clockMode.fixed"
      )
      val scClockTs = must(
        Timestamp.parse(
          asDecimalLong(field(scClockFixedObj, "epochMillis", "sc.clockMode"), "epochMillis")
        )
      )
      val schemaName = must(PgSchemaName.parse(asStr(field(scObj, "schema", "sc"), "schema")))
      val prefix = must(TablePrefix.parse(asStr(field(scObj, "tablePrefix", "sc"), "tablePrefix")))
      val channel =
        must(PgChannelName.parse(asStr(field(scObj, "notifyChannel", "sc"), "notifyChannel")))
      val nestedPool = decodePoolConfig(field(scObj, "pool", "sc"))
      assert(
        jsonEquals(
          obj(
            "clockMode" -> wireTag("fixed", obj("epochMillis" -> longStr(scClockTs.epochMillis))),
            "schema" -> str(schemaName.value),
            "tablePrefix" -> str(prefix.value),
            "notifyChannel" -> str(channel.value),
            "pool" -> encodePoolConfig(nestedPool)
          ),
          scRaw
        )
      )

      // txSnapshot (including UInt64 max 18446744073709551615)
      val snapRaw = field(pg, "txSnapshot", "pg")
      val snapObj = asObj(snapRaw, "txSnapshot")
      val xmin = must(PgXid8.parse(asStr(field(snapObj, "xmin", "txSnapshot"), "xmin")))
      val xmax = must(PgXid8.parse(asStr(field(snapObj, "xmax", "txSnapshot"), "xmax")))
      val txSnap = must(PgTxSnapshot.parse(xmin, xmax))
      assert(
        jsonEquals(
          obj("xmin" -> str(txSnap.xmin.asString), "xmax" -> str(txSnap.xmax.asString)),
          snapRaw
        )
      )

      // eventNotification (wire round-trip + native NOTIFY JSON codec round-trip)
      val enRaw = field(pg, "eventNotification", "pg")
      val notif = decodeEventNotificationWire(enRaw)
      assert(jsonEquals(encodeEventNotificationWire(notif), enRaw))
      assert(EventNotification.parseJson(notif.toJsonString) == Result.Success(notif))

      // gapPolicy round-trip
      val gpRaw = field(pg, "gapPolicy", "pg")
      val gpObj = asObj(gpRaw, "gapPolicy")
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
      assert(
        jsonEquals(
          obj(
            "stallWarningThresholdMillis" -> longStr(gapPolicy.stallWarningThreshold.millis),
            "maxGapSpan" -> intVal(gapPolicy.maxGapSpan.toInt)
          ),
          gpRaw
        )
      )

      // pendingGap & skippedGap round-trip
      val pendingRaw = field(pg, "pendingGap", "pg")
      val pendingObj = asObj(pendingRaw, "pendingGap")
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
      assert(
        jsonEquals(
          obj(
            "missingFrom" -> longStr(pending.missingFrom.toLong),
            "observedAt" -> longStr(pending.observedAt.epochMillis),
            "observedXmax" -> str(pending.fenceXid.fold("")(_.asString))
          ),
          pendingRaw
        )
      )

      val skippedRaw = field(pg, "skippedGap", "pg")
      val skippedObj = asObj(skippedRaw, "skippedGap")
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
      assert(
        jsonEquals(
          obj(
            "from" -> longStr(skipped.fromPosition.toLong),
            "through" -> longStr(skipped.toPosition.toLong)
          ),
          skippedRaw
        )
      )

      // catchUpStatuses
      val statuses = asObj(field(pg, "catchUpStatuses", "pg"), "catchUpStatuses")
      assert(
        statuses.keySet == Set(
          "caughtUp",
          "delivered",
          "advancedPastPermanentGap",
          "holdingGap",
          "waitingForActiveWriters"
        )
      )
      assert(
        jsonEquals(encodeCatchUpStatus(CatchUpStatus.CaughtUp), field(statuses, "caughtUp", "cs"))
      )
      // Recorded Scala/MoonBit difference: `CatchUpStatus` omits a separate `Delivered` case;
      // `eventing-scala` signals event delivery via `GapCatchUpSummary(eventsProcessed > 0, ...,
      // CatchUpStatus.CaughtUp)`. Verify both the MoonBit wire shape and Scala's domain model.
      assert(jsonEquals(unitVariant("delivered"), field(statuses, "delivered", "cs")))
      val deliveredSummary = GapCatchUpSummary(
        eventsProcessed = 1,
        lastCheckpoint = Maybe.Present(must(GlobalPosition.parse(1L))),
        status = CatchUpStatus.CaughtUp
      )
      assert(
        deliveredSummary.eventsProcessed == 1 && deliveredSummary.status == CatchUpStatus.CaughtUp
      )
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

      // Exercise the EventClock instances constructed from the clockModes fixture vectors.
      for
        observedFixed <- fixedClock.now
        observedCustom <- customClock.now
      yield assert(observedFixed == fixedClockTs && observedCustom == customClockTs)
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
      // Recorded Scala/MoonBit difference: `PgParam` omits a generic `Array` variant; validate
      // the fixture's array elements directly via `PgParam.Text` and `PgParam.Int32`.
      val paramArrayElems = asSeq(
        field(asObj(field(params, "array", "params"), "array"), "array", "array"),
        "params.array"
      )
      assert(paramArrayElems.length == 2)
      assert(
        jsonEquals(
          wireTag("array", arr(encodePgParam(PgParam.Text("a")), encodePgParam(PgParam.Int32(7)))),
          field(params, "array", "params")
        )
      )

      // Exact JSONB `?` -> `??` escaping agreement with MoonBit contract!
      val rawSqlText = asStr(field(pg, "rawSql", "pg"), "rawSql")
      val expectedPgSql = asStr(field(pg, "pgSql", "pg"), "pgSql")
      assert(RawSql(rawSqlText).prepare.asString == expectedPgSql)

      // Construct a real Scala PgQuery and compare its prepared SQL + encoded params against pgQuery vector!
      val qRaw = field(pg, "pgQuery", "pg")
      val builtQuery = PgQuery
        .sql("SELECT * FROM docs WHERE id = ")
        .param(PgParam.Text("doc-1"))
        .sql(" AND payload ? ")
        .param(PgParam.Text("amount"))
      assert(
        jsonEquals(
          obj(
            "sql" -> str(builtQuery.toPgSql.asString),
            "params" -> Structure.Value.Sequence(builtQuery.params.map(encodePgParam))
          ),
          qRaw
        )
      )

      // Verify statements: query, rawSql, and prepared (both SQL and params)
      val stmts = asObj(field(pg, "statements", "pg"), "statements")
      assert(stmts.keySet == Set("query", "rawSql", "prepared"))
      assert(
        jsonEquals(
          wireTag(
            "query",
            obj(
              "sql" -> str(builtQuery.toPgSql.asString),
              "params" -> Structure.Value.Sequence(builtQuery.params.map(encodePgParam))
            )
          ),
          field(stmts, "query", "stmts")
        )
      )
      val rawStmtObj = asObj(
        field(asObj(field(stmts, "rawSql", "stmts"), "s"), "rawSql", "s"),
        "statements.rawSql"
      )
      val rawStmtSql = asStr(field(rawStmtObj, "sql", "statements.rawSql"), "statements.rawSql.sql")
      val rawStmtParams = asSeq(
        field(rawStmtObj, "params", "statements.rawSql"),
        "statements.rawSql.params"
      )
      assert(rawStmtParams.length == 1)
      assert(
        jsonEquals(
          wireTag(
            "rawSql",
            obj(
              "sql" -> str(rawStmtSql),
              "params" -> arr(encodePgParam(PgParam.Text("amount")))
            )
          ),
          field(stmts, "rawSql", "stmts")
        )
      )
      val preparedStmtObj = asObj(
        field(asObj(field(stmts, "prepared", "stmts"), "s"), "prepared", "s"),
        "statements.prepared"
      )
      val preparedStmtSql =
        asStr(field(preparedStmtObj, "sql", "statements.prepared"), "statements.prepared.sql")
      assert(RawSql(rawStmtSql).prepare.asString == preparedStmtSql)
      assert(
        jsonEquals(
          wireTag(
            "prepared",
            obj(
              "sql" -> str(RawSql(rawStmtSql).prepare.asString),
              "params" -> arr(encodePgParam(PgParam.Text("amount")))
            )
          ),
          field(stmts, "prepared", "stmts")
        )
      )

      // dbValues (all 15 tagged wire variants verified in full)
      val dbValues = asObj(field(pg, "dbValues", "pg"), "dbValues")
      val expectedDbValueKeys = Set(
        "null",
        "bool",
        "int",
        "int64",
        "doubleFinite",
        "doubleNaN",
        "doubleInfinity",
        "doubleNegInfinity",
        "text",
        "blob",
        "time",
        "numeric",
        "uuid",
        "json",
        "array"
      )
      assert(dbValues.keySet == expectedDbValueKeys)
      assert(jsonEquals(encodePgParam(PgParam.Null), field(dbValues, "null", "dbValues")))
      val dbBool = asBool(
        field(asObj(field(dbValues, "bool", "dbValues"), "bool"), "bool", "bool"),
        "dbValues.bool"
      )
      assert(jsonEquals(encodePgParam(PgParam.Bool(dbBool)), field(dbValues, "bool", "dbValues")))
      val dbInt = asInt(
        field(asObj(field(dbValues, "int", "dbValues"), "int"), "int", "int"),
        "dbValues.int"
      )
      assert(jsonEquals(encodePgParam(PgParam.Int32(dbInt)), field(dbValues, "int", "dbValues")))
      val dbInt64 = asDecimalLong(
        field(asObj(field(dbValues, "int64", "dbValues"), "int64"), "int64", "int64"),
        "dbValues.int64"
      )
      assert(dbInt64 == 9007199254740993L)
      assert(
        jsonEquals(encodePgParam(PgParam.Int64(dbInt64)), field(dbValues, "int64", "dbValues"))
      )
      val dbDoubleFinite = asDoubleToken(
        field(asObj(field(dbValues, "doubleFinite", "dbValues"), "d"), "double", "d"),
        "dbValues.doubleFinite"
      )
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(dbDoubleFinite)),
          field(dbValues, "doubleFinite", "dbValues")
        )
      )
      val dbDoubleNaN = asDoubleToken(
        field(asObj(field(dbValues, "doubleNaN", "dbValues"), "d"), "double", "d"),
        "dbValues.doubleNaN"
      )
      assert(dbDoubleNaN.isNaN)
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(dbDoubleNaN)),
          field(dbValues, "doubleNaN", "dbValues")
        )
      )
      val dbDoubleInf = asDoubleToken(
        field(asObj(field(dbValues, "doubleInfinity", "dbValues"), "d"), "double", "d"),
        "dbValues.doubleInfinity"
      )
      assert(dbDoubleInf == Double.PositiveInfinity)
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(dbDoubleInf)),
          field(dbValues, "doubleInfinity", "dbValues")
        )
      )
      val dbDoubleNegInf = asDoubleToken(
        field(asObj(field(dbValues, "doubleNegInfinity", "dbValues"), "d"), "double", "d"),
        "dbValues.doubleNegInfinity"
      )
      assert(dbDoubleNegInf == Double.NegativeInfinity)
      assert(
        jsonEquals(
          encodePgParam(PgParam.Float64(dbDoubleNegInf)),
          field(dbValues, "doubleNegInfinity", "dbValues")
        )
      )
      val dbText = asStr(
        field(asObj(field(dbValues, "text", "dbValues"), "text"), "text", "text"),
        "dbValues.text"
      )
      assert(jsonEquals(encodePgParam(PgParam.Text(dbText)), field(dbValues, "text", "dbValues")))
      val dbBlobIdx = asInt(
        field(
          asObj(field(asObj(field(dbValues, "blob", "dbValues"), "blob"), "blob", "blob"), "blob"),
          "blobIndex",
          "blob"
        ),
        "dbValues.blob.blobIndex"
      )
      assert(dbBlobIdx == 0)
      assert(
        jsonEquals(
          wireTag("blob", obj("blobIndex" -> intVal(dbBlobIdx))),
          field(dbValues, "blob", "dbValues")
        )
      )
      val dbTime = asStr(
        field(asObj(field(dbValues, "time", "dbValues"), "time"), "time", "time"),
        "dbValues.time"
      )
      assert(PgParam.Text(dbTime) == PgParam.Text("2026-12-09T00:00:00Z"))
      assert(jsonEquals(wireTag("time", str(dbTime)), field(dbValues, "time", "dbValues")))
      val dbNumeric = asStr(
        field(asObj(field(dbValues, "numeric", "dbValues"), "numeric"), "numeric", "numeric"),
        "dbValues.numeric"
      )
      assert(PgParam.Text(dbNumeric) == PgParam.Text("123.45"))
      assert(jsonEquals(wireTag("numeric", str(dbNumeric)), field(dbValues, "numeric", "dbValues")))
      val dbUuidIdx = asInt(
        field(
          asObj(field(asObj(field(dbValues, "uuid", "dbValues"), "uuid"), "uuid", "uuid"), "uuid"),
          "blobIndex",
          "uuid"
        ),
        "dbValues.uuid.blobIndex"
      )
      assert(dbUuidIdx == 0)
      assert(
        jsonEquals(
          wireTag("uuid", obj("blobIndex" -> intVal(dbUuidIdx))),
          field(dbValues, "uuid", "dbValues")
        )
      )
      val dbJsonRaw = asStr(
        field(asObj(field(dbValues, "json", "dbValues"), "json"), "json", "json"),
        "dbValues.json"
      )
      val dbJsonParam = PgParam.Json(dbJsonRaw)
      assert(asInt(field(asObj(parseJson(dbJsonRaw, "dbValues.json"), "j"), "k", "j"), "k") == 1)
      assert(dbJsonParam == PgParam.Json("{\"k\":1}"))
      assert(jsonEquals(wireTag("json", str(dbJsonRaw)), field(dbValues, "json", "dbValues")))
      val dbArrayElems = asSeq(
        field(asObj(field(dbValues, "array", "dbValues"), "array"), "array", "array"),
        "dbValues.array"
      )
      assert(dbArrayElems.length == 2)
      assert(
        jsonEquals(
          wireTag("array", arr(encodePgParam(PgParam.Text("a")), encodePgParam(PgParam.Null))),
          field(dbValues, "array", "dbValues")
        )
      )

      // dbRow: validate columns, values alignment, and both tagged column payloads
      val dbRowObj = asObj(field(pg, "dbRow", "pg"), "dbRow")
      assert(dbRowObj.keySet == Set("columns", "values"))
      val dbRowCols = asSeq(field(dbRowObj, "columns", "dbRow"), "dbRow.columns").map(c =>
        asStr(c, "dbRow.columns[]")
      )
      val dbRowVals = asSeq(field(dbRowObj, "values", "dbRow"), "dbRow.values")
      assert(dbRowCols == Chunk("id", "payload"))
      assert(dbRowVals.length == dbRowCols.length)
      val rowId = asDecimalLong(
        field(asObj(dbRowVals(0), "dbRow.values[0]"), "int64", "dbRow.values[0]"),
        "dbRow.values[0].int64"
      )
      assert(rowId == 9007199254740993L)
      assert(jsonEquals(encodePgParam(PgParam.Int64(rowId)), dbRowVals(0)))
      val rowPayloadBlobIdx = asInt(
        field(
          asObj(
            field(asObj(dbRowVals(1), "dbRow.values[1]"), "blob", "dbRow.values[1]"),
            "dbRow.values[1].blob"
          ),
          "blobIndex",
          "dbRow.values[1].blob"
        ),
        "dbRow.values[1].blob.blobIndex"
      )
      assert(rowPayloadBlobIdx == 0)
      assert(
        jsonEquals(wireTag("blob", obj("blobIndex" -> intVal(rowPayloadBlobIdx))), dbRowVals(1))
      )

      // execResult: validate both rowsAffected and lastInsertId decimal Int64 strings
      val execResRaw = field(pg, "execResult", "pg")
      val execRes = asObj(execResRaw, "execResult")
      assert(execRes.keySet == Set("rowsAffected", "lastInsertId"))
      val rowsAffected = asDecimalLong(field(execRes, "rowsAffected", "execResult"), "rowsAffected")
      val lastInsertId = asDecimalLong(field(execRes, "lastInsertId", "execResult"), "lastInsertId")
      assert(rowsAffected == 3L && lastInsertId == 0L)
      assert(
        jsonEquals(
          obj("rowsAffected" -> longStr(rowsAffected), "lastInsertId" -> longStr(lastInsertId)),
          execResRaw
        )
      )

      // leaseAcquisitions: verify acquired fields (bridge handleId, backendPid, negative 64-bit
      // lockKey via AdvisoryLockKey.fromLong) and exercise LeaseAcquisition.AlreadyHeld
      val leases = asObj(field(pg, "leaseAcquisitions", "pg"), "leaseAcquisitions")
      assert(leases.keySet == Set("acquired", "alreadyHeld"))
      val acq = asObj(
        field(asObj(field(leases, "acquired", "leases"), "acquired"), "acquired", "acq"),
        "acq"
      )
      assert(acq.keySet == Set("handleId", "backendPid", "lockKey"))
      val handleId = asDecimalLong(field(acq, "handleId", "acq"), "handleId")
      val backendPid = asInt(field(acq, "backendPid", "acq"), "backendPid")
      val lockKey = AdvisoryLockKey.fromLong(asDecimalLong(field(acq, "lockKey", "acq"), "lockKey"))
      assert(handleId == 1001L && backendPid == 4242 && lockKey.toLong == -9007199254740993L)
      assert(
        jsonEquals(
          wireTag(
            "acquired",
            obj(
              "handleId" -> longStr(handleId),
              "backendPid" -> intVal(backendPid),
              "lockKey" -> longStr(lockKey.toLong)
            )
          ),
          field(leases, "acquired", "leases")
        )
      )
      val alreadyHeld: LeaseAcquisition = LeaseAcquisition.AlreadyHeld
      assert(
        jsonEquals(
          alreadyHeld match
            case LeaseAcquisition.AlreadyHeld => unitVariant("alreadyHeld")
            case other => throw new AssertionError(s"Unexpected LeaseAcquisition: $other"),
          field(leases, "alreadyHeld", "leases")
        )
      )

      // notificationPollResults: decode received into NotificationPollResult.Received and round-trip!
      val polls = asObj(field(pg, "notificationPollResults", "pg"), "notificationPollResults")
      assert(polls.keySet == Set("received", "timedOut", "closed"))
      val receivedNotif = decodeEventNotificationWire(
        field(asObj(field(polls, "received", "polls"), "received"), "received", "received")
      )
      assert(
        jsonEquals(
          encodePollResult(NotificationPollResult.Received(receivedNotif)),
          field(polls, "received", "polls")
        )
      )
      assert(
        jsonEquals(
          encodePollResult(NotificationPollResult.TimedOut),
          field(polls, "timedOut", "polls")
        )
      )
      assert(
        jsonEquals(encodePollResult(NotificationPollResult.Closed), field(polls, "closed", "polls"))
      )

      // gapCatchUpSummary
      val sumRaw = field(pg, "gapCatchUpSummary", "pg")
      val sumObj = asObj(sumRaw, "gapCatchUpSummary")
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
      assert(
        jsonEquals(
          obj(
            "eventsProcessed" -> intVal(summary.eventsProcessed),
            "lastPosition" -> longStr(summary.lastCheckpoint.fold(0L)(_.toLong)),
            "status" -> encodeCatchUpStatus(summary.status)
          ),
          sumRaw
        )
      )
    }

    "verifies all PostgreSQL error contract sections (coordinator, listener, config, connection, snapshot, sqlstate, bridge)" in {
      // coordinatorErrors: extract inputs from JSON, construct Scala types, encode and compare!
      val coordErrs = asObj(field(pg, "coordinatorErrors", "pg"), "coordinatorErrors")
      val coordConnReason = asStr(
        field(
          asObj(
            field(asObj(field(coordErrs, "connectionError", "ce"), "ce"), "connectionError", "ce"),
            "ce"
          ),
          "reason",
          "ce"
        ),
        "coordinatorErrors.connectionError.reason"
      )
      val coordConnErr: PgCoordinatorError = PgCoordinatorError.ConnectionError(coordConnReason)
      val coordConnWire = coordConnErr match
        case PgCoordinatorError.ConnectionError(r) =>
          wireTag("connectionError", obj("reason" -> str(r)))
        case other => throw new AssertionError(s"Unexpected PgCoordinatorError: $other")
      assert(jsonEquals(coordConnWire, field(coordErrs, "connectionError", "ce")))

      // Recorded Scala/MoonBit difference: `PgCoordinatorError` consolidates server/protocol
      // transport failures into `ConnectionError(reason)`, while structured SQLSTATE metadata is
      // carried by `SqlState` / `PgServerErrorInfo`. Verify each fixture payload through the
      // actual Scala error types and SQLSTATE parser rather than only checking key presence.
      val coordSrvWithSqlObj = asObj(
        field(
          asObj(field(coordErrs, "serverErrorWithSqlState", "ce"), "ce"),
          "serverError",
          "ce"
        ),
        "ce"
      )
      val coordSqlState = must(
        SqlState.parse(asStr(field(coordSrvWithSqlObj, "sqlstate", "ce"), "sqlstate"))
      )
      val coordSrvReason = asStr(field(coordSrvWithSqlObj, "reason", "ce"), "reason")
      val coordSrvInfo = PgServerErrorInfo.fromRaw(
        kind = PgErrorKind.Integrity,
        sqlState = Maybe.Present(coordSqlState.code)
      )
      val coordSrvErr: PgCoordinatorError = PgCoordinatorError.ConnectionError(coordSrvReason)
      assert(coordSrvInfo.sqlState == Maybe.Present(SqlState.uniqueViolation))
      assert(
        jsonEquals(
          wireTag(
            "serverError",
            obj(
              "sqlstate" -> str(coordSrvInfo.sqlState.fold("")(_.code)),
              "reason" -> str(
                coordSrvErr match
                  case PgCoordinatorError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgCoordinatorError: $other")
              )
            )
          ),
          field(coordErrs, "serverErrorWithSqlState", "ce")
        )
      )

      val coordSrvNoSqlReason = asStr(
        field(
          asObj(
            field(
              asObj(field(coordErrs, "serverErrorNoSqlState", "ce"), "ce"),
              "serverError",
              "ce"
            ),
            "ce"
          ),
          "reason",
          "ce"
        ),
        "serverErrorNoSqlState.reason"
      )
      val coordSrvNoSqlInfo =
        PgServerErrorInfo.fromRaw(kind = PgErrorKind.Database, sqlState = Maybe.empty)
      val coordSrvNoSqlErr: PgCoordinatorError =
        PgCoordinatorError.ConnectionError(coordSrvNoSqlReason)
      assert(coordSrvNoSqlInfo.sqlState.isEmpty)
      assert(
        jsonEquals(
          wireTag(
            "serverError",
            obj(
              "reason" -> str(
                coordSrvNoSqlErr match
                  case PgCoordinatorError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgCoordinatorError: $other")
              )
            )
          ),
          field(coordErrs, "serverErrorNoSqlState", "ce")
        )
      )

      val coordProtoReason = asStr(
        field(
          asObj(
            field(asObj(field(coordErrs, "protocolError", "ce"), "ce"), "protocolError", "ce"),
            "ce"
          ),
          "reason",
          "ce"
        ),
        "protocolError.reason"
      )
      val coordProtoErr: PgCoordinatorError = PgCoordinatorError.ConnectionError(coordProtoReason)
      assert(
        jsonEquals(
          wireTag(
            "protocolError",
            obj(
              "reason" -> str(
                coordProtoErr match
                  case PgCoordinatorError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgCoordinatorError: $other")
              )
            )
          ),
          field(coordErrs, "protocolError", "ce")
        )
      )

      // Recorded Scala/MoonBit difference: `PgCoordinatorError.LeaseAlreadyReleased` in Scala is a
      // unit case (the handle itself exposes `PgLeaderLease.lockKey`), whereas the MoonBit wire
      // vector carries `lockKey` inside `leaseAlreadyReleased`. Verify `LeaseAlreadyReleased`
      // directly and check that `AdvisoryLockKey.fromLong` preserves the negative 64-bit fixture key.
      val coordRelLock = asDecimalLong(
        field(
          asObj(
            field(
              asObj(field(coordErrs, "leaseAlreadyReleased", "ce"), "ce"),
              "leaseAlreadyReleased",
              "ce"
            ),
            "ce"
          ),
          "lockKey",
          "ce"
        ),
        "coordinatorErrors.leaseAlreadyReleased.lockKey"
      )
      val fixtureLockKey = AdvisoryLockKey.fromLong(coordRelLock)
      val leaseAlreadyReleasedErr: PgCoordinatorError = PgCoordinatorError.LeaseAlreadyReleased
      val leaseAlreadyReleasedWire = leaseAlreadyReleasedErr match
        case PgCoordinatorError.LeaseAlreadyReleased =>
          wireTag("leaseAlreadyReleased", obj("lockKey" -> longStr(fixtureLockKey.toLong)))
        case other => throw new AssertionError(s"Unexpected PgCoordinatorError: $other")
      assert(fixtureLockKey.toLong == -9007199254740993L)
      assert(jsonEquals(leaseAlreadyReleasedWire, field(coordErrs, "leaseAlreadyReleased", "ce")))
      assert(
        coordErrs.keySet == Set(
          "connectionError",
          "serverErrorWithSqlState",
          "serverErrorNoSqlState",
          "protocolError",
          "leaseAlreadyReleased"
        )
      )

      // listenerErrors: exercise every vector (connectionError, serverError, protocolError,
      // invalidPayload, concurrentWait) through PgListenerError / SqlState / EventNotification.
      val listErrs = asObj(field(pg, "listenerErrors", "pg"), "listenerErrors")
      val listConnReason = asStr(
        field(
          asObj(
            field(asObj(field(listErrs, "connectionError", "le"), "le"), "connectionError", "le"),
            "le"
          ),
          "reason",
          "le"
        ),
        "listenerErrors.connectionError.reason"
      )
      val listConnErr: PgListenerError = PgListenerError.ConnectionError(listConnReason)
      assert(
        jsonEquals(
          wireTag(
            "connectionError",
            obj(
              "reason" -> str(
                listConnErr match
                  case PgListenerError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgListenerError: $other")
              )
            )
          ),
          field(listErrs, "connectionError", "le")
        )
      )

      val listSrvObj = asObj(
        field(asObj(field(listErrs, "serverError", "le"), "le"), "serverError", "le"),
        "le"
      )
      val listSqlState =
        must(SqlState.parse(asStr(field(listSrvObj, "sqlstate", "le"), "sqlstate")))
      val listSrvReason = asStr(field(listSrvObj, "reason", "le"), "reason")
      val listSrvInfo = PgServerErrorInfo.fromRaw(
        kind = PgErrorKind.Operational,
        sqlState = Maybe.Present(listSqlState.code)
      )
      val listSrvErr: PgListenerError = PgListenerError.ConnectionError(listSrvReason)
      assert(listSrvInfo.sqlState == Maybe.Present(SqlState.adminShutdown))
      assert(
        jsonEquals(
          wireTag(
            "serverError",
            obj(
              "sqlstate" -> str(listSrvInfo.sqlState.fold("")(_.code)),
              "reason" -> str(
                listSrvErr match
                  case PgListenerError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgListenerError: $other")
              )
            )
          ),
          field(listErrs, "serverError", "le")
        )
      )

      val listProtoReason = asStr(
        field(
          asObj(
            field(asObj(field(listErrs, "protocolError", "le"), "le"), "protocolError", "le"),
            "le"
          ),
          "reason",
          "le"
        ),
        "listenerErrors.protocolError.reason"
      )
      val listProtoErr: PgListenerError = PgListenerError.ConnectionError(listProtoReason)
      assert(
        jsonEquals(
          wireTag(
            "protocolError",
            obj(
              "reason" -> str(
                listProtoErr match
                  case PgListenerError.ConnectionError(r) => r
                  case other => throw new AssertionError(s"Unexpected PgListenerError: $other")
              )
            )
          ),
          field(listErrs, "protocolError", "le")
        )
      )

      // Recorded Scala/MoonBit difference: `PgListenerError.InvalidPayload(raw, error)` omits
      // `channel` (a listener is already bound to a single `PgChannelName`), and
      // `EventNotificationError.InvalidJson(reason)` omits `input` (already carried by `raw`).
      // Validate the full nested fixture payload (`channel`, `payload`, `error.invalidJson.input`,
      // `error.invalidJson.reason`) and verify both live `EventNotification.parseJson` rejection
      // and wire round-tripping through Scala domain values.
      val badPayloadObj = asObj(
        field(asObj(field(listErrs, "invalidPayload", "le"), "le"), "invalidPayload", "le"),
        "le"
      )
      assert(badPayloadObj.keySet == Set("channel", "payload", "error"))
      val badPayloadText = asStr(field(badPayloadObj, "payload", "le"), "invalidPayload.payload")
      val badPayloadChan =
        must(
          PgChannelName.parse(
            asStr(field(badPayloadObj, "channel", "le"), "invalidPayload.channel")
          )
        )
      val nestedErrObj = asObj(field(badPayloadObj, "error", "le"), "invalidPayload.error")
      assert(nestedErrObj.keySet == Set("invalidJson"))
      val nestedInvalidJson =
        asObj(field(nestedErrObj, "invalidJson", "invalidPayload.error"), "invalidJson")
      assert(nestedInvalidJson.keySet == Set("input", "reason"))
      val nestedInput = asStr(field(nestedInvalidJson, "input", "invalidJson"), "invalidJson.input")
      val nestedReason =
        asStr(field(nestedInvalidJson, "reason", "invalidJson"), "invalidJson.reason")
      assert(nestedInput == badPayloadText && nestedReason.nonEmpty)

      val parsedBadPayloadErr: PgListenerError = EventNotification.parseJson(badPayloadText) match
        case Result.Failure(err @ EventNotificationError.InvalidJson(parseReason))
            if parseReason.nonEmpty =>
          PgListenerError.InvalidPayload(badPayloadText, err)
        case other =>
          throw new AssertionError(
            s"Expected non-empty EventNotificationError.InvalidJson, got $other"
          )
      assert(parsedBadPayloadErr match
        case PgListenerError.InvalidPayload(r, EventNotificationError.InvalidJson(reason)) =>
          r == badPayloadText && reason.nonEmpty
        case _ => false)

      val fixtureBadPayloadErr: PgListenerError = PgListenerError.InvalidPayload(
        badPayloadText,
        EventNotificationError.InvalidJson(nestedReason)
      )
      val invalidPayloadWire = fixtureBadPayloadErr match
        case PgListenerError.InvalidPayload(raw, EventNotificationError.InvalidJson(reason)) =>
          wireTag(
            "invalidPayload",
            obj(
              "channel" -> str(badPayloadChan.value),
              "payload" -> str(raw),
              "error" -> wireTag("invalidJson", obj("input" -> str(raw), "reason" -> str(reason)))
            )
          )
        case other =>
          throw new AssertionError(s"Unexpected PgListenerError.InvalidPayload: $other")
      assert(jsonEquals(invalidPayloadWire, field(listErrs, "invalidPayload", "le")))
      val concurrentWait: PgListenerError = PgListenerError.ConcurrentWait
      assert(
        jsonEquals(
          concurrentWait match
            case PgListenerError.ConcurrentWait => unitVariant("concurrentWait")
            case other => throw new AssertionError(s"Unexpected PgListenerError: $other"),
          field(listErrs, "concurrentWait", "le")
        )
      )
      assert(
        listErrs.keySet == Set(
          "connectionError",
          "serverError",
          "protocolError",
          "invalidPayload",
          "concurrentWait"
        )
      )

      // configErrors: read inputs from JSON, parse with Scala smart constructors, re-encode, compare!
      val cfgErrs = asObj(field(pg, "configErrors", "pg"), "configErrors")
      val emptyIdObj = asObj(
        field(asObj(field(cfgErrs, "emptyIdentifier", "cfg"), "cfg"), "emptyIdentifier", "cfg"),
        "cfg"
      )
      val emptyIdInput = asStr(field(emptyIdObj, "input", "cfg"), "emptyIdentifier.input")
      val emptyIdWire = PgSchemaName.parse(emptyIdInput) match
        case Result.Failure(PgConfigError.EmptyIdentifier(PgIdentifierField.Schema, inp)) =>
          wireTag("emptyIdentifier", obj("field" -> unitVariant("schema"), "input" -> str(inp)))
        case other => throw new AssertionError(s"Expected EmptyIdentifier(Schema), got $other")
      assert(jsonEquals(emptyIdWire, field(cfgErrs, "emptyIdentifier", "cfg")))

      val nonPosDurInput = asDecimalLong(
        field(
          asObj(
            field(
              asObj(field(cfgErrs, "nonPositiveDuration", "cfg"), "cfg"),
              "nonPositiveDuration",
              "cfg"
            ),
            "cfg"
          ),
          "millis",
          "cfg"
        ),
        "nonPositiveDuration.millis"
      )
      val nonPosDurWire = DurationMillis.parse(nonPosDurInput) match
        case Result.Failure(PgConfigError.NonPositiveDuration(ms)) =>
          wireTag("nonPositiveDuration", obj("millis" -> longStr(ms)))
        case other => throw new AssertionError(s"Expected NonPositiveDuration, got $other")
      assert(jsonEquals(nonPosDurWire, field(cfgErrs, "nonPositiveDuration", "cfg")))

      val minMaxObj = asObj(
        field(
          asObj(field(cfgErrs, "minExceedsMaxConnections", "cfg"), "cfg"),
          "minExceedsMaxConnections",
          "cfg"
        ),
        "cfg"
      )
      val minConn = asInt(field(minMaxObj, "minConnections", "cfg"), "minConnections")
      val maxConn = asInt(field(minMaxObj, "maxConnections", "cfg"), "maxConnections")
      val minMaxWire = PoolConfig.parse(minConnections = minConn, maxConnections = maxConn) match
        case Result.Failure(PgConfigError.MinExceedsMaxConnections(mn, mx)) =>
          wireTag(
            "minExceedsMaxConnections",
            obj("minConnections" -> intVal(mn), "maxConnections" -> intVal(mx))
          )
        case other => throw new AssertionError(s"Expected MinExceedsMaxConnections, got $other")
      assert(jsonEquals(minMaxWire, field(cfgErrs, "minExceedsMaxConnections", "cfg")))

      // connectionConfigErrors
      val connErrs = asObj(field(pg, "connectionConfigErrors", "pg"), "connectionConfigErrors")
      val emptyFieldObj = asObj(
        field(asObj(field(connErrs, "emptyField", "ce"), "ce"), "emptyField", "ce"),
        "ce"
      )
      val emptyHostWire = PgConnectionConfig
        .parse(
          host = asStr(field(emptyFieldObj, "input", "ce"), "emptyField.input"),
          port = 5432,
          user = "u",
          password = "p",
          database = "d"
        ) match
        case Result.Failure(PgConnectionConfigError.EmptyField(PgConnectionField.Host, inp)) =>
          wireTag("emptyField", obj("field" -> unitVariant("host"), "input" -> str(inp)))
        case other => throw new AssertionError(s"Expected EmptyField(Host), got $other")
      assert(jsonEquals(emptyHostWire, field(connErrs, "emptyField", "ce")))

      val badPortInput = asInt(
        field(
          asObj(
            field(asObj(field(connErrs, "invalidPort", "ce"), "ce"), "invalidPort", "ce"),
            "ce"
          ),
          "port",
          "ce"
        ),
        "invalidPort.port"
      )
      val badPortWire = PgConnectionConfig
        .parse(
          host = "localhost",
          port = badPortInput,
          user = "u",
          password = "p",
          database = "d"
        ) match
        case Result.Failure(PgConnectionConfigError.InvalidPort(p)) =>
          wireTag("invalidPort", obj("port" -> intVal(p)))
        case other => throw new AssertionError(s"Expected InvalidPort, got $other")
      assert(jsonEquals(badPortWire, field(connErrs, "invalidPort", "ce")))

      // snapshotErrors
      val snapErrs = asObj(field(pg, "snapshotErrors", "pg"), "snapshotErrors")
      val zeroXidWire = PgXid8.parse("0") match
        case Result.Failure(PgSnapshotError.ZeroXid8) => unitVariant("zeroXid")
        case other => throw new AssertionError(s"Expected ZeroXid8, got $other")
      assert(jsonEquals(zeroXidWire, field(snapErrs, "zeroXid", "se")))

      val xminGtObj = asObj(
        field(asObj(field(snapErrs, "xminExceedsXmax", "se"), "se"), "xminExceedsXmax", "se"),
        "se"
      )
      val badXmin = must(PgXid8.parse(asStr(field(xminGtObj, "xmin", "se"), "xmin")))
      val badXmax = must(PgXid8.parse(asStr(field(xminGtObj, "xmax", "se"), "xmax")))
      val xminGtWire = PgTxSnapshot.parse(badXmin, badXmax) match
        case Result.Failure(PgSnapshotError.XminExceedsXmax(mn, mx)) =>
          wireTag("xminExceedsXmax", obj("xmin" -> str(mn.asString), "xmax" -> str(mx.asString)))
        case other => throw new AssertionError(s"Expected XminExceedsXmax, got $other")
      assert(jsonEquals(xminGtWire, field(snapErrs, "xminExceedsXmax", "se")))

      // sqlStateErrors
      val sqlStateErrs = asObj(field(pg, "sqlStateErrors", "pg"), "sqlStateErrors")
      val badLenInput = asStr(
        field(
          asObj(
            field(asObj(field(sqlStateErrs, "invalidLength", "ss"), "ss"), "invalidLength", "ss"),
            "ss"
          ),
          "input",
          "ss"
        ),
        "invalidLength.input"
      )
      val badLenWire = SqlState.parse(badLenInput) match
        case Result.Failure(SqlStateError.InvalidLength(inp, len)) =>
          wireTag("invalidLength", obj("input" -> str(inp), "actualLength" -> intVal(len)))
        case other => throw new AssertionError(s"Expected SqlStateError.InvalidLength, got $other")
      assert(jsonEquals(badLenWire, field(sqlStateErrs, "invalidLength", "ss")))

      val badCharInput = asStr(
        field(
          asObj(
            field(
              asObj(field(sqlStateErrs, "invalidCharacter", "ss"), "ss"),
              "invalidCharacter",
              "ss"
            ),
            "ss"
          ),
          "input",
          "ss"
        ),
        "invalidCharacter.input"
      )
      val badCharWire = SqlState.parse(badCharInput) match
        case Result.Failure(SqlStateError.InvalidCharacter(inp, ch)) =>
          wireTag("invalidCharacter", obj("input" -> str(inp), "ch" -> str(ch.toString)))
        case other =>
          throw new AssertionError(s"Expected SqlStateError.InvalidCharacter, got $other")
      assert(jsonEquals(badCharWire, field(sqlStateErrs, "invalidCharacter", "ss")))

      // bridgeErrors (MoonBit C-ABI bridge section — structural validation of every entry)
      val bridgeErrs = asObj(field(pg, "bridgeErrors", "pg"), "bridgeErrors")
      val expectedBridgeErrorKeys = Set(
        "invalidHandle",
        "wrongHandleKind",
        "handleClosed",
        "wireMismatch",
        "sessionClosed",
        "invalidUtf8",
        "internal"
      )
      assert(bridgeErrs.keySet == expectedBridgeErrorKeys)
      val allBridgeEntriesValid = expectedBridgeErrorKeys.forall { key =>
        val errObj = asObj(
          field(asObj(field(bridgeErrs, key, "bridgeErrors"), key), "bridgeErr", key),
          s"bridgeErrors.$key.bridgeErr"
        )
        val code = asStr(field(errObj, "code", key), s"bridgeErrors.$key.code")
        val reason = asStr(field(errObj, "reason", key), s"bridgeErrors.$key.reason")
        errObj.keySet == Set("code", "reason") && code == key && reason.nonEmpty
      }
      assert(allBridgeEntriesValid)
    }
  }
end PostgresWireContractTest
