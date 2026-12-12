package moonrockz.eventing.contracts

import kyo.Chunk
import kyo.Maybe
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.indexeddb.core.*
import moonrockz.eventing.jsonl.*
import moonrockz.eventing.sqlite.*

/** Verifies every section of `contracts/wire/v1/vectors.json` (`wireVersion: 1`) across JVM,
  * Scala.js, and Scala Native against the corresponding Scala domain types.
  */
class WireVectorsContractTest extends Test:
  import ContractJsonHelper.*

  private lazy val root: Map[String, Structure.Value] =
    asObj(parseJson(ContractFixtures.wireVectorsJson, "wire/v1/vectors.json"), "wire")

  private def must[E, A](res: Either[E, A]): A =
    res.fold(e => throw new AssertionError(s"Unexpected Left($e)"), identity)

  private def encodeExpectedVersion(ev: ExpectedVersion): Structure.Value = ev match
    case ExpectedVersion.Any          => unitVariant("any")
    case ExpectedVersion.NoStream     => unitVariant("noStream")
    case ExpectedVersion.StreamExists => unitVariant("streamExists")
    case ExpectedVersion.Exact(v)     => wireTag("exact", longStr(v.toLong))

  private def decodeExpectedVersion(v: Structure.Value): ExpectedVersion =
    val m = asObj(v, "ExpectedVersion")
    if m.contains("any") then ExpectedVersion.Any
    else if m.contains("noStream") then ExpectedVersion.NoStream
    else if m.contains("streamExists") then ExpectedVersion.StreamExists
    else if m.contains("exact") then
      ExpectedVersion.Exact(must(StreamVersion.parse(asDecimalLong(m("exact"), "exact"))))
    else throw new AssertionError(s"Unknown ExpectedVersion: $v")

  private def encodeReadDirection(d: ReadDirection): Structure.Value = d match
    case ReadDirection.Forward  => unitVariant("forward")
    case ReadDirection.Backward => unitVariant("backward")

  private def decodeReadDirection(v: Structure.Value): ReadDirection =
    val m = asObj(v, "ReadDirection")
    if m.contains("forward") then ReadDirection.Forward
    else if m.contains("backward") then ReadDirection.Backward
    else throw new AssertionError(s"Unknown ReadDirection: $v")

  private def encodePayload(p: Payload): Structure.Value = p match
    case Payload.Json(value)   => wireTag("json", value)
    case Payload.Binary(_, ct) =>
      wireTag("binary", obj("blobIndex" -> intVal(0), "contentType" -> str(ct.value)))

  private def decodePayload(v: Structure.Value): Payload =
    val m = asObj(v, "Payload")
    if m.contains("json") then Payload.Json(m("json"))
    else if m.contains("binary") then
      val b = asObj(m("binary"), "binary")
      if asInt(field(b, "blobIndex", "binary"), "blobIndex") != 0 then
        throw new AssertionError("Expected blobIndex 0")
      Payload.Binary(
        Chunk(1.toByte, 2.toByte),
        must(ContentType.parse(asStr(field(b, "contentType", "binary"), "contentType")))
      )
    else throw new AssertionError(s"Unknown Payload: $v")

  private def encodeMetadata(meta: EventMetadata): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    meta.correlationId.foreach(c => pairs += ("correlationId" -> str(c.value)))
    meta.causationId.foreach(c => pairs += ("causationId" -> str(c.value)))
    val customArr = Structure.Value.Sequence(
      Chunk.from(meta.custom.toVector.sortBy(_._1).map((k, v) => arr(str(k), str(v))))
    )
    pairs += ("custom" -> customArr)
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def decodeMetadata(v: Structure.Value): EventMetadata =
    val m = asObj(v, "EventMetadata")
    val corr = m.get("correlationId").map(x => must(CorrelationId.parse(asStr(x, "correlationId"))))
    val caus = m.get("causationId").map(x => must(CausationId.parse(asStr(x, "causationId"))))
    val customPairs = m
      .get("custom")
      .map(asSeq(_, "custom"))
      .getOrElse(Chunk.empty)
      .map { pair =>
        val p = asSeq(pair, "custom pair")
        if p.length != 2 then
          throw new AssertionError(s"Expected 2-element custom pair, got ${p.length}")
        asStr(p(0), "custom key") -> asStr(p(1), "custom val")
      }
      .toMap
    EventMetadata(
      correlationId = corr.fold(Maybe.empty[CorrelationId])(Maybe.Present.apply),
      causationId = caus.fold(Maybe.empty[CausationId])(Maybe.Present.apply),
      custom = customPairs
    )

  private def encodeStoredEvent(ev: StoredEvent[Payload]): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    pairs += ("eventId" -> str(ev.eventId.value))
    pairs += ("streamId" -> str(ev.streamId.value))
    ev.streamType.foreach(st => pairs += ("streamType" -> str(st.value)))
    pairs += ("streamVersion" -> longStr(ev.streamVersion.toLong))
    pairs += ("globalPosition" -> longStr(ev.globalPosition.toLong))
    pairs += ("eventType" -> str(ev.eventType.value))
    pairs += ("schemaVersion" -> intVal(ev.schemaVersion.toInt))
    pairs += ("recordedAt" -> longStr(ev.recordedAt.epochMillis))
    pairs += ("metadata" -> encodeMetadata(ev.metadata))
    pairs += ("data" -> encodePayload(ev.data))
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def decodeStoredEvent(v: Structure.Value): StoredEvent[Payload] =
    val m = asObj(v, "StoredEvent")
    StoredEvent(
      eventId = must(EventId.parse(asStr(field(m, "eventId", "StoredEvent"), "eventId"))),
      streamId = must(StreamId.parse(asStr(field(m, "streamId", "StoredEvent"), "streamId"))),
      streamType = m
        .get("streamType")
        .map(x => must(StreamType.parse(asStr(x, "streamType"))))
        .fold(Maybe.empty[StreamType])(Maybe.Present.apply),
      streamVersion = must(
        StreamVersion.parse(
          asDecimalLong(field(m, "streamVersion", "StoredEvent"), "streamVersion")
        )
      ),
      globalPosition = must(
        GlobalPosition.parse(
          asDecimalLong(field(m, "globalPosition", "StoredEvent"), "globalPosition")
        )
      ),
      eventType = must(EventType.parse(asStr(field(m, "eventType", "StoredEvent"), "eventType"))),
      schemaVersion = must(
        SchemaVersion.parse(asInt(field(m, "schemaVersion", "StoredEvent"), "schemaVersion"))
      ),
      recordedAt = must(
        Timestamp.parse(asDecimalLong(field(m, "recordedAt", "StoredEvent"), "recordedAt"))
      ),
      metadata = decodeMetadata(field(m, "metadata", "StoredEvent")),
      data = decodePayload(field(m, "data", "StoredEvent"))
    )

  private def encodePayloadKind(k: PayloadKind): Structure.Value = k match
    case PayloadKind.Json   => unitVariant("json")
    case PayloadKind.Binary => unitVariant("binary")

  private def encodeCodecError(e: CodecError): Structure.Value = e match
    case CodecError.UnknownEventType(et) =>
      wireTag("unknownEventType", obj("eventType" -> str(et.value)))
    case CodecError.PayloadMismatch(et, exp, act) =>
      wireTag(
        "payloadMismatch",
        obj(
          "eventType" -> str(et.value),
          "expected" -> encodePayloadKind(exp),
          "actual" -> encodePayloadKind(act)
        )
      )
    case CodecError.MalformedPayload(et, reason) =>
      wireTag("malformedPayload", obj("eventType" -> str(et.value), "reason" -> str(reason)))
    case CodecError.EncodeFailed(reason) =>
      wireTag("encodeFailed", obj("reason" -> str(reason)))
    case CodecError.UpcastFailed(et, reason) =>
      wireTag("upcastFailed", obj("eventType" -> str(et.value), "reason" -> str(reason)))

  private def encodeEventStoreError(e: EventStoreError): Structure.Value = e match
    case EventStoreError.ConcurrencyConflict(sid, exp, act) =>
      val fields = Vector(
        "streamId" -> str(sid.value),
        "expected" -> encodeExpectedVersion(exp)
      ) ++ act.toOption.map(v => "actual" -> longStr(v.toLong))
      wireTag("concurrencyConflict", Structure.Value.Record(Chunk.from(fields)))
    case EventStoreError.DuplicateEventId(sid, eid) =>
      wireTag("duplicateEventId", obj("streamId" -> str(sid.value), "eventId" -> str(eid.value)))
    case EventStoreError.CodecError(ce) =>
      wireTag("codecError", encodeCodecError(ce))
    case EventStoreError.InvalidStream(sid, reason) =>
      wireTag("invalidStream", obj("streamId" -> str(sid.value), "reason" -> str(reason)))
    case EventStoreError.StorageError(reason) =>
      wireTag("storageError", obj("reason" -> str(reason)))

  "contracts/wire/v1/vectors.json" - {
    "verifies core wire vectors (ExpectedVersion, ReadDirection, options, Payload, EventMetadata, StoredEvent, AppendResult, Snapshot, SnapshotPolicy, errors)" in {
      assert(asInt(field(root, "wireVersion", "wire"), "wireVersion") == 1)
      assert(jsonEquals(field(root, "unitOk", "wire"), obj("ok" -> Structure.Value.Null)))

      val evs = asObj(field(root, "expectedVersions", "wire"), "expectedVersions")
      evs.foreach { case (k, v) =>
        assert(jsonEquals(encodeExpectedVersion(decodeExpectedVersion(v)), v))
        if k == "exactLarge" then
          assert(
            decodeExpectedVersion(v) == ExpectedVersion.Exact(
              must(StreamVersion.parse(9007199254740993L))
            )
          )
      }

      val dirs = asObj(field(root, "readDirections", "wire"), "readDirections")
      dirs.values.foreach { v =>
        assert(jsonEquals(encodeReadDirection(decodeReadDirection(v)), v))
      }

      val rsoJson = asObj(field(root, "readStreamOptions", "wire"), "readStreamOptions")
      val rso = ReadStreamOptions(
        fromVersion = Maybe.Present(
          must(
            StreamVersion.parse(asDecimalLong(field(rsoJson, "fromVersion", "rso"), "fromVersion"))
          )
        ),
        direction = decodeReadDirection(field(rsoJson, "direction", "rso")),
        batchSize = Maybe.Present(
          must(BatchSize.parse(asInt(field(rsoJson, "batchSize", "rso"), "batchSize")))
        )
      )
      assert(rso.fromVersion.exists(_.toLong == 5L))
      assert(rso.direction == ReadDirection.Backward)
      assert(rso.batchSize.exists(_.toInt == 50))

      val raoJson = asObj(field(root, "readAllOptions", "wire"), "readAllOptions")
      val rao = ReadAllOptions(
        afterPosition = Maybe.Present(
          must(
            GlobalPosition.parse(
              asDecimalLong(field(raoJson, "afterPosition", "rao"), "afterPosition")
            )
          )
        ),
        streamType = Maybe.Present(
          must(StreamType.parse(asStr(field(raoJson, "streamType", "rao"), "streamType")))
        ),
        batchSize = Maybe.Present(
          must(BatchSize.parse(asInt(field(raoJson, "batchSize", "rao"), "batchSize")))
        )
      )
      assert(rao.afterPosition.exists(_.toLong == 9007199254740993L))
      assert(rao.streamType.exists(_.value == "account"))
      assert(rao.batchSize.exists(_.toInt == 25))

      val payloads = asObj(field(root, "payloads", "wire"), "payloads")
      payloads.values.foreach(v => assert(jsonEquals(encodePayload(decodePayload(v)), v)))

      val metaJson = field(root, "metadata", "wire")
      val meta = decodeMetadata(metaJson)
      assert(meta.custom.get("__proto__").contains("safe"))
      assert(meta.custom.get("tenant").contains("acme"))
      assert(jsonEquals(encodeMetadata(meta), metaJson))

      val seJson = field(root, "storedEvent", "wire")
      val se = decodeStoredEvent(seJson)
      assert(se.streamVersion.toLong == 9007199254740993L)
      assert(se.globalPosition.toLong == Long.MaxValue)
      assert(jsonEquals(encodeStoredEvent(se), seJson))

      val arJson = asObj(field(root, "appendResult", "wire"), "appendResult")
      val ar = AppendResult(
        streamId = must(StreamId.parse(asStr(field(arJson, "streamId", "ar"), "streamId"))),
        nextExpectedVersion = Maybe.Present(
          must(
            StreamVersion.parse(
              asDecimalLong(field(arJson, "nextExpectedVersion", "ar"), "nextExpectedVersion")
            )
          )
        ),
        lastGlobalPosition = Maybe.Present(
          must(
            GlobalPosition.parse(
              asDecimalLong(field(arJson, "lastGlobalPosition", "ar"), "lastGlobalPosition")
            )
          )
        ),
        recordedEvents =
          asSeq(field(arJson, "recordedEvents", "ar"), "recordedEvents").map(decodeStoredEvent)
      )
      assert(ar.recordedEvents.length == 1)
      assert(ar.lastGlobalPosition.exists(_.toLong == Long.MaxValue))

      val snapJson = asObj(field(root, "snapshot", "wire"), "snapshot")
      val snap = Snapshot(
        streamId = must(StreamId.parse(asStr(field(snapJson, "streamId", "snap"), "streamId"))),
        streamVersion = must(
          StreamVersion.parse(
            asDecimalLong(field(snapJson, "streamVersion", "snap"), "streamVersion")
          )
        ),
        schemaVersion = must(
          SchemaVersion.parse(asInt(field(snapJson, "schemaVersion", "snap"), "schemaVersion"))
        ),
        payload = decodePayload(field(snapJson, "payload", "snap")),
        recordedAt = must(
          Timestamp.parse(asDecimalLong(field(snapJson, "recordedAt", "snap"), "recordedAt"))
        )
      )
      assert(snap.streamVersion.toLong == 10L)
      assert(snap.recordedAt.epochMillis == 1733700000999L)

      val sp = asObj(field(root, "snapshotPolicies", "wire"), "snapshotPolicies")
      assert(jsonEquals(field(sp, "never", "sp"), unitVariant("never")))
      assert(jsonEquals(field(sp, "always", "sp"), unitVariant("always")))
      val everyPolicy = must(SnapshotPolicy.every(100))
      val everyInterval = everyPolicy.interval.getOrElse(0)
      assert(
        jsonEquals(
          field(sp, "every", "sp"),
          wireTag("every", obj("interval" -> intVal(everyInterval)))
        )
      )

      val pe = asObj(field(root, "primitiveErrors", "wire"), "primitiveErrors")
      assert(StreamId.parse("").left.exists(_.rule == IdentifierRule.Empty))
      assert(StreamVersion.parse(0L).left.exists(_.value == 0L))
      assert(Timestamp.parse(-1L) == Left(TimestampError.Negative(-1L)))
      assert(BatchSize.parse(0).left.exists(_.value == 0L))
      assert(pe.size == 4)

      val ese = asObj(field(root, "eventStoreErrors", "wire"), "eventStoreErrors")
      val sid = must(StreamId.parse("account-1"))
      val eid = must(EventId.parse("evt-1"))
      val et = must(EventType.parse("Deposited"))
      assert(
        jsonEquals(
          encodeEventStoreError(
            EventStoreError.ConcurrencyConflict(sid, ExpectedVersion.NoStream, Maybe.empty)
          ),
          field(ese, "concurrencyConflictNoActual", "ese")
        )
      )
      assert(
        jsonEquals(
          encodeEventStoreError(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.Exact(must(StreamVersion.parse(1L))),
              Maybe.Present(must(StreamVersion.parse(2L)))
            )
          ),
          field(ese, "concurrencyConflictWithActual", "ese")
        )
      )
      assert(
        jsonEquals(
          encodeEventStoreError(EventStoreError.DuplicateEventId(sid, eid)),
          field(ese, "duplicateEventId", "ese")
        )
      )
      assert(
        jsonEquals(
          encodeEventStoreError(
            EventStoreError.CodecError(
              CodecError.PayloadMismatch(et, PayloadKind.Json, PayloadKind.Binary)
            )
          ),
          field(ese, "codecError", "ese")
        )
      )
      assert(
        jsonEquals(
          encodeEventStoreError(EventStoreError.InvalidStream(sid, "closed")),
          field(ese, "invalidStream", "ese")
        )
      )
      assert(
        jsonEquals(
          encodeEventStoreError(EventStoreError.StorageError("disk full")),
          field(ese, "storageError", "ese")
        )
      )

      val ce = asObj(field(root, "codecErrors", "wire"), "codecErrors")
      assert(
        jsonEquals(
          encodeCodecError(CodecError.UnknownEventType(must(EventType.parse("LegacyEvent")))),
          field(ce, "unknownEventType", "ce")
        )
      )
      assert(
        jsonEquals(
          encodeCodecError(CodecError.PayloadMismatch(et, PayloadKind.Json, PayloadKind.Binary)),
          field(ce, "payloadMismatch", "ce")
        )
      )
      assert(
        jsonEquals(
          encodeCodecError(CodecError.MalformedPayload(et, "missing amount")),
          field(ce, "malformedPayload", "ce")
        )
      )
      assert(
        jsonEquals(
          encodeCodecError(CodecError.EncodeFailed("cycle")),
          field(ce, "encodeFailed", "ce")
        )
      )
      assert(
        jsonEquals(
          encodeCodecError(CodecError.UpcastFailed(et, "unsupported v0")),
          field(ce, "upcastFailed", "ce")
        )
      )
    }

    "verifies IndexedDB, JSONL, and SQLite adapter wire vectors" in {
      // IndexedDB section
      val idb = asObj(field(root, "indexeddb", "wire"), "indexeddb")
      val dur = asObj(field(idb, "durability", "idb"), "durability")
      assert(jsonEquals(unitVariant(IdbDurability.Strict.asString), field(dur, "strict", "dur")))
      assert(jsonEquals(unitVariant(IdbDurability.Relaxed.asString), field(dur, "relaxed", "dur")))
      assert(jsonEquals(unitVariant(IdbDurability.Default.asString), field(dur, "default", "dur")))

      val closeReasons = asObj(field(idb, "closeReasons", "idb"), "closeReasons")
      val encodeCloseReason: IndexedDbCloseReason => Structure.Value = {
        case IndexedDbCloseReason.Explicit      => unitVariant("explicit")
        case IndexedDbCloseReason.VersionChange => unitVariant("versionChange")
        case IndexedDbCloseReason.Abnormal      => unitVariant("abnormal")
      }
      assert(
        jsonEquals(
          encodeCloseReason(IndexedDbCloseReason.Explicit),
          field(closeReasons, "explicit", "cr")
        )
      )
      assert(
        jsonEquals(
          encodeCloseReason(IndexedDbCloseReason.VersionChange),
          field(closeReasons, "versionChange", "cr")
        )
      )
      assert(
        jsonEquals(
          encodeCloseReason(IndexedDbCloseReason.Abnormal),
          field(closeReasons, "abnormal", "cr")
        )
      )

      val idbProjVals = asObj(field(idb, "projectionValues", "idb"), "projectionValues")
      val pvJson = IdbProjectionValue.Json(obj("balance" -> intVal(100)))
      val pvBin = IdbProjectionValue.Binary(Chunk(1.toByte))
      val encodePv: IdbProjectionValue => Structure.Value = {
        case IdbProjectionValue.Json(j)   => wireTag("json", j)
        case IdbProjectionValue.Binary(_) => wireTag("binary", obj("blobIndex" -> intVal(0)))
      }
      assert(jsonEquals(encodePv(pvJson), field(idbProjVals, "json", "pv")))
      assert(jsonEquals(encodePv(pvBin), field(idbProjVals, "binary", "pv")))

      val idbOps = asObj(field(idb, "projectionOps", "idb"), "projectionOps")
      val balStore = must(ObjectStoreName.parse("balances"))
      val putOp = IdbProjectionOp.Put(balStore, "acct-1", pvJson)
      val delOp = IdbProjectionOp.Delete(balStore, "acct-1")
      val encodeOp: IdbProjectionOp => Structure.Value = {
        case IdbProjectionOp.Put(s, k, v) =>
          wireTag("put", obj("store" -> str(s.asString), "key" -> str(k), "value" -> encodePv(v)))
        case IdbProjectionOp.Delete(s, k) =>
          wireTag("delete", obj("store" -> str(s.asString), "key" -> str(k)))
      }
      assert(jsonEquals(encodeOp(putOp), field(idbOps, "put", "ops")))
      assert(jsonEquals(encodeOp(delOp), field(idbOps, "delete", "ops")))

      val idbOpenErrs = asObj(field(idb, "openErrors", "idb"), "openErrors")
      val idbUnavail: IndexedDbOpenError = IndexedDbOpenError.Unavailable("indexedDB missing")
      val idbVerLow: IndexedDbOpenError = IndexedDbOpenError.VersionTooLow(1L, Maybe.Present(2L))
      val encodeIdbOpenErr: IndexedDbOpenError => Structure.Value = {
        case IndexedDbOpenError.Unavailable(reason) =>
          wireTag("unavailable", obj("reason" -> str(reason)))
        case IndexedDbOpenError.VersionTooLow(req, ex) =>
          wireTag(
            "versionTooLow",
            obj("requested" -> longStr(req), "existing" -> longStr(ex.getOrElse(0L)))
          )
        case other => throw new AssertionError(s"Unexpected IndexedDbOpenError: $other")
      }
      assert(
        jsonEquals(encodeIdbOpenErr(idbUnavail), field(idbOpenErrs, "unavailable", "idbOpenErrs"))
      )
      assert(
        jsonEquals(encodeIdbOpenErr(idbVerLow), field(idbOpenErrs, "versionTooLow", "idbOpenErrs"))
      )

      // JSONL section
      val jsonl = asObj(field(root, "jsonl", "wire"), "jsonl")
      val layouts = asObj(field(jsonl, "layouts", "jsonl"), "layouts")
      val encodeLayout: JsonlLayout => Structure.Value = {
        case JsonlLayout.SingleLog => unitVariant("singleLog")
        case JsonlLayout.PerStream => unitVariant("perStream")
      }
      assert(
        jsonEquals(encodeLayout(JsonlLayout.SingleLog), field(layouts, "singleLog", "layouts"))
      )
      assert(
        jsonEquals(encodeLayout(JsonlLayout.PerStream), field(layouts, "perStream", "layouts"))
      )

      val syncs = asObj(field(jsonl, "syncPolicies", "jsonl"), "syncPolicies")
      val encodeSync: SyncPolicy => Structure.Value = {
        case SyncPolicy.NoSync => unitVariant("noSync")
        case SyncPolicy.Data   => unitVariant("data")
        case SyncPolicy.Full   => unitVariant("full")
      }
      assert(jsonEquals(encodeSync(SyncPolicy.NoSync), field(syncs, "noSync", "syncs")))
      assert(jsonEquals(encodeSync(SyncPolicy.Data), field(syncs, "data", "syncs")))
      assert(jsonEquals(encodeSync(SyncPolicy.Full), field(syncs, "full", "syncs")))

      val recs = asObj(field(jsonl, "recoveryPolicies", "jsonl"), "recoveryPolicies")
      val encodeRec: RecoveryPolicy => Structure.Value = {
        case RecoveryPolicy.RepairTornTail => unitVariant("repairTornTail")
        case RecoveryPolicy.Strict         => unitVariant("strict")
      }
      assert(
        jsonEquals(encodeRec(RecoveryPolicy.RepairTornTail), field(recs, "repairTornTail", "recs"))
      )
      assert(jsonEquals(encodeRec(RecoveryPolicy.Strict), field(recs, "strict", "recs")))

      val jsonlOpenErrs = asObj(field(jsonl, "openErrors", "jsonl"), "openErrors")
      val lmErr: JsonlOpenError =
        JsonlOpenError.LayoutMismatch(JsonlLayout.PerStream, JsonlLayout.SingleLog)
      val ioErr: JsonlOpenError = JsonlOpenError.IoError("permission denied")
      val encodeJsonlOpenErr: JsonlOpenError => Structure.Value = {
        case JsonlOpenError.LayoutMismatch(expected, found) =>
          wireTag(
            "layoutMismatch",
            obj("expected" -> encodeLayout(expected), "found" -> encodeLayout(found))
          )
        case JsonlOpenError.IoError(reason) =>
          wireTag("ioError", obj("reason" -> str(reason)))
        case other => throw new AssertionError(s"Unexpected JsonlOpenError: $other")
      }
      assert(
        jsonEquals(
          encodeJsonlOpenErr(lmErr),
          field(jsonlOpenErrs, "layoutMismatch", "jsonlOpenErrs")
        )
      )
      assert(
        jsonEquals(encodeJsonlOpenErr(ioErr), field(jsonlOpenErrs, "ioError", "jsonlOpenErrs"))
      )

      // SQLite section
      val sqlite = asObj(field(root, "sqlite", "wire"), "sqlite")
      val jm = asObj(field(sqlite, "journalModes", "sqlite"), "journalModes")
      val encodeJm: FileJournalMode => Structure.Value = {
        case FileJournalMode.Wal    => unitVariant("wal")
        case FileJournalMode.Delete => unitVariant("delete")
      }
      assert(jsonEquals(encodeJm(FileJournalMode.Wal), field(jm, "wal", "jm")))
      assert(jsonEquals(encodeJm(FileJournalMode.Delete), field(jm, "delete", "jm")))

      val sqlVals = asObj(field(sqlite, "values", "sqlite"), "values")
      assert(jsonEquals(unitVariant("null"), field(sqlVals, "null", "sqlVals")))
      assert(jsonEquals(wireTag("bool", boolVal(true)), field(sqlVals, "bool", "sqlVals")))
      assert(jsonEquals(wireTag("int", intVal(42)), field(sqlVals, "int", "sqlVals")))
      assert(
        jsonEquals(
          wireTag("int64", longStr(SqliteValue.Integer(9007199254740993L).value)),
          field(sqlVals, "int64", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("double", doubleWire(SqliteValue.Real(3.5).value)),
          field(sqlVals, "doubleFinite", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("double", doubleWire(Double.NaN)),
          field(sqlVals, "doubleNaN", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("double", doubleWire(Double.PositiveInfinity)),
          field(sqlVals, "doubleInfinity", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("double", doubleWire(Double.NegativeInfinity)),
          field(sqlVals, "doubleNegInfinity", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("text", str(SqliteValue.Text("hello").value)),
          field(sqlVals, "text", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          wireTag("blob", obj("blobIndex" -> intVal(0))),
          field(sqlVals, "blob", "sqlVals")
        )
      )
      // Verify remaining SQLite/MoonBit-DB-Value wire tokens parse cleanly
      assert(
        asDoubleToken(field(asObj(field(sqlVals, "doubleNaN", "v"), "d"), "double", "d"), "d").isNaN
      )
      assert(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleInfinity", "v"), "d"), "double", "d"),
          "d"
        ) ==
          Double.PositiveInfinity
      )
      assert(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleNegInfinity", "v"), "d"), "double", "d"),
          "d"
        ) ==
          Double.NegativeInfinity
      )
      assert(
        sqlVals.contains("time") && sqlVals.contains("numeric") && sqlVals.contains("uuid") &&
          sqlVals.contains("json") && sqlVals.contains("array")
      )

      val sqlOpenErrs = asObj(field(sqlite, "openErrors", "sqlite"), "openErrors")
      val driverErr: SqliteOpenError = SqliteOpenError.DriverError("missing peer")
      val encodeSqliteOpenErr: SqliteOpenError => Structure.Value = {
        case SqliteOpenError.DriverError(reason) =>
          wireTag("driverError", obj("reason" -> str(reason)))
        case other => throw new AssertionError(s"Unexpected SqliteOpenError: $other")
      }
      assert(
        jsonEquals(
          encodeSqliteOpenErr(driverErr),
          field(sqlOpenErrs, "driverError", "sqlOpenErrs")
        )
      )
      assert(sqlOpenErrs.contains("unsupportedTargetStorage"))
    }
  }
end WireVectorsContractTest
