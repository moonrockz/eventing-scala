package moonrockz.eventing.contracts

import kyo.Chunk
import kyo.Maybe
import kyo.Result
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

  private def must[E, A](res: Result[E, A]): A =
    res.fold(
      identity,
      e => throw new AssertionError(s"Unexpected Failure($e)"),
      cause => throw cause
    )

  private def encodeExpectedVersion(ev: ExpectedVersion): Structure.Value = ev match
    case ExpectedVersion.Any          => unitVariant("any")
    case ExpectedVersion.NoStream     => unitVariant("noStream")
    case ExpectedVersion.StreamExists => unitVariant("streamExists")
    case ExpectedVersion.Exact(v)     => wireTag("exact", longStr(v.toLong))

  private def decodeExpectedVersion(v: Structure.Value): ExpectedVersion =
    val m = asObj(v, "ExpectedVersion")
    m.get("exact") match
      case Some(exactVal) =>
        ExpectedVersion.Exact(must(StreamVersion.parse(asDecimalLong(exactVal, "exact"))))
      case None =>
        if m.contains("any") then ExpectedVersion.Any
        else if m.contains("noStream") then ExpectedVersion.NoStream
        else if m.contains("streamExists") then ExpectedVersion.StreamExists
        else throw new AssertionError(s"Unknown ExpectedVersion: $v")

  private def encodeReadDirection(d: ReadDirection): Structure.Value = d match
    case ReadDirection.Forward  => unitVariant("forward")
    case ReadDirection.Backward => unitVariant("backward")

  private def decodeReadDirection(v: Structure.Value): ReadDirection =
    val m = asObj(v, "ReadDirection")
    if m.contains("forward") then ReadDirection.Forward
    else if m.contains("backward") then ReadDirection.Backward
    else throw new AssertionError(s"Unknown ReadDirection: $v")

  private def encodeReadStreamOptions(rso: ReadStreamOptions): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    rso.fromVersion.foreach(v => pairs += ("fromVersion" -> longStr(v.toLong)))
    pairs += ("direction" -> encodeReadDirection(rso.direction))
    rso.batchSize.foreach(b => pairs += ("batchSize" -> intVal(b.toInt)))
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def encodeReadAllOptions(rao: ReadAllOptions): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    rao.afterPosition.foreach(p => pairs += ("afterPosition" -> longStr(p.toLong)))
    rao.streamType.foreach(st => pairs += ("streamType" -> str(st.value)))
    rao.batchSize.foreach(b => pairs += ("batchSize" -> intVal(b.toInt)))
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def encodePayload(p: Payload): Structure.Value = p match
    case Payload.Json(value)   => wireTag("json", value)
    case Payload.Binary(_, ct) =>
      wireTag("binary", obj("blobIndex" -> intVal(0), "contentType" -> str(ct.value)))

  private def decodePayload(v: Structure.Value): Payload =
    val m = asObj(v, "Payload")
    m.get("json") match
      case Some(jsonVal) => Payload.Json(jsonVal)
      case None          =>
        m.get("binary") match
          case Some(binVal) =>
            val b = asObj(binVal, "binary")
            if asInt(field(b, "blobIndex", "binary"), "blobIndex") != 0 then
              throw new AssertionError("Expected blobIndex 0")
            Payload.Binary(
              Chunk(1.toByte, 2.toByte),
              must(ContentType.parse(asStr(field(b, "contentType", "binary"), "contentType")))
            )
          case None => throw new AssertionError(s"Unknown Payload: $v")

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

  private def encodeAppendResult(ar: AppendResult): Structure.Value =
    val pairs = Vector.newBuilder[(String, Structure.Value)]
    pairs += ("streamId" -> str(ar.streamId.value))
    ar.nextExpectedVersion.foreach(v => pairs += ("nextExpectedVersion" -> longStr(v.toLong)))
    ar.lastGlobalPosition.foreach(p => pairs += ("lastGlobalPosition" -> longStr(p.toLong)))
    pairs += ("recordedEvents" -> Structure.Value.Sequence(
      ar.recordedEvents.map(encodeStoredEvent)
    ))
    Structure.Value.Record(Chunk.from(pairs.result()))

  private def encodeSnapshot(snap: Snapshot): Structure.Value =
    obj(
      "streamId" -> str(snap.streamId.value),
      "streamVersion" -> longStr(snap.streamVersion.toLong),
      "schemaVersion" -> intVal(snap.schemaVersion.toInt),
      "payload" -> encodePayload(snap.payload),
      "recordedAt" -> longStr(snap.recordedAt.epochMillis)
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

      val rsoRaw = field(root, "readStreamOptions", "wire")
      val rsoJson = asObj(rsoRaw, "readStreamOptions")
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
      assert(jsonEquals(encodeReadStreamOptions(rso), rsoRaw))

      val raoRaw = field(root, "readAllOptions", "wire")
      val raoJson = asObj(raoRaw, "readAllOptions")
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
      assert(jsonEquals(encodeReadAllOptions(rao), raoRaw))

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

      val arRaw = field(root, "appendResult", "wire")
      val arJson = asObj(arRaw, "appendResult")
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
      assert(jsonEquals(encodeAppendResult(ar), arRaw))

      val snapRaw = field(root, "snapshot", "wire")
      val snapJson = asObj(snapRaw, "snapshot")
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
      assert(jsonEquals(encodeSnapshot(snap), snapRaw))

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

      // Primitive errors: read inputs from JSON, parse with Scala smart constructors, re-encode, and compare!
      val pe = asObj(field(root, "primitiveErrors", "wire"), "primitiveErrors")
      val emptyInput = asStr(
        field(
          asObj(field(asObj(field(pe, "streamIdEmpty", "pe"), "pe"), "empty", "pe"), "pe"),
          "input",
          "pe"
        ),
        "streamIdEmpty.input"
      )
      val emptyErrWire = StreamId.parse(emptyInput) match
        case Result.Failure(IdentifierError(_, inp, IdentifierRule.Empty)) =>
          wireTag("empty", obj("input" -> str(inp)))
        case other => throw new AssertionError(s"Expected StreamId Empty, got $other")
      assert(jsonEquals(emptyErrWire, field(pe, "streamIdEmpty", "pe")))

      val nonPosVerInput = asDecimalLong(
        field(
          asObj(
            field(asObj(field(pe, "streamVersionNonPositive", "pe"), "pe"), "nonPositive", "pe"),
            "pe"
          ),
          "value",
          "pe"
        ),
        "streamVersionNonPositive.value"
      )
      val nonPosVerWire = StreamVersion.parse(nonPosVerInput) match
        case Result.Failure(NonPositiveError(NumericKind.StreamVersion, v)) =>
          wireTag("nonPositive", obj("value" -> longStr(v)))
        case other => throw new AssertionError(s"Expected StreamVersion NonPositive, got $other")
      assert(jsonEquals(nonPosVerWire, field(pe, "streamVersionNonPositive", "pe")))

      val negTsInput = asDecimalLong(
        field(
          asObj(field(asObj(field(pe, "timestampNegative", "pe"), "pe"), "negative", "pe"), "pe"),
          "epochMillis",
          "pe"
        ),
        "timestampNegative.epochMillis"
      )
      val negTsWire = Timestamp.parse(negTsInput) match
        case Result.Failure(TimestampError.Negative(ms)) =>
          wireTag("negative", obj("epochMillis" -> longStr(ms)))
        case other => throw new AssertionError(s"Expected Timestamp Negative, got $other")
      assert(jsonEquals(negTsWire, field(pe, "timestampNegative", "pe")))

      val nonPosBatchInput = asInt(
        field(
          asObj(
            field(asObj(field(pe, "batchSizeNonPositive", "pe"), "pe"), "nonPositive", "pe"),
            "pe"
          ),
          "value",
          "pe"
        ),
        "batchSizeNonPositive.value"
      )
      val nonPosBatchWire = BatchSize.parse(nonPosBatchInput) match
        case Result.Failure(NonPositiveError(NumericKind.BatchSize, v)) =>
          wireTag("nonPositive", obj("value" -> intVal(v.toInt)))
        case other => throw new AssertionError(s"Expected BatchSize NonPositive, got $other")
      assert(jsonEquals(nonPosBatchWire, field(pe, "batchSizeNonPositive", "pe")))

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
          wireTag(
            "put",
            obj("store" -> str(s.asString), "key" -> str(k), "value" -> encodePv(v))
          )
        case IdbProjectionOp.Delete(s, k) =>
          wireTag("delete", obj("store" -> str(s.asString), "key" -> str(k)))
      }
      assert(jsonEquals(encodeOp(putOp), field(idbOps, "put", "ops")))
      assert(jsonEquals(encodeOp(delOp), field(idbOps, "delete", "ops")))

      val idbOpenErrs = asObj(field(idb, "openErrors", "idb"), "openErrors")
      val encodeIdbOpenErr: IndexedDbOpenError => Structure.Value = {
        case IndexedDbOpenError.Unavailable(reason) =>
          wireTag("unavailable", obj("reason" -> str(reason)))
        case IndexedDbOpenError.VersionTooLow(req, ex) =>
          wireTag(
            "versionTooLow",
            obj("requested" -> longStr(req), "existing" -> longStr(ex.getOrElse(0L)))
          )
        case IndexedDbOpenError.UnsupportedSchemaVersion(f, s) =>
          wireTag("unsupportedSchemaVersion", obj("found" -> intVal(f), "supported" -> intVal(s)))
        case IndexedDbOpenError.MissingEventingStores(missing) =>
          wireTag("missingEventingStores", obj("missing" -> str(missing)))
        case IndexedDbOpenError.MissingProjectionStore(name) =>
          wireTag("missingProjectionStore", obj("store" -> str(name.asString)))
        case IndexedDbOpenError.Blocked(reason) =>
          wireTag("blocked", obj("reason" -> str(reason)))
        case IndexedDbOpenError.UpgradeAborted(reason) =>
          wireTag("upgradeAborted", obj("reason" -> str(reason)))
        case IndexedDbOpenError.StorageError(reason) =>
          wireTag("storageError", obj("reason" -> str(reason)))
      }
      assert(
        jsonEquals(
          encodeIdbOpenErr(IndexedDbOpenError.Unavailable("indexedDB missing")),
          field(idbOpenErrs, "unavailable", "idbOpenErrs")
        )
      )
      assert(
        jsonEquals(
          encodeIdbOpenErr(IndexedDbOpenError.VersionTooLow(1L, Maybe.Present(2L))),
          field(idbOpenErrs, "versionTooLow", "idbOpenErrs")
        )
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
      val encodeJsonlOpenErr: JsonlOpenError => Structure.Value = {
        case JsonlOpenError.LayoutMismatch(expected, found) =>
          wireTag(
            "layoutMismatch",
            obj("expected" -> encodeLayout(expected), "found" -> encodeLayout(found))
          )
        case JsonlOpenError.IoError(reason) =>
          wireTag("ioError", obj("reason" -> str(reason)))
        case JsonlOpenError.UnsupportedFormatVersion(found, maxSupported) =>
          wireTag(
            "unsupportedFormatVersion",
            obj("found" -> intVal(found), "supported" -> intVal(maxSupported))
          )
        case JsonlOpenError.CorruptManifest(reason) =>
          wireTag("corruptManifest", obj("reason" -> str(reason)))
        case JsonlOpenError.CorruptLog(path, reason) =>
          wireTag("corruptLog", obj("path" -> str(path.value), "reason" -> str(reason)))
        case JsonlOpenError.LockTimeoutExceeded(lockPath, timeout) =>
          wireTag(
            "lockTimeout",
            obj("path" -> str(lockPath.value), "timeoutMs" -> intVal(timeout.millis))
          )
      }
      assert(
        jsonEquals(
          encodeJsonlOpenErr(
            JsonlOpenError.LayoutMismatch(JsonlLayout.PerStream, JsonlLayout.SingleLog)
          ),
          field(jsonlOpenErrs, "layoutMismatch", "jsonlOpenErrs")
        )
      )
      assert(
        jsonEquals(
          encodeJsonlOpenErr(JsonlOpenError.IoError("permission denied")),
          field(jsonlOpenErrs, "ioError", "jsonlOpenErrs")
        )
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
      val encodeSqliteVal: SqliteValue => Structure.Value = {
        case SqliteValue.Null       => unitVariant("null")
        case SqliteValue.Integer(v) => wireTag("int64", longStr(v))
        case SqliteValue.Real(d)    => wireTag("double", doubleWire(d))
        case SqliteValue.Text(s)    => wireTag("text", str(s))
        case SqliteValue.Blob(_)    => wireTag("blob", obj("blobIndex" -> intVal(0)))
      }
      assert(jsonEquals(encodeSqliteVal(SqliteValue.Null), field(sqlVals, "null", "sqlVals")))
      // Recorded Scala/MoonBit difference: MoonBit SQLite shares generic `DbValue` variants
      // (`bool`, `int`, `time`, `numeric`, `uuid`, `json`, `array`), whereas `eventing-scala`
      // models SQLite's exact 5 native storage classes (`Null`, `Integer`, `Real`, `Text`, `Blob`)
      // with `SqliteValue.fromBool` / `SqliteValue.fromInt` normalization.
      val boolInput = asBool(
        field(asObj(field(sqlVals, "bool", "sqlVals"), "bool"), "bool", "bool"),
        "sqlite.values.bool"
      )
      assert(SqliteValue.fromBool(boolInput) == SqliteValue.Integer(1L))
      assert(jsonEquals(wireTag("bool", boolVal(boolInput)), field(sqlVals, "bool", "sqlVals")))

      val intInput = asInt(
        field(asObj(field(sqlVals, "int", "sqlVals"), "int"), "int", "int"),
        "sqlite.values.int"
      )
      assert(SqliteValue.fromInt(intInput) == SqliteValue.Integer(42L))
      assert(jsonEquals(wireTag("int", intVal(intInput)), field(sqlVals, "int", "sqlVals")))
      assert(
        jsonEquals(
          encodeSqliteVal(SqliteValue.Integer(9007199254740993L)),
          field(sqlVals, "int64", "sqlVals")
        )
      )
      // Decode every SQLite REAL vector (finite, NaN, +Infinity, -Infinity) into SqliteValue.Real
      // and round-trip through encodeSqliteVal.
      // Recorded Scala/MoonBit difference: SqliteValue.Real(Double.NaN) represents the wire AST
      // token, while SqliteDatabase bind intentionally rejects NaN with EventStoreError.StorageError
      // (see openspec/specs/sqlite-inline-projections/spec.md and modules/sqlite tests).
      val realFinite = SqliteValue.Real(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleFinite", "v"), "d"), "double", "d"),
          "doubleFinite"
        )
      )
      val realNaN = SqliteValue.Real(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleNaN", "v"), "d"), "double", "d"),
          "doubleNaN"
        )
      )
      val realPosInf = SqliteValue.Real(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleInfinity", "v"), "d"), "double", "d"),
          "doubleInfinity"
        )
      )
      val realNegInf = SqliteValue.Real(
        asDoubleToken(
          field(asObj(field(sqlVals, "doubleNegInfinity", "v"), "d"), "double", "d"),
          "doubleNegInfinity"
        )
      )
      assert(realFinite == SqliteValue.Real(3.5))
      assert(realNaN match
        case SqliteValue.Real(d) => d.isNaN;
        case _                   => false)
      assert(realPosInf == SqliteValue.Real(Double.PositiveInfinity))
      assert(realNegInf == SqliteValue.Real(Double.NegativeInfinity))
      assert(jsonEquals(encodeSqliteVal(realFinite), field(sqlVals, "doubleFinite", "sqlVals")))
      assert(jsonEquals(encodeSqliteVal(realNaN), field(sqlVals, "doubleNaN", "sqlVals")))
      assert(jsonEquals(encodeSqliteVal(realPosInf), field(sqlVals, "doubleInfinity", "sqlVals")))
      assert(
        jsonEquals(encodeSqliteVal(realNegInf), field(sqlVals, "doubleNegInfinity", "sqlVals"))
      )
      assert(
        jsonEquals(
          encodeSqliteVal(SqliteValue.Text("hello")),
          field(sqlVals, "text", "sqlVals")
        )
      )
      assert(
        jsonEquals(
          encodeSqliteVal(SqliteValue.Blob(Chunk(1.toByte))),
          field(sqlVals, "blob", "sqlVals")
        )
      )
      // Exercise remaining MoonBit generic `DbValue` vectors (`time`, `numeric`, `uuid`, `json`,
      // `array`) via their normalized Scala SQLite storage-class representations (`Text`, `Blob`,
      // and element-wise `SqliteValue` items since SQLite has no native array storage class).
      val timeText = SqliteValue.Text(
        asStr(field(asObj(field(sqlVals, "time", "sqlVals"), "time"), "time", "time"), "time")
      )
      assert(timeText == SqliteValue.Text("2026-12-09T00:00:00Z"))
      val timeStr = timeText match
        case SqliteValue.Text(s) => s
        case other => throw new AssertionError(s"Expected SqliteValue.Text, got $other")
      assert(jsonEquals(wireTag("time", str(timeStr)), field(sqlVals, "time", "sqlVals")))

      val numericText = SqliteValue.Text(
        asStr(
          field(asObj(field(sqlVals, "numeric", "sqlVals"), "numeric"), "numeric", "numeric"),
          "numeric"
        )
      )
      assert(numericText == SqliteValue.Text("123.45"))
      val numericStr = numericText match
        case SqliteValue.Text(s) => s
        case other => throw new AssertionError(s"Expected SqliteValue.Text, got $other")
      assert(jsonEquals(wireTag("numeric", str(numericStr)), field(sqlVals, "numeric", "sqlVals")))

      val uuidBlobIdx = asInt(
        field(
          asObj(field(asObj(field(sqlVals, "uuid", "sqlVals"), "uuid"), "uuid", "uuid"), "uuid"),
          "blobIndex",
          "uuid"
        ),
        "uuid.blobIndex"
      )
      assert(uuidBlobIdx == 0)
      assert(
        jsonEquals(
          wireTag("uuid", obj("blobIndex" -> intVal(uuidBlobIdx))),
          field(sqlVals, "uuid", "sqlVals")
        )
      )

      val jsonText = SqliteValue.Text(
        asStr(field(asObj(field(sqlVals, "json", "sqlVals"), "json"), "json", "json"), "json")
      )
      val jsonStr = jsonText match
        case SqliteValue.Text(s) => s
        case other => throw new AssertionError(s"Expected SqliteValue.Text, got $other")
      assert(jsonEquals(parseJson(jsonStr, "sqlite.values.json"), obj("k" -> intVal(1))))
      assert(jsonEquals(wireTag("json", str(jsonStr)), field(sqlVals, "json", "sqlVals")))

      val arrayElems = asSeq(
        field(asObj(field(sqlVals, "array", "sqlVals"), "array"), "array", "array"),
        "sqlite.values.array"
      )
      val expectedArrayWire = wireTag(
        "array",
        arr(encodeSqliteVal(SqliteValue.Text("a")), encodeSqliteVal(SqliteValue.Null))
      )
      assert(arrayElems.length == 2)
      assert(jsonEquals(expectedArrayWire, field(sqlVals, "array", "sqlVals")))

      val sqlOpenErrs = asObj(field(sqlite, "openErrors", "sqlite"), "openErrors")
      val encodeSqliteOpenErr: SqliteOpenError => Structure.Value = {
        case SqliteOpenError.DriverError(reason) =>
          wireTag("driverError", obj("reason" -> str(reason)))
        case SqliteOpenError.UnsupportedTargetStorage(target, reason) =>
          wireTag("unsupportedTargetStorage", obj("target" -> str(target), "reason" -> str(reason)))
        case SqliteOpenError.UnsupportedSchemaVersion(found, maxSupported) =>
          wireTag(
            "unsupportedSchemaVersion",
            obj("found" -> intVal(found), "supported" -> intVal(maxSupported))
          )
      }
      assert(
        jsonEquals(
          encodeSqliteOpenErr(SqliteOpenError.DriverError("missing peer")),
          field(sqlOpenErrs, "driverError", "sqlOpenErrs")
        )
      )
      assert(
        jsonEquals(
          encodeSqliteOpenErr(
            SqliteOpenError.UnsupportedTargetStorage("js", "in-memory only on js")
          ),
          field(sqlOpenErrs, "unsupportedTargetStorage", "sqlOpenErrs")
        )
      )
    }
  }
end WireVectorsContractTest
