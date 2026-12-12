package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.Chunk
import kyo.Clock
import kyo.Fiber
import kyo.Instant
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Span
import kyo.Structure
import kyo.Sync
import kyo.test.*
import moonrockz.eventing.*

class IdbCoreTest extends Test:

  private val fixedTs: Timestamp =
    Timestamp.parse(1_700_000_000_000L).fold(e => throw new AssertionError(e.toString), identity)
  private val fixedClock: EventClock = EventClock.fixed(fixedTs)

  private def mustDbName(s: String): IndexedDbName =
    IndexedDbName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStoreName(s: String): ObjectStoreName =
    ObjectStoreName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustSchemaVer(v: Long): IndexedDbSchemaVersion =
    IndexedDbSchemaVersion.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustChannel(s: String): BroadcastChannelName =
    BroadcastChannelName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamId(s: String): StreamId =
    StreamId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamType(s: String): StreamType =
    StreamType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventId(s: String): EventId =
    EventId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventType(s: String): EventType =
    EventType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustContentType(s: String): ContentType =
    ContentType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustGlobalPos(v: Long): GlobalPosition =
    GlobalPosition.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamVer(v: Long): StreamVersion =
    StreamVersion.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def sampleEventRecord(
      gp: Long,
      streamId: String,
      streamType: Maybe[String],
      sv: Long,
      eventId: String
  ): IdbEventRecord =
    val ev = StoredEvent[Payload](
      eventId = mustEventId(eventId),
      streamId = mustStreamId(streamId),
      streamType = streamType.map(mustStreamType),
      streamVersion = mustStreamVer(sv),
      globalPosition = mustGlobalPos(gp),
      eventType = mustEventType("Sampled"),
      schemaVersion = SchemaVersion.first,
      recordedAt = fixedTs,
      metadata = EventMetadata.empty,
      data = Payload.Json(Structure.Value.Integer(gp))
    )
    IdbEventRecord.fromStoredEvent(ev).fold(e => throw new AssertionError(e.toString), identity)

  "IndexedDB configuration domain types" - {
    "rejects empty names, control characters, reserved store names, out-of-range versions, and duplicate stores" in {
      assert(IndexedDbName.parse("") == Left(IndexedDbConfigError.EmptyName("database")))
      assert(
        IndexedDbName.parse("bad\u0000name") == Left(
          IndexedDbConfigError.ControlCharacter("database", "bad\u0000name")
        )
      )
      assert(
        IndexedDbName.parse("del\u007fchar") == Left(
          IndexedDbConfigError.ControlCharacter("database", "del\u007fchar")
        )
      )
      assert(
        BroadcastChannelName.parse("") == Left(IndexedDbConfigError.EmptyName("broadcast_channel"))
      )
      assert(
        BroadcastChannelName.parse("ch\n1") == Left(
          IndexedDbConfigError.ControlCharacter("broadcast_channel", "ch\n1")
        )
      )

      IdbSchemaConstants.internalStoreNames.foreach { reserved =>
        assert(
          ObjectStoreName.parse(reserved) == Left(IndexedDbConfigError.ReservedStoreName(reserved))
        )
      }

      assert(
        IndexedDbSchemaVersion.parse(0L) == Left(IndexedDbConfigError.InvalidSchemaVersion(0L))
      )
      assert(
        IndexedDbSchemaVersion.parse(-5L) == Left(IndexedDbConfigError.InvalidSchemaVersion(-5L))
      )
      assert(
        IndexedDbSchemaVersion.parse(9_007_199_254_740_992L) == Left(
          IndexedDbConfigError.InvalidSchemaVersion(9_007_199_254_740_992L)
        )
      )
      assert(IndexedDbSchemaVersion.parse(1L).map(_.toLong) == Right(1L))
      assert(
        IndexedDbSchemaVersion.parse(9_007_199_254_740_991L).map(_.toLong) == Right(
          9_007_199_254_740_991L
        )
      )

      val dup = IndexedDbConfig.parse(
        database = mustDbName("app-db"),
        clock = fixedClock,
        projectionStores = Chunk(
          ProjectionStoreSpec(mustStoreName("account_balances")),
          ProjectionStoreSpec(mustStoreName("account_balances"))
        )
      )
      assert(dup == Left(IndexedDbConfigError.DuplicateStoreName("account_balances")))
    }

    "defaults schema version, durability, projection stores, and broadcast channel" in {
      val cfg = IndexedDbConfig
        .parse(database = mustDbName("ledger-db"), clock = fixedClock)
        .fold(e => throw new AssertionError(e.toString), identity)
      assert(cfg.schemaVersion == IndexedDbSchemaVersion.first)
      assert(cfg.durability == IdbDurability.Strict)
      assert(cfg.durability.asString == "strict")
      assert(IdbDurability.Relaxed.asString == "relaxed")
      assert(IdbDurability.Default.asString == "default")
      assert(cfg.projectionStores.isEmpty)
      assert(cfg.broadcastChannel.isEmpty)
      assert(cfg.clock eq fixedClock)
      val withChan = IndexedDbConfig
        .parse(
          database = mustDbName("ledger-db"),
          clock = fixedClock,
          broadcastChannel = Maybe.Present(mustChannel("events-ch"))
        )
        .fold(e => throw new AssertionError(e.toString), identity)
      assert(withChan.broadcastChannel == Maybe.Present(mustChannel("events-ch")))
    }
  }

  "IdbKeys 8-byte unsigned big-endian encoding" - {
    "preserves exact order across 2^53 boundaries and Long.MaxValue" in {
      val values = Chunk(
        0L,
        1L,
        9_007_199_254_740_991L,
        9_007_199_254_740_992L,
        9_007_199_254_740_993L,
        Long.MaxValue
      )
      val keys = values.map(v =>
        IdbKeys.encodeInt64Key(v).fold(e => throw new AssertionError(e.toString), identity)
      )
      keys.zip(values).foreach { case (k, v) =>
        assert(k.length == 8)
        assert(IdbKeys.decodeInt64Key(k) == Right(v))
      }
      assert(keys(0) == IdbKeys.minInt64Key)
      assert(keys(5) == IdbKeys.maxInt64Key)
      (0 until (keys.length - 1)).foreach { i =>
        assert(IdbKeys.compareKeyBytes(keys(i), keys(i + 1)) < 0)
        assert(IdbKeys.compareKeyBytes(keys(i + 1), keys(i)) > 0)
        assert(IdbKeys.compareKeyBytes(keys(i), keys(i)) == 0)
      }
      assert(IdbKeys.encodeInt64Key(-1L) == Left(IndexedDbCodecError.NegativeKey(-1L)))
      assert(
        IdbKeys.decodeInt64Key(Chunk(1.toByte, 2.toByte)) == Left(
          IndexedDbCodecError.InvalidKeyLength(8, 2)
        )
      )
      val negSign =
        Chunk(0x80.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte)
      assert(IdbKeys.decodeInt64Key(negSign) == Left(IndexedDbCodecError.NegativeKeyBytes))
    }
  }

  "IdbJsonCodec and wire record DTOs" - {
    "round-trips JSON and binary StoredEvent and Snapshot with full metadata and canonicalization" in {
      val meta = EventMetadata(
        correlationId = Maybe.Present(
          CorrelationId.parse("corr-1").fold(e => throw new AssertionError(e.toString), identity)
        ),
        causationId = Maybe.Present(
          CausationId.parse("caus-2").fold(e => throw new AssertionError(e.toString), identity)
        ),
        custom = Map("tenant" -> "acme", "region" -> "us-east")
      )
      val jsonVal = Structure.Value.Record(
        Chunk(
          "big" -> Structure.Value.Integer(9_007_199_254_740_993L),
          "wholeBigNum" -> Structure.Value.BigNum(BigDecimal(1)),
          "fracBigNum" -> Structure.Value.BigNum(BigDecimal("1.25")),
          "precise" -> Structure.Value.BigNum(BigDecimal("0.12345678901234567890123456789")),
          "negZero" -> Structure.Value.Decimal(-0.0)
        )
      )
      val storedJson = StoredEvent[Payload](
        eventId = mustEventId("ev-json-1"),
        streamId = mustStreamId("account-42"),
        streamType = Maybe.Present(mustStreamType("account")),
        streamVersion = mustStreamVer(9_007_199_254_740_993L),
        globalPosition = mustGlobalPos(Long.MaxValue),
        eventType = mustEventType("Deposited"),
        schemaVersion =
          SchemaVersion.parse(3).fold(e => throw new AssertionError(e.toString), identity),
        recordedAt = fixedTs,
        metadata = meta,
        data = Payload.Json(jsonVal)
      )
      val (dto, canonicalEvent) = IdbEventRecord
        .fromStoredEventCanonical(storedJson)
        .fold(e => throw new AssertionError(e.toString), identity)
      val decoded = dto.toStoredEvent.fold(e => throw new AssertionError(e.toString), identity)
      assert(decoded == canonicalEvent)
      decoded.data match
        case Payload.Json(Structure.Value.Record(fields)) =>
          val m = fields.toMap
          assert(m("big") == Structure.Value.Integer(9_007_199_254_740_993L))
          assert(m("wholeBigNum") == Structure.Value.Integer(1L))
          assert(m("fracBigNum") == Structure.Value.Decimal(1.25))
          assert(
            m("precise") == Structure.Value.BigNum(BigDecimal("0.12345678901234567890123456789"))
          )
          m("negZero") match
            case Structure.Value.Decimal(d) =>
              assert(
                java.lang.Double.doubleToRawLongBits(d) == java.lang.Double.doubleToRawLongBits(
                  -0.0
                )
              )
            case other => fail(s"expected Decimal(-0.0), got $other")
        case other => fail(s"expected JSON payload, got $other")

      val rawBytes = Chunk(0x00.toByte, 0x01.toByte, 0x7f.toByte, 0x80.toByte, 0xff.toByte)
      val snap = Snapshot(
        streamId = mustStreamId("account-42"),
        streamVersion = mustStreamVer(9_007_199_254_740_993L),
        schemaVersion = SchemaVersion.first,
        payload = Payload.Binary(rawBytes, mustContentType("application/octet-stream")),
        recordedAt = fixedTs
      )
      val snapDto = IdbSnapshotRecord
        .fromSnapshot(snap)
        .fold(e => throw new AssertionError(e.toString), identity)
      assert(snapDto.toSnapshot(mustStreamId("account-42")) == Right(snap))
    }

    "rejects non-persistable Structure.Value leaves and non-RFC-8259 JSON text" in {
      val invalidValues: Chunk[Structure.Value] = Chunk(
        Structure.Value.Bytes(Span.from(Array[Byte](1, 2))),
        Structure.Value.MapEntries(Chunk.empty),
        Structure.Value.VariantCase("Tag", Structure.Value.Null),
        Structure.Value.Instant(java.time.Instant.EPOCH),
        Structure.Value.Duration(java.time.Duration.ZERO),
        Structure.Value.Decimal(Double.NaN),
        Structure.Value.Decimal(Double.PositiveInfinity),
        Structure.Value.Decimal(Double.NegativeInfinity),
        Structure.Value.BigNum(BigDecimal("1e400")),
        Structure.Value.Str("lone-\uD800-high"),
        Structure.Value.Record(
          Chunk("a" -> Structure.Value.Integer(1L), "a" -> Structure.Value.Integer(2L))
        )
      )
      invalidValues.foreach { v =>
        assert(IdbJsonCodec.encodeCanonicalJson(v).isLeft)
        assert(IdbPayloadDto.fromPayload(Payload.Json(v)).isLeft)
        assert(IdbProjectionValue.Json(v).canonicalize.isLeft)
      }

      val invalidTexts = Chunk(
        "01",
        "+1",
        "1.",
        "{\"x\":1,\"\\u0078\":2}",
        "\"\\q\"",
        "{\"a\":1e999}",
        "1" + "0" * 400,
        "0." + "0" * 400 + "1",
        "10000000000e305",
        "9e308",
        "[1,]",
        "{\"k\":\"\uDC00\"}"
      )
      invalidTexts.foreach { raw =>
        assert(IdbJsonCodec.decodeStrictJson(raw).isLeft)
        assert(IdbPayloadDto.Json(raw).toPayload.isLeft)
      }

      // Depth boundary 512 accepted, 513 rejected
      val ok512 = "[" * IdbJsonCodec.maxJsonDepth + "]" * IdbJsonCodec.maxJsonDepth
      val bad513 = "[" * (IdbJsonCodec.maxJsonDepth + 1) + "]" * (IdbJsonCodec.maxJsonDepth + 1)
      assert(IdbJsonCodec.validateStrictJsonText(ok512).isRight)
      assert(IdbJsonCodec.validateStrictJsonText(bad513).isLeft)
    }

    "validates CommitNotification range and filters untrusted JSON payloads" in {
      val badRange = CommitNotification.parse(
        database = mustDbName("db"),
        streamId = mustStreamId("s-1"),
        firstPosition = mustGlobalPos(10L),
        lastPosition = mustGlobalPos(9L),
        streamVersion = mustStreamVer(2L)
      )
      assert(
        badRange == Left(
          IndexedDbCodecError.InvalidCommitRange(mustGlobalPos(10L), mustGlobalPos(9L))
        )
      )

      val ok = CommitNotification
        .parse(
          database = mustDbName("app-ledger"),
          streamId = mustStreamId("account-1"),
          streamType = Maybe.Present(mustStreamType("account")),
          firstPosition = mustGlobalPos(9_007_199_254_740_992L),
          lastPosition = mustGlobalPos(9_007_199_254_740_995L),
          streamVersion = mustStreamVer(9_007_199_254_740_993L)
        )
        .fold(e => throw new AssertionError(e.toString), identity)
      val wire = ok.toJsonString
      assert(wire.contains("\"database\""))
      assert(wire.contains("\"stream_id\""))
      assert(wire.contains("\"stream_type\""))
      assert(wire.contains("\"first_position\":\"9007199254740992\""))
      assert(wire.contains("\"last_position\":\"9007199254740995\""))
      assert(wire.contains("\"stream_version\":\"9007199254740993\""))
      assert(CommitNotification.parseUntrusted(wire) == Maybe.Present(ok))

      val untrustedBad = Chunk(
        "not-json",
        "[]",
        "{}",
        "{\"database\":\"db\",\"stream_id\":\"s\",\"first_position\":\"10\",\"last_position\":\"9\",\"stream_version\":\"1\"}",
        "{\"database\":\"db\",\"stream_id\":\"s\",\"first_position\":\"01\",\"last_position\":\"2\",\"stream_version\":\"1\"}",
        "{\"database\":\"db\",\"stream_id\":\"s\",\"first_position\":\"99999999999999999999\",\"last_position\":\"99999999999999999999\",\"stream_version\":\"1\"}",
        "{\"database\":\"db\",\"stream_id\":\"s\",\"stream_type\":123,\"first_position\":\"1\",\"last_position\":\"1\",\"stream_version\":\"1\"}"
      )
      untrustedBad.foreach { raw =>
        assert(CommitNotification.parseUntrusted(raw).isEmpty)
      }
    }
  }

  "IdbTxKey UTF-16 ordering and validated IdbKeyRange" - {
    "orders Str < Bin < StrBin using UTF-16 code units matching W3C IndexedDB" in {
      val ord = summon[Ordering[IdbTxKey]]
      // 😀 is U+D83D U+DE00 in UTF-16, which sorts BEFORE U+E000 under UTF-16 code-unit order.
      val emoji = IdbTxKey.Str("\uD83D\uDE00")
      val pua = IdbTxKey.Str("\uE000")
      val loneHigh = IdbTxKey.Str("\uD83D")
      assert(ord.compare(emoji, pua) < 0)
      assert(ord.compare(loneHigh, emoji) < 0)

      val strKey = IdbTxKey.Str("zzz")
      val binKey = IdbTxKey.Bin(Chunk.empty)
      val arrKey = IdbTxKey.StrBin("aaa", IdbKeys.minInt64Key)
      assert(ord.compare(strKey, binKey) < 0)
      assert(ord.compare(binKey, arrKey) < 0)
      assert(ord.compare(strKey, arrKey) < 0)
    }

    "rejects reversed bounds and equal bounds with open endpoints" in {
      val k1 = IdbTxKey.Str("a")
      val k2 = IdbTxKey.Str("b")
      assert(IdbKeyRange.bound(k2, k1).isLeft)
      assert(IdbKeyRange.bound(k1, k1, lowerOpen = true, upperOpen = false).isLeft)
      assert(IdbKeyRange.bound(k1, k1, lowerOpen = false, upperOpen = true).isLeft)
      assert(IdbKeyRange.bound(k1, k1, lowerOpen = true, upperOpen = true).isLeft)

      val closedEq = IdbKeyRange
        .bound(k1, k1, lowerOpen = false, upperOpen = false)
        .fold(e => throw new AssertionError(e.toString), identity)
      assert(closedEq.contains(k1))
      assert(!closedEq.contains(k2))
    }
  }

  "InMemoryIdbBackend transaction semantics, concurrency, and lifecycle" - {
    "distinguishes insert-only Add collisions, rolls back atomically, and preserves sequential Batch order" in {
      val cfg = IndexedDbConfig
        .parse(
          database = mustDbName("mem-tx"),
          clock = fixedClock,
          schemaVersion = mustSchemaVer(1L),
          projectionStores = Chunk(ProjectionStoreSpec(mustStoreName("balances")))
        )
        .fold(e => throw new AssertionError(e.toString), identity)

      for
        backend <- InMemoryIdbBackend.init(cfg)
        ev1 = sampleEventRecord(1L, "s-1", Maybe.Present("acct"), 1L, "e-1")
        ev2Untyped = sampleEventRecord(2L, "s-2", Maybe.Absent, 1L, "e-2")
        // Mixed write + cursor inside one sequential Batch sees written event immediately.
        seenInBatch <- backend.runTx(
          Chunk(IdbSchemaConstants.eventsStoreName),
          IdbTxMode.ReadWrite(IdbDurability.Strict)
        ) { () =>
          IdbTxStep.Batch(
            Chunk(
              IdbTxRequest
                .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(ev1)),
              IdbTxRequest.Add(
                IdbSchemaConstants.eventsStoreName,
                Maybe.empty,
                IdbRecord.Event(ev2Untyped)
              ),
              IdbTxRequest.ReadCursor(
                IdbSchemaConstants.eventsStoreName,
                Maybe.empty,
                IdbKeyRange.All,
                IdbCursorDirection.Next,
                Maybe.empty
              )
            ),
            resps =>
              resps(2) match
                case IdbTxResponse.Records(recs) => IdbTxStep.Complete(recs)
                case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
          )
        }
        // Sparse by_stream_type_pos excludes untyped ev2Untyped.
        typedOnly <- backend.runTx(Chunk(IdbSchemaConstants.eventsStoreName), IdbTxMode.ReadOnly) {
          () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest.ReadCursor(
                  IdbSchemaConstants.eventsStoreName,
                  Maybe.Present(IdbIndexNames.byStreamTypePos),
                  IdbKeyRange.All,
                  IdbCursorDirection.Next,
                  Maybe.empty
                )
              ),
              resps =>
                resps(0) match
                  case IdbTxResponse.Records(recs) => IdbTxStep.Complete(recs)
                  case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
            )
        }
        // Duplicate EventId via Add -> DuplicateEventId + atomic rollback.
        evDupId = sampleEventRecord(3L, "s-3", Maybe.Absent, 1L, "e-1")
        dupIdRes <- Abort.run[EventStoreError](
          backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName, "balances"),
            IdbTxMode.ReadWrite(IdbDurability.Strict)
          ) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest.Put(
                  "balances",
                  Maybe.Present(IdbTxKey.Str("k1")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(99L)))
                ),
                IdbTxRequest
                  .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupId))
              ),
              _ => IdbTxStep.Complete(())
            )
          }
        )
        // Primary key collision via Add -> StorageError (never silently overwrites).
        evDupPk = sampleEventRecord(1L, "s-9", Maybe.Absent, 1L, "e-unique-pk")
        dupPkRes <- Abort.run[EventStoreError](
          backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName),
            IdbTxMode.ReadWrite(IdbDurability.Strict)
          ) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest
                  .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupPk))
              ),
              _ => IdbTxStep.Complete(())
            )
          }
        )
        // Stream version collision via Add -> StorageError.
        evDupSv = sampleEventRecord(4L, "s-1", Maybe.Present("acct"), 1L, "e-unique-sv")
        dupSvRes <- Abort.run[EventStoreError](
          backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName),
            IdbTxMode.ReadWrite(IdbDurability.Strict)
          ) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest
                  .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupSv))
              ),
              _ => IdbTxStep.Complete(())
            )
          }
        )
        // Verify rolled-back projection write did not persist.
        rolledBackBal <- backend.runTx(Chunk("balances"), IdbTxMode.ReadOnly) { () =>
          IdbTxStep.Batch(
            Chunk(IdbTxRequest.Get("balances", IdbTxKey.Str("k1"))),
            resps =>
              resps(0) match
                case IdbTxResponse.Record(opt) => IdbTxStep.Complete(opt)
                case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
          )
        }
      yield
        assert(seenInBatch.length == 2)
        assert(typedOnly == Chunk(IdbRecord.Event(ev1)))
        assert(
          dupIdRes == Result.fail(
            EventStoreError.DuplicateEventId(mustStreamId("s-3"), mustEventId("e-1"))
          )
        )
        assert(dupPkRes match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(dupSvRes match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(rolledBackBal.isEmpty)
    }

    "serializes concurrent writes with zero lost updates, handles SampleClock panics, and preserves first close reason" in {
      val cfg = IndexedDbConfig
        .parse(
          database = mustDbName("mem-conc"),
          clock = fixedClock,
          projectionStores = Chunk(ProjectionStoreSpec(mustStoreName("counters")))
        )
        .fold(e => throw new AssertionError(e.toString), identity)

      for
        backend <- InMemoryIdbBackend.init(cfg)
        // 50 concurrent read-modify-write transactions on same key.
        _ <- Async.collectAll(
          (1 to 50).map { _ =>
            backend.runTx(Chunk("counters"), IdbTxMode.ReadWrite(IdbDurability.Strict)) { () =>
              IdbTxStep.Batch(
                Chunk(IdbTxRequest.Get("counters", IdbTxKey.Str("n"))),
                resps =>
                  val cur = resps(0) match
                    case IdbTxResponse.Record(
                          Maybe.Present(
                            IdbRecord.Projection(
                              IdbProjectionValue.Json(Structure.Value.Integer(n))
                            )
                          )
                        ) =>
                      n
                    case _ => 0L
                  IdbTxStep.Batch(
                    Chunk(
                      IdbTxRequest.Put(
                        "counters",
                        Maybe.Present(IdbTxKey.Str("n")),
                        IdbRecord.Projection(
                          IdbProjectionValue.Json(Structure.Value.Integer(cur + 1L))
                        )
                      )
                    ),
                    _ => IdbTxStep.Complete(())
                  )
              )
            }
          }
        )
        finalCount <- backend.runTx(Chunk("counters"), IdbTxMode.ReadOnly) { () =>
          IdbTxStep.Batch(
            Chunk(IdbTxRequest.Get("counters", IdbTxKey.Str("n"))),
            resps =>
              resps(0) match
                case IdbTxResponse.Record(
                      Maybe.Present(
                        IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(n)))
                      )
                    ) =>
                  IdbTxStep.Complete(n)
                case _ => IdbTxStep.Complete(-1L)
          )
        }
        // SampleClock respects scoped Kyo Clock and panics map to typed StorageError with rollback.
        sampledFromKyo <- Clock.withTimeControl { control =>
          for
            _ <- control.set(Instant.fromJava(java.time.Instant.ofEpochMilli(12345L)))
            ts <- backend.runTx(Chunk("counters"), IdbTxMode.ReadOnly) { () =>
              IdbTxStep.SampleClock(EventClock.fromKyoClock, ts => IdbTxStep.Complete(ts))
            }
          yield ts
        }
        panickingClock = EventClock(Sync.defer(throw new IllegalStateException("clock boom")))
        panicRes <- Abort.run[EventStoreError](
          backend.runTx(Chunk("counters"), IdbTxMode.ReadWrite(IdbDurability.Strict)) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest.Put(
                  "counters",
                  Maybe.Present(IdbTxKey.Str("should-rollback")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(1L)))
                )
              ),
              _ => IdbTxStep.SampleClock(panickingClock, _ => IdbTxStep.Complete(()))
            )
          }
        )
        rbCheck <- backend.runTx(Chunk("counters"), IdbTxMode.ReadOnly) { () =>
          IdbTxStep.Batch(
            Chunk(IdbTxRequest.Get("counters", IdbTxKey.Str("should-rollback"))),
            resps =>
              resps(0) match
                case IdbTxResponse.Record(opt) => IdbTxStep.Complete(opt)
                case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
          )
        }
        // Close preserves first close reason and rejects subsequent transactions.
        _ <- backend.closeWithReason(IndexedDbCloseReason.VersionChange)
        _ <- backend.close
        _ <- backend.closeWithReason(IndexedDbCloseReason.Abnormal)
        closedFlag <- backend.isClosed
        reason <- backend.closeReason
        afterClose <- Abort.run[EventStoreError](
          backend.runTx(Chunk("counters"), IdbTxMode.ReadOnly) { () =>
            IdbTxStep.Complete(())
          }
        )
        // Cancelled waiter does not corrupt or deadlock the backend gate.
        backend2 <- InMemoryIdbBackend.init(cfg)
        entered <- Promise.init[Unit, Any]
        ticks <- AtomicInt.init(0)
        waiterFiber <- Fiber.initUnscoped(
          backend2.runTx(Chunk("counters"), IdbTxMode.ReadWrite(IdbDurability.Strict)) { () =>
            IdbTxStep.SampleClock(
              EventClock(
                for
                  _ <- entered.completeDiscard(Result.succeed(()))
                  _ <- ticks.incrementAndGet
                yield fixedTs
              ),
              _ => IdbTxStep.Complete(())
            )
          }
        )
        _ <- entered.get
        _ <- waiterFiber.interrupt
        stillWorks <- backend2.runTx(Chunk("counters"), IdbTxMode.ReadOnly) { () =>
          IdbTxStep.Complete("ok")
        }
      yield
        assert(finalCount == 50L)
        assert(sampledFromKyo.epochMillis == 12345L)
        assert(panicRes match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("clock boom")
          case _                                                 => false)
        assert(rbCheck.isEmpty)
        assert(closedFlag)
        assert(reason == Maybe.Present(IndexedDbCloseReason.VersionChange))
        assert(afterClose match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(stillWorks == "ok")
    }
  }
end IdbCoreTest
