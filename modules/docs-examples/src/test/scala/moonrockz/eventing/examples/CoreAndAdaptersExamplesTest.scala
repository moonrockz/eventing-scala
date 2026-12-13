package moonrockz.eventing.examples

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.Structure
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.indexeddb.core.*
import moonrockz.eventing.jsonl.*
import moonrockz.eventing.memory.*
import moonrockz.eventing.postgres.*
import moonrockz.eventing.sqlite.*
import moonrockz.eventing.testing.*

/** Runnable end-to-end documentation examples verified across JVM, Scala.js, and Scala Native. */
class CoreAndAdaptersExamplesTest extends Test:

  private enum BankCommand:
    case Deposit(amount: Long)
    case Withdraw(amount: Long)

  private enum BankEvent:
    case Deposited(amount: Long)
    case Withdrawn(amount: Long)

  private enum BankRejection:
    case NonPositiveAmount(amount: Long)
    case InsufficientFunds(balance: Long, requested: Long)

  private val depositedType: EventType = must(EventType.parse("account.deposited"))
  private val withdrawnType: EventType = must(EventType.parse("account.withdrawn"))
  private val legacyDepositedType: EventType = must(EventType.parse("account.deposited.v1"))

  private val bankDecider: Decider[BankCommand, Long, BankEvent, BankRejection] =
    Decider(
      initial = 0L,
      decide = (command, balance) =>
        command match
          case BankCommand.Deposit(amount) if amount <= 0L =>
            Result.fail(BankRejection.NonPositiveAmount(amount))
          case BankCommand.Deposit(amount) =>
            Result.succeed(Chunk(BankEvent.Deposited(amount)))
          case BankCommand.Withdraw(amount) if amount <= 0L =>
            Result.fail(BankRejection.NonPositiveAmount(amount))
          case BankCommand.Withdraw(amount) if amount > balance =>
            Result.fail(BankRejection.InsufficientFunds(balance, amount))
          case BankCommand.Withdraw(amount) =>
            Result.succeed(Chunk(BankEvent.Withdrawn(amount))),
      evolve = (balance, event) =>
        event match
          case BankEvent.Deposited(amount) => balance + amount
          case BankEvent.Withdrawn(amount) => balance - amount
    )

  private given bankCodec: EventCodec[BankEvent] = EventCodec.instance(
    encode = {
      case BankEvent.Deposited(amount) =>
        Result.succeed(
          EncodedEvent(
            depositedType,
            SchemaVersion.first,
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amount))))
          )
        )
      case BankEvent.Withdrawn(amount) =>
        Result.succeed(
          EncodedEvent(
            withdrawnType,
            SchemaVersion.first,
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amount))))
          )
        )
    },
    decode = (eventType, payload) =>
      payload match
        case Payload.Json(Structure.Value.Record(fields)) =>
          fields.toMap.get("amount") match
            case Some(Structure.Value.Integer(amount)) =>
              if eventType == depositedType then Result.succeed(BankEvent.Deposited(amount))
              else if eventType == withdrawnType then Result.succeed(BankEvent.Withdrawn(amount))
              else Result.fail(CodecError.UnknownEventType(eventType))
            case _ =>
              Result.fail(CodecError.MalformedPayload(eventType, "missing integer field 'amount'"))
        case Payload.Json(_) =>
          Result.fail(CodecError.MalformedPayload(eventType, "expected JSON object"))
        case Payload.Binary(_, _) =>
          Result.fail(CodecError.PayloadMismatch(eventType, PayloadKind.Json, PayloadKind.Binary))
  )

  private val renameLegacyDeposit: Upcaster =
    Upcaster.forEventType(
      legacyDepositedType,
      payload => Result.succeed((depositedType, payload))
    )

  private def must[E, A](res: Result[E, A]): A =
    res.fold(
      identity,
      e => throw new AssertionError(s"Unexpected Failure($e)"),
      cause => throw cause
    )

  private def runNoError[E, A](
      effect: A < (Async & Abort[E])
  )(using kyo.ConcreteTag[E]): A < Async =
    Abort.run[E](effect).map {
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(s"Unexpected failure: $err")
      case Result.Panic(cause) => throw cause
    }

  "Scala 3 documentation examples" - {
    "runs pure Decider, View, Reactor, Upcaster, and Given BDD examples" in {
      val depositedCheck =
        Given(bankDecider, Chunk.empty)
          .when(BankCommand.Deposit(100L))
          .thenEvents(Chunk(BankEvent.Deposited(100L)))
      assert(depositedCheck.isSuccess)

      val overdraftCheck =
        Given(bankDecider, Chunk(BankEvent.Deposited(50L)))
          .when(BankCommand.Withdraw(80L))
          .thenRejected(BankRejection.InsufficientFunds(50L, 80L))
      assert(overdraftCheck.isSuccess)

      val balanceView: View[Long, BankEvent] =
        View(0L, bankDecider.evolve)
      val countView: View[Int, BankEvent] =
        View(0, (count, _) => count + 1)
      val (finalBalance, eventCount) = balanceView
        .combine(countView)
        .fold(Chunk(BankEvent.Deposited(250L), BankEvent.Withdrawn(40L)))
      assert(finalBalance == 210L && eventCount == 2)

      val alertReactor: Reactor[BankEvent, String] = Reactor {
        case BankEvent.Withdrawn(amount) if amount >= 100L => Chunk(s"alert:$amount")
        case _                                             => Chunk.empty
      }
      assert(alertReactor.react(BankEvent.Withdrawn(150L)) == Chunk("alert:150"))

      val upgradedCodec = bankCodec.withUpcaster(Upcaster.pipeline(Chunk(renameLegacyDeposit)))
      val decodedLegacy = upgradedCodec.decode(
        legacyDepositedType,
        Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(75L))))
      )
      assert(decodedLegacy == Result.Success(BankEvent.Deposited(75L)))
    }

    "runs DeciderRunner, Projections, and CatchUpRunner against InMemoryEventStore" in {
      val streamId = must(StreamId.parse("account-1"))
      val projectionName = must(ProjectionName.parse("account-summary"))
      val fixedTs = must(Timestamp.parse(1_700_000_000_000L))

      runNoError[EventStoreError | SequentialIdGeneratorError, Unit] {
        for
          fakeClock <- FakeClock.init(fixedTs)
          ids <- SequentialIdGenerator.init()
          store <- InMemoryEventStore.init(fakeClock.clock)
          checkpoints <- InMemoryCheckpointStore.init
          runner = DeciderRunner(store, bankDecider, ids.idGenerator)
          first <- runner.execute(streamId, BankCommand.Deposit(200L))
          second <- runner.execute(streamId, BankCommand.Withdraw(60L))
          rejected <- runner.execute(streamId, BankCommand.Withdraw(500L))
          projected <- Projections.projectStream(store, streamId, View(0L, bankDecider.evolve))
          seenRef <- kyo.AtomicRef.init(0L)
          handler = ProjectionHandler[BankEvent] { batch =>
            seenRef
              .updateAndGet(cur => batch.foldLeft(cur)((acc, e) => bankDecider.evolve(acc, e.data)))
              .map(_ => ())
          }
          catchUp = CatchUpRunner(
            store = store,
            checkpoints = checkpoints,
            projectionName = projectionName,
            batchSize = must(BatchSize.parse(50)),
            handler = handler
          )
          summary <- catchUp.catchUpAll
          totalSeen <- seenRef.get
        yield assert(
          first.isAccepted &&
            second.state == Maybe.Present(140L) &&
            rejected == CommandOutcome.Rejected(BankRejection.InsufficientFunds(140L, 500L)) &&
            projected == 140L &&
            summary.eventsProcessed == 2 &&
            totalSeen == 140L
        )
      }
    }

    "runs JsonlStore SingleLog example over InMemoryFileSystem" in {
      val root = must(JsonlRootDir.parse("/docs-events"))
      val streamId = must(StreamId.parse("order-1"))
      val eventId = must(EventId.parse("evt-jsonl-1"))
      val eventType = must(EventType.parse("order.placed"))

      runNoError[JsonlOpenError | EventStoreError, Unit] {
        Scope.run {
          for
            fs <- InMemoryFileSystem.init
            config = JsonlConfig.directory(
              root,
              EventClock.fixed(Timestamp.zero),
              JsonlLayout.SingleLog
            )
            store <- Scope.acquireRelease(JsonlStore.open(fs, config))(s =>
              Abort.run[EventStoreError](s.close).map(_ => ())
            )
            proposed = ProposedEvent(
              eventId = eventId,
              eventType = eventType,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("total" -> Structure.Value.Integer(99L)))
              ),
              metadata = EventMetadata.empty
            )
            appended <- store.eventStore.append(streamId, ExpectedVersion.NoStream, Chunk(proposed))
            loaded <- store.eventStore.readStream(streamId)
          yield assert(appended.recordedEvents.length == 1 && loaded.length == 1)
        }
      }
    }

    "runs SqliteDatabase in-memory store with transactional inline projection" in {
      val streamId = must(StreamId.parse("account-sql-1"))
      val eventId = must(EventId.parse("evt-sql-1"))

      runNoError[SqliteOpenError | EventStoreError, Unit] {
        Scope.run {
          for
            db <- SqliteDatabase.scoped(SqliteConfig.inMemory(EventClock.fixed(Timestamp.zero)))
            _ <- db.execute(
              "CREATE TABLE account_totals (stream_id TEXT PRIMARY KEY, event_count INTEGER NOT NULL)"
            )
            projection = SqliteInlineProjection { (tx, events) =>
              tx.execute(
                "INSERT INTO account_totals (stream_id, event_count) VALUES (?, ?) " +
                  "ON CONFLICT(stream_id) DO UPDATE SET event_count = event_count + excluded.event_count",
                Chunk(
                  SqliteValue.Text(streamId.value),
                  SqliteValue.Integer(events.length.toLong)
                )
              ).map(_ => ())
            }
            eventStore = db.eventStore.withInlineProjection(projection)
            proposed = ProposedEvent(
              eventId = eventId,
              eventType = depositedType,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(42L)))
              ),
              metadata = EventMetadata.empty
            )
            _ <- eventStore.append(streamId, ExpectedVersion.NoStream, Chunk(proposed))
            rowOpt <- db.queryOne(
              "SELECT event_count FROM account_totals WHERE stream_id = ?",
              Chunk(SqliteValue.Text(streamId.value))
            )
            eventCount <- rowOpt match
              case Maybe.Present(row) =>
                Abort.run[SqlException](row.decode[Long](0)).map {
                  case Result.Success(n)   => n
                  case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              case Maybe.Absent =>
                Abort.fail(EventStoreError.StorageError("expected inline projection row"))
          yield assert(eventCount == 1L)
        }
      }
    }

    "runs PostgreSQL pure query, schema layout, notification, and gap tracker examples" in {
      val escaped =
        RawSql("SELECT * FROM docs WHERE payload ? $1 AND label = 'ok?'").prepare.asString
      assert(escaped == "SELECT * FROM docs WHERE payload ?? $1 AND label = 'ok?'")

      val query = PgQuery
        .sql("SELECT * FROM docs WHERE id = ")
        .param(PgParam.Text("doc-1"))
        .sql(" AND payload ? ")
        .param(PgParam.Text("amount"))
      assert(query.toPgSql.asString == "SELECT * FROM docs WHERE id = $1 AND payload ?? $2")
      assert(query.params == Chunk(PgParam.Text("doc-1"), PgParam.Text("amount")))

      val notification = EventNotification(
        streamId = must(StreamId.parse("account-1")),
        streamType = Maybe.Present(must(StreamType.parse("account"))),
        lastGlobalPosition = must(GlobalPosition.parse(9007199254740993L)),
        eventCount = must(BatchSize.parse(2))
      )
      assert(EventNotification.parseJson(notification.toJsonString) == Result.Success(notification))

      val layout = PgSchemaLayout.fromConfig(PgStoreConfig(EventClock.fixed(Timestamp.zero)))
      assert(layout.eventsTable.nonEmpty && layout.appendEventsFunction.nonEmpty)

      // MVCC gap tracking: observe a gap at position 1 (only position 2 visible), hold the gap
      // with a fresh reader fence XID, then advance past the permanent gap once xmin >= fenceXid.
      val pos2Event = StoredEvent(
        eventId = must(EventId.parse("pg-gap-evt-2")),
        streamId = must(StreamId.parse("account-gap-1")),
        streamType = Maybe.empty,
        streamVersion = StreamVersion.first,
        globalPosition = must(GlobalPosition.parse(2L)),
        eventType = depositedType,
        schemaVersion = SchemaVersion.first,
        recordedAt = Timestamp.zero,
        metadata = EventMetadata.empty,
        data = Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(10L))))
      )
      val xid100 = must(PgXid8.parse("100"))
      val xid105 = must(PgXid8.parse("105"))
      val fence106 = must(PgXid8.parse("106"))
      val activeSnap = must(PgTxSnapshot.parse(xid100, xid105))
      val completedSnap = must(PgTxSnapshot.parse(fence106, fence106))
      val tracker0 = SequenceGapTracker()
      val step1 = tracker0.advance(
        batch = Chunk(pos2Event),
        snapshot = activeSnap,
        fenceXid = Maybe.Present(fence106),
        now = Timestamp.zero
      )
      assert(step1.deliverable.isEmpty)
      val step1Holding = step1.status match
        case CatchUpStatus.HoldingGap(p) =>
          p.missingFrom == GlobalPosition.first && p.fenceXid == Maybe.Present(fence106)
        case _ => false
      assert(step1Holding)
      val step2 = step1.tracker.advance(
        batch = Chunk(pos2Event),
        snapshot = completedSnap,
        fenceXid = Maybe.empty,
        now = must(Timestamp.parse(1_000L))
      )
      assert(step2.deliverable == Chunk(pos2Event))
      assert(step2.nextCheckpoint == Maybe.Present(must(GlobalPosition.parse(2L))))
      val step2Skipped = step2.status match
        case CatchUpStatus.AdvancedPastPermanentGap(skipped) =>
          skipped.fromPosition == GlobalPosition.first && skipped.toPosition == GlobalPosition.first
        case _ => false
      assert(step2Skipped)
    }

    "runs IndexedDbEngine pure cross-target example over InMemoryIdbBackend" in {
      val dbName = must(IndexedDbName.parse("docs-example-db"))
      val projStore = must(ObjectStoreName.parse("account_summaries"))
      val streamId = must(StreamId.parse("idb-stream-1"))
      val eventId = must(EventId.parse("idb-evt-1"))
      val config = must(
        IndexedDbConfig.parse(
          database = dbName,
          clock = EventClock.fixed(Timestamp.zero),
          projectionStores = Chunk(ProjectionStoreSpec(projStore))
        )
      )
      val expectedProjection = IdbProjectionValue.Json(
        Structure.Value.Record(Chunk("count" -> Structure.Value.Integer(1L)))
      )

      runNoError[EventStoreError, Unit] {
        Scope.run {
          for
            backend <- InMemoryIdbBackend.init(config)
            baseEngine <- Scope.acquireRelease(IndexedDbEngine.init(config, backend))(_.close)
            engine = baseEngine.withInlineProjection(
              IndexedDbInlineProjection(project =
                (events, _) =>
                  Result.succeed(
                    Chunk(
                      IdbProjectionOp.Put(
                        projStore,
                        streamId.value,
                        IdbProjectionValue.Json(
                          Structure.Value.Record(
                            Chunk("count" -> Structure.Value.Integer(events.length.toLong))
                          )
                        )
                      )
                    )
                  )
              )
            )
            proposed = ProposedEvent(
              eventId = eventId,
              eventType = depositedType,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(10L)))
              ),
              metadata = EventMetadata.empty
            )
            _ <- engine.eventStore.append(streamId, ExpectedVersion.NoStream, Chunk(proposed))
            projected <- engine.readProjection(projStore, streamId.value)
          yield assert(projected == Maybe.Present(expectedProjection))
        }
      }
    }
  }
end CoreAndAdaptersExamplesTest
