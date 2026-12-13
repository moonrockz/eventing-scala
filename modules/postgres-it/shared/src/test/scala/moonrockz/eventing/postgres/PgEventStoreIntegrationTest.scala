package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Fiber
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.CausationId
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EncodedEvent
import moonrockz.eventing.EventCodec
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionHandler
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.ReadDirection
import moonrockz.eventing.ReadStreamOptions
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp

/** Comprehensive real-PostgreSQL integration suite covering codecs, boundaries, archiving, legacy
  * migration, concurrent bootstrap, savepoint recovery, size-1 pool cancellation, and the
  * reversed-XID MVCC gap commit/rollback proof.
  */
class PgEventStoreIntegrationTest extends Test:
  override def config: RunConfig = super.config.sequential

  private val rawPayloadCodec: EventCodec[Payload] =
    EventCodec.instance(
      encode = p =>
        Result.succeed(
          EncodedEvent(eventType = PgTestSupport.must(EventType.parse("Raw")), payload = p)
        ),
      decode = (_, p) => Result.succeed(p)
    )

  "PgEventStore real-PostgreSQL integration" - {
    "round-trips JSONB, json_raw (with NUL), and BYTEA payloads with full metadata and canonical JSONB key order" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "codec") { env =>
          val stream = PgTestSupport.streamId("codec-1")
          val meta = EventMetadata(
            correlationId = Maybe.Present(PgTestSupport.must(CorrelationId.parse("corr-1"))),
            causationId = Maybe.Present(PgTestSupport.must(CausationId.parse("caus-1"))),
            custom = Map("normal" -> "ok", "nulKey" -> "a\u0000b")
          )
          // Unsorted JSON object keys should canonicalize consistently across append, read, and retry.
          val unsortedJson = Payload.Json(
            Structure.Value.Record(
              Chunk("z" -> Structure.Value.Integer(1L), "a" -> Structure.Value.Str("hi"))
            )
          )
          val nulJson = Payload.Json(
            Structure.Value.Record(
              Chunk("msg" -> Structure.Value.Str("hello\u0000world"))
            )
          )
          val binaryPayload = Payload.Binary(
            bytes = Chunk[Byte](0.toByte, 1.toByte, 127.toByte, (-1).toByte),
            contentType = PgTestSupport.must(ContentType.parse("application/octet-stream"))
          )
          val batch = Chunk(
            ProposedEvent(
              PgTestSupport.must(EventId.parse("c-1")),
              PgTestSupport.must(EventType.parse("JsonEv")),
              SchemaVersion.first,
              unsortedJson,
              meta
            ),
            ProposedEvent(
              PgTestSupport.must(EventId.parse("c-2")),
              PgTestSupport.must(EventType.parse("JsonRawEv")),
              SchemaVersion.first,
              nulJson,
              meta
            ),
            ProposedEvent(
              PgTestSupport.must(EventId.parse("c-3")),
              PgTestSupport.must(EventType.parse("BinEv")),
              SchemaVersion.first,
              binaryPayload,
              EventMetadata.empty
            )
          )
          for
            first <- env.eventStore.append(stream, ExpectedVersion.NoStream, batch)
            retry <- env.eventStore.append(stream, ExpectedVersion.NoStream, batch)
            read <- env.eventStore.readStream(stream)
            // Snapshot round-trip with NUL JSON payload + lower-value overwrite!
            snap2 = Snapshot(
              streamId = stream,
              streamVersion = PgTestSupport.must(StreamVersion.parse(2L)),
              schemaVersion = SchemaVersion.first,
              payload = nulJson,
              recordedAt = PgTestSupport.defaultStartTimestamp
            )
            snap1 = Snapshot(
              streamId = stream,
              streamVersion = PgTestSupport.must(StreamVersion.parse(1L)),
              schemaVersion = SchemaVersion.first,
              payload = binaryPayload,
              recordedAt = PgTestSupport.defaultStartTimestamp
            )
            _ <- env.snapshotStore.save(snap2)
            loaded2 <- env.snapshotStore.load(stream)
            _ <- env.snapshotStore.save(snap1)
            loaded1 <- env.snapshotStore.load(stream)
            // Checkpoint lower-value overwrite!
            proj = PgTestSupport.must(ProjectionName.parse("cp-overwrite"))
            _ <- env.checkpointStore.save(proj, PgTestSupport.must(GlobalPosition.parse(50L)))
            _ <- env.checkpointStore.save(proj, PgTestSupport.must(GlobalPosition.parse(10L)))
            cpAfter <- env.checkpointStore.load(proj)
          yield
            assert(retry == first)
            assert(read == first.recordedEvents)
            assert(read(1).data == nulJson)
            assert(read(1).metadata == meta)
            assert(read(2).data == binaryPayload)
            assert(loaded2 == Maybe.Present(snap2))
            assert(loaded1 == Maybe.Present(snap1))
            assert(cpAfter == Maybe.Present(PgTestSupport.must(GlobalPosition.parse(10L))))
        }
      }
    }

    "handles Exact(Long.MaxValue), positional changed-payload retry after later append, backward pagination, and corrupt/infinity rows" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "edge") { env =>
          val stream = PgTestSupport.streamId("edge-1")
          for
            r1 <- env.eventStore.append(
              stream,
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("ed-1", "Ev", 10L))
            )
            _ <- env.eventStore.append(
              stream,
              ExpectedVersion.Exact(StreamVersion.first),
              Chunk(PgTestSupport.proposedJson("ed-2", "Ev", 20L))
            )
            // Exact(Long.MaxValue) mismatch returns ConcurrencyConflict without 22003 overflow!
            maxConflict <- Abort.run[EventStoreError](
              env.eventStore.append(
                stream,
                ExpectedVersion.Exact(PgTestSupport.must(StreamVersion.parse(Long.MaxValue))),
                Chunk(PgTestSupport.proposedJson("ed-max", "Ev", 1L))
              )
            )
            // Positional retry of ed-1 AFTER ed-2 was appended, even with changed payload AND metadata, returns original r1!
            changedMeta = EventMetadata(
              correlationId = Maybe.Present(PgTestSupport.must(CorrelationId.parse("diff-corr"))),
              custom = Map("changed" -> "yes")
            )
            idemChanged <- env.eventStore.append(
              stream,
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("ed-1", "Ev", 999L, metadata = changedMeta))
            )
            // Non-positional duplicate EventId returns DuplicateEventId!
            nonPosDup <- Abort.run[EventStoreError](
              env.eventStore.append(
                PgTestSupport.streamId("edge-other"),
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("ed-1", "Ev", 10L))
              )
            )
            // Backward pagination boundaries
            backAll <- env.eventStore.readStream(
              stream,
              ReadStreamOptions(direction = ReadDirection.Backward)
            )
            backOne <- env.eventStore.readStream(
              stream,
              ReadStreamOptions(
                fromVersion = Maybe.Present(PgTestSupport.must(StreamVersion.parse(2L))),
                direction = ReadDirection.Backward,
                batchSize = Maybe.Present(BatchSize.first)
              )
            )
            // Checked TIMESTAMPTZ upper bound writes cleanly and overflow rejects cleanly!
            _ <- PgTestSupport.advanceClock(
              env.clock,
              PgCodec.maxPgTimestampMillis - PgTestSupport.defaultStartTimestamp.epochMillis
            )
            maxTsRes <- env.eventStore.append(
              PgTestSupport.streamId("edge-max-ts"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("ed-max-ts", "Ev", 1L))
            )
            maxTsRead <- env.eventStore.readStream(PgTestSupport.streamId("edge-max-ts"))
            overflowStore = PgEventStore(
              env.pool,
              PgStoreConfig(
                schema = env.schema,
                clock = PgTestSupport.fixedClock(PgCodec.maxPgTimestampMillis + 1L)
              )
            )
            overflowTsRes <- Abort.run[EventStoreError](
              overflowStore.append(
                PgTestSupport.streamId("edge-overflow-ts"),
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("ed-ovf-ts", "Ev", 1L))
              )
            )
            // Corrupt TIMESTAMPTZ = 'infinity' and '-infinity' stored rows are rejected cleanly!
            _ <- env.pool.executeSql(
              RawSql(
                s"UPDATE ${env.layout.eventsTable} SET timestamp = 'infinity'::timestamptz WHERE event_id = 'ed-2'"
              )
            )
            infRead <- Abort.run[EventStoreError](env.eventStore.readStream(stream))
            _ <- env.pool.executeSql(
              RawSql(
                s"UPDATE ${env.layout.eventsTable} SET timestamp = '-infinity'::timestamptz WHERE event_id = 'ed-2'"
              )
            )
            negInfRead <- Abort.run[EventStoreError](env.eventStore.readStream(stream))
            // payload_kind CHECK constraint rejects invalid kind at the database level!
            badKind <- Abort.run[EventStoreError](
              env.pool.executeSql(
                RawSql(
                  s"UPDATE ${env.layout.eventsTable} SET payload_kind = 'bogus' WHERE event_id = 'ed-1'"
                )
              )
            )
          yield
            assert(maxConflict match
              case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, actual)) =>
                actual == Maybe.Present(PgTestSupport.must(StreamVersion.parse(2L)))
              case _ => false)
            assert(idemChanged == r1)
            assert(nonPosDup match
              case Result.Failure(EventStoreError.DuplicateEventId(_, id)) =>
                id == PgTestSupport.must(EventId.parse("ed-1"))
              case _ => false)
            assert(backAll.map(_.streamVersion.toLong) == Chunk(2L, 1L))
            assert(backOne.map(_.streamVersion.toLong) == Chunk(2L))
            assert(
              maxTsRes.recordedEvents.headOption.map(_.recordedAt) ==
                Some(PgTestSupport.must(Timestamp.parse(PgCodec.maxPgTimestampMillis)))
            )
            assert(maxTsRead == maxTsRes.recordedEvents)
            assert(overflowTsRes match
              case Result.Failure(_: EventStoreError.CodecError) => true
              case _                                             => false)
            assert(infRead.isFailure)
            assert(negInfRead.isFailure)
            assert(badKind.isFailure)
        }
      }
    }

    "supports stream archiving, legacy 42P13 bootstrap migration, concurrent multi-prefix bootstrap, and caught-hook savepoint recovery" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "arch") { env =>
          val stream = PgTestSupport.streamId("arch-1")
          val absent = PgTestSupport.streamId("arch-absent")
          val tbl = s"${env.schema.quoted}.outer_notes"
          for
            _ <- env.pool.executeSql(RawSql(s"CREATE TABLE $tbl (note TEXT PRIMARY KEY)"))
            _ <- env.eventStore.append(
              stream,
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("a-1", "Ev", 42L))
            )
            beforeArch <- env.eventStore.isStreamArchived(stream)
            _ <- env.eventStore.archiveStream(stream)
            afterArch <- env.eventStore.isStreamArchived(stream)
            appendArchived <- Abort.run[EventStoreError](
              env.eventStore.append(
                stream,
                ExpectedVersion.Any,
                Chunk(PgTestSupport.proposedJson("a-2", "Ev", 1L))
              )
            )
            archiveAbsent <- Abort.run[EventStoreError](env.eventStore.archiveStream(absent))
            histRead <- env.eventStore.readStream(stream)
            // Caught inline hook failure inside withTransaction rolls back append + earlier hook write,
            // releases savepoint cleanly, and commits unrelated outer write!
            hookTbl = s"${env.schema.quoted}.hook_writes"
            _ <- env.pool.executeSql(RawSql(s"CREATE TABLE $hookTbl (k TEXT PRIMARY KEY)"))
            hookA = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("ha"))) { (tx, _) =>
              tx.executeSql(RawSql(s"INSERT INTO $hookTbl (k) VALUES ('from-hook-a')")).unit
            }
            hookB = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("hb"))) { (_, _) =>
              Abort.fail(EventStoreError.StorageError("hook b fail"))
            }
            hookedStore = env.eventStore.withInlineProjection(hookA).withInlineProjection(hookB)
            _ <- hookedStore.withTransaction { tx =>
              for
                caught <- Abort.run[EventStoreError](
                  tx.appendInTx(
                    PgTestSupport.streamId("caught-stream"),
                    ExpectedVersion.NoStream,
                    Chunk(PgTestSupport.proposedJson("ch-1", "Ev", 5L))
                  )
                )
                _ <- caught match
                  case Result.Failure(_: EventStoreError.StorageError) =>
                    tx.executeSql(RawSql(s"INSERT INTO $tbl (note) VALUES ('outer-ok')")).unit
                  case other =>
                    Abort.fail(EventStoreError.StorageError(s"Expected hook failure, got $other"))
              yield ()
            }
            caughtStreamEvents <- env.eventStore.readStream(PgTestSupport.streamId("caught-stream"))
            hookRows <- env.pool.query(PgQuery.sql(s"SELECT k FROM $hookTbl"))
            outerRows <- env.pool.query(PgQuery.sql(s"SELECT note FROM $tbl"))
            // Legacy append_events 42P13 signature migration + concurrent multi-prefix bootstrap!
            legacyPrefix = PgTestSupport.must(TablePrefix.parse("leg_"))
            legacyCfg = PgStoreConfig(
              schema = env.schema,
              tablePrefix = legacyPrefix,
              clock = env.clock.clock
            )
            legacyLayout = PgSchemaLayout.fromConfig(legacyCfg)
            _ <- env.pool.executeSql(
              RawSql(
                s"""CREATE OR REPLACE FUNCTION ${legacyLayout.appendEventsFunction}(
                   |  p_stream_id TEXT,
                   |  p_stream_type TEXT,
                   |  p_expected_kind TEXT,
                   |  p_expected_version BIGINT,
                   |  p_recorded_at_ms BIGINT,
                   |  p_event_ids TEXT[],
                   |  p_event_types TEXT[],
                   |  p_schema_versions INTEGER[],
                   |  p_payload_kinds TEXT[],
                   |  p_data_jsons JSONB[],
                   |  p_data_binaries BYTEA[],
                   |  p_content_types TEXT[],
                   |  p_correlation_ids TEXT[],
                   |  p_causation_ids TEXT[],
                   |  p_metadatas JSONB[],
                   |  p_metadata_raws BYTEA[],
                   |  p_notify_channel TEXT
                   |) RETURNS TABLE(legacy_col TEXT) LANGUAGE sql AS $$$$ SELECT 'old'::text $$$$""".stripMargin
              )
            )
            migratedStore <- PgEventStore.open(env.pool, legacyCfg)
            migratedRes <- migratedStore.append(
              PgTestSupport.streamId("leg-s1"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("leg-1", "Ev", 1L))
            )
            // Concurrent multi-prefix bootstrap on a BRAND-NEW uncreated schema exercises real pg_namespace race safety!
            freshSchema <- PgTestSupport.nextSchemaName("freshboot")
            (rb1, rb2) <- Scope.run {
              for
                _ <- Scope.ensure(
                  PgTestSupport.dropSchemaIfExists(env.connConfig, freshSchema).unit
                )
                pA = PgStoreConfig(
                  schema = freshSchema,
                  tablePrefix = PgTestSupport.must(TablePrefix.parse("pa_")),
                  clock = env.clock.clock
                )
                pB = PgStoreConfig(
                  schema = freshSchema,
                  tablePrefix = PgTestSupport.must(TablePrefix.parse("pb_")),
                  clock = env.clock.clock
                )
                fb1 <- Fiber.initUnscoped(
                  Abort.run[EventStoreError](PgEventStore.open(env.pool, pA))
                )
                fb2 <- Fiber.initUnscoped(
                  Abort.run[EventStoreError](PgEventStore.open(env.pool, pB))
                )
                r1 <- fb1.get
                r2 <- fb2.get
              yield (r1, r2)
            }
            // Real SQLSTATE 23505 savepoint recovery: two concurrent transactions race to insert the
            // SAME uncommitted EventId on different streams so PG's unique index raises genuine 23505;
            // the loser recovers via savepoint rollback/release, gets DuplicateEventId, and commits outer SQL!
            real23505Inserted <- Promise.init[Unit, Any]
            real23505Commit <- Promise.init[Unit, Any]
            winner23505 <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- tx.appendInTx(
                      PgTestSupport.streamId("u23505-a"),
                      ExpectedVersion.NoStream,
                      Chunk(PgTestSupport.proposedJson("shared-uncommitted-ev", "Ev", 1L))
                    )
                    _ <- real23505Inserted.completeUnitDiscard
                    _ <- real23505Commit.get
                  yield ()
                }
              }
            }
            _ <- real23505Inserted.get
            loser23505 <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    dupRes <- Abort.run[EventStoreError](
                      tx.appendInTx(
                        PgTestSupport.streamId("u23505-b"),
                        ExpectedVersion.NoStream,
                        Chunk(PgTestSupport.proposedJson("shared-uncommitted-ev", "Ev", 2L))
                      )
                    )
                    _ <- dupRes match
                      case Result.Failure(_: EventStoreError.DuplicateEventId) =>
                        tx.executeSql(RawSql(s"INSERT INTO $tbl (note) VALUES ('survived-23505')"))
                          .unit
                      case other =>
                        Abort.fail(
                          EventStoreError.StorageError(
                            s"Expected DuplicateEventId on 23505, got $other"
                          )
                        )
                  yield ()
                }
              }
            }
            // Wait until loser23505 is blocked on PostgreSQL's unique-index row lock before winner commits!
            _ <- PgTestSupport.waitUntil() {
              env.pool
                .queryOne(
                  PgQuery.sql(
                    "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND state = 'active'"
                  )
                )
                .map(_.isDefined)
            }
            _ <- real23505Commit.completeUnitDiscard
            w23505Res <- winner23505.get
            l23505Res <- loser23505.get
            survived23505Rows <- env.pool.query(
              PgQuery.sql(s"SELECT note FROM $tbl WHERE note = 'survived-23505'")
            )
            // Warm autocommit Exact(v) and ExpectedVersion.Any concurrent races!
            raceExactStream = PgTestSupport.streamId("autocommit-exact")
            _ <- env.eventStore.append(
              raceExactStream,
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("ae-0", "Ev", 0L))
            )
            fe1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                env.eventStore.append(
                  raceExactStream,
                  ExpectedVersion.Exact(StreamVersion.first),
                  Chunk(PgTestSupport.proposedJson("ae-1", "Ev", 1L))
                )
              )
            )
            fe2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                env.eventStore.append(
                  raceExactStream,
                  ExpectedVersion.Exact(StreamVersion.first),
                  Chunk(PgTestSupport.proposedJson("ae-2", "Ev", 2L))
                )
              )
            )
            re1 <- fe1.get
            re2 <- fe2.get
            exactWinners = List(re1, re2).count(_.isSuccess)
            exactConflicts = List(re1, re2).count {
              case Result.Failure(_: EventStoreError.ConcurrencyConflict) => true
              case _                                                      => false
            }
            raceAnyStream = PgTestSupport.streamId("autocommit-any")
            fany1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                env.eventStore.append(
                  raceAnyStream,
                  ExpectedVersion.Any,
                  Chunk(PgTestSupport.proposedJson("aa-1", "Ev", 1L))
                )
              )
            )
            fany2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                env.eventStore.append(
                  raceAnyStream,
                  ExpectedVersion.Any,
                  Chunk(PgTestSupport.proposedJson("aa-2", "Ev", 2L))
                )
              )
            )
            rany1 <- fany1.get
            rany2 <- fany2.get
            anyEvents <- env.eventStore.readStream(raceAnyStream)
          yield
            assert(!beforeArch && afterArch)
            assert(appendArchived match
              case Result.Failure(_: EventStoreError.InvalidStream) => true
              case _                                                => false)
            assert(archiveAbsent match
              case Result.Failure(_: EventStoreError.InvalidStream) => true
              case _                                                => false)
            assert(histRead.length == 1)
            assert(caughtStreamEvents.isEmpty)
            assert(hookRows.isEmpty)
            assert(outerRows.length == 1)
            assert(migratedRes.recordedEvents.length == 1)
            assert(rb1.isSuccess && rb2.isSuccess)
            assert(w23505Res.isSuccess && l23505Res.isSuccess)
            assert(survived23505Rows.length == 1)
            assert(exactWinners == 1 && exactConflicts == 1)
            assert(rany1.isSuccess && rany2.isSuccess)
            assert(anyEvents.length == 2)
        }
      }
    }

    "proves reversed-XID MVCC gap commit and rollback safety via fresh reader fenceXid" in {
      // Exact live PostgreSQL reproduction of the reversed-XID counterexample:
      // Writer B gets a LOWER XID (e.g. via pg_current_xact_id()) than Writer A,
      // Writer A allocates seq_id 1 (higher XID), Writer B inserts & commits seq_id 2 (lower XID).
      // pg_current_snapshot() reports xmin == xmax == xidA while Writer A is still open!
      // GapAwareCatchUp reserves fresh reader fenceXid > xidA and MUST NOT skip seq_id 1!
      def runReversedXidCase(commitWriterA: Boolean)(using
          AssertScope
      ): Unit < (Async & Abort[EventStoreError]) =
        PgTestSupport.withIsolatedPg(tag = if commitWriterA then "rxcom" else "rxrb") { env =>
          val proj = PgTestSupport.must(ProjectionName.parse("rx-proj"))
          val policy = GapPolicy(
            stallWarningThreshold = PgTestSupport.must(DurationMillis.parse(500L))
          )
          for
            bHasXid <- Promise.init[Unit, Any]
            aInserted <- Promise.init[Unit, Any]
            aRelease <- Promise.init[Unit, Any]
            // Writer B starts FIRST and forces a real XID BEFORE Writer A starts!
            writerB <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- tx.query(PgQuery.sql("SELECT pg_current_xact_id()::text"))
                    _ <- bHasXid.completeUnitDiscard
                    _ <- aInserted.get
                    _ <- tx.appendInTx(
                      PgTestSupport.streamId("rx-b"),
                      ExpectedVersion.NoStream,
                      Chunk(PgTestSupport.proposedJson("rx-b-1", "Ev", 2L))
                    )
                  yield ()
                }
              }
            }
            _ <- bHasXid.get
            // Writer A starts AFTER B has its lower XID, allocates seq_id 1 with a HIGHER XID, and stays open!
            writerA <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- tx.appendInTx(
                      PgTestSupport.streamId("rx-a"),
                      ExpectedVersion.NoStream,
                      Chunk(PgTestSupport.proposedJson("rx-a-1", "Ev", 1L))
                    )
                    _ <- aInserted.completeUnitDiscard
                    _ <- aRelease.get
                    _ <-
                      if commitWriterA then ((): Unit < (Async & Abort[EventStoreError]))
                      else
                        Abort.fail(EventStoreError.StorageError("rollback reversed-xid writer A"))
                  yield ()
                }
              }
            }
            bRes <- writerB.get
            delivered <- AtomicRef.init(Chunk.empty[Long])
            catchUp <- GapAwareCatchUp.init(
              store = env.eventStore,
              checkpoints = env.checkpointStore,
              projectionName = proj,
              batchSize = PgTestSupport.must(BatchSize.parse(16)),
              codec = rawPayloadCodec,
              handler = ProjectionHandler[Payload](batch =>
                delivered.updateAndGet(_ ++ batch.map(_.globalPosition.toLong)).unit
              ),
              policy = policy
            )
            // Poll 1 & Poll 2 while Writer A is STILL OPEN (xmin == xmax == xidA): MUST HOLD, NEVER SKIP!
            p1 <- catchUp.catchUpOnce
            _ <- PgTestSupport.advanceClock(env.clock, 2_000L)
            p2 <- catchUp.catchUpOnce
            // Now let Writer A finish (commit or rollback).
            _ <- aRelease.completeUnitDiscard
            aRes <- writerA.get
            p3 <- catchUp.catchUpAll
            allPos <- delivered.get
          yield
            assert(bRes.isSuccess)
            p1.status match
              case CatchUpStatus.HoldingGap(_) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.WaitingForActiveWriters(_, _) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected HoldingGap, got $other")
            p2.status match
              case CatchUpStatus.WaitingForActiveWriters(_, _) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.HoldingGap(_) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected WaitingForActiveWriters, got $other")
            if commitWriterA then
              assert(aRes.isSuccess)
              assert(p3.status == CatchUpStatus.CaughtUp)
              assert(allPos == Chunk(1L, 2L))
            else
              assert(aRes.isFailure)
              assert(allPos == Chunk(2L))
        }

      PgTestSupport.expectOk {
        runReversedXidCase(commitWriterA = true).andThen(runReversedXidCase(commitWriterA = false))
      }
    }

    "recovers size-1 pool cleanly after cancelling a slow query" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(
          tag = "pool1",
          poolConfig = PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
        ) { env =>
          Scope.run {
            for
              // Separate 1-conn observer pool to confirm pg_sleep(5) is actively executing before interrupt.
              observer <- PgPool.scoped(
                env.connConfig,
                PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
              )
              slow <- Fiber.initUnscoped(
                Abort.run[EventStoreError](
                  env.pool.query(PgQuery.sql("SELECT pg_sleep(5) /* eventing_cancel_probe */"))
                )
              )
              started <- PgTestSupport.waitUntil() {
                observer
                  .queryOne(
                    PgQuery.sql(
                      "SELECT 1 FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%eventing_cancel_probe%' AND query NOT LIKE '%pg_stat_activity%'"
                    )
                  )
                  .map(_.isDefined)
              }
              _ <- slow.interrupt
              _ <- slow.getResult
              rowOpt <- env.pool.queryOne(PgQuery.sql("SELECT 42"))
              value <- rowOpt match
                case Maybe.Present(r) => PgCodec.readRequiredInt(r, 0).flatMap(Abort.get)
                case Maybe.Absent     => Abort.fail(EventStoreError.StorageError("missing row"))
            yield
              assert(started)
              assert(value == 42)
          }
        }
      }
    }

    "enforces configured queryTimeout on autocommit append blocked by a stream row lock and keeps pool healthy" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "qtimeout") { env =>
          val stream = PgTestSupport.streamId("locked-stream")
          val shortCfg = PgTestSupport.connectionConfig(
            queryTimeout = Maybe.Present(PgTestSupport.must(DurationMillis.parse(250L)))
          )
          Scope.run {
            for
              _ <- env.eventStore.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("qt-0", "Ev", 1L))
              )
              shortPool <- PgPool.scoped(
                shortCfg,
                PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
              )
              shortStore = PgEventStore(shortPool, env.storeConfig)
              locked <- Promise.init[Unit, Any]
              releaseLock <- Promise.init[Unit, Any]
              holder <- Fiber.initUnscoped {
                Abort.run[EventStoreError] {
                  env.eventStore.withTransaction { tx =>
                    for
                      _ <- tx.query(
                        PgQuery
                          .sql(
                            s"SELECT stream_id FROM ${env.layout.streamsTable} WHERE stream_id = "
                          )
                          .param(PgParam.Text(stream.value))
                          .sql(" FOR UPDATE")
                      )
                      _ <- locked.completeUnitDiscard
                      _ <- releaseLock.get
                    yield ()
                  }
                }
              }
              _ <- Scope.ensure(releaseLock.completeUnitDiscard.andThen(holder.getResult.unit))
              _ <- locked.get
              timedOutRes <- Abort.run[EventStoreError](
                shortStore.append(
                  stream,
                  ExpectedVersion.Exact(StreamVersion.first),
                  Chunk(PgTestSupport.proposedJson("qt-1", "Ev", 2L))
                )
              )
              _ <- releaseLock.completeUnitDiscard
              holderRes <- holder.get
              // Pool recovers immediately and commits the retry cleanly once the lock is released!
              afterRes <- shortStore.append(
                stream,
                ExpectedVersion.Exact(StreamVersion.first),
                Chunk(PgTestSupport.proposedJson("qt-1", "Ev", 2L))
              )
            yield
              assert(holderRes.isSuccess)
              assert(timedOutRes match
                case Result.Failure(EventStoreError.StorageError(msg)) =>
                  msg.contains("timed out")
                case _ => false)
              assert(
                afterRes.nextExpectedVersion == Maybe.Present(
                  PgTestSupport.must(StreamVersion.parse(2L))
                )
              )
          }
        }
      }
    }

    "enforces configured queryTimeout when withTransaction COMMIT blocks on a deferred unique check and keeps pool healthy" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "committo") { env =>
          val deferredTable = s"${env.schema.asString}.deferred_keys"
          val shortCfg = PgTestSupport.connectionConfig(
            queryTimeout = Maybe.Present(PgTestSupport.must(DurationMillis.parse(250L)))
          )
          Scope.run {
            for
              _ <- env.pool.execute(
                PgQuery.sql(
                  s"CREATE TABLE $deferredTable (k INT NOT NULL UNIQUE DEFERRABLE INITIALLY DEFERRED)"
                )
              )
              shortPool <- PgPool.scoped(
                shortCfg,
                PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
              )
              shortStore = PgEventStore(shortPool, env.storeConfig)
              inserted <- Promise.init[Unit, Any]
              releaseHolder <- Promise.init[Unit, Any]
              holder <- Fiber.initUnscoped {
                Abort.run[EventStoreError] {
                  env.eventStore.withTransaction { tx =>
                    for
                      _ <- tx.execute(
                        PgQuery.sql(s"INSERT INTO $deferredTable (k) VALUES (1)")
                      )
                      _ <- inserted.completeUnitDiscard
                      _ <- releaseHolder.get
                    yield ()
                  }
                }
              }
              _ <- Scope.ensure(releaseHolder.completeUnitDiscard.andThen(holder.getResult.unit))
              _ <- inserted.get
              // INSERT succeeds immediately (constraint is INITIALLY DEFERRED); COMMIT blocks
              // waiting on holder's uncommitted row until shortCfg.queryTimeout fires!
              timedOutRes <- Abort.run[EventStoreError] {
                shortStore.withTransaction { tx =>
                  tx.execute(PgQuery.sql(s"INSERT INTO $deferredTable (k) VALUES (1)")).unit
                }
              }
              _ <- releaseHolder.completeUnitDiscard
              holderRes <- holder.get
              // Size-1 pool evicts the timed-out connection and commits a fresh transaction cleanly.
              afterRes <- shortStore.withTransaction { tx =>
                tx.execute(PgQuery.sql(s"INSERT INTO $deferredTable (k) VALUES (2)")).unit
              }
              rows <- shortPool.query(PgQuery.sql(s"SELECT k FROM $deferredTable ORDER BY k"))
            yield
              assert(holderRes.isSuccess)
              assert(timedOutRes match
                case Result.Failure(EventStoreError.StorageError(msg)) =>
                  msg.contains("COMMIT timed out")
                case _ => false)
              assert(afterRes == ())
              assert(rows.length == 2)
          }
        }
      }
    }

    "enforces configured queryTimeout when schema bootstrap blocks on an advisory lock and keeps pool healthy" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "bootto") { env =>
          val shortCfg = PgTestSupport.connectionConfig(
            queryTimeout = Maybe.Present(PgTestSupport.must(DurationMillis.parse(250L)))
          )
          Scope.run {
            for
              shortPool <- PgPool.scoped(
                shortCfg,
                PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
              )
              locked <- Promise.init[Unit, Any]
              releaseLock <- Promise.init[Unit, Any]
              holder <- Fiber.initUnscoped {
                Abort.run[EventStoreError] {
                  env.eventStore.withTransaction { tx =>
                    for
                      _ <- tx.query(
                        PgQuery
                          .sql("SELECT pg_advisory_xact_lock(")
                          .param(PgParam.Int64(env.layout.bootstrapLockKey.toLong))
                          .sql("::bigint)")
                      )
                      _ <- locked.completeUnitDiscard
                      _ <- releaseLock.get
                    yield ()
                  }
                }
              }
              _ <- Scope.ensure(releaseLock.completeUnitDiscard.andThen(holder.getResult.unit))
              _ <- locked.get
              timedOutRes <- Abort.run[EventStoreError](
                PgEventStore.open(shortPool, env.storeConfig)
              )
              _ <- releaseLock.completeUnitDiscard
              holderRes <- holder.get
              // Size-1 pool evicts the timed-out bootstrap connection and initializes cleanly once released.
              reopened <- PgEventStore.open(shortPool, env.storeConfig)
              appended <- reopened.append(
                PgTestSupport.streamId("after-bootstrap-timeout"),
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("bt-1", "Ev", 1L))
              )
            yield
              assert(holderRes.isSuccess)
              assert(timedOutRes match
                case Result.Failure(EventStoreError.StorageError(msg)) =>
                  msg.contains("bootstrap") && msg.contains("timed out")
                case _ => false)
              assert(appended.nextExpectedVersion == Maybe.Present(StreamVersion.first))
          }
        }
      }
    }
  }
end PgEventStoreIntegrationTest
