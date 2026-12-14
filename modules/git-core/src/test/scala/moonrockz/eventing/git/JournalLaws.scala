package moonrockz.eventing.git

import kyo.{Chunk, Maybe, Result}
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.{StreamId, EventId, StreamVersion, SchemaVersion}
import java.nio.charset.StandardCharsets.UTF_8

private object Examples:
  def ok[E, A](r: Result[E, A]): A = r match
    case Result.Success(a) => a
    case _                 => throw new AssertionError(r.toString)
  def bytes(s: String): Chunk[Byte] = Chunk.from(s.getBytes(UTF_8))
  val stream = ok(StreamId.parse("team/λ"))
  val events = Vector(
    Event(ok(EventId.parse("e1")), bytes("open")),
    Event(ok(EventId.parse("e2")), Chunk[Byte](0, -1, 16))
  )
  val b = ok(Batch.create(ok(BatchId.parse("b1")), stream, Prefix.empty, events))
  val h = ok(History.empty.append(b))
  val two = ok(StreamVersion.parse(2))
  val entries = ok(h.archiveEntries(stream, two))
  val source = ok(Source.parse("events", "tip"))
  val schema = SchemaVersion.first
  val archive = ok(Archive.seal(source, stream, entries, schema, bytes("one")))
  def single(key: String, payload: Chunk[Byte], s: StreamId = stream): Batch =
    ok(
      Batch.create(
        ok(BatchId.parse(key)),
        s,
        Prefix.empty,
        Vector(Event(ok(EventId.parse(key)), payload))
      )
    )

class JournalLaws extends PropertyTest[Any]:
  import Examples.*
  private val binary = Gen.byteGen.flatMap(n => Gen.listOfN(n.toInt & 31, Gen.byteGen))

  "format 1" - {
    "preserves binary bytes and retry identity across replay and cursor recovery" - {
      forAll(binary) { data =>
        val next = single("next", data)
        val log = Vector(b, next)
        val plan = ok(h.plan(Vector(next), (_, _) => Decision.AcceptReplay))
        val restored = ok(History.fromCommitted(ok(Batch.decode(Batch.encode(log)))))
        assert(plan.history == restored && plan.additions == Vector(next))
        assert(ok(restored.append(next)) == restored)
        assert(ok(restored.since(ok(Cursor.decode(h.cursor.encode)))).map(_.batch) == Vector(next))
        assert(ok(h.plan(Vector(next))).conflicts.map(_.reason) == Vector(Block.Incompatible))
        assert(restored.tail(stream).count == 3 && restored.tail(stream) != h.tail(stream))
      }
    }
    "detects equal-length substitutions and discovers independent streams exactly once" - {
      forAll(binary) { data =>
        val other = ok(StreamId.parse("../a/b:events"))
        val a = ok(History.empty.append(single("one", data)))
        val replaced = ok(History.empty.append(single("two", data)))
        val added = single("three", data, other)
        val both = ok(a.append(added))
        assert(replaced.since(a.cursor) == Result.fail(JournalError.Diverged))
        assert(History.empty.since(a.cursor) == Result.fail(JournalError.Diverged))
        assert(ok(both.since(a.cursor)).map(_.batch) == Vector(added))
        assert(ok(both.since(both.cursor)).isEmpty)
        assert(!Batch.fileName(other).contains("/") && Batch.fileName(other).length == 71)
      }
    }
    "binds every report, source and event field and recovers the same prefix" - {
      forAll(binary, binary) { (data, summary) =>
        val detail = entries.map(_.copy(canonical = data))
        val a = ok(Archive.seal(source, stream, detail, schema, summary))
        assert(Archive.decode(a.encode) == Result.succeed(a))
        assert(Archive.seal(source, stream, detail, schema, summary) == Result.succeed(a))
        assert(ok(ok(a.restore(Maybe.Present(detail))).detail) == detail)
        val changed = detail.map(e => e.copy(canonical = e.canonical :+ 1.toByte))
        val other = ok(StreamId.parse("another"))
        val alternatives = Vector(
          Archive.seal(source, stream, changed, schema, summary),
          Archive.seal(source, stream, detail, schema, summary :+ 1.toByte),
          Archive.seal(source, stream, detail, ok(SchemaVersion.parse(2)), summary),
          Archive.seal(ok(Source.parse("other", "tip")), stream, detail, schema, summary),
          Archive.seal(ok(Source.parse("events", "next")), stream, detail, schema, summary),
          Archive.seal(source, other, detail.map(_.copy(stream = other)), schema, summary),
          Archive.seal(
            source,
            stream,
            detail.reverse.zipWithIndex.map((e, i) =>
              e.copy(version = ok(StreamVersion.parse(i + 1L)))
            ),
            schema,
            summary
          )
        )
        assert(alternatives.forall(r => ok(r).identity != a.identity))
      }
    }
  }

class FormatTest extends Test[Any]:
  import Examples.*
  "portable journal" - {
    "matches native MoonBit 8fd25bd log, path, cursor and archive bytes" in {
      val log =
        """{"format":1,"batches":[{"id":"b1","stream":"team/λ","version":"0","prefix":"c2b71a2b61d2f3f61935cba1c433da700dea87087cb3a483f8a4fdb8dbc246ac","events":[["e1","b3Blbg=="],["e2","AP8Q"]]}]}"""
      val cursor =
        """[1,[["team/λ","2","9da5a963a2ab5f7dde3069e2b657284f2d4e24dd19e4dc649e0264cec1127871"]]]"""
      val record =
        """{"format":1,"source":"events","locator":"tip","stream":"team/λ","through":"2","schema":1,"summary":"b25l","prefix_digest":"c59e27388d0bc7bc491cd11f8319cc84f9faa1315f64cb7503c28f90f0a60e66","identity":"bdd5e9940da4e02303edb92c197de1d6343ce96fe63b546690bea1e543829d64"}"""
      assert(Batch.encode(Vector(b)) == log && ok(Batch.decode(log)) == Vector(b))
      assert(
        Batch.fileName(
          stream
        ) == "s-d140f8577f13d32f14765c2da08af49f4d918728d7eb8d11c56392b5cd673ca3.json"
      )
      assert(h.cursor.encode == cursor && ok(Cursor.decode(cursor)) == h.cursor)
      assert(archive.encode == record && ok(Archive.decode(record)) == archive)
      val first = entries.take(1).map(_.copy(stream = ok(StreamId.parse("A"))))
      val vector = ok(
        Archive.seal(
          ok(Source.parse("journal", "tip")),
          ok(StreamId.parse("A")),
          first,
          schema,
          bytes("one")
        )
      )
      assert(
        vector.prefixDigest.hex == "66f4bf71f39d9f89219eee9b3e9659e59dd7740d4d633c48ed59fa068478e1f2"
      )
      assert(
        vector.identity.hex == "c19e9a58827ad69dcf761b193efdd13c811e8838d7688da51581f9efb5ca0d90"
      )
    }
    "matches SHA-256 block and length boundaries" in {
      val vectors = Vector(
        (55, "9f4390f8d30c2dd92ec9f095b65e2b9ae9b0a925a5258e241c9f1e910f734318"),
        (56, "b35439a4ac6f0948b6d6f9e3c6af0f5f590ce20f1bde7090ef7970686ec6738a"),
        (63, "7d3e74a05d7db15bce4ad9ec0658ea98e3f06eeecf16b4c6fff2da457ddc2f34"),
        (64, "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb"),
        (65, "635361c48bb9eab14198e76ea8ab7f1a41685d6ad62aa9146d301d4f17eb0ae0"),
        (119, "31eba51c313a5c08226adf18d4a359cfdfd8d2e816b13f4af952f7ea6584dcfb"),
        (120, "2f3d335432c70b580af0e8e1b3674a7c020d683aa5f73aaaedfdc55af904c21c"),
        (128, "6836cf13bac400e9105071cd6af47084dfacad4e5e302c94bfed24e013afb73e"),
        (4096, "c93eee2d0db02f10acc7460d9576e122dcf8cd53c4bf8dfcae1b3e74ebcfff5a")
      )
      assert(vectors.forall((n, expected) => Digest.text("a" * n).hex == expected))
      assert(
        Digest.text("abc").hex == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
      )
    }
    "rejects invalid boundaries, alternate encodings and lossy text" in {
      val log = Batch.encode(Vector(b))
      val cursor = h.cursor.encode
      assert(
        Vector(
          "{",
          "{}",
          log + " ",
          log.replace("\"format\":1", "\"format\":2"),
          log.replace(Prefix.empty.digest.hex, "1" * 64),
          log.replace("AP8Q", "x===")
        ).forall(s => Batch.decode(s).isFailure)
      )
      assert(
        Vector("{}", cursor + " ", cursor.replace("[1,", "[2,"), cursor.replace("\"2\"", "\"0\""))
          .forall(s => Cursor.decode(s).isFailure)
      )
      assert(
        Vector("", "   ", "\t", "\ud800").forall(s =>
          Source.parse(s, "x").isFailure && Source.parse("x", s).isFailure && ArchiveRevision
            .parse(s)
            .isFailure
        )
      )
      assert(Vector("a" * 63, "a" * 65, "F" * 64, "g" * 64).forall(s => Digest.parse(s).isFailure))
      assert(BatchId.parse("").isFailure)
      assert(Batch.create(b.id, ok(StreamId.parse("\ud800")), Prefix.empty, events).isFailure)
      assert(
        Batch
          .create(
            b.id,
            stream,
            Prefix.empty,
            Vector(Event(ok(EventId.parse("\ud801")), bytes("x")))
          )
          .isFailure
      )
      val unicode = single("🛰", bytes("ok"), ok(StreamId.parse("team/🛰")))
      assert(ok(Batch.decode(Batch.encode(Vector(unicode)))) == Vector(unicode))
      val encoded = archive.encode
      assert(
        Vector(
          "{",
          encoded + "\n",
          encoded.replace("b25l", "!"),
          encoded.replace("tip", "new"),
          encoded.replace("b25l", "dHdv"),
          encoded.replace("\"schema\":1", "\"schema\":0")
        ).forall(s => Archive.decode(s).isFailure)
      )
      assert(
        Archive.decode(encoded.replace("\"format\":1", "\"format\":2")) == Result.fail(
          ArchiveError.UnsupportedFormat
        )
      )
    }
    "bounds entire batches and rejects duplicate identities and changed retries" in {
      def make(es: Vector[Event]) = Batch.create(b.id, stream, Prefix.empty, es)
      val many = Vector.tabulate(4096)(i => Event(ok(EventId.parse(i.toString)), Chunk.empty[Byte]))
      val full = Event(ok(EventId.parse("full")), Chunk.from(Array.fill[Byte](4194304)(1)))
      assert(make(Vector.empty) == Result.fail(JournalError.EmptyBatch))
      assert(make(many).isSuccess && make(many :+ full).isFailure)
      assert(make(Vector(full)).isSuccess && make(Vector(full) ++ events).isFailure)
      assert(make(events ++ events).isFailure && History.fromCommitted(Vector(b, b)).isFailure)
      assert(h.append(ok(make(events.reverse))) == Result.fail(JournalError.IdentityConflict("b1")))
      assert(
        h.append(single("e1", bytes("changed"), ok(StreamId.parse("other")))) == Result.fail(
          JournalError.IdentityConflict("e1")
        )
      )
    }
  }
