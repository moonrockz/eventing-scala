package moonrockz.eventing.git

import kyo.{Maybe, Result}
import kyo.test.*
import moonrockz.eventing.{EventId, SchemaVersion, StreamVersion}
import ArchiveError.*

class ArchiveAcceptance extends Test[Any]:
  import Examples.*
  private val state = Publication.Published(ok(ArchiveRevision.parse("r1")), archive.identity)
  private def proof(p: Publication) = archive.verify(p, schema)(
    (s, id, v) =>
      if s == source && id == stream && v == two then Maybe.Present(entries) else Maybe.empty,
    (data, detail) =>
      if data == bytes("one") && detail == entries then Reports.Reproduced else Reports.Mismatch
  )

  "archive recovery" - {
    "requires a complete retained copy, trusted publication and reproducible reports" in {
      assert(proof(Publication.Pending) == Result.fail(PendingEvents))
      assert(proof(Publication.Conflicted) == Result.fail(UnresolvedConflict))
      assert(
        proof(
          Publication.Published(ok(ArchiveRevision.parse("r1")), archive.summaryDigest)
        ) == Result.fail(ManifestMismatch)
      )
      assert(archive.summary(ok(SchemaVersion.parse(2))) == Result.fail(UnsupportedSchema))
      assert(
        archive.verify(state, schema)(
          (_, _, _) => Maybe.empty,
          (_, _) => Reports.Reproduced
        ) == Result.fail(DetailUnavailable)
      )
      assert(
        archive.verify(state, schema)(
          (_, _, _) => Maybe.Present(entries),
          (_, _) => Reports.Mismatch
        ) == Result.fail(ReportMismatch)
      )
      assert(archive.restore(Maybe.Present(entries.take(1))) == Result.fail(PrefixMismatch))
      assert(
        archive.restore(Maybe.Present(entries.map(_.copy(canonical = bytes("wrong"))))) == Result
          .fail(PrefixMismatch)
      )
      assert(
        Vector(
          Vector.empty[ArchiveEntry],
          entries.reverse,
          entries.drop(1),
          entries.map(_.copy(id = ok(EventId.parse("dup"))))
        )
          .forall(es =>
            Archive.seal(source, stream, es, schema, bytes("one")) == Result.fail(InvalidPrefix)
          )
      )
    }
    "rechecks live state, preserves the old value across interruption and restores in order" in {
      val evidence = ok(proof(state))
      val original = ok(archive.restore(Maybe.Present(entries)))
      def evict(now: Publication) = original.evict(evidence, Retention.EvictLocalCopy, now)
      assert(original.evict(evidence, Retention.Hold, state) == Result.fail(RetentionHold))
      assert(evict(Publication.Pending) == Result.fail(PendingEvents))
      assert(evict(Publication.Conflicted) == Result.fail(UnresolvedConflict))
      assert(
        evict(Publication.Published(ok(ArchiveRevision.parse("r2")), archive.identity)) == Result
          .fail(RevisionChanged)
      )
      val different = ok(Archive.seal(source, stream, entries, schema, bytes("other")))
      assert(
        ok(different.restore(Maybe.Present(entries)))
          .evict(evidence, Retention.EvictLocalCopy, state) == Result.fail(ManifestMismatch)
      )
      val evicted = ok(evict(state))
      assert(ok(original.detail) == entries && evicted.detail == Result.fail(DetailUnavailable))
      assert(evicted.archive.restore(Maybe.empty) == Result.fail(DetailUnavailable))
      assert(ok(evicted.archive.summary(schema)) == bytes("one"))
      val restored = ok(evicted.archive.restore(Maybe.Present(entries)))
      assert(evicted.detail == Result.fail(DetailUnavailable) && ok(restored.detail) == entries)
    }
    "combines only a consecutive tail at the verified boundary" in {
      val three = ok(StreamVersion.parse(3))
      val next = ArchiveEntry(stream, three, ok(EventId.parse("third")), bytes("later"))
      assert(!archive.covers(stream, three) && archive.covers(stream, two))
      assert(
        archive.report(schema, archive.prefixDigest, Vector(next))((_, es) =>
          archive.count + es.size
        ) == Result.succeed(3L)
      )
      assert(
        archive.report(schema, archive.prefixDigest, entries)((_, _) => 0) == Result.fail(
          InvalidPrefix
        )
      )
      assert(
        archive.report(schema, archive.summaryDigest, Vector(next))((_, _) => 0) == Result.fail(
          PrefixMismatch
        )
      )
    }
  }
