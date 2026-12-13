package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*
import scala.collection.mutable

class EventMetadataTest extends Test[Any]:
  "EventMetadata" - {
    "stores optional tracing IDs and custom attributes immutably" in {
      val empty = EventMetadata.empty
      assert(empty.correlationId == Maybe.empty)
      assert(empty.causationId == Maybe.empty)
      assert(empty.entries == Chunk.empty)
      assert(empty.get("tenant") == Maybe.empty)
      assert(!empty.contains("tenant"))
      assert(empty == EventMetadata())

      val checks =
        for
          corr <- CorrelationId.parse("corr-1")
          caus <- CausationId.parse("caus-1")
        yield
          val withTrace = empty
            .withCorrelationId(Maybe.Present(corr))
            .withCausationId(Maybe.Present(caus))
            .withCustom("tenant", "acme")
            .withCustom("actor", "alice")

          val updated = withTrace.withCustom("tenant", "globex")
          val removed = updated.withoutCustom("actor")
          val cleared = removed.withCorrelationId(Maybe.empty).withCausationId(Maybe.empty)

          assert(empty.correlationId == Maybe.empty)
          assert(empty.causationId == Maybe.empty)
          assert(empty.entries == Chunk.empty)
          assert(withTrace.correlationId == Maybe.Present(corr))
          assert(withTrace.causationId == Maybe.Present(caus))
          assert(withTrace.get("tenant") == Maybe.Present("acme"))
          assert(withTrace.get("actor") == Maybe.Present("alice"))
          assert(withTrace.contains("tenant"))
          assert(withTrace.entries == Chunk(("actor", "alice"), ("tenant", "acme")))
          assert(withTrace.get("tenant") == Maybe.Present("acme"))
          assert(updated.get("tenant") == Maybe.Present("globex"))
          assert(updated.get("actor") == Maybe.Present("alice"))
          assert(removed.get("actor") == Maybe.empty)
          assert(removed.entries == Chunk(("tenant", "globex")))
          assert(cleared.correlationId == Maybe.empty)
          assert(cleared.causationId == Maybe.empty)
          assert(removed.correlationId == Maybe.Present(corr))
          true

      assert(checks == Result.Success(true))
    }

    "isolates caller-owned mutable Map after construction" in {
      val input = mutable.Map("region" -> "us-east", "tenant" -> "acme")
      val result =
        for
          corr <- CorrelationId.parse("corr-iso")
          caus <- CausationId.parse("caus-iso")
        yield
          val meta = EventMetadata(
            correlationId = Maybe.Present(corr),
            causationId = Maybe.Present(caus),
            custom = input
          )
          input.update("region", "eu-west")
          input.update("injected", "bad")
          (meta.get("region"), meta.get("injected"), meta.entries)

      assert(
        result == Result.Success(
          (
            Maybe.Present("us-east"),
            Maybe.empty,
            Chunk(("region", "us-east"), ("tenant", "acme"))
          )
        )
      )
    }

    "compares independent of insertion order and orders keys by source string order" in {
      val m1 = EventMetadata.empty
        .withCustom("aa", "second")
        .withCustom("z", "first")
      val m2 = EventMetadata.empty
        .withCustom("z", "first")
        .withCustom("aa", "second")

      assert(m1 == m2)
      assert(m1.entries == Chunk(("z", "first"), ("aa", "second")))
      assert(m1.entries == m2.entries)
    }
  }
end EventMetadataTest
