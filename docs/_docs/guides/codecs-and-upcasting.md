---
title: Codecs & Upcasting
---

# Codecs & Upcasting

Events persist longer than application versions. `eventing-core` never serializes Scala class names or relies on runtime reflection. Instead, every event type defines an explicit [[moonrockz.eventing.EventCodec]] type class mapping between domain events `E` and wire [[moonrockz.eventing.EncodedEvent]] values (`EventType`, `SchemaVersion`, `Payload`).

## Explicit `EventCodec`

[[moonrockz.eventing.Payload]] is a closed ADT with two variants:

- `Payload.Json(value: kyo.Structure.Value)` — Structured JSON payload.
- `Payload.Binary(bytes: kyo.Chunk[Byte], contentType: ContentType)` — Opaque binary bytes paired with a validated MIME `ContentType`.

```scala
import kyo.Chunk
import kyo.Result
import kyo.Structure
import moonrockz.eventing.*

enum ItemEvent:
  case Added(sku: String, qty: Int)

object ItemEvent:
  def codec: Result[IdentifierError, EventCodec[ItemEvent]] =
    EventType.parse("item.added").map { addedType =>
      EventCodec.instance(
        encode = { case ItemEvent.Added(sku, qty) =>
          val body = Structure.Value.Record(
            Chunk(
              "sku" -> Structure.Value.Str(sku),
              "qty" -> Structure.Value.Integer(qty.toLong)
            )
          )
          Result.succeed(EncodedEvent(addedType, SchemaVersion.first, Payload.Json(body)))
        },
        decode = (eventType, payload) =>
          if eventType != addedType then Result.fail(CodecError.UnknownEventType(eventType))
          else
            payload match
              case Payload.Json(Structure.Value.Record(fields)) =>
                val map = fields.toMap
                (map.get("sku"), map.get("qty")) match
                  case (Some(Structure.Value.Str(sku)), Some(Structure.Value.Integer(qty)))
                      if qty >= Int.MinValue.toLong && qty <= Int.MaxValue.toLong =>
                    Result.succeed(ItemEvent.Added(sku, qty.toInt))
                  case _ =>
                    Result.fail(CodecError.MalformedPayload(eventType, "expected sku (string) and qty (32-bit int)"))
              case Payload.Json(_) =>
                Result.fail(CodecError.MalformedPayload(eventType, "expected JSON object"))
              case Payload.Binary(_, _) =>
                Result.fail(CodecError.PayloadMismatch(eventType, PayloadKind.Json, PayloadKind.Binary))
      )
    }
```

## Read-Time Schema Evolution with `Upcaster`

An [[moonrockz.eventing.Upcaster]] transforms older `(EventType, Payload)` wire forms into current wire forms on read without mutating the immutable event log. Compose multiple steps with `Upcaster.pipeline` or `andThen`, and attach the pipeline to any codec with `codec.withUpcaster(upcaster)`:

```scala
import kyo.Chunk
import kyo.Result
import moonrockz.eventing.*

val pipeline: Result[IdentifierError, Upcaster] =
  for
    legacyType <- EventType.parse("item.added.v1")
    currentType <- EventType.parse("item.added")
  yield
    val renameLegacyAdded = Upcaster.forEventType(
      legacyType,
      payload => Result.succeed((currentType, payload))
    )
    Upcaster.pipeline(Chunk(renameLegacyAdded))
```

Note that `codec.withUpcaster(pipeline)` runs the upcaster before `decode` while leaving `encode` untouched so new writes always emit the latest schema.
