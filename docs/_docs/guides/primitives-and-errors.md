---
title: Primitives & Errors
---

# Primitives & Errors

`eventing-core` follows *Domain Modeling Made Functional* (DMMF): parse untrusted raw values once at the boundary into zero-overhead `opaque type` domain values, and represent every expected failure as a closed Scala 3 `enum`.

## Validated Identifiers and Coordinates

All identifier and coordinate types expose a smart constructor (`parse`) returning `kyo.Result[E, T]` and total accessors:

| Type | Rule | Error Type |
| --- | --- | --- |
| [[moonrockz.eventing.StreamId]], [[moonrockz.eventing.StreamType]], [[moonrockz.eventing.EventId]], [[moonrockz.eventing.EventType]], [[moonrockz.eventing.CorrelationId]], [[moonrockz.eventing.CausationId]], [[moonrockz.eventing.ProjectionName]] | Non-empty, non-blank, no leading/trailing whitespace, no control characters, UTF-16 length `<= 256` | [[moonrockz.eventing.IdentifierError]] |
| [[moonrockz.eventing.ContentType]] | Non-empty `type/subtype` with one `/`, no whitespace, no control characters, UTF-16 length `<= 256` | [[moonrockz.eventing.IdentifierError]] |
| [[moonrockz.eventing.StreamVersion]], [[moonrockz.eventing.GlobalPosition]], [[moonrockz.eventing.SnapshotVersion]] | Strictly positive 64-bit integer (`>= 1L`) | [[moonrockz.eventing.NonPositiveError]] / [[moonrockz.eventing.OverflowError]] |
| [[moonrockz.eventing.Timestamp]] | Non-negative epoch milliseconds (`>= 0L`) | [[moonrockz.eventing.TimestampError]] |
| [[moonrockz.eventing.SchemaVersion]], [[moonrockz.eventing.BatchSize]] | Strictly positive 32-bit integer (`>= 1`) | [[moonrockz.eventing.NonPositiveError]] |
| [[moonrockz.eventing.RetryPolicy]] | Strictly positive attempt ceiling (`>= 1`) | [[moonrockz.eventing.RetryPolicyError]] |

```scala
import kyo.Result
import moonrockz.eventing.*

val parsed: Result[IdentifierError, (StreamId, EventType)] =
  for
    streamId <- StreamId.parse("account-42")
    eventType <- EventType.parse("account.deposited")
  yield (streamId, eventType)

val version: Result[NonPositiveError, StreamVersion] =
  StreamVersion.parse(1L)

val batch: Result[NonPositiveError, BatchSize] =
  BatchSize.parse(100)
```

## Optimistic Concurrency with `ExpectedVersion`

Every `EventStore.append` takes an [[moonrockz.eventing.ExpectedVersion]] enum instead of magic sentinel integers:

- `ExpectedVersion.NoStream` — Stream must not exist yet.
- `ExpectedVersion.StreamExists` — Stream must already have at least one event.
- `ExpectedVersion.Exact(version)` — Stream head must equal `version` (`StreamVersion >= 1L`).
- `ExpectedVersion.Any` — Unconditional append regardless of current stream version.

```scala
import kyo.Maybe
import moonrockz.eventing.{ExpectedVersion, StreamVersion}

val noStreamOk: Boolean = ExpectedVersion.NoStream.matches(Maybe.empty)
val exactOk: Boolean = ExpectedVersion.Exact(StreamVersion.first).matches(Maybe.Present(StreamVersion.first))
```

## Three-Layer Error Discipline

1. **Pure domain errors (`kyo.Result[E, A]`):** Smart-constructor failures (`IdentifierError`, `NonPositiveError`, `OverflowError`, `TimestampError`, `RetryPolicyError`, `CodecError`) and `Decider` rejections (`Result.Failure(rejection)`). Never throw exceptions.
2. **Imperative shell failures (`Abort[EventStoreError]`):** Infrastructure and concurrency failures (`ConcurrencyConflict`, `DuplicateEventId`, `CodecError`, `InvalidStream`, `StorageError`) live explicitly in the Kyo effect row.
3. **Explicit clocks and IDs:** Pass [[moonrockz.eventing.EventClock]] and [[moonrockz.eventing.IdGenerator]] explicitly so every workflow stays deterministic in tests.
