# Tasks

Bead: `eventing-scala-9gj.1.3`

Each task follows `CODING_STANDARDS.md` (functional Scala, DMMF and algebraic data types) and the
[design](design.md). Start after the types of `port-event-primitives` that the change uses
(`EventType`, `SchemaVersion`, `Payload`, `EventId`, `EventMetadata`, `ProposedEvent`,
`StoredEvent`) are on the wave A integration branch. Port each source test with its code: the source
files are in `pkgs/eventing`, `tests/core-laws` and `tests/core-acceptance` at the commit pinned in
`PORTING.md`.

## 1. Tracer bullet: a bank account codec round trip on three targets

Bead: `eventing-scala-9gj.1.3`

- [ ] 1.1 Add `CodecError`, `EncodedEvent` with `toProposedEvent`, and the `EventCodec` type class
  with `apply`, `instance` and `decodeEncoded` (CODEC-1, CODEC-2).
- [ ] 1.2 Add the bank account codec fixture of the source acceptance suite in `src/test/scala`, as a
  `given EventCodec`.
- [ ] 1.3 Add the acceptance leaves "Encoded event round-trips through decode" and "Renamed internal
  type retains wire compatibility" (with the renamed ledger codec of the source, which decodes the
  encoded value) to `EventCodecUpcastingAcceptance`. Run `mise run test` and read
  the `kyo-test:` count line of the JVM, Scala.js and Scala Native.

## 2. Typed errors and stored events

- [ ] 2.1 Add the decode of each error case to the fixture, and the acceptance leaves for an unknown
  event type, an incompatible payload variant and a malformed payload.
- [ ] 2.2 Add `decodeStored`, which keeps the stored `EventType` and `SchemaVersion` (CODEC-4).
- [ ] 2.3 Port the tests of `codec_test.mbt` that need no upcaster (`Payload::kind and
  EncodedEvent ...`, `EventCodec round-trips ...`, `EventCodec reports typed CodecError ...`).

## 3. Upcasters

- [ ] 3.1 Add the `Upcast` type alias and `Upcaster` with `identity`, `apply`, `andThen`,
  `pipeline` and `forEventType` (CODEC-3).
- [ ] 3.2 Add `withUpcaster` (CODEC-4).
- [ ] 3.3 Add the acceptance leaves for an unmatched event, a multi-step chain, an empty pipeline,
  and the wave A part of "Historical v1 event decodes as current domain event".
- [ ] 3.4 Port the tests of `codec_test.mbt` that need upcasters (`Upcaster identity ...`,
  `Upcaster pipeline stops immediately ...`, `EventCodec::with_upcaster ...`), and add a test of a
  50,000-step pipeline on the three targets.

## 4. Laws

- [ ] 4.1 Add `CodecUpcasterLaws` (`PropertyTest`) with one law for each row of the laws table in the
  design, and the scenarios "A failed step stops the pipeline", "Encode is not changed by an
  upcaster" and "Round trip through a codec with an upcaster".

## 5. Parity and documentation

- [ ] 5.1 Give each public item a Scaladoc comment in Simplified Technical English. The Scaladoc of
  `EventCodec` says where to define the `given`, and the Scaladoc of `decodeStored` says that the
  result keeps the stored `EventType`.
- [ ] 5.2 Check each source requirement, public function, law and scenario against the Scala change
  or a row of the differences table. Update the `event-codec-upcasting` row of `PORTING.md`, and
  record in the wave B epic bead that the in-memory store part of the "Historical v1 event"
  scenario moves to wave B.
- [ ] 5.3 Run `mise run check` (Strict) on the integration branch of wave A.

## Workflow follow-up

- Follow `AGENTS.md` for the code review, the archive, the bead closure and the release.
