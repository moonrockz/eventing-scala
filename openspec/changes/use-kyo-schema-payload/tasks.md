# Tasks

Bead: `eventing-scala-9gj.6`

## 1. Standards and build wiring

- [ ] 1.1 Record the 2026-12-11 Owner decision in `CODING_STANDARDS.md`, `PORTING.md`,
  `.agents/skills/code-review/SKILL.md`, and `.agents/skills/scala-kyo-guide/SKILL.md`.
- [ ] 1.2 Add `kyo("kyo-schema")` to `eventing-core` and `kyo("kyo-schema-json") % Test` to
  `eventing-core` in `build.sbt`. Verify `checkKyoDependencies` passes.

## 2. Migrate Payload.Json to kyo.Structure.Value

- [ ] 2.1 Update `Payload.Json` in `Events.scala` to hold `kyo.Structure.Value` and remove
  `JsonValue.scala` (`JsonValue`, `JsonNumber`, `JsonNumberError`).
- [ ] 2.2 Remove `JsonValueTest.scala` and update `EventsTest`, `PrimitivesLaws`, `EventCodecTest`,
  `EventCodecUpcastingAcceptance`, and `CodecUpcasterLaws` to use `kyo.Structure.Value`, adding a
  `kyo.Json` encode/decode round-trip test for `Payload.Json` on all three targets.

## 3. Verification and archive

- [ ] 3.1 Run `mise run check` (`Strict`) on JVM, Scala.js, and Scala Native.
- [ ] 3.2 Run a read-only code review, fix any confirmed findings, sync `event-primitives` main
  spec, and archive `use-kyo-schema-payload`.
