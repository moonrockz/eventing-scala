# Tasks

Bead: `eventing-scala-9gj.3.1`

## 1. Tracer bullet: build wiring, configuration, and safe file stems

- [ ] 1.1 Add `jsonl` (`modules/jsonl`, `eventing-jsonl`) cross-project (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` depending on `core`,
  `kyo("kyo-schema-json")`, and `kyo("kyo-system")` (and `% Test` on `testkit` and `conformance`),
  aggregate all three targets in `root`, and add `jsonlJVM`, `jsonlJS`, and `jsonlNative` to
  `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- [ ] 1.2 Implement `JsonlConfigError`, `JsonlOpenError`, `JsonlRootDir`, `JsonlLayout`,
  `SyncPolicy`, `RecoveryPolicy`, `LockTimeout`, `StaleLockTtl`, and `JsonlConfig` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlConfig.scala`, and `SafeFileStem`
  (exact FNV-1a-64 `<slug>--<16hex>` parity with MoonBit) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/SafeFileStem.scala`.
- [ ] 1.3 Add `JsonlConfigAndStemTest.scala` and `ConfigAndStemLaws.scala` verifying config bounds,
  path rule precedence (including full source whitespace set), explicit layout requirement, unsafe
  characters, Windows reserved names, case-only collision resistance, and exact MoonBit FNV-1a-64
  golden digests on JVM, Scala.js, and Scala Native.

## 2. Wire codec, strict UTF-8/Base64, and pure log scanner

- [ ] 2.1 Implement `JsonlFormatError`, `BatchPosition`, `DecodedEventLine`, `StoreManifest`,
  `CheckpointRecord`, strict RFC 3629 UTF-8 validation, strict RFC 4648 Base64 codec, and
  `JsonlCodec` (backed by `kyo.Json` and `kyo.Structure.Value`) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlCodec.scala`.
- [ ] 2.2 Implement `ScannedEventRecord`, `LogScanOutcome`, and pure `@tailrec`
  `LogScanner.scanLogBytes` (complete logs, EOF truncated line/invalid UTF-8/incomplete batch ->
  `TornTail`, mid-file invalid UTF-8/malformed JSON/broken batch progression -> `MidFileCorruption`,
  checked 64-bit `ByteOffset` arithmetic) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/LogScanner.scala`.
- [ ] 2.3 Add `JsonlCodecAndScannerTest.scala` and `CodecAndScannerLaws.scala` covering JSON and
  Binary externally tagged unions, ambiguous/empty/duplicate-key payload rejection, `Long.MaxValue`
  and `> 2^53 - 1` lossless coordinates, optional field omission, `U+0000`/`\n`/Unicode strings,
  strict UTF-8/Base64 failure cases, multi-event batch framing, `TornTail`, and `MidFileCorruption`
  on JVM, Scala.js, and Scala Native.

## 3. Open filesystem port and in-memory test backend

- [ ] 3.1 Implement `FsPath`, `ByteOffset` (with checked `advance`), `ByteLength`, `LockMode`,
  `JsonlFsError`, and `trait JsonlFileSystem` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlFileSystem.scala`, and `AtomicRef` +
  `Meter`-backed `InMemoryFileSystem` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/InMemoryFileSystem.scala`.
- [ ] 3.2 Add unit tests for `FsPath`, `ByteOffset`/`ByteLength` bounds and overflow, and
  `InMemoryFileSystem` operations and fault injection (`setForceLockTimeout`, `injectRawFile`,
  `injectRawAppend`, `repairPrefix`, `readRange`, `listFiles`).

## 4. Verification and review

- [ ] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for `core`, `testkit`, `conformance`, `memory`, and `jsonl`, and confirm zero
  `org.openjdk.jmh` on `jsonlJVM/Compile/fullClasspath`.
- [ ] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-jsonl-format-and-config`, and fix all confirmed findings before merging into `campaign/wave-c`.
