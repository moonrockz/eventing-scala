# Tasks

Bead: `eventing-scala-9gj.3.1`

## 1. Tracer bullet: build wiring, configuration, and safe file stems

- [x] 1.1 Add `jsonl` (`modules/jsonl`, `eventing-jsonl`) cross-project (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` depending on `core`,
  `kyo("kyo-schema-json")`, and `kyo("kyo-system")` (and `% Test` on `testkit` and `conformance`),
  aggregate all three targets in `root`, and add `jsonlJVM`, `jsonlJS`, and `jsonlNative` to
  `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- [x] 1.2 Implement `JsonlConfigError`, `JsonlOpenError`, `JsonlRootDir`, `JsonlLayout`,
  `SyncPolicy`, `RecoveryPolicy`, `LockTimeout`, `StaleLockTtl`, and `JsonlConfig` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlConfig.scala`, and `SafeFileStem`
  (exact FNV-1a-64 `<slug>--<16hex>` parity with MoonBit) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/SafeFileStem.scala`.
- [x] 1.3 Add `JsonlConfigAndStemTest.scala` and `ConfigAndStemLaws.scala` verifying config bounds,
  path rule precedence (including full source whitespace set), explicit layout requirement, unsafe
  characters, Windows reserved names, `SafeFileStem` `_` preservation and 48-char-before-dash-trim
  golden vectors (`A_B`, 47 `a` + `.b`, Unicode-only, `é🌙`), lone UTF-16 surrogate rejection
  (`\uD800` / `\uDC00`), case-only collision resistance, and exact MoonBit FNV-1a-64 golden digests
  on JVM, Scala.js, and Scala Native.

## 2. Wire codec, strict UTF-8/Base64, and pure log scanner

- [x] 2.1 Implement `JsonlFormatError`, `BatchPosition`, `DecodedEventLine`, `StoreManifest`,
  `CheckpointRecord`, strict RFC 3629 UTF-8 validation, `java.util.Base64` with strict RFC 4648
  checks (accepting unpadded `AA`/`AAA` on read, emitting canonical padded output), strict RFC 8259
  lexical/depth/size pre-scanner, persistable `Payload.Json` validation, same-stream validated
  `encodeEventBatch`, version-before-layout `decodeManifest`, and `JsonlCodec` (backed by `kyo.Json`
  and `kyo.Structure.Value`) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlCodec.scala`.
- [x] 2.2 Implement `ScannedEventRecord`, `LogScanOutcome` (`Complete`, `TornTail`,
  `MidFileCorruption`, `OffsetOverflow`), and pure `@tailrec` `LogScanner.scanLogBytes` (complete
  logs, EOF truncated line/invalid UTF-8/malformed JSON/trailing empty line/incomplete batch ->
  `TornTail`, complete LF-terminated `UnsupportedRecordVersion` or semantic/duplicate-key/batch
  error at EOF -> fatal `MidFileCorruption`, mid-file corruption -> `MidFileCorruption`, checked
  64-bit `ByteOffset` arithmetic -> `OffsetOverflow`) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/LogScanner.scala`.
- [x] 2.3 Add `JsonlCodecAndScannerTest.scala` and `CodecAndScannerLaws.scala` covering JSON and
  Binary externally tagged unions, bidirectional MoonBit v1 golden fixtures for all 4 document
  kinds, persistable JSON rejection (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`,
  non-finite `Decimal`, lone UTF-16 surrogates), strict RFC 8259 syntax rejection (`01`, `1.`,
  `"\q"`, raw NUL/LF in strings, duplicate keys, depth/collection/exponent limits), Base64 matrix
  (`""`, `AA==`, `AAA=`, `AA`, `AAA`, `AB==`, `AAB=`, `AA=A`, `AAA=AAAA`, whitespace, URL-safe),
  `Long.MaxValue` and `> 2^53 - 1` lossless coordinates, optional field omission, mixed-stream
  `encodeEventBatch` rejection, `v: 2` LF-terminated EOF fatal regression, `OffsetOverflow`
  boundaries (`Long.MaxValue` empty, exact fit, max+1, unterminated tail at max), `TornTail`, and
  `MidFileCorruption` on JVM, Scala.js, and Scala Native.

## 3. Open filesystem port and in-memory test backend

- [x] 3.1 Implement `FsPath` (strict `parse` precedence and lexical child-containment `join`),
  `FileStat`, `ByteOffset` (with checked `advance`/`advanceLong`), `ByteLength`, `LockMode`,
  `JsonlFsError`, and `trait JsonlFileSystem` in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/JsonlFileSystem.scala`, and `AtomicRef` +
  `Meter.initMutexUnscoped`-backed `InMemoryFileSystem` (mapping `Abort[Closed]`, bumping file
  `generation` on replacement) in
  `modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/InMemoryFileSystem.scala`.
- [x] 3.2 Add unit tests for `FsPath` (`parse` and `join` edge cases: empty, control chars,
  Unicode edge whitespace, leading/trailing spaces, separators, `.`/`..`, drive/UNC forms),
  `ByteOffset`/`ByteLength` bounds and overflow, shared `JsonlFileSystem` contract edge cases
  (parent creation, sorted non-hidden `listFiles`, absent `fileStat`/`fileSize`, missing
  `readRange`/`repairPrefix`, EOF vs out-of-range `IoFailure`, synthetic `2^32`/`Long.MaxValue`
  range guards), and `InMemoryFileSystem` fiber tests (typed body failure, forced timeout without
  body execution, cancellation + reacquisition, concurrent append without lost bytes).

## 4. Verification and review

- [x] 4.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for `core`, `testkit`, `conformance`, `memory`, and `jsonl`, and confirm zero
  `org.openjdk.jmh` on `jsonlJVM/Compile/fullClasspath`, `jsonlJS/Compile/fullClasspath`, and
  `jsonlNative/Compile/fullClasspath`.
- [x] 4.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-jsonl-format-and-config`, and fix all confirmed findings before merging into `campaign/wave-c`.
