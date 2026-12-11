# Proposal

## Why

Wave C introduces durable filesystem-backed JSONL persistence (`eventing-jsonl`) for `EventStore`,
`CheckpointStore`, and `SnapshotStore` across JVM, Scala.js (Node.js), and Scala Native (Owner
decision, 2026-12-11). Before implementing the storage engine or OS filesystem runtime, the
workspace needs the pure format, configuration, filename-stem, torn-tail log scanner, and open
filesystem port abstractions.

## What Changes

- Add the `jsonl` (`modules/jsonl`, `eventing-jsonl`) cross-project sbt module (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` (depending on `core`,
  `kyo("kyo-schema-json")`, and `kyo("kyo-system")`; test scope depending on `testkit` and
  `conformance`), aggregate all three targets in `root`, and wire `jsonlJVM`, `jsonlJS`, and
  `jsonlNative` into `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- Port `jsonl-format-and-config` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into package
  `moonrockz.eventing.jsonl`:
  - Validated configuration primitives and errors (`JsonlConfigError`, `JsonlOpenError`,
    `JsonlRootDir`, `JsonlLayout`, `SyncPolicy`, `RecoveryPolicy`, `LockTimeout`, `StaleLockTtl`,
    `JsonlConfig`).
  - Collision-free cross-platform ASCII filename stem (`SafeFileStem` in `<slug>--<16-hex-fnv1a64>`
    form) for `StreamId` and `ProjectionName`.
  - Pure JSONL wire codec built on `kyo.Json` and `kyo.Structure.Value` (`kyo-schema-json`) with
    externally tagged `Payload` unions (`{"json":...}` / `{"binary":{"content_type":...,"data_base64":...}}`),
    strict RFC 4648 Base64 validation, exact 64-bit integer coordinates, multi-event `BatchPosition`
    framing, and strict RFC 3629 UTF-8 validation (`JsonlCodec`, `JsonlFormatError`,
    `DecodedEventLine`, `StoreManifest`, `CheckpointRecord`).
  - Pure tail-recursive byte scanner (`LogScanner.scanLogBytes`, `ScannedEventRecord`,
    `LogScanOutcome`) classifying `Complete`, recoverable EOF `TornTail`, and fatal
    `MidFileCorruption`.
  - Open `JsonlFileSystem` port (`FsPath`, `ByteOffset`, `ByteLength`, `LockMode`, `JsonlFsError`)
    and deterministic Kyo `AtomicRef`/`Meter`-backed `InMemoryFileSystem` supporting simulated torn
    tails, corruption, and lock timeouts.
- Add unit tests and property laws (`ConfigAndStemLaws`, `CodecAndScannerLaws`) running on JVM,
  Scala.js, and Scala Native.

## Capabilities

### New Capabilities

- `jsonl-format-and-config`: Pure JSONL wire format, validated store configuration, collision-free
  filename stems, torn-tail vs. mid-file corruption scanner, and open filesystem port with an
  in-memory test backend across JVM, Scala.js, and Scala Native.

### Modified Capabilities

None.

## Out of Scope

- The `JsonlStore`, `JsonlEventStore`, `JsonlCheckpointStore`, and `JsonlSnapshotStore` storage
  engine (covered by `port-jsonl-event-store`).
- The OS-backed `OsFileSystem` runtime, cross-process locking, and disk conformance/acceptance
  suites (covered by `port-jsonl-runtime-and-recovery`).

## Tracking

- Wave epic: `eventing-scala-9gj.3`
- Bead: `eventing-scala-9gj.3.1`

## Impact

- Module: `eventing-jsonl` (`modules/jsonl`), cross-built and tested on JVM, Scala.js, and Scala
  Native.
- Dependencies: `eventing-core`, `kyo("kyo-schema-json")`, `kyo("kyo-system")` (JMH excluded via
  `kyo(...)`); `% Test` on `eventing-testkit` and `eventing-conformance`.
- `.config/mise/config.toml` updated to include `jsonlJVM`, `jsonlJS`, and `jsonlNative`.
