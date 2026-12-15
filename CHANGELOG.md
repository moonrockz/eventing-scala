# Changelog

All notable changes to Eventing for Scala are listed here, newest first.
Versions follow [Semantic Versioning](https://semver.org); while the version
is 0.x, a minor release can contain breaking changes.

<!-- git-cliff: end of header -->


## [0.7.0] - 2026-12-15

Record events offline and share them through a dedicated Git branch. Each stream
has its own order. Applications that need a global position can keep using
`EventStore`.

- **Offline journals** — With `eventing-git`, append batches locally, preview pending
  changes, then call `sync` to publish and fetch. Inspect conflicts before replaying
  a batch.
- **Verifiable archives** — Use `eventing-git-core` to verify format 1 archives
  against a trusted publication before evicting or restoring local history. Scala
  and MoonBit can read each other's archives.

Both modules target the JVM, Scala.js and Scala Native. The Git adapter requires
Git on PATH and uses Node.js on Scala.js. Browser applications can use
`eventing-git-core` on its own.

### Features

- *(git)* Port offline journals and verifiable stream archives ([#25](https://github.com/moonrockz/eventing-scala/pull/25)) by @DamianReeves
- *(git)* Support Scala Native and Scala.js on Node.js ([#26](https://github.com/moonrockz/eventing-scala/pull/26)) by @DamianReeves

**Full changelog**: https://github.com/moonrockz/eventing-scala/compare/v0.6.0...v0.7.0

## [0.6.0] - 2026-12-13

Fallible APIs return `kyo.Result`. Update call sites that build identifiers, decide
commands, encode or upcast events, write Given-When-Then assertions, or parse storage
settings. Match `Result.Success` and `Result.Failure`.

- **Breaking:** smart constructors, `Decider.decide`, codecs, upcasters, test-kit
  assertions, and storage parsers return `kyo.Result`. `Decider.combine` keeps `Either`
  for a command, event, or rejection that is a sum of two types.
- **Documentation:** the Scaladoc site navigation and guide highlighting work on
  Scaladoc 3.9.0.
- **Software factory:** contributor tooling uses managed Mission Control 0.16.0 and
  mission-control-tools 0.5.0.
- **CI:** one job fills a complete offline dependency cache for the rest of the
  workflow, and sbt 2 stores its task disk cache with a weekly rotation on `main`.

While the version is 0.x, a minor release can contain breaking changes. Scala and Kyo
stay on 3.9.0 and 1.0.0-RC7.

### Breaking changes

- Replace Either with kyo.Result across fallible contracts and parsers ([#23](https://github.com/moonrockz/eventing-scala/pull/23))

### Bug fixes

- *(docs)* Patch Scaladoc 3.9.0 navigation script and guide highlighting ([#22](https://github.com/moonrockz/eventing-scala/pull/22)) by @DamianReeves

### Refactoring

- [**breaking**] Replace Either with kyo.Result across fallible contracts and parsers ([#23](https://github.com/moonrockz/eventing-scala/pull/23)) by @DamianReeves

### Build and CI

- Complete offline dependency cache and sbt 2 hermetic task disk cache ([#20](https://github.com/moonrockz/eventing-scala/pull/20)) by @DamianReeves

### Maintenance

- *(factory)* Integrate managed Mission Control 0.16.0 and tools 0.5.0 software factory ([#21](https://github.com/moonrockz/eventing-scala/pull/21)) by @DamianReeves

**Full changelog**: https://github.com/moonrockz/eventing-scala/compare/v0.5.0...v0.6.0




## [0.5.0] - 2026-12-12

This is the first release of Eventing for Scala on Maven Central. It brings the Event Sourcing
primitives of [moonrockz/eventing](https://github.com/moonrockz/eventing) to Scala 3, with
[Kyo](https://github.com/getkyo/kyo) for effects.

- **Pure core:** `eventing-core` has `Decider`, `View` and `Reactor`, event codecs and upcasters, and
  the contracts for event, checkpoint and snapshot stores.
- **Storage:** choose in-memory, JSONL files, SQLite, PostgreSQL or browser IndexedDB. SQLite,
  PostgreSQL and IndexedDB can update inline projections in the same transaction as the events. The
  SQLite and PostgreSQL adapters do not use JDBC.
- **Tests:** `eventing-testkit` has Given-When-Then specifications for deciders, and
  `eventing-conformance` checks that your own store follows the store contracts.
- **Platforms:** every module runs on the JVM, Scala.js and Scala Native, except
  `eventing-indexeddb`, which is for browsers (Scala.js only).
- **Documentation:** start with the
  [guides and API reference](https://moonrockz.github.io/eventing-scala/).

The group ID is `io.github.moonrockz`. This release uses Scala 3.9.0 and Kyo 1.0.0-RC7, which is a
release candidate. Until version 1.0.0, a minor release can contain breaking changes.

### Features

- *(core)* Port wave A pure core capabilities (event-primitives, decider-view-reactor, event-codec-upcasting) ([#5](https://github.com/moonrockz/eventing-scala/pull/5)) by @DamianReeves
- *(wave-b)* Port event-store-contract, testing-kits, and in-memory-event-store ([#7](https://github.com/moonrockz/eventing-scala/pull/7)) by @DamianReeves
- *(jsonl)* Port Wave C JSONL EventStore adapter (eventing-jsonl) ([#8](https://github.com/moonrockz/eventing-scala/pull/8)) by @DamianReeves
- *(sqlite)* Port eventing-sqlite (Wave D.1) over kyo-sql-sqlite ([#9](https://github.com/moonrockz/eventing-scala/pull/9)) by @DamianReeves
- *(postgres)* Port Wave D.2 eventing-postgres and real-PostgreSQL conformance testing ([#10](https://github.com/moonrockz/eventing-scala/pull/10)) by @DamianReeves
- *(indexeddb)* Port eventing-indexeddb (Wave E) ([#12](https://github.com/moonrockz/eventing-scala/pull/12)) by @DamianReeves
- *(contracts)* Sync and verify shared cross-runtime contracts v0.1.0 ([#13](https://github.com/moonrockz/eventing-scala/pull/13)) by @DamianReeves
- *(docs)* Add unified Scaladoc 3 documentation site and verified Scala 3 examples ([#14](https://github.com/moonrockz/eventing-scala/pull/14)) by @DamianReeves
- *(release)* Add Maven Central publishing and release pipeline ([#15](https://github.com/moonrockz/eventing-scala/pull/15)) by @DamianReeves

### Refactoring

- *(core)* Use kyo-schema Structure.Value for Payload.Json and record Kyo policy ([#6](https://github.com/moonrockz/eventing-scala/pull/6)) by @DamianReeves

### Documentation

- State functional Scala, DMMF, ADT and Scala simplicity rules for the port ([#2](https://github.com/moonrockz/eventing-scala/pull/2)) by @DamianReeves
- *(openspec)* Propose the wave A port changes (pure core) ([#4](https://github.com/moonrockz/eventing-scala/pull/4)) by @DamianReeves

### Build and CI

- Exclude JMH that Kyo RC7 kyo-kernel declares at compile scope ([#3](https://github.com/moonrockz/eventing-scala/pull/3)) by @DamianReeves

### Maintenance

- Initial Scala 3.9 and sbt 2.x repository setup by @DamianReeves
- Set up the Mission Control software factory ([#1](https://github.com/moonrockz/eventing-scala/pull/1)) by @DamianReeves
- Record remaining Owner decisions and add reliable sbt TestCountPlugin ([#11](https://github.com/moonrockz/eventing-scala/pull/11)) by @DamianReeves


