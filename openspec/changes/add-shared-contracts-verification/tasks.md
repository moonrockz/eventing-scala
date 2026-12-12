# Tasks: `add-shared-contracts-verification`

Bead: eventing-scala-x98

## 1. Pinned contracts snapshot and pure Scala validator

- [x] 1.1 Copy `contracts/` `v0.1.0` verbatim from `moonrockz/eventing` (`5cdf1e628ee4c2e8609b33c0603399ac4eed1450`) and record the contract pin in `PORTING.md` and `README.md`.
- [x] 1.2 Implement `project/ContractsPlugin.scala` providing `validateContracts` (strict semver `VERSION`, UTF-8 byte-sorted `MANIFEST.sha256` completeness and SHA-256 verification, strict JSON validation for every `.json` file under `contracts/`) and `generateFixtureSource` for `Test / sourceGenerators`, and wire `mise run validate:contracts` into `mise run validate`.

## 2. Cross-target contract verification module (`modules/contracts`)

- [x] 2.1 Register `contracts` (`modules/contracts`, JVM/JS/Native, `publish / skip := true`) in `build.sbt` and `.config/mise/config.toml` (`test:jvm`, `test:js`, `test:native`), feeding embedded `contracts/` files via `Test / sourceGenerators`.
- [x] 2.2 Implement `CorePrimitivesContractTest` executing all 340 vectors from `contracts/core/v1/primitives.json` across JVM, Scala.js, and Scala Native.
- [x] 2.3 Implement `WireVectorsContractTest` verifying all sections of `contracts/wire/v1/vectors.json` (core, JSONL, SQLite, IndexedDB) across JVM, Scala.js, and Scala Native.
- [x] 2.4 Implement `PostgresWireContractTest` verifying all 28 sections of `contracts/postgres/v1/wire-vectors.json` across JVM, Scala.js, and Scala Native.

## 3. Verification, code review, archival, and PR

- [ ] 3.1 Run `Strict` verification (`mise run check`, plus negative control verifying `validateContracts` rejects tampered files/manifests), run read-only Code Review, fix all findings, archive `add-shared-contracts-verification`, run Delivery Manager PR checkpoint, and open PR #13.
