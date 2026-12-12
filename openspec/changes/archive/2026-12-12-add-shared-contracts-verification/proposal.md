# Proposal: `add-shared-contracts-verification`

## Why

`moonrockz/eventing` and `moonrockz/eventing-scala` interoperate through versioned cross-runtime contracts (`contracts/`). `moonrockz/eventing` published `contracts/` `v0.1.0` at commit `5cdf1e628ee4c2e8609b33c0603399ac4eed1450` with SHA-256 manifest integrity (`MANIFEST.sha256`) and three active vector suites (`core/v1/primitives.json`, `wire/v1/vectors.json`, `postgres/v1/wire-vectors.json`). Without consuming and verifying these vectors offline across JVM, Scala.js, and Scala Native, subtle drift in identifier validation, 64-bit decimal precision, externally tagged JSON encodings, or PostgreSQL wire semantics can go undetected.

## What Changes

- Copy the pinned `contracts/` `v0.1.0` snapshot verbatim from `moonrockz/eventing` (`5cdf1e628ee4c2e8609b33c0603399ac4eed1450`) into `contracts/` and record the contract pin in `PORTING.md`.
- Add a pure Scala sbt plugin `project/ContractsPlugin.scala` providing `validateContracts` (`mise run validate:contracts`, wired into `mise run validate` and CI `Lint and validate`) that enforces strict semver `VERSION`, `LC_ALL=C` sorted SHA-256 `MANIFEST.sha256` integrity, and valid JSON syntax for every `.json` file under `contracts/`.
- Add a private cross-target verification module `modules/contracts` (`eventing-contracts-verify`, aggregated across JVM, Scala.js, and Scala Native, using sbt `Test / sourceGenerators` to embed `contracts/` with zero duplicated JSON files) executing:
  - All 340 primitive boundary vectors in `contracts/core/v1/primitives.json`.
  - Canonical wire-vector verification across `contracts/wire/v1/vectors.json` (`core`, `jsonl`, `sqlite`, `indexeddb`).
  - Canonical PostgreSQL wire-vector verification across all 28 sections in `contracts/postgres/v1/wire-vectors.json`.

## Capabilities

### New Capabilities

- `shared-contracts-verification`: Pinned offline cross-runtime contract snapshot (`contracts/` `v0.1.0`), pure Scala manifest and JSON validator (`mise run validate:contracts`), and cross-target JVM/Scala.js/Scala Native contract vector verification suites (`modules/contracts`).

### Modified Capabilities

None.

## Impact

- Adds `contracts/` (`v0.1.0`), `project/ContractsPlugin.scala`, and cross-target test module `modules/contracts` (`contractsJVM`, `contractsJS`, `contractsNative`).
- Updates `build.sbt`, `.config/mise/config.toml` (`validate:contracts`, `validate`, `test:jvm`, `test:js`, `test:native`), `PORTING.md`, and `README.md`.
- Zero changes to public library APIs unless a genuine contract mismatch is discovered and fixed.
