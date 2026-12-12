# Cross-Runtime Contracts (`moonrockz/eventing`)

This directory holds the versioned, self-contained cross-runtime contracts shared between:

- **`moonrockz/eventing`** — the MoonBit runtime (`pkgs/*`) and TypeScript/npm SDK (`sdks/ts/`, `bindings/js/`).
- **`moonrockz/eventing-scala`** — the sibling native Scala 3 + Kyo runtime (`io.github.moonrockz.eventing` across JVM, Scala.js, and Scala Native).

Both runtimes interoperate through these shared contracts rather than through a shared native FFI binary.

## Layout

| Path | Status | Contents |
| --- | --- | --- |
| `VERSION` | Active (`0.1.0`) | Semver version of the contract suite |
| `MANIFEST.sha256` | Active | Sorted SHA-256 checksums (`sha256sum -c` format) for every file under `contracts/` except `MANIFEST.sha256` |
| `core/v1/` | Active | Core primitive boundary vectors (`primitives.json`) covering all 15 domain primitives |
| `wire/v1/` | Active | Canonical externally tagged camelCase wire vectors (`vectors.json`, `wireVersion: 1`), kept byte-for-byte identical to `bindings/js/wire/vectors.json` |
| `postgres/v1/` | Active | Externally tagged PostgreSQL wire vectors (`wire-vectors.json`); normative DDL, FNV-1a lock keys, `LISTEN`/`NOTIFY` payloads, and `SequenceGapTracker` vectors follow |
| `jsonl/v1/` | Planned | MoonBit-generated JSONL v1 manifests, `SafeFileStem` tables, `SingleLog`/`PerStream` logs, checkpoints, snapshots, torn-tail vs fatal-corruption fixtures, and `store.lock` contract |
| `sqlite/v1/` | Planned | Normative SQLite DDL (`PRAGMA user_version`, WAL/busy-timeout, payload encoding) and MoonBit-seeded golden `.sqlite` fixture with expected-read manifest |

## Encoding Conventions

- **Externally tagged camelCase JSON:** Discriminated unions encode as `{"variantName": ...}`, unit variants as `{"variantName": {}}`, unit success as `{"ok": null}`, and errors as `{"err": {"errorVariant": ...}}`.
- **64-bit integer precision:** `Int64` and `UInt64` values cross JSON as base-10 decimal strings so IEEE-754 hosts (JavaScript / Scala.js) never lose precision above `2^53 - 1`.
- **Non-finite doubles:** `NaN`, `Infinity`, and `-Infinity` encode as JSON strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- **Identifier length units:** Identifier and `ContentType` length limits (`maxLength: 256`, `actualLength`) are measured in **UTF-16 code units** (matching MoonBit `String::length`, JavaScript `string.length`, and JVM/Scala `String.length`, where astral code points such as `🌙` count as 2 code units).

## Verification and Offline Consumption

Inside `moonrockz/eventing`, `mise run validate:contracts` (part of `mise run validate` and CI `Lint and validate`) verifies:

1. `contracts/VERSION` parses as a strict `MAJOR.MINOR.PATCH` semantic version.
2. Every file under `contracts/` (except `MANIFEST.sha256`) appears in `contracts/MANIFEST.sha256` in `LC_ALL=C` (UTF-8 byte) lexicographical order with a matching SHA-256 digest and no duplicates.
3. Every `.json` file under `contracts/` parses as valid JSON.
4. `contracts/wire/v1/vectors.json` is byte-for-byte identical to `bindings/js/wire/vectors.json`.
5. `contracts/core/v1/primitives.json` is synced with `tests/core-laws/primitives_contract_data_test.mbt` (whose contract assertions run on all four MoonBit targets via `mise run test`).

External consumers such as `moonrockz/eventing-scala` can pin a `moonrockz/eventing` commit or tag (for example in `PORTING.md`), copy the desired `contracts/` subdirectories into test resources, and verify digests offline against `contracts/MANIFEST.sha256` (`cd contracts && sha256sum -c MANIFEST.sha256`).

## Updating Contracts

After adding or updating any file under `contracts/`:

1. Update `contracts/VERSION` according to semantic versioning.
2. Regenerate `contracts/MANIFEST.sha256` with `moonx scripts/toolchain.mbtx scripts/validate-contracts.mbtx --update-manifest` (and sync embedded MoonBit data with `--sync` if `core/v1/primitives.json` changed).
3. Run `mise run validate:contracts` and the relevant test suites.
