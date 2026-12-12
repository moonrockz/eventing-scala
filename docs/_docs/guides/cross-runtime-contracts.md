---
title: Cross-Runtime Contracts
---

# Cross-Runtime Contracts

`moonrockz/eventing-scala` (Scala 3) and [moonrockz/eventing](https://github.com/moonrockz/eventing) (MoonBit + TypeScript SDK) interoperate over a versioned, language-neutral `contracts/` directory containing golden boundary vectors and canonical wire encodings.

## Pinned Contract Bundle (`contracts/` `v0.1.0`)

The repository keeps a verbatim offline snapshot of `contracts/` at the root:

- `contracts/VERSION` — Strict `MAJOR.MINOR.PATCH` semantic version (`0.1.0`).
- `contracts/MANIFEST.sha256` — UTF-8 byte-sorted (`LC_ALL=C`) SHA-256 digest list covering every contract file.
- `contracts/core/v1/primitives.json` — 340 boundary test vectors across all 7 identifier types, `ContentType`, positive 64-bit coordinates, `Timestamp`, positive 32-bit values, and `RetryPolicy`.
- `contracts/wire/v1/vectors.json` — Canonical externally tagged camelCase wire vectors for core, JSONL, SQLite, and IndexedDB types (preserving 64-bit decimal strings above `2^53 - 1`, `__proto__` custom metadata keys, and `"NaN"` / `"Infinity"` / `"-Infinity"` double tokens).
- `contracts/postgres/v1/wire-vectors.json` — All 28 PostgreSQL wire sections, including `RawSql` JSONB `?` to `??` escaping, `PgQuery`, `EventNotification`, MVCC snapshots (`PgXid8` up to `UInt64` max), advisory lock keys below `-2^53`, and typed errors.

## Offline Verification Commands

```shell
mise run validate:contracts   # checks VERSION semver, MANIFEST.sha256 digests/order, and RFC 8259 JSON
mise run test:jvm             # runs CorePrimitivesContractTest, WireVectorsContractTest, PostgresWireContractTest
mise run test:js              # runs the same contract suites on Scala.js (Node.js)
mise run test:native          # runs the same contract suites on Scala Native
```

All contract vectors are embedded into `modules/contracts` via sbt `Test / sourceGenerators` directly from `contracts/`, guaranteeing a single source of truth with zero duplicated fixture files.
