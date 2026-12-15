---
title: Storage Adapters
---

# Storage Adapters

The stores in the table implement the same [[moonrockz.eventing.EventStore]], [[moonrockz.eventing.CheckpointStore]], and [[moonrockz.eventing.SnapshotStore]] contracts and pass the shared `eventing-conformance` suite.

## Choosing an Adapter

| Module | Backing Engine | Targets | Inline Projections | Typical Use |
| --- | --- | --- | --- | --- |
| `eventing-memory` | Kyo `AtomicRef` | JVM, JS, Native | — | Unit tests, fast local prototyping |
| `eventing-jsonl` | Local filesystem (`SingleLog` / `PerStream`) | JVM, JS (Node.js), Native | — | Local CLI tools, embedded logs, crash-safe file storage |
| `eventing-sqlite` | `kyo-sql-sqlite` (zero JDBC) | JVM, JS (Node.js), Native | Yes (`BEGIN IMMEDIATE`) | Desktop/edge apps, single-node durable services |
| `eventing-postgres` | `kyo-sql-postgres` (zero JDBC) | JVM, JS (Node.js), Native | Yes (same PostgreSQL tx) | Multi-node production services with `LISTEN`/`NOTIFY` & leases |
| `eventing-indexeddb` | Browser `IDBFactory` + `BroadcastChannel` | Scala.js (Browser) | Yes (same `readwrite` tx) | Offline-first browser apps, multi-tab sync |

## Offline journals and archives

Use [[moonrockz.eventing.git.Journal]] when clones need to record batches offline.
It orders events per stream. For a global position, choose an EventStore above.
The Git adapter runs on the JVM, Scala Native and Scala.js with Node.js on Linux and macOS.
Install Git on PATH and reserve a dedicated branch on a trusted origin.
Use `Journal.open(kyo.Path("."), branch)` on each target. Browser applications can
use the portable archive and journal types in `eventing-git-core`.

Call `append` to queue a complete proposal locally. Use `preview` for local work and
`published` for the last verified view. Call `sync` explicitly to exchange batches.
On a conflict, inspect both bases before permitting replay. Save a published cursor
only after consuming a complete scan. Rebuild on divergence.

[[moonrockz.eventing.git.Archive]] binds a report to a complete prefix.
Verify the trusted publication, schema, retained events and reports before evicting
a local copy. Keep authoritative history for recovery. See the
[Git journal guide](https://github.com/moonrockz/eventing-scala/blob/main/modules/git/README.md)
for replay, retention and rollback.

## `eventing-memory`

[[moonrockz.eventing.memory.InMemoryEventStore]] provides both direct `Sync` methods (`appendSync`, `readStreamSync`, `readAllSync`) and the standard `EventStore` `Async` port backed by an immutable state tree inside Kyo `AtomicRef`.

## `eventing-jsonl`

[[moonrockz.eventing.jsonl.JsonlStore]] supports two [[moonrockz.eventing.jsonl.JsonlLayout]] modes (`SingleLog` and `PerStream`), streaming torn-tail crash recovery, two-tier process/file locking, and an in-memory [[moonrockz.eventing.jsonl.InMemoryFileSystem]] for deterministic testing:

```scala
import kyo.<
import kyo.Abort
import kyo.Async
import moonrockz.eventing.EventClock
import moonrockz.eventing.Timestamp
import moonrockz.eventing.jsonl.*

def openInMemoryJsonl: JsonlStore[InMemoryFileSystem] < (Async & Abort[JsonlOpenError]) =
  for
    root <- Abort.get(JsonlRootDir.parse("/events").mapFailure(e => JsonlOpenError.IoError(e.toString)))
    fs <- InMemoryFileSystem.init
    config = JsonlConfig.directory(root, EventClock.fixed(Timestamp.zero), JsonlLayout.SingleLog)
    store <- JsonlStore.open(fs, config)
  yield store
```

## `eventing-sqlite`

[[moonrockz.eventing.sqlite.SqliteDatabase]] opens embedded SQLite databases (`SqliteStorage.Memory` or `SqliteStorage.File`) over `kyo-sql-sqlite` without JDBC, serializing operations through a strict non-reentrant FIFO connection gate. Attach transactional inline projections to [[moonrockz.eventing.sqlite.SqliteEventStore]] via `withInlineProjection`:

```scala
import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Scope
import moonrockz.eventing.EventClock
import moonrockz.eventing.Timestamp
import moonrockz.eventing.sqlite.*

def openInMemorySqlite: SqliteEventStore < (Async & Scope & Abort[SqliteOpenError]) =
  for
    db <- SqliteDatabase.scoped(SqliteConfig.inMemory(EventClock.fixed(Timestamp.zero)))
  yield db.eventStore
```

## `eventing-postgres`

`eventing-postgres` runs over `kyo-sql-postgres` (zero JDBC) and provides:

- Marten-inspired schema bootstrap and single-roundtrip `append_events` PL/pgSQL routine ([[moonrockz.eventing.postgres.PgEventStore]], [[moonrockz.eventing.postgres.PgSchemaLayout]]).
- JSONB `?` escaping and parameterized query builder ([[moonrockz.eventing.postgres.RawSql]], [[moonrockz.eventing.postgres.PgQuery]]).
- Dedicated `LISTEN`/`NOTIFY` wake-ups ([[moonrockz.eventing.postgres.PgNotificationListener]]), MVCC gap-aware catch-up ([[moonrockz.eventing.postgres.SequenceGapTracker]], [[moonrockz.eventing.postgres.GapAwareCatchUp]]), and session advisory-lock leader leases ([[moonrockz.eventing.postgres.PgLeaderCoordinator]]).
- Transactional inline projections inside the append transaction ([[moonrockz.eventing.postgres.PgInlineProjection]], [[moonrockz.eventing.postgres.PgTx]]).

```scala
import moonrockz.eventing.postgres.{PgParam, PgQuery, RawSql}

val escaped: String =
  RawSql("SELECT * FROM docs WHERE payload ? $1").prepare.asString

val query: PgQuery =
  PgQuery
    .sql("SELECT * FROM docs WHERE id = ")
    .param(PgParam.Text("doc-1"))
    .sql(" AND payload ? ")
    .param(PgParam.Text("amount"))
```

## `eventing-indexeddb-core` & `eventing-indexeddb`

`eventing-indexeddb-core` isolates pure IndexedDB storage logic ([[moonrockz.eventing.indexeddb.core.IndexedDbConfig]], lossless 8-byte unsigned big-endian `Int64` keys in [[moonrockz.eventing.indexeddb.core.IdbKeys]], [[moonrockz.eventing.indexeddb.core.IndexedDbEngine]], and [[moonrockz.eventing.indexeddb.core.InMemoryIdbBackend]]) so it compiles and tests on JVM, Scala.js, and Scala Native. `eventing-indexeddb` wraps the browser `IDBFactory` and `BroadcastChannel` APIs on Scala.js via [[moonrockz.eventing.indexeddb.IndexedDbStore]].
