# sqlite-connection-schema Specification

## Purpose

Defines the validated SQLite storage configuration, three-target `kyo-sql-sqlite` database opening
behavior, connection pragma initialization, idempotent `STRICT` schema setup with non-mutating
schema version guards, safe database closing lifecycle, and FIFO exclusive connection
serialization for `eventing-sqlite`. Ported from `sqlite-connection-schema` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Validated SQLite storage configuration
When a caller constructs a SQLite storage configuration, the system SHALL represent the storage mode as an explicit choice between in-memory storage and a validated file path paired with a file journal mode, SHALL enforce a non-negative bounded busy timeout, and SHALL require an explicit `EventClock` value.

#### Scenario: Empty or reserved file path is rejected
- **WHEN** a caller constructs a `SqliteFilePath` from an empty string, a string with ASCII control characters, a string with leading or trailing whitespace, or the reserved literal `":memory:"`
- **THEN** construction fails with a typed `SqliteConfigError` naming the violated path rule

#### Scenario: Negative or out-of-range busy timeout is rejected
- **WHEN** a caller constructs a `BusyTimeout` from a negative millisecond value or a value above `3_600_000` milliseconds
- **THEN** construction fails with a typed `SqliteConfigError` naming the invalid timeout value

#### Scenario: In-memory configuration cannot request file WAL mode
- **WHEN** a caller constructs an in-memory `SqliteConfig` via `SqliteConfig.inMemory`
- **THEN** the configuration type provides no file journal mode field, making WAL mode on an in-memory database unrepresentable

### Requirement: Target-gated database opening and storage modes
The SQLite adapter SHALL support the JVM, Scala.js (Node.js), and Scala Native targets using `kyo-sql-sqlite` without JDBC, SHALL open both in-memory and file-backed databases on every supported runtime, SHALL fail with `SqliteOpenError.UnsupportedTargetStorage` when a JavaScript runtime lacks native FFI or filesystem support, and SHALL preserve zero database dependencies on `eventing-core`.

#### Scenario: JVM, Scala.js (Node.js), and Scala Native open both in-memory and file-backed databases
- **WHEN** a caller opens a `SqliteDatabase` on JVM, Scala.js (Node.js), or Scala Native with either an in-memory configuration or a valid file path configuration
- **THEN** the database opens cleanly and is ready for store operations

#### Scenario: Browser or unsupported FFI JavaScript runtime fails with UnsupportedTargetStorage
- **WHEN** `SqliteDatabase.open` runs in an environment where the `kyo-ffi` loader reports `Unsupported`
- **THEN** opening aborts with `SqliteOpenError.UnsupportedTargetStorage` naming target `"js"`

#### Scenario: Core module remains free of SQLite and database dependencies
- **WHEN** the workspace builds and tests across JVM, Scala.js, and Scala Native
- **THEN** `eventing-core` retains zero SQLite or `kyo-sql` dependencies and all `eventing-sqlite` classpaths remain free of `org.openjdk.jmh`

### Requirement: Connection pragma initialization
When a SQLite database connection opens, the system SHALL enable foreign key enforcement (`PRAGMA foreign_keys = ON`), SHALL apply the configured busy timeout (`PRAGMA busy_timeout`), and SHALL activate `PRAGMA journal_mode = WAL` with `PRAGMA synchronous = NORMAL` for file-backed WAL databases or `PRAGMA journal_mode = DELETE` for file-backed DELETE databases, without attempting to switch an in-memory database into file WAL mode.

#### Scenario: File-backed WAL database enables WAL, NORMAL synchronous, foreign keys, and busy timeout
- **WHEN** a file-backed database opens with `FileJournalMode.Wal` and a busy timeout of `5000` milliseconds
- **THEN** the connection operates with `foreign_keys = 1`, `busy_timeout = 5000`, `journal_mode = "wal"`, and `synchronous = 1`

#### Scenario: File-backed DELETE database activates DELETE journal mode, foreign keys, and busy timeout
- **WHEN** a file-backed database opens with `FileJournalMode.Delete` and a busy timeout of `1200` milliseconds
- **THEN** the connection operates with `foreign_keys = 1`, `busy_timeout = 1200`, and `journal_mode = "delete"`

#### Scenario: In-memory database enables foreign keys and busy timeout without failing on WAL
- **WHEN** an in-memory database opens with a busy timeout of `2000` milliseconds
- **THEN** the connection operates with `foreign_keys = 1`, `busy_timeout = 2000`, and `user_version = 1` without attempting to switch the in-memory database into file WAL mode

### Requirement: Idempotent strict schema bootstrap and version guard
When a SQLite database opens, the system SHALL initialize `STRICT` tables for `eventing_events` (with its partial `stream_type` index), `eventing_checkpoints`, and `eventing_snapshots` idempotently inside a `BEGIN IMMEDIATE` transaction, SHALL record `PRAGMA user_version = 1` on fresh databases, and SHALL reject opening a database whose `PRAGMA user_version` is negative or greater than `1` without modifying the database file or its journal mode.

#### Scenario: Reopening an existing database preserves all data
- **WHEN** an initialized file-backed database with committed rows is closed and opened again
- **THEN** schema initialization succeeds without altering or deleting existing rows

#### Scenario: Newer unsupported schema version fails cleanly on open without modifying the file
- **WHEN** a caller opens a file-backed database in `delete` journal mode whose stored `PRAGMA user_version` is `2`
- **THEN** opening aborts with `SqliteOpenError.UnsupportedSchemaVersion(found = 2, maxSupported = 1)` and the file retains `user_version = 2`, `journal_mode = "delete"`, zero eventing tables, and all existing legacy rows untouched

### Requirement: Safe database closing lifecycle
When a caller closes an opened `SqliteDatabase`, the system SHALL drain any active operation holding the exclusive connection gate uninterruptibly, SHALL release underlying resources idempotently, and SHALL cause subsequent store and SQL helper operations against that closed database to abort with `EventStoreError.StorageError`.

#### Scenario: Closing a database twice succeeds without error
- **WHEN** a caller invokes `close` on an already-closed `SqliteDatabase`
- **THEN** the second call returns cleanly without error and `isClosed` remains `true`

#### Scenario: Store and SQL helper operations after close return typed storage errors
- **WHEN** a caller invokes `execute`, `query`, `queryOne`, or store operations after closing the database
- **THEN** the operation aborts with `EventStoreError.StorageError`

### Requirement: Exclusive connection serialization across shared database operations
When multiple asynchronous fibers share one `SqliteDatabase` instance across store operations or database SQL helper calls, the system SHALL serialize access through a single FIFO exclusive connection gate held for the entire operation or transaction boundary (including async inline projection hooks).

#### Scenario: Concurrent async operations sharing one database serialize in FIFO order
- **WHEN** operation A holds the exclusive connection gate while yielding asynchronously and operation B starts concurrently on the same `SqliteDatabase`
- **THEN** operation B waits until operation A finishes and releases the gate, never observes uncommitted rows, and never encounters a nested-transaction error

#### Scenario: Closing waits for an active operation before releasing the connection
- **WHEN** `close` is called while operation A holds the exclusive connection gate
- **THEN** `close` waits uninterruptibly until operation A completes before closing the underlying SQLite client, and any operation queued after `close` observes the closed state and aborts with `EventStoreError.StorageError`
