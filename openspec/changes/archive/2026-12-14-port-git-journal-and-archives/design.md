# Design

## Context

West queues two events at prefix 4. East publishes a close at version 5. West must keep
the proposal until the application permits replay or the branch proves exact acceptance.
The source is moonrockz/eventing PR #34, archived change add-git-journal-and-archives.

## Goals / Non-Goals

Read and write format 1 on the same branch as MoonBit. Keep local receipts durable.
A report can replace a disposable copy for queries. Writers still use events or a Snapshot.
No global order, history deletion, package release or implicit network operation.

## Decisions

### LOG-1. Freeze proposals (Call)

BatchId uses EventId rules. Batch pairs that key with StreamId, original Prefix and 1–4096
events with unique EventId values and at most 4 MiB total opaque bytes. History indexes
batch and event identities across streams. append returns Result[JournalError, History].
Exact retries are idempotent. Reject unpaired UTF-16 surrogates before hashing or storing any text. Placement hashes the preceding digest and framed proposal.
A scan checks every saved prefix at a batch boundary and includes new streams.

### GIT-1. Exchange one immutable revision (Call)

Journal.append returns Receipt (Queued or Published) with typed Kyo failure. Use Git
plumbing without checkout, index, inherited Git variables, replace objects or hooks.
A compare-and-swap of the shared pending ref pins one queue and published parent.
Prepare takes one snapshot before fetching origin. Validate type, size, paths, canonical
manifest and blobs, archive locators and prefix extension before adoption. Require Git ancestry and preservation of every previous archive and stream prefix. Bound each blob
to 8 MiB, the tree to 32 MiB and 1024 files. Reconcile in order. Block dependencies
per stream and reserve exact capacity only for accepted work. Default to rejecting replay.
Push one child with an exact lease or create an orphan root. Re-read after push, even on
failure. Retry the frozen selection at most 1–16 times. Adopt by comparing the latest
local ref and removing only exact matches. Return confirmed, deferred or conflicts.

### ARC-1. Bind reports to detail (Call)

Archive.seal and decode return Result[ArchiveError, Archive]. Use SHA-256, big-endian
lengths, UTF-8 and exact binary payloads. Check placement, count and identities. An archive
must name the branch and a retained ancestor with the same prefix. A new record must name the exact observed parent on each attempt. An exact retry can keep its original locator. Verification requires
a trusted publication, schema, fresh retained read and report comparison. Only matching
evidence and a fresh publication and retention check permit eviction. Restore constructs
a complete replacement. The host owns the lock and atomic swap. Report checks its boundary
and consecutive tail before combining once.

### Differences from the source

| Decision | Scala form and reason |
| --- | --- |
| Call | eventing-git-core holds portable journal and archives on JVM, JS and Native. This keeps JSON and hashing out of the base domain. |
| Call | eventing-git runs Git on JVM with ProcessBuilder and Kyo effects. This is the platform host equivalent of the MoonBit native process adapter. |
| Call | Immutable vectors, checked products, enum errors, Result folds and Abort replace arrays, mutation and raise. Scala names use camelCase. |
| Call | Use a supplemental manifest at the PR commit. Keep the v0.5.0 manifest unchanged. The two TypeScript edits and shared contracts addition do not change Scala behavior. |
| Call | Register four coordinates for future builds. Use real Git tests and portable laws. EventStore conformance remains with existing adapters. |

## Risks / Trade-offs

Digests detect changes. The application must trust the branch authority separately.
A refused push or a failed read leaves durable pending work. Archive publication requires a
refresh if the selected source becomes stale. Git retains reachable history.

## Migration Plan

Opt in with a dedicated branch on origin. Stop sync to roll back. Keep the pending ref and
retained commits. Existing adapters require no migration.
