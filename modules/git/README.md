# Offline stream journal

Use `eventing-git` on the JVM, Scala Native or Scala.js with Node.js on Linux and macOS.
Install Git on PATH and use a trusted clone. Node.js uses the built-in child process
module. Link Scala.js as CommonJS or ES modules. The Native host uses POSIX process
groups and nonblocking local sockets.

Use `eventing-git-core` for portable values, planning, verification and format 1
codecs. This module also works in browsers. See the
[sbt dependency examples](../../docs/_docs/guides/getting-started.md#adding-dependencies).

A journal orders each stream separately. Use an EventStore for a global log.

## From local acceptance to publication

Reserve a branch on `origin` for journal data only. Use 1 to 128 ASCII letters, digits,
hyphens or underscores, starting with a letter. Authorize writers and protect the branch
at the remote. A digest detects changed content. Your host decides which writers to trust.
Use a separate clone for a different origin. Linked worktrees share one pending ref.

The following example starts a new stream. Keep the original batch for retries.
For an existing stream, use the last tail from `preview` as the base.

```scala
import kyo.Path
import kyo.{Abort, Async, Chunk, <}
import moonrockz.eventing.{EventId, StreamId}
import moonrockz.eventing.git.*

val proposal = for
  branch <- Branch.parse("events")
  stream <- StreamId.parse("team/A")
  key    <- BatchId.parse("west-1")
  first  <- EventId.parse("w1")
  second <- EventId.parse("w2")
  batch  <- Batch.create(key, stream, Prefix.empty,
              Vector(Event(first, Chunk[Byte](1)), Event(second, Chunk[Byte](0, -1))))
yield (Journal.open(Path("."), branch), batch)

def publish(journal: Journal, batch: Batch): SyncResult < (Async & Abort[GitError]) =
  for
    _      <- journal.append(batch)
    result  <- journal.sync()
  yield result
```

On JVM and Native, `new Journal(java.nio.file.Path.of("."), branch)` also works.
Both entry points use the same local queue and branch format. A Native or Node.js
writer can continue from an existing JVM journal without a data migration.

Handle the parse result before calling the effectful workflow. `append` returns
`Queued` or the existing `Published` receipt. Stop after `append` to work offline.
`pending` includes conflicts. `published` reads the last verified revision locally.
`prepare` and `sync` contact origin. A prepared push alone leaves local receipts unchanged.
Interrupting a push stops the local Git process and its transport. The remote may already
have accepted the batch. After interruption or a lost reply, call `sync` again and retry
the original batch for its final placement.

- `Confirmed` covers the captured selection. Check the returned queue for later arrivals.
- `Deferred` means the attempt limit was reached. The default is three, configurable from
  one to sixteen. An I/O error can also stop sync. Retry with the original queue intact.
- `Conflicted` identifies the proposal, observed prefix and reason. A blocked proposal
  blocks subsequent work on its stream. Other streams can advance. Only return
  `Decision.AcceptReplay` after checking the proposal against the supplied stream.
  A retry can run that callback again. Keep it pure.

Use `revision.scan(cursor)` for published work. Commit the returned cursor only after
processing all entries. Persist it with `encode` and reopen with `Cursor.decode`.
On `Diverged`, rebuild from a verified revision. On `HistoryReplaced`, investigate the
remote branch before restoring it or selecting a new branch.

## Seal and recover a prefix

Read `revision.history.archiveEntries(stream, through)` from a published revision.
Use `Source.parse` with the branch name and that revision's full commit ID.
Call `Archive.seal` with the source, stream, entries, report schema and canonical summary
bytes. Pass the record to `journal.sync(archives = Vector(record))`. If another writer
advanced the parent first, refresh the revision and seal again. Exact retries are safe.

1. Read the archive ID from a trusted published manifest. Check for pending work and
   conflicts. Pass the resulting `Publication`, supported schema, retained reader and
   report comparison to `archive.verify`. Decoding the record alone cannot authorize eviction.
2. Under the host lock, refresh publication and retention. Call `cache.evict` with the
   evidence and these fresh decisions. Atomically install the returned cache before
   removing redundant files. Keep the last committed cache after an interruption.
3. While offline, serve the summary and handle `DetailUnavailable` explicitly. Restore
   with `archive.restore` on a complete retained read. Swap in the verified result only
   on success. For queries, call `report` with the verified archive boundary digest
   and the consecutive tail after `through`. Writers recover from events or a Snapshot.

Run the [two-clone examples](src/test/scala/moonrockz/eventing/git/GitAcceptance.scala)
and the [eviction and restore examples](../git-core/src/test/scala/moonrockz/eventing/git/ArchiveAcceptance.scala)
with `mise run test:jvm`, `mise run test:js` or `mise run test:native`.

## Limits and rollback

A batch holds 1 to 4096 events and at most 4 MiB of payload. Encoded blobs including
the whole pending queue are limited to 8 MiB each. The tree holds at most 1024 files and
32 MiB of blob data. The host verifies complete revisions. A concurrent writer can fill
a stream between acceptance and publication. A capacity conflict keeps the proposal local.

To roll back, stop sync, export pending work with `Batch.encode`, and preserve the shared
local ref under `refs/eventing/journals/` and the dedicated remote branch. Git retains
the authoritative detail. Existing stores need no migration.
