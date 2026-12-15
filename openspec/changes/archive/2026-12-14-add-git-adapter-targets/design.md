# Design

## Context

A Node.js service records batch A offline. A Native process in a second clone must read
A after publication and publish a summary that a JVM reader can verify.

## Goals / Non-Goals

Share the Git protocol, effects and validation. Require Git on PATH and a trusted clone
on Linux or macOS. No browser, new wire format, release or change to eventing-core.

## Decisions

### API-1. Portable path (Call)

Keep new Journal(java.nio.file.Path, Branch) on JVM and Native. Accept kyo.Path on
Node.js and offer Journal.open(kyo.Path, Branch) across targets. Preserve the typed
Receipt and SyncResult workflows with Async and Abort[GitError]. Use the same immutable
proposal and archive values as the Scala port of 8fd25bd. A host changes only I/O.

### GIT-1. Scoped commands (Call)

Use one argument vector, fixed Git configuration, sanitized environment and byte limits.
Avoid a shell. Discard stderr. Start and register cleanup in the same Scope step.
On the JVM keep ProcessBuilder. On Node.js use asynchronous child_process with a new
process group. On Native use POSIX spawn with a new process group, bounded socket reads
and cooperative waits. Scala Native does not enumerate descendants and Kyo Command
cannot create a separate group. Keep mutable buffers private to one command.
Fail on malformed output, spawn failure and premature input failure. Never clear A
on an interrupted push. A later sync must check the remote because it could have accepted A.

### CI-1. One test suite (Call)

Run the same GitAcceptance scenarios on all targets. Use platform helpers only for
process and file fixtures. Extend the inventory to ten three-target modules plus IndexedDB.
Keep historical release checks unchanged. Use the JS API inputs for the unified site.

## Risks / Trade-offs

Pipes can block a runtime or outlive interruption. Test a blocked transport and data larger
than a pipe. Bound output before decoding. Check exact bytes across runtimes and keep branch
leases and replacement checks shared.

## Migration Plan

Use the existing branch and queue. To roll back, resume in a JVM clone on the same
format. No migration of event or archive data is necessary.

### I/O safety (Call)

Observe Node stdin errors before accepting a zero exit. On Native, connect Git to a local socket pair.
Send input with MSG_NOSIGNAL and shut down the write direction after the last byte.
A seekable file offset cannot prove consumption because Git can map large files.
