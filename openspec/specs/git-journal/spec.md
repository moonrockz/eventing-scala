# git-journal Specification

## Purpose

Exchange named streams of event batches through a dedicated Git branch. A writer can record work offline and learn which batches have reached the shared branch.

## Requirements

### Requirement: Local acceptance
WHEN a writer supplies a stream, its expected version and a nonempty batch with stable identities, the journal SHALL accept the complete batch once at the expected version or return a typed failure without a partial append.

#### Scenario: Two queued batches
- **WHEN** a writer appends two events at version 4 while offline
- **THEN** the local tail is 6, both events are pending publication and a different batch expecting 4 fails

#### Scenario: Interrupted write
- **WHEN** a writer stops before it commits the batch
- **THEN** a reader observes the previous complete prefix

### Requirement: Identity across retries
WHEN a batch identity repeats, the journal SHALL match its original stream, expected base, ordered event identities and content before returning the existing receipt.

#### Scenario: Lost response
- **WHEN** a client retries a published batch after losing its response
- **THEN** it observes the published receipt and no new events

#### Scenario: Changed content
- **WHEN** a retry changes one payload or a new batch reuses an event identity
- **THEN** the journal reports an identity conflict and preserves the original

### Requirement: Isolated synchronization
WHEN a caller requests synchronization, the adapter SHALL use only the configured journal branch for publication, validate the entire candidate tree and preserve the working branch, index and files.

#### Scenario: Fresh clone
- **WHEN** a clone with staged source changes adopts an existing journal
- **THEN** the staged files and source HEAD stay unchanged and the journal reads the remote streams

#### Scenario: Unsafe or unknown format
- **WHEN** a fetched tree contains a link, invalid stream path, unknown format or broken batch
- **THEN** synchronization fails before adoption and the last verified view stays readable

### Requirement: Concurrent publication
WHEN the remote tip changes during publication, the adapter SHALL preserve pending work, fetch the new tip and reconcile against its verified history before another bounded publication attempt.

#### Scenario: Independent writes
- **WHEN** two clones publish separate streams while another local append arrives
- **THEN** a subsequent sync includes each batch once and retains any unacknowledged local batch

#### Scenario: Storage limit
- **WHEN** a local batch would exceed a known journal size limit
- **THEN** the writer receives a size error and the queue stays unchanged

#### Scenario: Concurrent storage growth
- **WHEN** a remote append prevents an approved local replay from fitting its stream
- **THEN** the adapter retains that proposal as a capacity conflict and publishes other eligible streams that fit

#### Scenario: Divergent decisions
- **WHEN** two clones close the same open stream with incompatible outcomes
- **THEN** the published prefix stays intact, the pending close remains recoverable and the caller receives a conflict

#### Scenario: Compatible additions
- **WHEN** the caller explicitly permits a compatible pending batch after validating it against the new prefix
- **THEN** the new version follows the published tail and all previously published versions and event identities stay fixed

### Requirement: Read progress
WHEN a reader resumes a journal scan, the journal SHALL identify the verified revision and per-stream prefixes and require a rebuild or report divergence when a prefix is incompatible.

#### Scenario: Same length, different contents
- **WHEN** a reader presents a cursor for another prefix of the same length
- **THEN** the reader receives a divergence result and cannot silently skip the replacement events

#### Scenario: Separate clocks
- **WHEN** two streams each have version 1
- **THEN** both appear in enumeration without a shared global event position

### Requirement: Git adapter targets
WHEN a caller uses the Git journal on the JVM, Scala Native or Scala.js on Node.js on a supported POSIX host, the adapter SHALL use the same Git format, offline queue, publication checks, archive validation and typed errors.

#### Scenario: Exchange across hosts
- **WHEN** a caller queues a binary batch, publishes it and seals an archive in a trusted clone
- **THEN** another host can read the same events, verify the archive and extend the history without changing the product checkout

#### Scenario: Interrupted transport
- **WHEN** a fiber is interrupted while a Git push waits on a local transport
- **THEN** the adapter stops Git and its transport and preserves the queue for readback

#### Scenario: Invalid Git output
- **WHEN** Git output exceeds the byte limit or has invalid UTF-8
- **THEN** the adapter returns a typed failure without adopting the output

#### Scenario: Incomplete input
- **WHEN** the host reports a failed input transfer even though Git exits successfully
- **THEN** the adapter returns a typed error and releases the process before the next command
