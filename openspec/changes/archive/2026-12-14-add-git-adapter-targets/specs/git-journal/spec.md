## ADDED Requirements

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
