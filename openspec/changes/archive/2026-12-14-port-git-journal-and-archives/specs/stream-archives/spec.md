# stream-archives Specification

## Purpose

Keep a verifiable summary of a stream prefix and distinguish that summary from a state snapshot used to resume a writer.

## ADDED Requirements

### Requirement: Archive evidence
WHEN a caller seals a summary, the archive service SHALL bind its schema, summary digest, record count, source identity, stream, last version, prefix digest and retained source locator to an immutable record.

#### Scenario: Stable retry
- **WHEN** a caller seals the same summary over the same verified prefix twice
- **THEN** the service returns the same record identity

#### Scenario: Later event
- **WHEN** a stream advances from version 9 to 10 after sealing
- **THEN** the record covers version 9 and exposes version 10 as outside that summary

### Requirement: Eligibility and verification
WHEN a caller requests local detail eviction, the service SHALL require an explicit retention decision, a verified summary, a complete published prefix, a successful read of the retained copy and confirmation that required reports can be rebuilt.

#### Scenario: Unpublished work
- **WHEN** a stream includes a pending event or an unresolved conflict
- **THEN** the service refuses eviction and preserves all local detail

#### Scenario: Invalid summary
- **WHEN** the summary schema is unknown, the source digest differs or a report cannot be reproduced
- **THEN** the service reports the failed condition and retains the detail

#### Scenario: Retention hold
- **WHEN** a caller supplies a hold for a closed stream
- **THEN** the service retains the complete local history

### Requirement: Safe eviction and restore
WHEN the host removes eligible detail, the service SHALL limit removal to its disposable local cache, preserve the journal and archive record and restore detail only after checking the complete prefix.

#### Scenario: Unavailable source
- **WHEN** a reader requests evicted detail while offline
- **THEN** the summary remains available and the detail result reports unavailable instead of an empty history

#### Scenario: Recover and replay
- **WHEN** a verified source becomes available again
- **THEN** the restored stream gives the original event identities and order and a writer uses normal snapshot or event recovery

#### Scenario: Interruption
- **WHEN** the host stops during eviction or restore
- **THEN** readers see a verified summary and either complete detail or explicit unavailability
