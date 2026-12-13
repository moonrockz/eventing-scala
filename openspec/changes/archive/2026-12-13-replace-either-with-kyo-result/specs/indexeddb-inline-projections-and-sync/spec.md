# Spec Delta

## MODIFIED Requirements

### Requirement: Sequential declarative transactional inline projections during append
When `IndexedDbInlineProjection` handlers are registered and `append` commits a non-empty batch of new events, the system SHALL run each handler sequentially inside the same `readwrite` transaction (`keysToRead` pre-fetch, synchronous `project` returning `Result[EventStoreError, Chunk[IdbProjectionOp]]`, then immediate `Put`/`Delete` writes) so later projections observe earlier mutations and all writes commit or roll back atomically.

#### Scenario: Inline read-model writes commit atomically and later projections observe earlier Put and Delete mutations
- **WHEN** projection A updates key `"account-42"` and deletes key `"obsolete-key"` in `"account_balances"` and projection B reads both keys from `"account_balances"` to write a derived summary in `"account_summaries"` during one `append`
- **THEN** projection B observes projection A's updated value and observes `"obsolete-key"` as absent inside the same transaction, and all read-model mutations commit atomically with the appended events

#### Scenario: Projection error or undeclared target store rolls back events and earlier projection writes
- **WHEN** projection A writes a record and projection B returns `Result.Failure(err: EventStoreError)` (including non-`StorageError` variants such as `InvalidStream`), returns `Result.Panic(cause)` (normalized into `EventStoreError.StorageError` for W3C IndexedDB callback parity), or emits an undeclared `keysToRead`, `Put`, or `Delete`
- **THEN** the `readwrite` transaction aborts, zero events and zero read-model writes persist, and `append` aborts with projection B's exact `EventStoreError` (or `EventStoreError.StorageError` for a panic or an undeclared store)
