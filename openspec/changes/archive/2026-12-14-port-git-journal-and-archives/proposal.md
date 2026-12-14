# Proposal

## Why

Two offline writers can select the same next Stream Version. Each needs a durable local receipt
and a way to check which events and summaries reached the shared branch.

## What Changes

- Port MoonBit PR #34 at supplemental pin `8fd25bd9738cc1baf9ef35e81ac81bad10081394`.
  Keep the v0.5.0 baseline and the shared contracts pin.
- Store pending batches in a shared local Git ref. Publish on explicit request.
- Seal a stream prefix and check retained detail before removing a disposable copy.

## Capabilities

### New Capabilities

- `git-journal` exchanges batches on a dedicated branch and tracks progress per stream.
- `stream-archives` checks report identity, publication, retention and recovery.

### Modified Capabilities

- `maven-central-release` includes the four additional staging coordinates.

## Tracking

Epic eventing-scala-6b4.

## Impact

Add pure eventing-git-core on JVM, Scala.js and Native with Kyo data and JSON. Add
eventing-git on JVM for the Git process and Kyo effects. Register both in build and staging
checks. Keep eventing-core unchanged. Exclude global EventStore order, automatic domain
resolution, pruning, changes to other formats, release and publication of packages.
