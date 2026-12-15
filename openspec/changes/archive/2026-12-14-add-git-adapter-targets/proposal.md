# Proposal

## Why

A Native application and a Node.js service can verify stream archives but cannot use
the JVM Git adapter to queue or exchange work. Let each host use the same Git branch.

## What Changes

Build eventing-git on all three targets. Keep the JVM constructor, add a portable path
entry point and exercise each host with the same Git tests. Register two new coordinates.

## Capabilities

### New Capabilities

### Modified Capabilities

- `git-journal` supports the JVM, Scala Native and Scala.js on Node.js.
- `maven-central-release` checks the expanded inventory for future builds.

## Tracking

Beads epic eventing-scala-dkg. One change and one pull request.

## Impact

gitJournalJVM, gitJournalNative and gitJournalJS depend on the matching gitCore project.
Use kyo-system for portable paths. Pure eventing-core and eventing-git-core stay free of I/O.
The git-journal and stream-archives source remains moonrockz/eventing at 8fd25bd, as in PORTING.md.
Browser Git, Windows process management, a global log, wire changes and publication are out of scope.
