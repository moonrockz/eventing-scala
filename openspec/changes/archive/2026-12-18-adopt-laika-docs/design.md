# Design

## Context

Getting Started uses Scala snippets and links to the Decider API. Authors need one source and readers need the existing paths.

## Goals / Non-Goals

Keep the existing commands and Pages root. No runtime, effect, domain, publication or workflow changes.

## Decisions

### DOC-1. Render the guides with Laika (Owner)

Keep Markdown in `docs/_docs`. Use Laika for landing and guide HTML. Keep the Scala compiler and Scaladoc to check snippets and produce the API. A Laika-only build would lose those checks. A second guide tree would drift.

### DOC-2. Verify both outputs (Call)

Generate the Scaladoc site from the same inputs and keep its checks. Assemble Laika guide HTML and assets at the original URLs alongside the API and verify the combined output. Preserve relative links to types and guide pages. Fail on missing output instead of leaving old guides in place.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| Renderers interpret links differently | Check relative navigation and fragments on the combined output. |
| Stale files hide a failed render | Require Laika output for each guide and check a damaged scratch copy. |
| Plugin compatibility | Pin the sbt 2 build dependency and test clean builds locally. |

## Migration Plan

Run the docs tasks and Strict checks on the feature branch. Revert the docs change to return to the original builder if needed. No data migration.

## Review corrections

The baseline scenario name still says nine. The current build covers eleven modules including the two Git modules. Check both Git APIs. Resolve links from Scaladoc output to preserve object suffixes and opaque type anchors. Verify highlighted Scala, visible API anchors and clean prose. Use a full navigation when returning from the API to a guide because the two pages have different layouts. Remove a required anchor in a scratch copy to test the guard.
