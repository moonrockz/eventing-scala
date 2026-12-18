# Publish guides with Laika

## Why

Readers should find the same guide format across the Scala projects and still be able to follow a Decider example into the checked API reference.

## What Changes

Use Laika for the site and guides. Keep Scaladoc for snippet compilation and the unified API reference. Keep the docs gate and deployment path. This affects only JVM build tooling. The pure domain, Kyo dependencies, and all JVM, JS and Native application and example modules stay unchanged. Deployment and release changes are out of scope.

## Capabilities

### Modified Capabilities

- `scala-docs-site` changes the guide renderer while keeping the existing checks.

## Tracking

Epic eventing-scala-m2d.
