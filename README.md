# Eventing for Scala

Pure functional Event Sourcing, Decider, View, Reactor, and EventStore primitives for Scala 3.

This repository is a Scala 3.9 / sbt 2.x port of [moonrockz/eventing](https://github.com/moonrockz/eventing).

## Layout

- `modules/core` (`eventing-core`) — Zero-dependency pure functional core.

## Development

Requires JDK 21+ (tested with JDK 25) and [sbt](https://www.scala-sbt.org/) (configured for sbt `2.1.2` and Scala `3.9.0`).

```shell
sbt compile
sbt test
sbt scalafmtCheckAll
sbt scalafmtAll
```

## License

Licensed under the [Apache License 2.0](LICENSE).
