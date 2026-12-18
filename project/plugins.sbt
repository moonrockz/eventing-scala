addSbtPlugin("org.scalameta" % "sbt-scalafmt" % "2.6.2")
addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.4.0")
addSbtPlugin("com.github.sbt" % "sbt-release" % "1.6.0")

// Cross-build to the JVM, Scala.js and Scala Native. Keep these versions the same as (or newer than)
// project/plugins.sbt of the pinned Kyo release: Scala.js IR and Scala Native NIR are
// forward-incompatible, so an older linker cannot link the Kyo artifacts.
addSbtPlugin("org.portable-scala" % "sbt-scalajs-crossproject" % "1.4.0")
addSbtPlugin("org.portable-scala" % "sbt-scala-native-crossproject" % "1.4.0")
addSbtPlugin("org.scala-js" % "sbt-scalajs" % "1.22.0")
addSbtPlugin("org.scala-native" % "sbt-scala-native" % "0.5.12")
addSbtPlugin("org.typelevel" % "laika-sbt" % "1.4.0-RC1")
