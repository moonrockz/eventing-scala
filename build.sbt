ThisBuild / organization := "io.github.moonrockz.eventing"
ThisBuild / scalaVersion := "3.9.0"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / licenses := Seq(License.Apache2)
ThisBuild / homepage := Some(uri("https://github.com/moonrockz/eventing-scala").toURL)

val munitVersion = "1.3.6"

lazy val commonScalacOptions = Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Wunused:all",
  "-Werror"
)

lazy val root = (project in file("."))
  .aggregate(core)
  .settings(
    name := "eventing-scala",
    publish / skip := true
  )

lazy val core = (project in file("modules/core"))
  .settings(
    name := "eventing-core",
    scalacOptions ++= commonScalacOptions,
    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit" % munitVersion % Test
    )
  )
