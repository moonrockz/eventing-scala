ThisBuild / organization := "io.github.moonrockz.eventing"
ThisBuild / scalaVersion := "3.9.0"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / licenses := Seq(License.Apache2)
ThisBuild / homepage := Some(uri("https://github.com/moonrockz/eventing-scala"))

// Kyo: the effect library of the imperative shell, and kyo-test, the test framework of every module.
val kyoVersion = "1.0.0-RC7"

lazy val commonScalacOptions = Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Wunused:all",
  "-Werror"
)

// kyo-test for every module. The sbt-kyo-test plugin is built for sbt 1, so the build wires the
// runner by hand, as the kyo-test README says. A wrong framework name gives "0 total" and a pass,
// so the test director checks the test counts.
lazy val kyoTestSettings = Seq(
  libraryDependencies += "io.getkyo" %% "kyo-test-runner" % kyoVersion % Test,
  Test / testFrameworks += new TestFramework("kyo.test.runner.SbtFramework")
)

lazy val root = (project in file("."))
  .aggregate(core)
  .settings(
    name := "eventing-scala",
    publish / skip := true
  )

lazy val core = (project in file("modules/core"))
  .settings(kyoTestSettings)
  .settings(
    name := "eventing-core",
    scalacOptions ++= commonScalacOptions
  )
