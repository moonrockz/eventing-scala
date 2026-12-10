import sbtcrossproject.CrossPlugin.autoImport.{crossProject, CrossType}

ThisBuild / organization := "io.github.moonrockz.eventing"
ThisBuild / scalaVersion := "3.9.0"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / licenses := Seq(License.Apache2)
ThisBuild / homepage := Some(uri("https://github.com/moonrockz/eventing-scala"))

// Kyo: the effect library of the imperative shell, kyo-data for the core (Owner decision), and
// kyo-test, the test framework of every module.
val kyoVersion = "1.0.0-RC7"

lazy val commonScalacOptions = Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Wunused:all",
  "-Werror"
)

// kyo-test for every module and every target. The sbt-kyo-test plugin is built for sbt 1, so the
// build wires the runner by hand, as the kyo-test README says. In sbt 2, `%%` adds the platform
// suffix (`_sjs1`, `_native0.5`) from the `platform` setting, so the build needs no `%%%`. A wrong framework name gives
// "0 tests" and a pass, so the test director checks the test counts.
lazy val kyoTestJvmSettings = Seq(
  libraryDependencies += "io.getkyo" %% "kyo-test-runner" % kyoVersion % Test,
  Test / testFrameworks += new TestFramework("kyo.test.runner.SbtFramework")
)

lazy val kyoTestJsSettings = Seq(
  libraryDependencies += "io.getkyo" %% "kyo-test-runner" % kyoVersion % Test,
  Test / testFrameworks += new TestFramework("kyo.test.runner.JsFramework"),
  // The same module kind as the Kyo build uses for its Scala.js tests.
  Test / scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.CommonJSModule))
)

lazy val kyoTestNativeSettings = Seq(
  libraryDependencies += "io.getkyo" %% "kyo-test-runner" % kyoVersion % Test,
  Test / testFrameworks += new TestFramework("kyo.test.runner.NativeFramework")
)

lazy val root = (project in file("."))
  .aggregate(core.jvm, core.js, core.native)
  .settings(
    name := "eventing-scala",
    publish / skip := true
  )

// The pure core. It builds and tests on the JVM, Scala.js and Scala Native (Owner decision).
lazy val core = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/core"))
  .settings(
    name := "eventing-core",
    scalacOptions ++= commonScalacOptions
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)
