import sbtcrossproject.CrossPlugin.autoImport.{crossProject, CrossType}

ThisBuild / organization := "io.github.moonrockz.eventing"
ThisBuild / scalaVersion := "3.9.0"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / licenses := Seq(License.Apache2)
ThisBuild / homepage := Some(uri("https://github.com/moonrockz/eventing-scala"))

// Kyo: standard across modules (add only the Kyo modules each sbt project needs; Owner decision),
// and kyo-test, the test framework of every module.
val kyoVersion = "1.0.0-RC7"

// Kyo 1.0.0-RC7 publishes kyo-kernel_3 (JVM) with JMH (jmh-core, jmh-generator-bytecode and
// jmh-generator-reflection 1.37) at compile scope. kyo-prelude and kyo-core bring it, and the test
// runner brings kyo-core. JMH is a benchmark tool, not a runtime need, and a user of a published
// module must not get it. Remove this exclusion when a Kyo release publishes kyo-kernel without JMH.
lazy val jmhExclusion = ExclusionRule(organization = "org.openjdk.jmh")

// Add each Kyo dependency with this function. The exclusion on the dependency goes into the
// published POM, so a user of a module does not get JMH.
def kyo(name: String): ModuleID = ("io.getkyo" %% name % kyoVersion).excludeAll(jmhExclusion)

// Remove JMH from each class path that the build resolves, for each path through the graph.
ThisBuild / excludeDependencies += jmhExclusion

// `checkKyoDependencies` (in `mise run lint`) fails when a module adds a Kyo dependency without
// `kyo(...)`, because its POM would then give JMH to users.
lazy val checkKyoDependencies =
  taskKey[Unit]("Fail when a Kyo dependency does not exclude JMH (use kyo(...) in build.sbt)")

lazy val kyoDependencyCheckSettings = Seq(
  checkKyoDependencies := {
    val missing = libraryDependencies.value.filter { dependency =>
      dependency.organization == "io.getkyo" &&
      !dependency.exclusions.exists(_.organization == "org.openjdk.jmh")
    }
    if (missing.nonEmpty) {
      sys.error(
        s"Add each Kyo dependency with kyo(...), so the POM excludes JMH: ${missing.mkString(", ")}"
      )
    }
  }
)

lazy val commonScalacOptions = Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Wunused:all",
  // Kyo 1.0.0-RC7 inline expansions emit an internal `@nowarn` that Scala 3.9.0 flags as unused.
  // Remove when a Kyo release stops emitting unused `@nowarn` annotations under Scala 3.9.
  "-Wconf:msg=@nowarn annotation does not suppress any warnings:s",
  "-Werror"
)

// kyo-test for every module and every target. The sbt-kyo-test plugin is built for sbt 1, so the
// build wires the runner by hand, as the kyo-test README says. In sbt 2, `%%` adds the platform
// suffix (`_sjs1`, `_native0.5`) from the `platform` setting, so the build needs no `%%%`. A wrong framework name gives
// "0 tests" and a pass, so the test director checks the test counts.
lazy val kyoTestJvmSettings = Seq(
  libraryDependencies ++= Seq(
    kyo("kyo-test-runner") % Test,
    kyo("kyo-test-prop") % Test
  ),
  Test / testFrameworks += new TestFramework("kyo.test.runner.SbtFramework")
)

lazy val kyoTestJsSettings = Seq(
  libraryDependencies ++= Seq(
    kyo("kyo-test-runner") % Test,
    kyo("kyo-test-prop") % Test
  ),
  Test / testFrameworks += new TestFramework("kyo.test.runner.JsFramework"),
  // The same module kind as the Kyo build uses for its Scala.js tests.
  Test / scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.CommonJSModule))
)

lazy val kyoTestNativeSettings = Seq(
  libraryDependencies ++= Seq(
    kyo("kyo-test-runner") % Test,
    kyo("kyo-test-prop") % Test
  ),
  Test / testFrameworks += new TestFramework("kyo.test.runner.NativeFramework")
)

lazy val root = (project in file("."))
  .aggregate(
    core.jvm,
    core.js,
    core.native,
    testkit.jvm,
    testkit.js,
    testkit.native,
    conformance.jvm,
    conformance.js,
    conformance.native,
    memory.jvm,
    memory.js,
    memory.native,
    jsonl.jvm,
    jsonl.js,
    jsonl.native
  )
  .settings(
    name := "eventing-scala",
    publish / skip := true,
    kyoDependencyCheckSettings
  )

// Eventing core. It builds and tests on the JVM, Scala.js and Scala Native (Owner decision).
lazy val core = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/core"))
  .settings(
    name := "eventing-core",
    scalacOptions ++= commonScalacOptions,
    libraryDependencies ++= Seq(
      kyo("kyo-data"),
      kyo("kyo-schema"),
      kyo("kyo-core"),
      kyo("kyo-schema-json") % Test
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Pure BDD Decider specification kit and deterministic test doubles (JVM, Scala.js, Scala Native).
lazy val testkit = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/testkit"))
  .dependsOn(core)
  .settings(
    name := "eventing-testkit",
    scalacOptions ++= commonScalacOptions,
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Shared backend-agnostic EventStore conformance suite (JVM, Scala.js, Scala Native).
lazy val conformance = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/conformance"))
  .dependsOn(core, testkit)
  .settings(
    name := "eventing-conformance",
    scalacOptions ++= commonScalacOptions,
    libraryDependencies ++= Seq(
      kyo("kyo-test-api")
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Deterministic in-memory EventStore, CheckpointStore, and SnapshotStore (JVM, Scala.js, Scala Native).
lazy val memory = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/memory"))
  .dependsOn(core, testkit % Test, conformance % Test)
  .settings(
    name := "eventing-memory",
    scalacOptions ++= commonScalacOptions,
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Append-only JSONL EventStore, CheckpointStore, and SnapshotStore (JVM, Scala.js, Scala Native).
lazy val jsonl = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/jsonl"))
  .dependsOn(core, testkit % Test, conformance % Test)
  .settings(
    name := "eventing-jsonl",
    scalacOptions ++= commonScalacOptions,
    libraryDependencies ++= Seq(
      kyo("kyo-schema-json"),
      kyo("kyo-system")
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-jvm"
  )
  .jsSettings(
    kyoTestJsSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-js"
  )
  .nativeSettings(
    kyoTestNativeSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-native"
  )
