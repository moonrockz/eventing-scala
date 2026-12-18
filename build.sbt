import java.nio.file.{Files, StandardCopyOption}
import java.util.zip.ZipFile
import org.scalajs.jsenv.nodejs.NodeJSEnv
import sbtcrossproject.CrossPlugin.autoImport.{crossProject, CrossType}
import scala.concurrent.duration.*
import scala.sys.process.Process

ThisBuild / organization := "io.github.moonrockz"
ThisBuild / organizationName := "Moonrockz"
ThisBuild / organizationHomepage := Some(uri("https://github.com/moonrockz"))
ThisBuild / scalaVersion := "3.9.0"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / licenses := Seq(License.Apache2)
ThisBuild / homepage := Some(uri("https://github.com/moonrockz/eventing-scala"))
ThisBuild / description :=
  "Pure functional Event Sourcing, Decider, View, Reactor, and EventStore primitives for Scala 3 and Kyo."
ThisBuild / scmInfo := Some(
  ScmInfo(
    uri("https://github.com/moonrockz/eventing-scala"),
    "scm:git:https://github.com/moonrockz/eventing-scala.git",
    Some("scm:git:ssh://git@github.com/moonrockz/eventing-scala.git")
  )
)
ThisBuild / developers := List(
  Developer(
    id = "DamianReeves",
    name = "Damian Reeves",
    email = "957246+DamianReeves@users.noreply.github.com",
    url = uri("https://github.com/DamianReeves")
  )
)
ThisBuild / publishMavenStyle := true
ThisBuild / Test / publishArtifact := false
ThisBuild / pomIncludeRepository := { _ => false }
ThisBuild / publishTo := {
  if (isSnapshot.value) Some(Resolver.sonatypeCentralSnapshots)
  else localStaging.value
}
Global / sonaUploadRequestTimeout := 15.minutes
Global / excludeLintKeys += sonaUploadRequestTimeout
// Never pass PGP_PASSPHRASE through sbt-pgp's CommandLineGpgSigner (which puts plaintext
// `--passphrase` in gpg argv and error logs). CI presets keygrips in gpg-agent instead.
Global / pgpPassphrase := None
Global / useGpgPinentry := false

// Isolate per-module `Compile / doc` (-javadoc.jar) from the workspace-root `docs/` site so
// Scaladoc 3 does not bundle multi-module guides or emit cross-module link warnings.
lazy val isolatedScaladocSettings = Seq(
  Compile / doc / scalacOptions ++= Def.uncached {
    val emptySiteRoot = target.value / "empty-scaladoc-siteroot"
    IO.createDirectory(emptySiteRoot)
    Seq("-siteroot", emptySiteRoot.getAbsolutePath)
  }
)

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
  // The same module kind as the Kyo build uses for its Scala.js tests. Batch mode frees each
  // project's incremental linker IR/optimizer graph after linking so running all 11 Scala.js test
  // projects sequentially stays well within the 4 GiB sbt heap without GC thrashing or OOM.
  Test / scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.CommonJSModule).withBatchMode(true))
)

lazy val kyoTestNativeSettings = Seq(
  libraryDependencies ++= Seq(
    kyo("kyo-test-runner") % Test,
    kyo("kyo-test-prop") % Test
  ),
  Test / testFrameworks += new TestFramework("kyo.test.runner.NativeFramework")
)

// `mise run deps:fetch` downloads everything that the CI jobs resolve, and CI saves it as one complete
// cache (.github/actions/setup). `inAnyProject` includes the projects that `root` does not aggregate,
// so a new project needs no change here.
lazy val fetchDependencies =
  taskKey[Unit]("Download the dependencies and the build tools of every project")

// scalafmt downloads its core (the version in .scalafmt.conf) when it formats the first file.
lazy val fetchScalafmt = Def.sequential(
  Def.task(Def.uncached(IO.write(file("target/fetch/Probe.scala"), "object Probe\n"))),
  (Compile / scalafmtOnly).toTask(" target/fetch/Probe.scala")
)

lazy val fetchDependenciesSettings = Seq(
  fetchDependencies := Def.uncached {
    val _ = (
      update.all(ScopeFilter(inAnyProject)).value,
      // The Scala compiler and its bridge to sbt.
      scalaInstance.all(ScopeFilter(inAnyProject)).value,
      // The Scala.js linker. `update` does not include it.
      (Global / scalaJSLinkerImpl / fullClasspath).value,
      fetchScalafmt.value
    )
  }
)

lazy val prepareGuides =
  taskKey[Unit]("Compile snippets and stage Markdown with resolved API links")

lazy val root = (project in file("."))
  .enablePlugins(LaikaPlugin)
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
    jsonl.native,
    sqlite.jvm,
    sqlite.js,
    sqlite.native,
    postgres.jvm,
    postgres.js,
    postgres.native,
    gitCore.jvm,
    gitCore.js,
    gitCore.native,
    gitJournal.jvm,
    gitJournal.js,
    gitJournal.native,
    indexeddbCore.jvm,
    indexeddbCore.js,
    indexeddbCore.native,
    indexeddb,
    contracts.jvm,
    contracts.js,
    contracts.native,
    docsExamples.jvm,
    docsExamples.js,
    docsExamples.native
  )
  .settings(
    name := "eventing-scala",
    publish / skip := true,
    kyoDependencyCheckSettings,
    fetchDependenciesSettings,
    Laika / sourceDirectories := Seq(baseDirectory.value / "target" / "laika-input"),
    Laika / target := baseDirectory.value / "target" / "laika",
    laikaExtensions ++= Seq(laika.format.Markdown.GitHubFlavor, laika.config.SyntaxHighlighting),
    laikaSite := laikaSite.dependsOn(prepareGuides).value,
    prepareGuides := Def.uncached {
      val _ = (
        (core.js / Compile / compile).value,
        (testkit.js / Compile / compile).value,
        (conformance.js / Compile / compile).value,
        (memory.js / Compile / compile).value,
        (jsonl.js / Compile / compile).value,
        (sqlite.js / Compile / compile).value,
        (postgres.js / Compile / compile).value,
        (gitCore.js / Compile / compile).value,
        (gitJournal.js / Compile / compile).value,
        (indexeddbCore.js / Compile / compile).value,
        (indexeddb / Compile / compile).value
      )
      val conv = fileConverter.value
      val toolCp = (docsSite / Compile / fullClasspath).value.map(a => conv.toPath(a.data).toFile)
      val apiCp = (
        (core.js / Compile / fullClasspath).value ++
          (testkit.js / Compile / fullClasspath).value ++
          (conformance.js / Compile / fullClasspath).value ++
          (memory.js / Compile / fullClasspath).value ++
          (jsonl.js / Compile / fullClasspath).value ++
          (sqlite.js / Compile / fullClasspath).value ++
          (postgres.js / Compile / fullClasspath).value ++
          (gitCore.js / Compile / fullClasspath).value ++
          (gitJournal.js / Compile / fullClasspath).value ++
          (indexeddbCore.js / Compile / fullClasspath).value ++
          (indexeddb / Compile / fullClasspath).value
      ).map(a => conv.toPath(a.data).toFile).distinct
      val tastyDirs = Seq(
        (core.js / Compile / classDirectory).value,
        (testkit.js / Compile / classDirectory).value,
        (conformance.js / Compile / classDirectory).value,
        (memory.js / Compile / classDirectory).value,
        (jsonl.js / Compile / classDirectory).value,
        (sqlite.js / Compile / classDirectory).value,
        (postgres.js / Compile / classDirectory).value,
        (gitCore.js / Compile / classDirectory).value,
        (gitJournal.js / Compile / classDirectory).value,
        (indexeddbCore.js / Compile / classDirectory).value,
        (indexeddb / Compile / classDirectory).value
      )
      val base = (ThisBuild / baseDirectory).value
      val checked = DocsSitePlugin.generateSite(
        baseDir = base,
        siteRoot = base / "docs",
        outputDir = base / "target" / "scaladoc-site",
        projectVersion = version.value,
        scaladocToolClasspath = toolCp,
        apiCompileClasspath = apiCp,
        tastyProductDirs = tastyDirs,
        log = streams.value.log
      )
      DocsSitePlugin.verifySiteOrFail(checked, streams.value.log, assembled = false)
      DocsSitePlugin
        .prepareGuides(base / "docs" / "_docs", checked, base / "target" / "laika-input")
    },
    buildDocsSite := Def.uncached {
      val _ = laikaSite.value
      val out = baseDirectory.value / "target"
      DocsSitePlugin.assemble(out / "scaladoc-site", (laikaSite / target).value, out / "docs-site")
    },
    checkDocsSite := Def.uncached {
      val outDir = buildDocsSite.value
      DocsSitePlugin.verifySiteOrFail(outDir, streams.value.log)
    }
  )

// Eventing core. It builds and tests on the JVM, Scala.js and Scala Native (Owner decision).
lazy val core = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/core"))
  .settings(
    name := "eventing-core",
    description :=
      "Pure functional Event Sourcing primitives (Decider, View, Reactor, codecs, upcasters) and Kyo EventStore contracts.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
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

// Portable format and archive verification on all three targets.
lazy val gitCore = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/git-core"))
  .dependsOn(core)
  .settings(
    name := "eventing-git-core",
    description := "Immutable stream journals and verifiable archives.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    libraryDependencies += kyo("kyo-schema-json"),
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Git on PATH. Scala.js uses Node.js child processes. Native uses POSIX process groups.
lazy val gitJournal = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/git"))
  .dependsOn(gitCore)
  .settings(
    name := "eventing-git",
    description := "Offline stream journal with explicit publication to a dedicated Git branch.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    libraryDependencies += kyo("kyo-system"),
    kyoDependencyCheckSettings
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-jvm",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-jvm",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-jvm-native"
  )
  .jsSettings(
    kyoTestJsSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-js",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-js-native",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-js"
  )
  .nativeSettings(
    kyoTestNativeSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-native",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-js-native",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-native",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-jvm-native"
  )

// Pure BDD Decider specification kit and deterministic test doubles (JVM, Scala.js, Scala Native).
lazy val testkit = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/testkit"))
  .dependsOn(core)
  .settings(
    name := "eventing-testkit",
    description :=
      "Pure BDD Given-When-Then Decider specification kit and deterministic FakeClock/SequentialIdGenerator test doubles.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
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
    description :=
      "Shared backend-agnostic EventStore, CheckpointStore, and SnapshotStore conformance suite for Eventing adapters.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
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
    description :=
      "Deterministic in-memory EventStore, CheckpointStore, and SnapshotStore backed by Kyo AtomicRef.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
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
    description :=
      "Local append-only JSONL EventStore, CheckpointStore, and SnapshotStore with streaming crash recovery and file locking.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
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

// Detect the Node.js platform tuple (`darwin-aarch64`, `linux-x86_64`, `linux-musl-x86_64`, etc.)
// and shared library filename for extracting `libkyo_sqlite` from `kyo-sql-sqlite` on Scala.js.
def detectNodeKyoFfiPlatform(): (String, String) = {
  val probe =
    try
      Process(
        Seq(
          "node",
          "-p",
          "process.platform + ':' + process.arch + ':' + (process.report && process.report.getReport().header.glibcVersionRuntime ? 'glibc' : 'musl')"
        )
      ).!!.trim
    catch {
      case _: Throwable =>
        val osName = sys.props.getOrElse("os.name", "").toLowerCase
        val archName = sys.props.getOrElse("os.arch", "").toLowerCase
        val plat =
          if (osName.contains("mac") || osName.contains("darwin")) "darwin"
          else if (osName.contains("win")) "win32"
          else "linux"
        val arch =
          if (archName.contains("aarch64") || archName.contains("arm64")) "arm64"
          else "x64"
        s"$plat:$arch:glibc"
    }
  val parts = probe.split(":")
  val platform = if (parts.nonEmpty) parts(0) else "linux"
  val arch = if (parts.length > 1) parts(1) else "x64"
  val libc = if (parts.length > 2) parts(2) else "glibc"
  val kyoArch = arch match {
    case "arm64" | "aarch64" => "aarch64"
    case _                   => "x86_64"
  }
  platform match {
    case "darwin" => (s"darwin-$kyoArch", "libkyo_sqlite.dylib")
    case "win32"  => (s"windows-$kyoArch", "kyo_sqlite.dll")
    case _        =>
      val osPrefix = if (libc == "musl") "linux-musl" else "linux"
      (s"$osPrefix-$kyoArch", "libkyo_sqlite.so")
  }
}

// OpenSSL linking flags required on Scala Native because `kyo-sql` transitively depends on `kyo-net`.
def nativeOpenSslLinkingOptions(): Seq[String] = {
  val candidateLibDirs = Seq(
    sys.env.get("OPENSSL_ROOT_DIR").map(d => s"$d/lib"),
    Some("/opt/homebrew/opt/openssl@3/lib"),
    Some("/usr/local/opt/openssl@3/lib"),
    Some("/opt/homebrew/opt/openssl/lib"),
    Some("/usr/local/opt/openssl/lib")
  ).flatten.filter(p => new java.io.File(p).isDirectory).distinct
  candidateLibDirs.map(dir => s"-L$dir") ++ Seq("-lssl", "-lcrypto")
}

lazy val extractKyoSqliteNativeLib =
  taskKey[File](
    "Extract the host platform libkyo_sqlite binary from kyo-sql-sqlite for Scala.js Node tests"
  )

// Embedded SQLite EventStore, CheckpointStore, SnapshotStore, and inline projections
// built on kyo-sql-sqlite (JVM, Scala.js on Node.js via koffi, Scala Native via vendored C SQLite).
lazy val sqlite = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/sqlite"))
  .dependsOn(core, testkit % Test, conformance % Test)
  .settings(
    name := "eventing-sqlite",
    description :=
      "Embedded SQLite EventStore, CheckpointStore, SnapshotStore, and transactional inline projections built on kyo-sql-sqlite.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    libraryDependencies ++= Seq(
      kyo("kyo-sql-sqlite"),
      kyo("kyo-schema-json")
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Test / fork := true,
    Test / javaOptions += "--enable-native-access=ALL-UNNAMED",
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-jvm",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-jvm"
  )
  .jsSettings(
    kyoTestJsSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-js",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-js",
    Test / extractKyoSqliteNativeLib := Def.uncached {
      val (platformDir, libName) = detectNodeKyoFfiPlatform()
      val entryPath = s"kyo-ffi/native/$platformDir/$libName"
      val outFile = target.value / "kyo-ffi" / platformDir / libName
      val sqliteJars = (Test / update).value.select(
        module = moduleFilter(organization = "io.getkyo", name = "kyo-sql-sqlite_sjs1_3*")
      )
      val sourceJar = sqliteJars.headOption.getOrElse(
        sys.error("Could not find kyo-sql-sqlite_sjs1_3 jar in Test/update report")
      )
      if (!outFile.exists() || outFile.lastModified() < sourceJar.lastModified()) {
        val zip = new ZipFile(sourceJar)
        try {
          val entry = Option(zip.getEntry(entryPath)).getOrElse(
            sys.error(s"Missing native library entry '$entryPath' in ${sourceJar.getName}")
          )
          Files.createDirectories(outFile.toPath.getParent)
          val in = zip.getInputStream(entry)
          try {
            Files.copy(in, outFile.toPath, StandardCopyOption.REPLACE_EXISTING)
          } finally {
            in.close()
          }
        } finally {
          zip.close()
        }
      }
      outFile
    },
    Test / jsEnv := Def.uncached {
      val libFile = (Test / extractKyoSqliteNativeLib).value
      val nodeModulesDir = (ThisBuild / baseDirectory).value / "node_modules"
      val existingNodePath = sys.env.get("NODE_PATH").filter(_.nonEmpty)
      val mergedNodePath = existingNodePath match {
        case Some(existing) =>
          s"${nodeModulesDir.getAbsolutePath}${java.io.File.pathSeparator}$existing"
        case None => nodeModulesDir.getAbsolutePath
      }
      new NodeJSEnv(
        NodeJSEnv
          .Config()
          .withEnv(
            Map(
              "KYO_FFI_KYO_SQLITE_PATH" -> libFile.getAbsolutePath,
              "NODE_PATH" -> mergedNodePath
            )
          )
      )
    }
  )
  .nativeSettings(
    kyoTestNativeSettings,
    Compile / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "main" / "scala-native",
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-native",
    nativeConfig ~= (_.withLinkingOptions(
      _.++(nativeOpenSslLinkingOptions())
    ))
  )

// Production PostgreSQL EventStore, CheckpointStore, SnapshotStore, async coordination,
// and inline projections built on kyo-sql-postgres (JVM, Scala.js on Node.js, Scala Native).
lazy val postgres = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/postgres"))
  .dependsOn(core, testkit % Test)
  .settings(
    name := "eventing-postgres",
    description :=
      "Production PostgreSQL EventStore, CheckpointStore, SnapshotStore, async coordination, and inline projections built on kyo-sql-postgres.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    libraryDependencies ++= Seq(
      kyo("kyo-sql-postgres"),
      kyo("kyo-schema-json")
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Test / fork := true
  )
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(
    kyoTestNativeSettings,
    nativeConfig ~= (_.withLinkingOptions(
      _.++(nativeOpenSslLinkingOptions())
    ))
  )

// Real-PostgreSQL conformance, integration, and Gherkin acceptance suites (JVM, Scala.js, Native).
// Intentionally unaggregated from `root` so default `mise run check` / `mise run test` stay
// Docker-free; `mise run build`, `mise run lint`, and `mise run format` explicitly cover all three
// targets, and `mise run test:docker` executes them against ephemeral `postgres:16-alpine`.
lazy val postgresIt = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Full)
  .in(file("modules/postgres-it"))
  .dependsOn(postgres, testkit % Test, conformance % Test)
  .settings(
    name := "eventing-postgres-it",
    publish / skip := true,
    scalacOptions ++= commonScalacOptions,
    kyoDependencyCheckSettings,
    Test / parallelExecution := false
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Test / fork := true
  )
  .jsSettings(
    kyoTestJsSettings,
    Test / jsEnv := Def.uncached {
      new NodeJSEnv(
        NodeJSEnv
          .Config()
          .withEnv((Test / envVars).value)
      )
    }
  )
  .nativeSettings(
    kyoTestNativeSettings,
    nativeConfig ~= (_.withLinkingOptions(
      _.++(nativeOpenSslLinkingOptions())
    ))
  )

// Pure three-target IndexedDB core: validated config/schema types, lossless 8-byte Int64 keys,
// strict RFC 8259 record wire DTOs, synchronous IdbTxStep protocol, deterministic InMemoryIdbBackend,
// and IndexedDbEngine (JVM, Scala.js, Scala Native).
lazy val indexeddbCore = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/indexeddb-core"))
  .dependsOn(core, testkit % Test, conformance % Test)
  .settings(
    name := "eventing-indexeddb-core",
    description :=
      "Pure cross-target IndexedDB EventStore engine, 8-byte Int64 key encoding, RFC 8259 wire codecs, and in-memory backend.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    libraryDependencies ++= Seq(
      kyo("kyo-schema-json")
    ),
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(kyoTestNativeSettings)

// Scala.js browser IndexedDB EventStore, CheckpointStore, SnapshotStore, inline projections,
// and BroadcastChannel notifier (Scala.js only per CODING_STANDARDS.md section 4).
lazy val indexeddb = (project in file("modules/indexeddb"))
  .enablePlugins(ScalaJSPlugin)
  .dependsOn(indexeddbCore.js, testkit.js % Test, conformance.js % Test)
  .settings(
    name := "eventing-indexeddb",
    description :=
      "Scala.js browser IndexedDB EventStore, CheckpointStore, SnapshotStore, inline projections, and BroadcastChannel notifications.",
    scalacOptions ++= commonScalacOptions,
    isolatedScaladocSettings,
    kyoDependencyCheckSettings,
    kyoTestJsSettings,
    Test / jsEnv := Def.uncached {
      val nodeModulesDir = (ThisBuild / baseDirectory).value / "node_modules"
      val existingNodePath = sys.env.get("NODE_PATH").filter(_.nonEmpty)
      val mergedNodePath = existingNodePath match {
        case Some(existing) =>
          s"${nodeModulesDir.getAbsolutePath}${java.io.File.pathSeparator}$existing"
        case None => nodeModulesDir.getAbsolutePath
      }
      new NodeJSEnv(
        NodeJSEnv
          .Config()
          .withEnv(Map("NODE_PATH" -> mergedNodePath))
      )
    }
  )

// Private browser E2E verification harness compiled to a standalone Scala.js ES module and
// executed in real headless Chromium via `mise run test:indexeddb:browser`. Intentionally
// unaggregated from `root` so default `mise run check` stays independent of Chromium binaries,
// while `mise run format`, `mise run lint:scala`, and `mise run build` cover it explicitly.
lazy val indexeddbBrowserHarness = (project in file("modules/indexeddb-browser-harness"))
  .enablePlugins(ScalaJSPlugin)
  .dependsOn(indexeddb)
  .settings(
    name := "eventing-indexeddb-browser-harness",
    publish / skip := true,
    scalacOptions ++= commonScalacOptions,
    kyoDependencyCheckSettings,
    Compile / scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.ESModule))
  )

// Cross-target verification suite executing pinned offline contracts/ v0.1.0 golden vectors
// (core/v1, wire/v1, postgres/v1) across JVM, Scala.js, and Scala Native.
lazy val contracts = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/contracts"))
  .dependsOn(core, jsonl, sqlite, postgres, indexeddbCore)
  .settings(
    name := "eventing-contracts-verify",
    publish / skip := true,
    scalacOptions ++= commonScalacOptions,
    libraryDependencies ++= Seq(
      kyo("kyo-schema-json") % Test
    ),
    Test / sourceGenerators += Def.task {
      Def.uncached {
        ContractsPlugin.generateFixtureSource(
          contractsDir = (ThisBuild / baseDirectory).value / "contracts",
          managedDir = (Test / sourceManaged).value
        )
      }
    }.taskValue,
    kyoDependencyCheckSettings
  )
  .jvmSettings(kyoTestJvmSettings)
  .jsSettings(kyoTestJsSettings)
  .nativeSettings(
    kyoTestNativeSettings,
    nativeConfig ~= (_.withLinkingOptions(
      _.++(nativeOpenSslLinkingOptions())
    ))
  )

// Private unaggregated tool project resolving Scala 3.9.0's scaladoc runner classpath for
// `buildDocsSite` and `checkDocsSite` (project/DocsSitePlugin.scala).
lazy val docsSite = (project in file("modules/docs-site"))
  .settings(
    name := "eventing-docs-site",
    publish / skip := true,
    libraryDependencies += "org.scala-lang" %% "scaladoc" % scalaVersion.value,
    kyoDependencyCheckSettings
  )

// Cross-target runnable documentation example suites verifying end-to-end Scala 3 guides across
// JVM, Scala.js, and Scala Native (plus Scala.js IndexedDbStore examples).
lazy val docsExamples = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/docs-examples"))
  .dependsOn(core, testkit, memory, jsonl, sqlite, postgres, indexeddbCore)
  .jsConfigure(_.dependsOn(indexeddb))
  .settings(
    name := "eventing-docs-examples",
    publish / skip := true,
    scalacOptions ++= commonScalacOptions,
    kyoDependencyCheckSettings
  )
  .jvmSettings(
    kyoTestJvmSettings,
    Test / fork := true,
    Test / javaOptions += "--enable-native-access=ALL-UNNAMED"
  )
  .jsSettings(
    kyoTestJsSettings,
    Test / unmanagedSourceDirectories += baseDirectory.value.getParentFile / "src" / "test" / "scala-js",
    Test / jsEnv := Def.uncached {
      val libFile = (sqlite.js / Test / extractKyoSqliteNativeLib).value
      val nodeModulesDir = (ThisBuild / baseDirectory).value / "node_modules"
      val existingNodePath = sys.env.get("NODE_PATH").filter(_.nonEmpty)
      val mergedNodePath = existingNodePath match {
        case Some(existing) =>
          s"${nodeModulesDir.getAbsolutePath}${java.io.File.pathSeparator}$existing"
        case None => nodeModulesDir.getAbsolutePath
      }
      new NodeJSEnv(
        NodeJSEnv
          .Config()
          .withEnv(
            Map(
              "KYO_FFI_KYO_SQLITE_PATH" -> libFile.getAbsolutePath,
              "NODE_PATH" -> mergedNodePath
            )
          )
      )
    }
  )
  .nativeSettings(
    kyoTestNativeSettings,
    nativeConfig ~= (_.withLinkingOptions(
      _.++(nativeOpenSslLinkingOptions())
    ))
  )
