import sbt.*
import sbt.Keys.*
import sbt.plugins.JvmPlugin

/** Emits exact per-project test leaf counts from sbt's merged `Tests.Output` (`SuiteResult` map)
  * and enforces the repository's non-zero test execution guard when executed suites run zero
  * leaves.
  *
  * `kyo-test` 1.0.0-RC7 does not aggregate leaf counts across forked JVM workers (`SbtRunner`) or
  * distributed Scala.js / Scala Native slave runners (`JsFramework`, `NativeFramework`) in its
  * `Runner.done()` summary (`kyo-test: N tests`), causing `kyo-test: 0 tests` on forked JVM modules
  * (`sqliteJVM`, `postgresJVM`) and single-worker partial counts on JS/Native. Every test leaf
  * still emits a standard `sbt.testing.Event` merged into `Tests.Output.events`, so wrapping both
  * `Test / testResultLogger` (used by `test`, `testOnly`, `testQuick`) and
  * `Test / testFull / testResultLogger` (defined explicitly by sbt 2 `Defaults`) prints one
  * authoritative summary line per project and propagates zero-test guard failures directly to sbt
  * (unlike `TestsListener.doComplete`, where sbt catches `NonFatal` exceptions).
  */
object TestCountPlugin extends AutoPlugin:
  override def requires: Plugins = JvmPlugin
  override def trigger: PluginTrigger = allRequirements

  private def wrapResultLogger(projId: String, underlying: TestResultLogger): TestResultLogger =
    new TestResultLogger:
      override def run(log: Logger, results: Tests.Output, taskName: String): Unit =
        run(log, results, taskName, Vector.empty)

      override def run(
          log: Logger,
          results: Tests.Output,
          taskName: String,
          cached: Vector[String]
      ): Unit =
        val suites = results.events.size
        val passed = results.events.values.map(_.passedCount).sum
        val failed = results.events.values.map(r => r.failureCount + r.errorCount).sum
        val skipped = results.events.values
          .map(r => r.skippedCount + r.ignoredCount + r.canceledCount + r.pendingCount)
          .sum
        val total = passed + failed + skipped
        if suites > 0 || total > 0 then
          log.info(
            s"[test-counts] $projId: $suites suite(s), $total test(s) ($passed passed, $failed failed, $skipped skipped)"
          )
        underlying.run(log, results, taskName, cached)
        if suites > 0 && total == 0 && cached.isEmpty then
          throw new MessageOnlyException(
            s"[test-counts] $projId ran $suites suite(s) but 0 test leaves (zero-test guard tripped)"
          )

  override def projectSettings: Seq[Setting[?]] = Seq(
    Test / testResultLogger := wrapResultLogger(
      thisProject.value.id,
      (Test / testResultLogger).value
    ),
    Test / testFull / testResultLogger := wrapResultLogger(
      thisProject.value.id,
      (Test / testFull / testResultLogger).value
    )
  )
end TestCountPlugin
