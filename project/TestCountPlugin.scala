import java.util.concurrent.atomic.AtomicInteger
import sbt.*
import sbt.Keys.*
import sbt.testing.Status

/** Aggregates sbt `TestEvent` leaf counts across JVM (forked and unforked), Scala.js, and Scala
  * Native test executions.
  *
  * `kyo-test` 1.0.0-RC7 does not aggregate leaf counts across forked JVM workers (`SbtRunner`) or
  * distributed Scala.js / Scala Native slave runners (`JsFramework`, `NativeFramework`) in its
  * `Runner.done()` summary (`kyo-test: N tests`), causing `kyo-test: 0 tests` on forked JVM modules
  * (`sqliteJVM`, `postgresJVM`) and single-worker partial counts on JS/Native. Every test leaf
  * still emits a standard `sbt.testing.Event` through `EventHandler`, so listening here produces
  * exact per-project counts and enforces the non-zero test execution invariant.
  */
object TestCountPlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  override def projectSettings: Seq[Setting[?]] = Seq(
    Test / testListeners := Def.uncached {
      val existing = (Test / testListeners).value
      val projId = thisProject.value.id
      val log = sLog.value
      val listener = new TestsListener:
        private val suites = new AtomicInteger(0)
        private val total = new AtomicInteger(0)
        private val passed = new AtomicInteger(0)
        private val failed = new AtomicInteger(0)
        private val skipped = new AtomicInteger(0)

        override def doInit(): Unit =
          suites.set(0)
          total.set(0)
          passed.set(0)
          failed.set(0)
          skipped.set(0)

        override def startGroup(name: String): Unit =
          val _ = suites.incrementAndGet()

        override def testEvent(event: TestEvent): Unit =
          event.detail.foreach { d =>
            val _ = total.incrementAndGet()
            d.status() match
              case Status.Success =>
                val _ = passed.incrementAndGet()
              case Status.Failure | Status.Error =>
                val _ = failed.incrementAndGet()
              case Status.Skipped | Status.Ignored | Status.Canceled | Status.Pending =>
                val _ = skipped.incrementAndGet()
          }

        override def endGroup(name: String, t: Throwable): Unit = ()

        override def endGroup(name: String, result: TestResult): Unit = ()

        override def doComplete(finalResult: TestResult): Unit =
          val s = suites.get()
          val t = total.get()
          val p = passed.get()
          val f = failed.get()
          val sk = skipped.get()
          if s > 0 || t > 0 then
            log.info(
              s"[test-counts] $projId: $s suite(s), $t test(s) ($p passed, $f failed, $sk skipped)"
            )
            if t == 0 then
              sys.error(
                s"[test-counts] $projId ran $s suite(s) but 0 test leaves (zero-test guard tripped)"
              )
      existing :+ listener
    }
  )
end TestCountPlugin
