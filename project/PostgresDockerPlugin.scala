import java.net.{InetSocketAddress, Socket, URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger
import sbt.*
import sbt.Keys.*
import sbt.testing.Status
import scala.annotation.tailrec
import scala.sys.process.{Process, ProcessBuilder, ProcessLogger}

/** Pure Scala sbt plugin providing `testDocker`, `testDockerJvm`, `testDockerJs`, and
  * `testDockerNative` commands against an ephemeral `postgres:16-alpine` container (or external
  * `EVENTING_PG_URL`), with `try/finally` container removal, authenticated TCP readiness checks,
  * per-run scoped `Test / envVars`, warm-server-safe CLI flags, and a non-zero test execution
  * guard.
  */
object PostgresDockerPlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  private val DefaultImage = "postgres:16-alpine"
  private val DefaultUser = "eventing"
  private val DefaultPassword = "eventing"
  private val DefaultDatabase = "eventing"
  private val ReadinessTimeoutMs = 60_000L

  private final case class PgEndpoint(
      host: String,
      port: Int,
      user: String,
      password: String,
      database: String
  ):
    def envMap: Map[String, String] = Map(
      "EVENTING_PG_HOST" -> host,
      "EVENTING_PG_PORT" -> port.toString,
      "EVENTING_PG_USER" -> user,
      "EVENTING_PG_PASSWORD" -> password,
      "EVENTING_PG_DATABASE" -> database
    )

  private final case class CliOptions(
      requireDocker: Boolean,
      pgUrl: Option[String],
      dockerHost: Option[String]
  )

  private enum TargetMode:
    case All, Jvm, Js, Native

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands ++= Seq(
      Command.args("testDocker", "[options]")(runDockerCommand(_, _, TargetMode.All)),
      Command.args("testDockerJvm", "[options]")(runDockerCommand(_, _, TargetMode.Jvm)),
      Command.args("testDockerJs", "[options]")(runDockerCommand(_, _, TargetMode.Js)),
      Command.args("testDockerNative", "[options]")(runDockerCommand(_, _, TargetMode.Native))
    )
  )

  private def isMacOs: Boolean =
    sys.props.getOrElse("os.name", "").toLowerCase(Locale.ROOT).contains("mac")

  private def parseBool(raw: String): Boolean =
    val norm = raw.trim.toLowerCase(Locale.ROOT)
    norm == "true" || norm == "1" || norm == "yes"

  private def parseCliOptions(args: Seq[String]): CliOptions =
    val recognizedPrefixes = Seq("--require-docker=", "--pg-url=", "--docker-host=")
    val unknown = args.filterNot(a => recognizedPrefixes.exists(a.startsWith))
    if unknown.nonEmpty then
      sys.error(
        s"ERROR: Unrecognized testDocker option(s): ${unknown.mkString(", ")} " +
          "(expected --require-docker=..., --pg-url=..., --docker-host=...)"
      )

    val reqArg =
      args.find(_.startsWith("--require-docker=")).map(_.stripPrefix("--require-docker="))
    val urlArg = args.find(_.startsWith("--pg-url=")).map(_.stripPrefix("--pg-url="))
    val hostArg = args.find(_.startsWith("--docker-host=")).map(_.stripPrefix("--docker-host="))

    val requireDocker = reqArg match
      case Some(v) if v.trim.nonEmpty => parseBool(v)
      case Some(_)                    => false
      case None                       => sys.env.get("EVENTING_REQUIRE_DOCKER").exists(parseBool)

    val pgUrl = urlArg match
      case Some(v) => Option(v.trim).filter(_.nonEmpty)
      case None    => sys.env.get("EVENTING_PG_URL").map(_.trim).filter(_.nonEmpty)

    val dockerHost = hostArg match
      case Some(v) => Option(v.trim).filter(_.nonEmpty)
      case None    => sys.env.get("DOCKER_HOST").map(_.trim).filter(_.nonEmpty)

    CliOptions(requireDocker = requireDocker, pgUrl = pgUrl, dockerHost = dockerHost)
  end parseCliOptions

  private def dockerProcess(cmd: Seq[String], dockerHost: Option[String]): ProcessBuilder =
    dockerHost match
      case Some(host) => Process(cmd, None, "DOCKER_HOST" -> host)
      case None       => Process(cmd)

  private def runDockerCommand(state: State, args: Seq[String], mode: TargetMode): State =
    val log = state.log
    val opts = parseCliOptions(args)
    val requireDocker = opts.requireDocker

    val projectsOpt: Option[Seq[String]] = mode match
      case TargetMode.Jvm    => Some(Seq("postgresItJVM"))
      case TargetMode.Js     => Some(Seq("postgresItJS"))
      case TargetMode.Native =>
        if isMacOs then
          val msg =
            "kyo-net_native0.5_3:1.0.0-RC7 ships a stubbed macOS KqueueBindingsImpl and cannot open live TCP sockets on macOS Native (verified on Linux epoll CI)."
          if requireDocker then sys.error(s"ERROR: testDockerNative cannot run on macOS: $msg")
          else
            log.warn(s"SKIP: testDockerNative on macOS — $msg")
            None
        else Some(Seq("postgresItNative"))
      case TargetMode.All =>
        if isMacOs then
          log.warn(
            "NOTE: On macOS, testDocker runs postgresItJVM and postgresItJS; live-TCP postgresItNative is verified on Linux epoll CI because kyo-net_native0.5_3:1.0.0-RC7 ships stubbed macOS KqueueBindingsImpl."
          )
          Some(Seq("postgresItJVM", "postgresItJS"))
        else Some(Seq("postgresItJVM", "postgresItJS", "postgresItNative"))

    projectsOpt match
      case None                => state
      case Some(projectsToRun) =>
        opts.pgUrl match
          case Some(rawUrl) =>
            val endpoint = parsePgUrl(rawUrl)
            log.info(
              s"[test:docker] Using external PostgreSQL endpoint ${endpoint.host}:${endpoint.port}/${endpoint.database}"
            )
            waitForExternalTcpReady(endpoint, log)
            runProjectsWithEndpoint(state, projectsToRun, endpoint, requireDocker, log)
          case None =>
            if !isDockerAvailable(opts.dockerHost) then
              if requireDocker then
                sys.error(
                  "ERROR: Docker Engine is unavailable and EVENTING_REQUIRE_DOCKER=true. Start Docker Engine or set EVENTING_PG_URL."
                )
              else
                log.warn(
                  "SKIP: Docker Engine is unavailable and EVENTING_PG_URL is unset; skipping PostgreSQL Docker integration tests. Set EVENTING_REQUIRE_DOCKER=true to fail instead."
                )
                state
            else
              val containerId = startPostgresContainer(opts.dockerHost, log)
              try
                val port = discoverMappedPort(containerId, opts.dockerHost)
                val endpoint = PgEndpoint(
                  host = "127.0.0.1",
                  port = port,
                  user = DefaultUser,
                  password = DefaultPassword,
                  database = DefaultDatabase
                )
                waitForDockerPostgresReady(containerId, opts.dockerHost, endpoint, log)
                runProjectsWithEndpoint(state, projectsToRun, endpoint, requireDocker, log)
              finally stopPostgresContainer(containerId, opts.dockerHost, log)
  end runDockerCommand

  private def runProjectsWithEndpoint(
      baseState: State,
      projectIds: Seq[String],
      endpoint: PgEndpoint,
      requireDocker: Boolean,
      log: Logger
  ): State =
    val extracted = Project.extract(baseState)
    val buildUri = extracted.currentRef.build
    projectIds.foreach { projectId =>
      val projectRef = ProjectRef(buildUri, projectId)
      val groupsExecuted = new AtomicInteger(0)
      val eventsExecuted = new AtomicInteger(0)
      val passedEvents = new AtomicInteger(0)
      val skippedEvents = new AtomicInteger(0)
      val failures = new AtomicInteger(0)
      val listener = new TestReportListener:
        override def startGroup(name: String): Unit =
          groupsExecuted.incrementAndGet()
          ()
        override def testEvent(event: TestEvent): Unit =
          event.detail.foreach { d =>
            eventsExecuted.incrementAndGet()
            d.status() match
              case Status.Success =>
                passedEvents.incrementAndGet()
              case Status.Failure | Status.Error =>
                failures.incrementAndGet()
              case Status.Skipped | Status.Ignored | Status.Canceled | Status.Pending =>
                skippedEvents.incrementAndGet()
          }
        override def endGroup(name: String, t: Throwable): Unit =
          failures.incrementAndGet()
          ()
        override def endGroup(name: String, result: TestResult): Unit =
          if result == TestResult.Failed || result == TestResult.Error then
            failures.incrementAndGet()
          ()

      val scopedSettings: Seq[Setting[?]] = Seq(
        projectRef / Test / envVars := Def.uncached(
          (projectRef / Test / envVars).value ++ endpoint.envMap
        ),
        projectRef / Test / testListeners := Def.uncached(
          (projectRef / Test / testListeners).value :+ listener
        )
      )
      val scopedState = extracted.appendWithoutSession(scopedSettings, baseState)
      log.info(
        s"[test:docker] Running $projectId/Test/testFull against ${endpoint.host}:${endpoint.port}/${endpoint.database}"
      )
      Project.extract(scopedState).runTask(projectRef / Test / testFull, scopedState)
      val ranGroups = groupsExecuted.get()
      val ranEvents = eventsExecuted.get()
      val passed = passedEvents.get()
      val skipped = skippedEvents.get()
      val failed = failures.get()
      log.info(
        s"[test:docker] $projectId completed: $ranGroups suite(s), $ranEvents event(s), " +
          s"$passed passed, $skipped skipped, $failed failure(s)"
      )
      if ranGroups <= 0 || ranEvents <= 0 || passed <= 0 then
        sys.error(
          s"ERROR: $projectId executed insufficient tests (suites=$ranGroups, events=$ranEvents, passed=$passed; non-zero test execution guard tripped)."
        )
      if skipped > 0 && requireDocker then
        sys.error(
          s"ERROR: $projectId skipped $skipped test(s) while EVENTING_REQUIRE_DOCKER=true."
        )
      if failed > 0 then sys.error(s"ERROR: $projectId reported $failed test failure(s).")
    }
    baseState
  end runProjectsWithEndpoint

  private val discardLogger: ProcessLogger = ProcessLogger(_ => (), _ => ())

  private def isDockerAvailable(dockerHost: Option[String]): Boolean =
    try dockerProcess(Seq("docker", "info"), dockerHost).!(discardLogger) == 0
    catch case _: Throwable => false

  private def startPostgresContainer(dockerHost: Option[String], log: Logger): String =
    val out = new StringBuilder
    val err = new StringBuilder
    val logger = ProcessLogger(
      line => out.append(line).append('\n'),
      line => err.append(line).append('\n')
    )
    val cmd = Seq(
      "docker",
      "run",
      "-d",
      "--rm",
      "-p",
      "127.0.0.1:0:5432",
      "-e",
      s"POSTGRES_USER=$DefaultUser",
      "-e",
      s"POSTGRES_PASSWORD=$DefaultPassword",
      "-e",
      s"POSTGRES_DB=$DefaultDatabase",
      DefaultImage,
      "-c",
      "max_connections=200"
    )
    log.info(s"[test:docker] Starting ephemeral $DefaultImage container...")
    val exitCode = dockerProcess(cmd, dockerHost).!(logger)
    val cid = out.toString.trim.linesIterator.toSeq.lastOption.getOrElse("").trim
    if exitCode != 0 || cid.isEmpty then
      sys.error(
        s"ERROR: Failed to start $DefaultImage container (exit $exitCode): ${err.toString.trim}"
      )
    log.info(s"[test:docker] Started container ${cid.take(12)}")
    cid
  end startPostgresContainer

  private def stopPostgresContainer(
      containerId: String,
      dockerHost: Option[String],
      log: Logger
  ): Unit =
    log.info(s"[test:docker] Removing container ${containerId.take(12)}")
    try
      val _ = dockerProcess(Seq("docker", "rm", "-f", containerId), dockerHost).!(discardLogger)
    catch case _: Throwable => ()

  private def discoverMappedPort(containerId: String, dockerHost: Option[String]): Int =
    val out = new StringBuilder
    val err = new StringBuilder
    val logger = ProcessLogger(
      line => out.append(line).append('\n'),
      line => err.append(line).append('\n')
    )
    val exitCode = dockerProcess(Seq("docker", "port", containerId, "5432"), dockerHost).!(logger)
    val raw = out.toString.trim
    if exitCode != 0 || raw.isEmpty then
      sys.error(
        s"ERROR: Failed to discover mapped port for container ${containerId.take(12)}: ${err.toString.trim}"
      )
    val firstLine = raw.linesIterator
      .nextOption()
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(
        sys.error(s"ERROR: Empty `docker port` output for container ${containerId.take(12)}")
      )
    val colonIdx = firstLine.lastIndexOf(':')
    if colonIdx < 0 then sys.error(s"ERROR: Unexpected `docker port` output: '$firstLine'")
    val portStr = firstLine.substring(colonIdx + 1).trim
    portStr.toIntOption.getOrElse(
      sys.error(s"ERROR: Invalid mapped port '$portStr' in `docker port` output: '$firstLine'")
    )
  end discoverMappedPort

  private def waitForDockerPostgresReady(
      containerId: String,
      dockerHost: Option[String],
      endpoint: PgEndpoint,
      log: Logger
  ): Unit =
    val deadline = System.currentTimeMillis() + ReadinessTimeoutMs

    @tailrec
    def poll(): Unit =
      val psqlOk =
        try
          val out = new StringBuilder
          val code = dockerProcess(
            Seq(
              "docker",
              "exec",
              "-e",
              s"PGPASSWORD=${endpoint.password}",
              containerId,
              "psql",
              "-h",
              "127.0.0.1",
              "-p",
              "5432",
              "-U",
              endpoint.user,
              "-d",
              endpoint.database,
              "-tAc",
              "SELECT 1"
            ),
            dockerHost
          ).!(ProcessLogger(line => out.append(line), _ => ()))
          code == 0 && out.toString.trim == "1"
        catch case _: Throwable => false

      val tcpOk = psqlOk && probePostgresWireHandshake(endpoint)
      if tcpOk then
        log.info(
          s"[test:docker] PostgreSQL ready at ${endpoint.host}:${endpoint.port}/${endpoint.database}"
        )
      else if System.currentTimeMillis() >= deadline then
        sys.error(
          s"ERROR: Timed out after ${ReadinessTimeoutMs}ms waiting for PostgreSQL at ${endpoint.host}:${endpoint.port}"
        )
      else
        Thread.sleep(250L)
        poll()

    poll()
  end waitForDockerPostgresReady

  private def hasHostPsql: Boolean =
    try Process(Seq("psql", "--version")).!(discardLogger) == 0
    catch case _: Throwable => false

  private def probeExternalAuthenticatedPsql(endpoint: PgEndpoint): Either[String, Boolean] =
    val out = new StringBuilder
    val err = new StringBuilder
    val code = Process(
      Seq(
        "psql",
        "-h",
        endpoint.host,
        "-p",
        endpoint.port.toString,
        "-U",
        endpoint.user,
        "-d",
        endpoint.database,
        "-tAc",
        "SELECT 1"
      ),
      None,
      "PGPASSWORD" -> endpoint.password,
      "PGCONNECT_TIMEOUT" -> "3"
    ).!(ProcessLogger(line => out.append(line), line => err.append(line).append('\n')))
    if code == 0 && out.toString.trim == "1" then Right(true)
    else
      val errText = err.toString.trim
      if errText.toLowerCase(Locale.ROOT).contains("password authentication failed") ||
        errText.toLowerCase(Locale.ROOT).contains("does not exist")
      then Left(errText)
      else Right(false)

  private def waitForExternalTcpReady(endpoint: PgEndpoint, log: Logger): Unit =
    val deadline = System.currentTimeMillis() + ReadinessTimeoutMs
    val usePsql = hasHostPsql

    @tailrec
    def poll(): Unit =
      val readyRes: Either[String, Boolean] =
        if usePsql then probeExternalAuthenticatedPsql(endpoint)
        else Right(probePostgresWireHandshake(endpoint))
      readyRes match
        case Left(fatalAuthErr) =>
          sys.error(
            s"ERROR: External PostgreSQL authentication/database check failed at ${endpoint.host}:${endpoint.port}/${endpoint.database}: $fatalAuthErr"
          )
        case Right(true) =>
          log.info(
            s"[test:docker] External PostgreSQL ready at ${endpoint.host}:${endpoint.port}/${endpoint.database}"
          )
        case Right(false) =>
          if System.currentTimeMillis() >= deadline then
            sys.error(
              s"ERROR: Timed out after ${ReadinessTimeoutMs}ms waiting for external PostgreSQL at ${endpoint.host}:${endpoint.port}"
            )
          else
            Thread.sleep(250L)
            poll()

    poll()
  end waitForExternalTcpReady

  /** Performs a PostgreSQL v3 wire StartupMessage TCP probe and sends a clean `Terminate` ('X')
    * frame before closing so PostgreSQL never logs spurious EOF noise.
    */
  private def probePostgresWireHandshake(endpoint: PgEndpoint): Boolean =
    val socket = new Socket()
    try
      socket.connect(new InetSocketAddress(endpoint.host, endpoint.port), 1500)
      socket.setSoTimeout(1500)
      val body =
        s"user\u0000${endpoint.user}\u0000database\u0000${endpoint.database}\u0000\u0000"
          .getBytes(StandardCharsets.UTF_8)
      val totalLen = 4 + 4 + body.length
      val msg = new Array[Byte](totalLen)
      msg(0) = ((totalLen >>> 24) & 0xff).toByte
      msg(1) = ((totalLen >>> 16) & 0xff).toByte
      msg(2) = ((totalLen >>> 8) & 0xff).toByte
      msg(3) = (totalLen & 0xff).toByte
      msg(4) = 0
      msg(5) = 3
      msg(6) = 0
      msg(7) = 0
      System.arraycopy(body, 0, msg, 8, body.length)
      val out = socket.getOutputStream
      out.write(msg)
      out.flush()
      val tag = socket.getInputStream.read()
      val ok = tag == 'R'.toInt
      if ok then
        try
          // Clean PostgreSQL v3 Terminate message ('X', length 4)
          out.write(Array[Byte]('X'.toByte, 0, 0, 0, 4))
          out.flush()
        catch case _: Throwable => ()
      ok
    catch case _: Throwable => false
    finally
      try socket.close()
      catch case _: Throwable => ()
  end probePostgresWireHandshake

  private def parsePgUrl(rawUrl: String): PgEndpoint =
    val uri = URI.create(rawUrl)
    val scheme = Option(uri.getScheme).getOrElse("").toLowerCase(Locale.ROOT)
    if scheme != "postgres" && scheme != "postgresql" then
      sys.error(
        s"ERROR: EVENTING_PG_URL must use postgres:// or postgresql:// scheme, got '$scheme'"
      )
    Option(uri.getRawQuery).filter(_.nonEmpty).foreach { q =>
      sys.error(
        s"ERROR: EVENTING_PG_URL query parameters ('?$q') are not supported by test:docker; pass a plain postgres://user:pass@host:port/db URL."
      )
    }
    val rawHost = Option(uri.getHost)
      .filter(_.nonEmpty)
      .getOrElse(sys.error("ERROR: EVENTING_PG_URL is missing host"))
    val host =
      if rawHost.startsWith("[") && rawHost.endsWith("]") then
        rawHost.substring(1, rawHost.length - 1)
      else rawHost
    val port = if uri.getPort > 0 then uri.getPort else 5432
    val userInfo = Option(uri.getRawUserInfo).getOrElse("")
    val (user, password) =
      if userInfo.isEmpty then (DefaultUser, DefaultPassword)
      else
        val colon = userInfo.indexOf(':')
        if colon < 0 then (percentDecode(userInfo), "")
        else
          (
            percentDecode(userInfo.substring(0, colon)),
            percentDecode(userInfo.substring(colon + 1))
          )
    if user.isEmpty then sys.error("ERROR: EVENTING_PG_URL username must not be empty")
    val rawPath = Option(uri.getRawPath).getOrElse("").stripPrefix("/")
    val database = if rawPath.nonEmpty then percentDecode(rawPath) else DefaultDatabase
    PgEndpoint(host = host, port = port, user = user, password = password, database = database)
  end parsePgUrl

  /** RFC 3986 percent-decoding that preserves literal `+` characters (unlike form-urlencoded). */
  private def percentDecode(raw: String): String =
    URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.UTF_8)
end PostgresDockerPlugin
