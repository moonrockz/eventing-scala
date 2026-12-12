package moonrockz.eventing.postgres

/** Platform environment lookup for real-PostgreSQL integration tests (JVM). */
private[postgres] object TestPgEnv:
  def get(name: String): Option[String] = sys.env.get(name)
end TestPgEnv
