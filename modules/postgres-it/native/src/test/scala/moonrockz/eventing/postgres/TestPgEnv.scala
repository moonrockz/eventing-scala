package moonrockz.eventing.postgres

/** Platform environment lookup for real-PostgreSQL integration tests (Scala Native). */
private[postgres] object TestPgEnv:
  def get(name: String): Option[String] = sys.env.get(name)
end TestPgEnv
