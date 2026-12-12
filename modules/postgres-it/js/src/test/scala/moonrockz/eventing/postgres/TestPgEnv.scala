package moonrockz.eventing.postgres

import scala.scalajs.js

/** Platform environment lookup for real-PostgreSQL integration tests (Scala.js on Node.js). */
private[postgres] object TestPgEnv:
  def get(name: String): Option[String] =
    val proc = js.Dynamic.global.process
    if js.isUndefined(proc) then None
    else
      val env = proc.env
      if js.isUndefined(env) then None
      else
        val raw = env.selectDynamic(name)
        if js.isUndefined(raw) then None
        else Option(raw).map(_.toString)
end TestPgEnv
