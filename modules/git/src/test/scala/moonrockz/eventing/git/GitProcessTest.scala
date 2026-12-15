package moonrockz.eventing.git

import kyo.{Abort, Async, Path, Result}
import kyo.test.*

class GitProcessTest extends Test[Async]:
  private val runner = new GitProcess(GitProcess.path(Path(".")))

  "Git process" - {
    "checks the byte cap before decoding and rejects invalid UTF-8" in {
      val two = Seq("-c", "alias.two=!printf ab", "two")
      val invalid = Seq("-c", """alias.bad=!printf '\377'""", "bad")
      for
        exact <- Abort.run[GitError](runner.run(two, "", 2))
        over <- Abort.run[GitError](runner.run(two, "", 1))
        malformed <- Abort.run[GitError](runner.run(invalid, "", 1))
      yield
        assert(exact == Result.succeed((0, "ab")))
        assert(over == Result.fail(GitError.InvalidObject("output length")))
        assert(malformed == Result.fail(GitError.InvalidObject("UTF-8")))
    }

    "reports a prematurely closed input even with exit zero and can run again" in {
      val version = Seq("--version")
      for
        broken <- Abort.run[GitError](runner.run(version, "x" * 1048576, 1024))
        next <- Abort.run[GitError](runner.run(version, "", 1024))
      yield
        assert(broken == Result.fail(GitError.CommandFailed("--version", -1)))
        assert(next.isSuccess)
    }

    "removes inherited Git state and disables prompts" in {
      val env =
        Git.environment(Map("PATH" -> "bin", "gIt_Dir" -> "bad", "GIT_TERMINAL_PROMPT" -> "1"))
      assert(!env.contains("gIt_Dir") && env("PATH") == "bin" && env("GIT_TERMINAL_PROMPT") == "0")
    }
  }
