package moonrockz.eventing.git

import java.nio.file.Files
import kyo.{Abort, Async, Result, Scope, Sync}
import kyo.test.*

class JournalPathTest extends Test[Async]:
  "the NIO constructor preserves a literal backslash in a POSIX clone name" in {
    Scope.run {
      for
        root <- Scope.acquireRelease(Sync.defer(GitFixture.temp()))(dir =>
          Sync.defer(GitFixture.remove(dir))
        )
        dir <- Sync.defer(Files.createDirectory(root.resolve("clone\\west")))
        _ <- Sync.defer(GitFixture.git(dir, "init", "-b", "main"))
        queue <- Abort.run[GitError] {
          Abort.get(Branch.parse("events")).map(b => new Journal(dir, b).pending)
        }
      yield assert(queue == Result.succeed(Vector.empty[Batch]))
    }
  }
