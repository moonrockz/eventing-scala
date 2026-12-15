package moonrockz.eventing.git

import kyo.{Abort, Async, Maybe, Result, <}
import moonrockz.eventing.StreamId
import Git.*
import GitError.{InvalidObject, LocalContention}

/** Local acceptance is provisional. Only Published gives a final placement. */
enum Receipt:
  case Queued(batch: Batch)
  case Published(entry: Entry)

/** Sending does not acknowledge the queue. Sync checks the actual remote tree. */
enum Push:
  case NoChange, Sent, Unconfirmed

/** A fixed selection and its exact parent lease. */
final class Prepared private[git] (
    private val git: Git,
    private[git] val parent: Revision,
    private[git] val candidate: Revision,
    val plan: Plan
):
  /** Send one child of the observed commit, or create a root only on an absent branch. */
  def push: Push < (Async & Abort[GitError]) = candidate.tip match
    case Some(id) if parent.tip != candidate.tip =>
      val ref = git.remote
      val expected = parent.tip.fold("")(_.hex)
      git
        .run(
          Seq(
            "push",
            "--porcelain",
            "--no-follow-tags",
            "--recurse-submodules=no",
            s"--force-with-lease=$ref:$expected",
            "origin",
            s"${id.hex}:$ref"
          )
        )
        .map { (code, _) =>
          if code == 0 then Push.Sent else Push.Unconfirmed
        }
    case _ => Push.NoChange

/** Confirmation applies to the captured selection. Later appends can still be pending. */
enum Outcome:
  case Confirmed, Deferred
  case Conflicted(conflicts: Vector[Conflict])

/** Remote readback and local queue at acknowledgment. */
final case class SyncResult(revision: Revision, pending: Vector[Batch], outcome: Outcome)

private final case class Local(observed: Option[Oid], published: Revision, pending: Vector[Batch])

object Journal:
  /** Use the same path API on the JVM, Scala Native and Node.js. No repository I/O occurs here. */
  def open(directory: kyo.Path, branch: Branch): Journal =
    new Journal(GitProcess.path(directory), branch)

/** Offline journal for a trusted Git repository and one dedicated branch on origin. */
final class Journal(directory: JournalPath, branch: Branch):
  private val git = new Git(directory, branch)

  private def snapshot: Op[Local] = git.head.map {
    case None     => Local(None, Revision(None, History.empty, Vector.empty), Vector.empty)
    case Some(id) =>
      for
        parent <- git.parent(id)
        files <- git.files(id)
        pending <- files.get("pending.json") match
          case Some(text) if files.size == 1 => checked(Batch.decode(text))
          case _                             => Abort.fail(InvalidObject("pending manifest"))
        view <- Tree.loadTree(git, branch, parent)
      yield Local(Some(id), view, pending)
  }

  /** Last verified published view. This reads local objects only. */
  def published: Revision < (Async & Abort[GitError]) = snapshot.map(_.published)

  /** Complete local queue in acceptance order, including blocked proposals. */
  def pending: Vector[Batch] < (Async & Abort[GitError]) = snapshot.map(_.pending)

  private def rejection(c: Conflict): GitError = GitError.Journal(c.reason match
    case Block.Identity(key) => JournalError.IdentityConflict(key)
    case Block.Capacity      => JournalError.LimitExceeded("published stream or tree")
    case Block.Dependency(_) | Block.Incompatible => JournalError.ChangedPrefix(c.proposal.stream))

  /** A local preview never advances a published cursor. */
  def preview(stream: StreamId): Vector[Entry] < (Async & Abort[GitError]) = snapshot.map { local =>
    checked(local.published.history.plan(local.pending.filter(_.stream == stream))).map { plan =>
      plan.conflicts.headOption match
        case Some(c) => Abort.fail(rejection(c))
        case None    => plan.history.read(stream)
    }
  }

  private def update[A](change: Local => Op[Option[A]], left: Int = 8): Op[A] =
    if left == 0 then Abort.fail(LocalContention)
    else
      snapshot.map(local =>
        change(local).map {
          case Some(a) => a
          case None    => update(change, left - 1)
        }
      )

  /** Atomically queue a complete batch, or return the original receipt on an exact retry. */
  def append(batch: Batch): Receipt < (Async & Abort[GitError]) = update[Receipt] { local =>
    val h = local.published.history
    val keys = batch.events.iterator.map(_.id).toSet
    checked(h.find(batch)).map {
      case Maybe.Present(entry) => Some(Receipt.Published(entry))
      case _                    =>
        local.pending.find(_.id == batch.id) match
          case Some(prior) if prior == batch => Some(Receipt.Queued(prior))
          case Some(_)                       =>
            Abort.fail(GitError.Journal(JournalError.IdentityConflict(batch.id.value)))
          case None =>
            local.pending.iterator.flatMap(_.events).find(e => keys(e.id)) match
              case Some(e) =>
                Abort.fail(GitError.Journal(JournalError.IdentityConflict(e.id.value)))
              case None =>
                val queue = local.pending :+ batch
                Tree.plan(branch, local.published, queue, History.reject).map { plan =>
                  plan.conflicts.find(_.proposal.id == batch.id) match
                    case Some(c) => Abort.fail(rejection(c))
                    case None    =>
                      git
                        .save(local.observed, local.published.tip, queue)
                        .map(ok => Option.when(ok)(Receipt.Queued(batch)))
                }
    }
  }

  private def contains(h: History, b: Batch): Boolean = h.find(b) match
    case Result.Success(existing) => existing.nonEmpty
    case _                        => false

  // Re-read after remote I/O. Concurrent appends and changed identities survive acknowledgment.
  private def adopt(view: Revision): Op[Vector[Batch]] = update[Vector[Batch]] { local =>
    Tree.extensionOf(git, local.published, view).map { _ =>
      val remaining = local.pending.filterNot(b => contains(view.history, b))
      if local.published.tip == view.tip && remaining == local.pending then Some(remaining)
      else git.save(local.observed, view.tip, remaining).map(ok => Option.when(ok)(remaining))
    }
  }

  /** Freeze the current queue before remote I/O. A push alone leaves receipts pending. */
  def prepare(
      replay: History.Replay = History.reject,
      archives: Vector[Archive] = Vector.empty
  ): Prepared < (Async & Abort[GitError]) =
    snapshot.map(local => prepareLocal(local, replay, archives))

  private def prepareLocal(
      local: Local,
      replay: History.Replay,
      archives: Vector[Archive]
  ): Op[Prepared] =
    for
      parent <- Tree.fetch(git, branch, local.published)
      added = archives.distinct.filterNot(parent.archives.contains)
      _ <- traverse(added) { a =>
        ensure(
          a.source.identity == branch.value && parent.tip.exists(_.hex == a.source.locator),
          InvalidObject("archive source revision")
        ).map(_ => Tree.verify(parent.history, a))
      }
      records = parent.archives ++ added
      plan <- Tree.plan(branch, parent.copy(archives = records), local.pending, replay)
      candidate <-
        if plan.additions.isEmpty && added.isEmpty then pure(parent)
        else
          checked(Tree.files(branch, plan.history, records)).map { files =>
            git.commit(files, parent.tip).map(id => Revision(Some(id), plan.history, records))
          }
    yield new Prepared(git, parent, candidate, plan)

  /** Publish explicitly. Reconcile lost replies by exact receipt before retrying the same
    * selection. Replay callbacks can run more than once and must be pure.
    */
  def sync(
      replay: History.Replay = History.reject,
      attempts: Attempts = Attempts.default,
      archives: Vector[Archive] = Vector.empty
  ): SyncResult < (Async & Abort[GitError]) =
    def attempt(local: Local, left: Int): Op[SyncResult] =
      for
        prepared <- prepareLocal(local, replay, archives)
        sent <- prepared.push
        view <-
          if sent == Push.NoChange then pure(prepared.parent)
          else Tree.fetch(git, branch, prepared.parent)
        _ <- if sent == Push.Sent then Tree.extensionOf(git, prepared.candidate, view) else pure(())
        accepted = sent != Push.Unconfirmed || (prepared.plan.additions
          .forall(b => contains(view.history, b)) &&
          archives.forall(view.archives.contains))
        remaining <- adopt(view)
        result <-
          if accepted then
            val conflicts = prepared.plan.remainingConflicts(remaining)
            val outcome =
              if conflicts.isEmpty then Outcome.Confirmed else Outcome.Conflicted(conflicts)
            pure(SyncResult(view, remaining, outcome))
          else if left == 1 then pure(SyncResult(view, remaining, Outcome.Deferred))
          else attempt(local.copy(published = view), left - 1)
      yield result
    snapshot.map(local => attempt(local, attempts.count))
