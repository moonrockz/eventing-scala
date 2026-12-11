package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe

/** Pure functional `Reactor` that derives zero or more follow-up commands from an observed event
  * without I/O or changes to any stream.
  */
final case class Reactor[E, C](react: E => Chunk[C])

object Reactor:
  /** Returns a `Reactor` that emits no commands for any event. */
  def empty[E, C]: Reactor[E, C] = Reactor(_ => Chunk.empty)

  extension [E, C](reactor: Reactor[E, C])
    /** Composes two `Reactor` values so each event emits all commands of this `Reactor` followed by
      * all commands of `other`.
      */
    def combine(other: Reactor[E, C]): Reactor[E, C] =
      Reactor { event =>
        val left = reactor.react(event)
        val right = other.react(event)
        if left.isEmpty then right
        else if right.isEmpty then left
        else left.concat(right)
      }

    /** Adapts the input event type of this `Reactor` using `fromOuter`.
      *
      * When `fromOuter` returns `Maybe.empty`, the adapted reactor emits an empty `Chunk`.
      */
    def mapEvent[E2](fromOuter: E2 => Maybe[E]): Reactor[E2, C] =
      Reactor { outerEvent =>
        fromOuter(outerEvent).fold(Chunk.empty[C])(reactor.react)
      }

    /** Transforms each emitted command of this `Reactor` covariantly with `f`. */
    def mapCommand[C2](f: C => C2): Reactor[E, C2] =
      Reactor(event => reactor.react(event).map(f))
end Reactor
