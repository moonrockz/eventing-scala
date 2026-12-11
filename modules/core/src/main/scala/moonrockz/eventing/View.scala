package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe

/** Pure functional read-side `View` that folds domain events into state without commands or I/O. */
final case class View[S, E](initial: S, evolve: Evolve[S, E])

object View:
  extension [S, E](view: View[S, E])
    /** Folds an ordered sequence of events from left to right starting from `state`. */
    def foldFrom(state: S, events: Chunk[E]): S =
      events.foldLeft(state)(view.evolve)

    /** Folds an ordered sequence of events from left to right starting from `view.initial`. */
    def fold(events: Chunk[E]): S =
      view.foldFrom(view.initial, events)

    /** Adapts the input event type of this `View` using `fromOuter`.
      *
      * When `fromOuter` returns `Maybe.empty`, the state stays unchanged.
      */
    def mapEvent[E2](fromOuter: E2 => Maybe[E]): View[S, E2] =
      View(
        initial = view.initial,
        evolve = (state, outerEvent) =>
          fromOuter(outerEvent).fold(state)(innerEvent => view.evolve(state, innerEvent))
      )

    /** Composes two `View` values over the same event type into one product `View`.
      *
      * Folding the combined view updates both read states in one pass.
      */
    def combine[S2](other: View[S2, E]): View[(S, S2), E] =
      View(
        initial = (view.initial, other.initial),
        evolve = (state, event) =>
          val (leftState, rightState) = state
          (view.evolve(leftState, event), other.evolve(rightState, event))
      )
end View
