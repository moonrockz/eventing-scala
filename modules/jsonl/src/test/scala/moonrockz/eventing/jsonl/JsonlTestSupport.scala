package moonrockz.eventing.jsonl

import kyo.Result

private[jsonl] object JsonlTestSupport:
  extension [E, A](res: Result[E, A])
    def mustOk: A =
      res.fold(
        identity,
        err => throw new AssertionError(s"Expected Result.Success, got Result.Failure($err)"),
        cause => throw cause
      )
end JsonlTestSupport
