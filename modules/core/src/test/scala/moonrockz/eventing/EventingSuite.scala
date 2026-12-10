package moonrockz.eventing

class EventingSuite extends munit.FunSuite:
  test("eventing module is wired"):
    assertEquals(Eventing.name, "eventing-scala")
