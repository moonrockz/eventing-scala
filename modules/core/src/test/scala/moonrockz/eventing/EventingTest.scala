package moonrockz.eventing

import kyo.test.*

class EventingTest extends Test[Any]:
  "eventing-core" - {
    "has the name of the repository" in {
      assert(Eventing.name == "eventing-scala")
    }
  }
end EventingTest
