package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.storage.*

import scala.concurrent.Future

/** DELETE, of an object and of a version of it */
class VersionedDeleteSuite extends VersionFixtures:

  // -- Costs --

  atest("in a bucket whose versioning was never set, a DELETE reads and writes what it did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- createQueueNodes(f.gateway)
        _ <- each(Sizes)((form, size) => f.put(form, bytesOf(size, 1)))
        _ <- each(Sizes)((form, size) => f.put(s"$form, conditional", bytesOf(size, 1)))
        condition = Some(DeleteCondition(etag = Some("*")))
        requests = Sizes.map((form, _) => (form, None)) ::: Sizes.map((form, _) => (s"$form, conditional", condition)) :::
          List(("none", None), ("none", condition), ("inline", None))
        costs <- each(requests): (key, condition) =>
          buckets.costOf(audit)(f.remove(key, condition = condition)).map((cost, answer) => (key, cost, answer))
      yield
        def cost(transactions: Int*) = Cost(records = 1, states = 0, index = 1, versions = 0, uploads = 0,
          transactions.toList)
        // Counted before there were versions
        costs.map((key, cost, _) => key -> cost) shouldBe Vector(
          "inline" -> cost(2), "segment" -> cost(2), "root object" -> cost(2),
          "inline, conditional" -> cost(2), "segment, conditional" -> cost(2), "root object, conditional" -> cost(2),
          "none" -> cost(), "none" -> cost(), "inline" -> cost())
        costs.map(_._3).distinct shouldBe Vector(DeleteResult())
