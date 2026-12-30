package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.storage.*

import scala.concurrent.Future

/** GET and HEAD of the versions of an object */
class VersionedReadsSuite extends VersionFixtures:

  // -- Costs --

  atest("in a bucket whose versioning was never set, GET and HEAD read what they did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- each(Sizes)((form, size) => f.put(form, bytesOf(size, 1)))
        found = Sizes.flatMap: (form, _) =>
          List[(String, () => Future[Any])](s"GET $form" -> (() => f.bytes(form)), s"HEAD $form" -> (() => f.head(form)))
        missing = List[(String, () => Future[Any])](
          "GET none" -> (() => f.bytes("none").failed), "HEAD none" -> (() => f.head("none").failed))
        costs <- each(found ::: missing)((what, request) => buckets.costOf(audit)(request()).map(what -> _._1))
      yield
        // Counted before there were versions
        all(costs.map(_._2)) shouldBe Cost(records = 1, states = 0, index = 1, versions = 0, uploads = 0, Nil)
