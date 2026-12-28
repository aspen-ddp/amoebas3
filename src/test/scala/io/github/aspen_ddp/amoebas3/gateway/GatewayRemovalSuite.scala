package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.repack.WaitingList
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.storage.Authorize
import io.github.aspen_ddp.aspen.client.{ReadTimeout, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Success

/** Removals of gateways that are down. A removal stamps every 2 s, as one that stalls for two intervals, on a loaded
  * machine, loses the gateway, so its settle period is 6 s. A dead gateway's last stamp names a caretaker where the
  * watch of a stamp of its own (4 s more) is not the point
  */
class GatewayRemovalSuite extends CaretakingFixtures:
  private val Interval: FiniteDuration = 2.seconds
  private val NoTasks = GatewayWork(0, 0, 0, 0)

  private def removal(gateway: Gateway): GatewayRemoval = new GatewayRemoval(gateway.service, gateway.id, Interval)

  /** A dead gateway that a caretaker, gone too, looked after last */
  private def lookedAfter(f: RepackFixture, name: Option[String] = None): Future[Gateway] =
    for
      g <- deadGateway(f, stamped = false, name = name)
      _ <- StampFixtures.foreignStamp(g, DeadInterval, Some(UUID.randomUUID()))
    yield g

  private def registered(g: Gateway): Future[Boolean] =
    g.service.tree(ServiceTree.Gateways).get(Key(uuid2byte(g.id))).map(_.isDefined)

  private def stampRevision(g: Gateway) = Liveness.read(g.service, g.stateObject).map(_.map(_._2))

  /** Whether each task object of `g` holds a task */
  private def tasks(g: Gateway): Future[List[(ObjectPointer, Boolean)]] =
    for
      state <- client.settledReader.read(g.stateObject)
      executor <- client.settledReader.read(KeyValueObjectPointer(state.contents(Gateway.ExecutorKey).value.bytes))
      objects <- Future.traverse(executor.contents.values.toList): vs =>
        client.settledReader.read(KeyValueObjectPointer(vs.value.bytes))
    yield
      objects.map(o => o.pointer -> o.contents.contains(SimpleTaskExecutor.TaskTypeKey))

  private val queueNumbers = (0 until Gateway.CleanupQueues).toList

  /** Queues in the cleanup queue `queue` of `g` a purge of no entry, due at once */
  private def queuePurgeIn(g: Gateway, queue: Int): Future[Unit] =
    insert(g.cleanupQueue(queue, settled = false), Gateway.newKeyDue(System.currentTimeMillis()),
      InFlightEntries.purge(g.id, UUID.randomUUID()).toByteArray)

  private def insert(tree: TieredKeyValueList, key: Key, value: Array[Byte]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: an entry inserted if absent")
      tree.prepareUpdates(List(TKVLInsert(key, Value(value), requireDoesNotExist = true)), Nil)

  /** Has `g`, which runs, delete a bucket and empty every tree of its after use: each has a node, and there is a task
    * object without a task
    */
  private def use(f: RepackFixture, g: Gateway): Future[Unit] =
    val own = new RepackFixture(g, f.buckets, 4 * MiB)
    def insertAndDelete(tree: Boolean => TieredKeyValueList): Future[Unit] =
      val key = Gateway.newKeyDue(0L)
      for
        _ <- insert(tree(false), key, Array[Byte](1))
        held <- tree(true).get(key)
        _ <- client.transact: tx =>
          given Transaction = tx
          tree(false).prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> held.get.revision))
      yield ()
    for
      _ <- f.buckets.create("bucket-used", Owner)
      _ <- f.buckets.delete("bucket-used", g, Authorize.Always)
      _ <- eventually("the task object is free")(tasks(g).map(ts => ts.nonEmpty && ts.forall(!_._2)))
      _ <- Future.traverse(queueNumbers)(queue => insertAndDelete(g.cleanupQueue(queue, _)))
      _ <- insertAndDelete(g.inFlight(_))
      _ <- insertAndDelete(g.waiting(_))
      _ <- eventually("the cleanup queues are empty"):
        own.now += 1.day.toMillis
        own.drain().flatMap(_ => queued(g)).map(_.isEmpty)
    yield ()

  /** Every object of `g`: those its state object names, its task objects, and the nodes of its trees */
  private def objectsOfGateway(g: Gateway): Future[List[ObjectPointer]] =
    for
      _ <- waitForTransactionsToComplete()
      state <- client.settledReader.read(g.stateObject)
      waiting <- client.settledReader.read(g.waitingList)
      taskObjects <- tasks(g).map(_.map(_._1))
      roots = queueNumbers.map(queue => state.contents(Gateway.cleanupQueueKey(queue))) ++
        List(state.contents(Gateway.InFlightKey), waiting.contents(WaitingList.RootKey))
      trees <- Future.traverse(roots)(vs => walk(client, Root(client, vs.value.bytes)))
    yield
      all(trees.map(_.nodes)) should not be empty
      taskObjects should not be empty
      val executor = KeyValueObjectPointer(state.contents(Gateway.ExecutorKey).value.bytes)
      List(g.stateObject, g.waitingList, executor) ++ taskObjects ++ trees.flatMap(_.nodes)

  /** Marks `bucket` for its deletion by the process of `g`, and waits until a task of `g` holds it. `g` need not run:
    * then the task only stays enrolled
    */
  private def enroll(f: RepackFixture, g: Gateway, bucket: String): Future[Unit] =
    g.beforeScanPage = _ => Future.never
    f.buckets.delete(bucket, g, Authorize.Always)
    eventually("the bucket's deletion is enrolled")(tasks(g).map(_.exists(_._2)))

  /** Has `r` do `f` before its first attempt to commit */
  private def onceBeforeCommit(r: GatewayRemoval)(f: => Future[Unit]): Unit =
    val done = new AtomicBoolean(false)
    r.beforeCommit = () => if done.compareAndSet(false, true) then f else Future.unit

  atest("an idle gateway is removed: unregistered, its name free, every object and node of it freed"):
    ending: _ =>
      for
        f <- service()
        g <- newGateway(f, name = Some("gw-a"))
        _ <- use(f, g)
        _ <- StampFixtures.foreignStamp(g, DeadInterval)
        _ = g.stop()
        objects <- objectsOfGateway(g)
        r = removal(g)
        _ <- r.run()
        there <- registered(g)
        name <- GatewayNames.lookup(g.service, "gw-a")
        _ <- waitForTransactionsToComplete()
        gone <- freed(objects)
        other <- registered(f.gateway)
      yield
        there shouldBe false
        name shouldBe None
        gone should contain only true
        r.mayHaveLeft shouldBe false
        Gateway.lookup(g.id) shouldBe None
        other shouldBe true

  atest("the name can be served again, by a new gateway"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f, Some("gw-a"))
        _ <- removal(dead).run()
        (id, known) <- GatewayNames.resolveName(client, "s3-test", "gw-a")
        again <- newGateway(f, id, Some("gw-a"))
        name <- GatewayNames.lookup(dead.service, "gw-a")
        there <- registered(again)
      yield
        known shouldBe false
        id should not be dead.id
        name shouldBe Some(id)
        there shouldBe true

  atest("a gateway that stamps is refused, GatewayRunning, and keeps running"):
    ending: _ =>
      val exits = new AtomicInteger(0)
      for
        f <- service()
        g <- newGateway(f)
        _ <- Liveness(g, StampRole.Own(force = false), _ => exits.incrementAndGet()).start(() => ())
        err <- removal(g).run().failed
        before <- stampRevision(g)
        _ <- eventually("it stamps on")(stampRevision(g).map(_ != before))
        by <- caretakerOf(g)
        there <- registered(g)
      yield
        err shouldBe GatewayRunning(g.id)
        exits.get shouldBe 0
        by shouldBe None
        there shouldBe true

  atest("a gateway under caretaking with nothing left is removed, and its caretaker stops looking after it"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f)
        w = Watcher(f.gateway)
        _ <- w.lookAfter(0)
        _ <- w.lookAfter(TakeOverAfter)
        _ <- w.holds(dead)
        // This process looks after the gateway already: the removal is another one's
        r = new GatewayRemoval(dead.service, dead.id, Interval, OtherProcess.of(dead, _))
        _ <- r.run()
        there <- registered(dead)
        _ <- eventuallySo("the caretaker gave it up")(w.keeps.isEmpty)
        later <- w.lookAfter(10 * TakeOverAfter)
        latest <- w.lookAfter(10 * TakeOverAfter)
      yield
        there shouldBe false
        List(later, latest) should contain only None
        Gateway.lookup(f.gateway.id) shouldBe Some(f.gateway)

  atest("each kind of work refuses the removal and is counted"):
    ending: _ =>
      val tombstone = InFlightEntries.tombstone(0L, committed = true).toByteArray
      val kinds = List[(GatewayWork, (RepackFixture, Gateway) => Future[Unit])](
        NoTasks.copy(queued = 1) -> ((_, g) => queuePurgeIn(g, 0)),
        NoTasks.copy(queued = 1) -> ((_, g) => queuePurgeIn(g, 7)),
        NoTasks.copy(queued = 1) -> ((_, g) => queuePurgeIn(g, Gateway.CleanupQueues - 1)),
        NoTasks.copy(inFlight = 1) ->
          ((_, g) => insert(g.inFlight(settled = false), InFlightEntries.key(UUID.randomUUID()), tombstone)),
        NoTasks.copy(waiting = 1) ->
          ((_, g) => insert(g.waiting(settled = false), Gateway.newKeyDue(0L), Array[Byte](1))),
        NoTasks.copy(tasks = 1) -> ((f, g) => enroll(f, g, Bucket)))
      for
        f <- service()
        refusals <- kinds.foldLeft(Future.successful(List.empty[(Throwable, Throwable, Boolean)])):
          case (done, (work, add)) =>
            for
              acc <- done
              g <- newGateway(f)
              _ <- add(f, g)
              _ <- StampFixtures.foreignStamp(g, DeadInterval)
              _ = g.stop()
              before <- stampRevision(g)
              err <- removal(g).run().failed
              after <- stampRevision(g)
              there <- registered(g)
            yield acc :+ (err, GatewayHasWork(g.id, work), there && before == after)
      yield
        for (err, expected, unchanged) <- refusals do
          err shouldBe expected
          unchanged shouldBe true
        GatewayHasWork(UUID.randomUUID(), GatewayWork(11, 12, 13, 14)).getMessage should
          (include("11") and include("12") and include("13") and include("14") and include("start one if none runs"))

  atest("work added while the stamp settles refuses the removal, and a caretaker takes the gateway back"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        before <- stampRevision(dead)
        removing = removal(dead).run()
        _ <- eventually("the removal holds the stamp")(stampRevision(dead).map(_ != before))
        _ <- queuePurgeIn(dead, Gateway.CleanupQueues - 1)
        err <- removing.failed
        there <- registered(dead)
        here = Gateway.lookup(dead.id)
        w = Watcher(f.gateway)
        _ <- w.lookAfter(0)
        taken <- w.lookAfter(10 * TakeOverAfter)
        _ <- w.holds(dead)
      yield
        err shouldBe GatewayHasWork(dead.id, NoTasks.copy(queued = 1))
        there shouldBe true
        here shouldBe None
        taken shouldBe Some(dead.id)

  for (how, used) <- List("in a new task object" -> false, "in a task object used before" -> true) do
    atest(s"a task enrolled between the count and the commit makes the removal fail GatewayHasWork: $how"):
      ending: _ =>
        for
          f <- service()
          g <- newGateway(f)
          _ <- if used then use(f, g) else Future.unit
          _ <- StampFixtures.foreignStamp(g, DeadInterval, Some(UUID.randomUUID()))
          _ = g.stop()
          before <- tasks(g)
          r = removal(g)
          _ = onceBeforeCommit(r)(enroll(f, g, Bucket))
          err <- r.run().failed
          after <- tasks(g)
          there <- registered(g)
        yield
          before.size shouldBe (if used then 1 else 0)
          after.map(_._2) shouldBe List(true)
          err shouldBe GatewayHasWork(g.id, NoTasks.copy(tasks = 1))
          there shouldBe true

  for (when, atCommit) <- List("while the stamp settles" -> false, "before the commit" -> true) do
    atest(s"a gateway that returns $when wins: GatewayReturned, and it serves on"):
      ending: _ =>
        val exits = new AtomicInteger(0)
        for
          f <- service()
          dead <- lookedAfter(f)
          before <- stampRevision(dead)
          back <- OtherProcess.of(dead, dead.config)
          _ = started.add(back)
          returns = () => Liveness(back, StampRole.Own(force = false), _ => exits.incrementAndGet()).start(() => ())
          r = removal(dead)
          _ = if atCommit then onceBeforeCommit(r)(returns())
          removing = r.run()
          _ <-
            if atCommit then Future.unit
            else
              eventually("the removal holds the stamp")(stampRevision(dead).map(_ != before)).flatMap(_ => returns())
          err <- removing.failed
          _ <- queuePurge(back)
          work <- queued(back)
          stamp <- stampRevision(back)
          _ <- eventually("it stamps on")(stampRevision(back).map(_ != stamp))
          by <- caretakerOf(back)
          there <- registered(back)
        yield
          err shouldBe GatewayReturned(dead.id)
          exits.get shouldBe 0
          work.size shouldBe 1
          by shouldBe None
          there shouldBe true

  atest("a process that loaded the gateway before its removal can neither stamp nor mark a bucket"):
    ending: _ =>
      val exits = new AtomicInteger(0)
      for
        f <- service()
        dead <- lookedAfter(f)
        late <- OtherProcess.of(dead, dead.config)
        _ = started.add(late)
        _ <- removal(dead).run()
        stamping <- Future.traverse(List(false, true)): force =>
          Liveness(late, StampRole.Own(force), _ => exits.incrementAndGet()).start(() => ()).failed
        marking <- f.buckets.delete(Bucket, late, Authorize.Always).failed
        record <- f.buckets.getUnchecked(Bucket)
        (state, _) <- f.buckets.readState(record.get)
      yield
        stamping shouldBe List(GatewayRemoved(dead.id), GatewayRemoved(dead.id))
        exits.get shouldBe 2
        marking shouldBe GatewayRemoved(dead.id)
        state.state.isLive shouldBe true

  atest("a removal interrupted after its first stamp succeeds when run again"):
    ending: _ =>
      val loaded = Promise[Gateway]()
      for
        f <- service()
        dead <- deadGateway(f)
        first = new GatewayRemoval(dead.service, dead.id, Interval, config =>
          val starting = Caretaker.startExisting(client, config)
          loaded.completeWith(starting)
          starting)
        removing = first.run()
        g <- loaded.future
        _ <- eventually("the removal holds the stamp")(caretakerOf(dead).map(_.isDefined))
        // As its process ends: nothing of it runs on
        _ = g.stop()
        err <- removing.failed
        between <- registered(dead)
        _ <- removal(dead).run()
        after <- registered(dead)
      yield
        // It fails rather than hangs
        err shouldBe GatewayReturned(dead.id)
        between shouldBe true
        after shouldBe false

  atest("a stamp of the removal that commits late does not stop it"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        r = removal(dead)
        _ = onceBeforeCommit(r):
          for
            state <- client.settledReader.read(dead.stateObject)
            _ <- setKey(client, dead.stateObject, Gateway.StampKey,
              Some(state.contents(Gateway.StampKey).value.bytes))
          yield ()
        _ <- r.run()
        there <- registered(dead)
      yield
        there shouldBe false

  atest("a removal whose commit has an unknown outcome is recognised, and its objects are freed"):
    ending: _ =>
      val reported = new AtomicInteger(0)
      for
        f <- service()
        dead <- lookedAfter(f, Some("gw-a"))
        r = removal(dead)
        _ = r.afterCommit = () =>
          reported.incrementAndGet()
          Future.failed(unknown())
        _ <- r.run()
        _ <- waitForTransactionsToComplete()
        gone <- freed(List(dead.stateObject, dead.waitingList))
      yield
        reported.get shouldBe 1
        gone shouldBe List(true, true)
        r.mayHaveLeft shouldBe false

  atest("a read that fails after a commit of unknown outcome: the gateway may have been removed"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        r = removal(dead)
        // Not committed yet, as far as the next attempt can see, whose reads then wait for its locks in vain
        _ = onceBeforeCommit(r):
          r.beforeInspect = () => Future.failed(new ReadTimeout(dead.stateObject))
          Future.failed(unknown())
        err <- r.run().failed
      yield
        err shouldBe a[GatewayRemovalUncertain]
        err.getCause shouldBe a[ReadTimeout]
        err.getMessage should (include(dead.id.toString) and include("may have been removed") and
          include("gateway-list"))
        err.getMessage.linesIterator.size shouldBe 1

  atest("what an attempt finds after a commit of unknown outcome is certain only if that commit required the opposite"):
    ending: _ =>
      def after(f: RepackFixture)(change: Gateway => Future[Unit]): Future[(UUID, Throwable)] =
        for
          dead <- lookedAfter(f)
          r = removal(dead)
          _ = onceBeforeCommit(r)(change(dead).flatMap(_ => Future.failed(unknown())))
          err <- r.run().failed
        yield (dead.id, err)
      for
        f <- service()
        (queuedIn, queuedErr) <- after(f)(queuePurge)
        (enrolledIn, enrolledErr) <- after(f)(enroll(f, _, Bucket))
        (returned, returnedErr) <- after(f)(StampFixtures.foreignStamp(_, DeadInterval).map(_ => ()))
      yield
        queuedErr shouldBe GatewayRemovalUncertain(queuedIn, GatewayHasWork(queuedIn, NoTasks.copy(queued = 1)))
        enrolledErr shouldBe GatewayHasWork(enrolledIn, NoTasks.copy(tasks = 1))
        returnedErr shouldBe GatewayReturned(returned)

  atest("a gateway whose state object is damaged or lost is not removed, with a printable message"):
    ending: _ =>
      val damages = List[Gateway => Future[Unit]](
        g => setKey(client, g.stateObject, Gateway.ExecutorKey, None),
        g => setKey(client, g.stateObject, Gateway.cleanupQueueKey(0), Some(Array[Byte](-1))),
        g => StampFixtures.damageStamp(g),
        g => StampFixtures.deleteStateObject(g).flatMap(_ => waitForTransactionsToComplete()))
      for
        f <- service()
        outcomes <- Future.traverse(damages): damage =>
          for
            dead <- deadGateway(f)
            _ <- damage(dead)
            err <- removal(dead).run().failed
            there <- registered(dead)
          yield (dead.id, err, there)
      yield
        for (id, err, _) <- outcomes do
          err shouldBe a[GatewayDamaged]
          err.getMessage should include(id.toString)
          err.getMessage.linesIterator.size shouldBe 1
        outcomes.map(_._3) should contain only true

  atest("a gateway that never stamped is removed"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f, stamped = false)
        _ <- removal(dead).run()
        there <- registered(dead)
      yield
        there shouldBe false

  atest("of two removals at once, neither hangs and one at least succeeds"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        removals = List.fill(2)(new GatewayRemoval(dead.service, dead.id, Interval, OtherProcess.of(dead, _)))
        outcomes <- Future.traverse(removals)(_.run().transform(Success(_)))
        there <- registered(dead)
      yield
        outcomes.count(_.isSuccess) should be >= 1
        outcomes.flatMap(_.failed.toOption).filterNot(_ == GatewayReturned(dead.id)) shouldBe empty
        there shouldBe false

  atest("a start that fails because another removal finished meanwhile is no failure"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        r = new GatewayRemoval(dead.service, dead.id, Interval, _ =>
          removal(dead).run().flatMap(_ => Future.failed(GatewayStateMalformed(dead.id, dead.stateObject))))
        _ <- r.run()
        there <- registered(dead)
      yield
        there shouldBe false

  atest("a tree that cannot be freed does not keep the gateway's other objects"):
    ending: _ =>
      val calls = new AtomicInteger(0)
      for
        f <- service()
        g <- newGateway(f)
        _ <- use(f, g)
        _ <- StampFixtures.foreignStamp(g, DeadInterval, Some(UUID.randomUUID()))
        _ = g.stop()
        objects <- objectsOfGateway(g)
        queue <- client.settledReader.read(g.stateObject)
          .flatMap(s => walk(client, Root(client, s.contents(Gateway.cleanupQueueKey(0)).value.bytes)))
        r = removal(g)
        _ = r.beforeFree = () =>
          if calls.incrementAndGet() == 1 then Future.failed(new Exception("test: no free")) else Future.unit
        _ <- r.run()
        _ <- waitForTransactionsToComplete()
        gone <- freed(objects)
      yield
        val left = objects.zip(gone).collect { case (p, false) => p.id }
        left.toSet shouldBe queue.nodes.map(_.id).toSet
        r.mayHaveLeft shouldBe true

  atest("frees that do not end are not waited for beyond the limit"):
    ending: _ =>
      for
        f <- service()
        dead <- lookedAfter(f)
        r = removal(dead)
        _ = r.beforeFree = () => Future.never
        _ = r.freeLimit = 100.millis
        _ <- r.run()
        there <- registered(dead)
      yield
        there shouldBe false
        r.mayHaveLeft shouldBe true

  atest("a gateway that is not registered is NoSuchGateway"):
    ending: _ =>
      val id = UUID.randomUUID()
      for
        f <- service()
        err <- new GatewayRemoval(f.gateway.service, id).run().failed
      yield
        err shouldBe NoSuchGateway(id.toString)
