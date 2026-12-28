package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, Root, TKVLInsert, TierCache,
  TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}

import java.lang.reflect.{InvocationHandler, Proxy}
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.util.Success

class GatewaySuite extends AmoebaS3Suite with CleanupFixtures:

  private def entries(tree: TieredKeyValueList): Future[Int] =
    tree.foldLeft(0)((n, contents) => n + contents.size)

  private def config(id: UUID = UUID.randomUUID()): GatewayConfig = GatewayConfig("s3-test", id)

  private val freeBucket = CleanupEntry(CleanupEntry.Entry.FreeBucket(
    CleanupEntry.FreeBucket(stateObject = ByteString.copyFrom(Array[Byte](1, 2, 3)))))

  /** Queues `freeBucket` in `gateway`'s cleanup queue. The insert's DoesNotExist is no pin; the transaction holds
    * nothing else, and a replay of it into a test's queue is harmless
    */
  private def queue(gateway: Gateway, dueMillis: Long): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: a queue entry under a fresh random key")
      gateway.prepareQueue(freeBucket, dueMillis)

  /** The state object's contents: its gateway id and executor pointer */
  private def stateOf(gateway: Gateway): Future[(UUID, KeyValueObjectPointer)] =
    client.read(gateway.stateObject).map: kvos =>
      (byte2uuid(kvos.contents(Gateway.IdKey).value.bytes),
        KeyValueObjectPointer(kvos.contents(Gateway.ExecutorKey).value.bytes))

  private def registered(service: Service, id: UUID): Future[Option[KeyValueObjectPointer]] =
    service.tree(ServiceTree.Gateways).get(Key(uuid2byte(id))).map(_.map(vs => KeyValueObjectPointer(vs.value.bytes)))

  atest("concurrent first starts on a fresh service, its registry empty, all succeed"):
    // Started a millisecond apart, so some read the registry empty just before another's first node commits
    val configs = (0 until 16).map(_ => config()).toList
    for
      service <- newService()
      started <- Future.traverse(configs.zipWithIndex): (cfg, i) =>
        client.after(i.millis).flatMap(_ => Gateway.start(client, cfg))
      inRegistry <- Future.traverse(configs)(cfg => registered(service, cfg.gatewayId))
    yield
      started.foreach(_.stop())
      started.map(_.id) shouldBe configs.map(_.gatewayId)
      inRegistry.map(_.isDefined) shouldBe configs.map(_ => true)

  atest("first start registers the gateway with 16 empty queues and an in-flight tree"):
    val cfg = config()
    for
      service <- newService()
      gateway <- Gateway.start(client, cfg)
      inRegistry <- registered(service, cfg.gatewayId)
      (stateId, _) <- stateOf(gateway)
      queued <- Future.traverse((0 until 16).toList)(queue => entries(gateway.cleanupQueue(queue)))
      state <- client.settledReader.read(gateway.stateObject)
      inFlight <- entries(gateway.inFlight())
    yield
      (0 until 16).map(queue => state.contents.contains(Gateway.cleanupQueueKey(queue))) should contain only true
      gateway.id shouldBe cfg.gatewayId
      gateway.config shouldBe cfg
      gateway.service.id shouldBe service.id
      inRegistry shouldBe Some(gateway.stateObject)
      stateId shouldBe cfg.gatewayId
      queued shouldBe List.fill(16)(0)
      inFlight shouldBe 0

  atest("a cleanup queue reading with a deadline per read outlives the read deadline; a settled one does not"):
    val cfg = config().copy(readDeadline = 300.millis)
    for
      _ <- newService()
      gateway <- Gateway.start(client, cfg)
      perRead = gateway.cleanupQueue(0, deadlinePerRead = true)
      shared = gateway.cleanupQueue(0)
      _ <- client.after(400.millis)
      found <- perRead.get(Key(Array[Byte](1)))
      expired <- shared.get(Key(Array[Byte](1))).failed
    yield
      found shouldBe None
      expired shouldBe a[io.github.aspen_ddp.aspen.client.ReadTimeout]

  atest("a start that may not register fails GatewayRemoved for an unknown id, and registers nothing"):
    val cfg = config().copy(gatewayName = Some("gw-unknown"))
    for
      service <- newService()
      err <- Gateway.start(client, cfg, register = false).failed
      inRegistry <- registered(service, cfg.gatewayId)
      named <- GatewayNames.lookup(service, "gw-unknown")
      found = Gateway.lookup(cfg.gatewayId)
      // Nothing is left claimed: the id starts, registered, and a start that may not register then loads it
      first <- Gateway.start(client, cfg)
      _ = first.stop()
      loaded <- Gateway.start(client, cfg, register = false)
    yield
      loaded.stop()
      err shouldBe GatewayRemoved(cfg.gatewayId)
      inRegistry shouldBe None
      named shouldBe None
      found shouldBe None
      loaded.stateObject shouldBe first.stateObject

  atest("a transaction guarding a gateway's registration cannot commit after its removal, and none is guarded after"):
    val cfg = config()
    for
      _ <- newService()
      gateway <- Gateway.start(client, cfg)
      tx = client.newTransaction()
      _ <- gateway.prepareGuardRegistered()(using tx)
      _ = tx.replaySafe("test: a transaction of a guard alone, which never commits")
      _ <- StampFixtures.removeId(gateway)
      aborted <- tx.commit().failed
      after <- gateway.prepareGuardRegistered()(using client.newTransaction()).failed
    yield
      gateway.stop()
      aborted shouldBe a[io.github.aspen_ddp.aspen.client.TransactionAborted]
      after shouldBe GatewayRemoved(cfg.gatewayId)

  atest("a gateway whose stamp does not parse is still guarded as registered"):
    audited: _ =>
      val cfg = config()
      for
        _ <- newService()
        gateway <- Gateway.start(client, cfg)
        _ <- StampFixtures.foreignStamp(gateway, 1.second)
        _ <- StampFixtures.damageStamp(gateway)
        unparsable <- Liveness.read(gateway.service, gateway.stateObject).failed
        tx = client.newTransaction()
        _ <- gateway.prepareGuardRegistered()(using tx)
        _ = tx.abort(new Exception("test: not sent"))
      yield
        gateway.stop()
        unparsable shouldBe a[InvalidProtocolBufferException]

  atest("a restart loads the same state object and executor"):
    val cfg = config()
    for
      service <- newService()
      first <- Gateway.start(client, cfg)
      (_, executorBefore) <- stateOf(first)
      _ <- queue(first, 1000)
      // The first process ends: one gateway never runs twice
      _ = first.stop()
      second <- Gateway.start(client, cfg)
      (_, executorAfter) <- stateOf(second)
      queued <- allQueued(second).map(_.size)
      gateways <- entries(service.tree(ServiceTree.Gateways))
    yield
      second.stateObject shouldBe first.stateObject
      executorAfter shouldBe executorBefore
      queued shouldBe 1
      gateways shouldBe 1

  atest("a restarted gateway has the waiting list it registered with, empty at first"):
    val cfg = config()
    val key = Gateway.newKeyDue(1000)
    for
      _ <- newService()
      first <- Gateway.start(client, cfg)
      atFirst <- entries(first.waiting())
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an entry under a fresh random key")
        first.waiting(settled = false).prepareUpdates(List(TKVLInsert(key, Value(Array[Byte](1)))), Nil)
      _ = first.stop()
      second <- Gateway.start(client, cfg)
      waiting <- second.waiting(deadlinePerRead = true).get(key)
      queued <- allQueued(second).map(_.size)
      other <- Gateway.start(client, config())
    yield
      atFirst shouldBe 0
      second.waitingList shouldBe first.waitingList
      waiting.map(_.value.bytes.toList) shouldBe Some(List[Byte](1))
      queued shouldBe 0
      other.waitingList should not be first.waitingList

  atest("two gateways of one service have separate state"):
    for
      service <- newService()
      a <- Gateway.start(client, config())
      b <- Gateway.start(client, config())
      (_, executorA) <- stateOf(a)
      (_, executorB) <- stateOf(b)
      _ <- queue(a, 1000)
      _ <- queue(a, 2000)
      queuedA <- allQueued(a).map(_.size)
      queuedB <- allQueued(b).map(_.size)
      gateways <- entries(service.tree(ServiceTree.Gateways))
    yield
      a.stateObject should not be b.stateObject
      executorA should not be executorB
      (queuedA, queuedB) shouldBe (2, 0)
      gateways shouldBe 2

  atest("registration is pinned"):
    for
      _ <- newService()
      _ <- audited: audit =>
        Gateway.start(client, config()).map(_ => audit.built should not be empty)
    yield
      succeed

  atest("lookup finds a started gateway by id"):
    val cfg = config()
    val deferred = config()
    for
      _ <- newService()
      gateway <- Gateway.start(client, cfg)
      notResumed <- Gateway.start(client, deferred, resume = false)
    yield
      Gateway.lookup(cfg.gatewayId) shouldBe Some(gateway)
      Gateway.lookup(deferred.gatewayId) shouldBe Some(notResumed)
      Gateway.lookup(UUID.randomUUID()) shouldBe None

  atest("a queued entry is keyed by its due time, big-endian, then a UUID"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      _ <- queue(gateway, 5000)
      _ <- queue(gateway, 256)
      queued <- allQueued(gateway).map(_.map(_._2))
    yield
      val due = queued.map(q => ByteBuffer.wrap(q.key.bytes).getLong)
      due.sorted shouldBe List(256L, 5000L)
      queued.map(_.key.bytes.length).toSet shouldBe Set(24)
      queued.map(q => CleanupEntry.parseFrom(q.bytes)).toSet shouldBe Set(freeBucket)

  atest("a gateway started in this process cannot start again until it stops"):
    val cfg = config()
    for
      _ <- newService()
      // Two first starts at once: exactly one registers and starts
      outcomes <- Future.sequence(List.fill(2)(Gateway.start(client, cfg).transform(Success(_))))
      again <- Gateway.start(client, cfg).failed
      first = outcomes.flatMap(_.toOption).head
      _ = first.stop()
      restarted <- Gateway.start(client, cfg)
    yield
      outcomes.count(_.isSuccess) shouldBe 1
      outcomes.flatMap(_.failed.toOption) shouldBe List(GatewayAlreadyStarted(cfg.gatewayId))
      again shouldBe GatewayAlreadyStarted(cfg.gatewayId)
      restarted.stateObject shouldBe first.stateObject

  atest("a registered state object lacking its keys fails GatewayStateMalformed"):
    val cfg = config()
    for
      service <- newService()
      allocator <- service.indexAllocator
      // Registered by hand: the registry entry names an empty object
      empty <- client.transact: tx =>
        given Transaction = tx
        for
          obj <- allocator.allocateKeyValueObject(Map())
          _ <- service.tree(ServiceTree.Gateways, settled = false)
            .prepareSetPinned(Key(uuid2byte(cfg.gatewayId)), Value(obj.toArray), PutRequirement.MustNotExist)
        yield obj
      err <- Gateway.start(client, cfg).failed
      // The failed start does not hold the id: a second start fails the same way
      again <- Gateway.start(client, cfg).failed
    yield
      err shouldBe GatewayStateMalformed(cfg.gatewayId, empty)
      again shouldBe err
      Gateway.lookup(cfg.gatewayId) shouldBe None

  atest("a state object lacking one cleanup queue's root fails GatewayStateMalformed"):
    for
      _ <- newService()
      outcomes <- Future.traverse(List(0, 15)): queue =>
        val cfg = config()
        for
          first <- Gateway.start(client, cfg)
          _ = first.stop()
          _ <- setKey(client, first.stateObject, Gateway.cleanupQueueKey(queue), None)
          err <- Gateway.start(client, cfg).failed
        yield (err, GatewayStateMalformed(cfg.gatewayId, first.stateObject))
    yield
      outcomes.foreach((err, expected) => err shouldBe expected)
      outcomes.size shouldBe 2

  atest("16 transactions in turn use 16 queues, and the entries of one are all in one queue"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      _ <- (1 to 16).foldLeft(Future.unit): (done, i) =>
        done.flatMap: _ =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("test: queue entries under fresh random keys")
            gateway.prepareQueueAll(List.fill(3)(freeBucket -> i))
      queued <- allQueued(gateway)
    yield
      val byQueue = queued.groupMap(_._1)(_._2.due)
      byQueue.keySet shouldBe (0 until 16).toSet
      byQueue.values.map(_.size) should contain only 3
      byQueue.values.map(_.toSet.size) should contain only 1

  atest("a count of a queue's entries goes on past a node removed under it"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      // Some three entries to a node
      _ <- (1 to 12).foldLeft(Future.unit): (done, i) =>
        done.flatMap: _ =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("test: an entry under a fresh random key")
            gateway.cleanupQueue(3, settled = false)
              .prepareUpdates(List(TKVLInsert(Gateway.newKeyDue(i), Value(new Array[Byte](4000)))), Nil)
      _ <- waitForTransactionsToComplete()
      state <- client.settledReader.read(gateway.stateObject)
      tree <- walk(client, Root(client, state.contents(Gateway.cleanupQueueKey(3)).value.bytes))
      // The root, then the leaves in order. As the walk, which read the first leaf, comes to the second, the first is
      // emptied: it takes over the second's entries, and the second is removed
      second = tree.nodes(2)
      held <- client.settledReader.read(KeyValueObjectPointer(tree.nodes(1).toArray))
      removed = new AtomicBoolean(false)
      reader = beforeReadOf(second): () =>
        if removed.compareAndSet(false, true) then
          client.transact: tx =>
            given Transaction = tx
            gateway.cleanupQueue(3, settled = false).prepareUpdates(Nil, Nil,
              deletesAtRevision = held.contents.toList.map((key, vs) => key -> vs.revision))
          .flatMap(_ => waitForTransactionsToComplete())
        else Future.unit
      count <- Gateway.entriesIn(new TieredKeyValueList(client,
        new KVObjectRootManager(client, Gateway.cleanupQueueKey(3), gateway.stateObject, TierCache.default(),
          Some(reader))))
      gone <- provenDeleted(client, second)
    yield
      tree.tier shouldBe 1
      held.contents should not be empty
      removed.get shouldBe true
      gone shouldBe true
      count shouldBe 12

  /** The client's settled reader, which does `f` before each read of `p` */
  private def beforeReadOf(p: ObjectPointer)(f: () => Future[Unit]): ObjectReader =
    val reader = client.settledReader
    val handler: InvocationHandler = (_, method, args) =>
      def call(): AnyRef = method.invoke(reader, args*)
      Option(args).flatMap(_.headOption) match
        case Some(q: ObjectPointer) if q.id == p.id => f().flatMap(_ => call().asInstanceOf[Future[AnyRef]])
        case _ => call()
    Proxy.newProxyInstance(classOf[ObjectReader].getClassLoader, Array(classOf[ObjectReader]), handler)
      .asInstanceOf[ObjectReader]

  atest("within: f's value when f completes first, its timeout cancelled"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      f = Promise[Int]()
      bounded = gateway.within(f.future, 30.seconds)
      pending = gateway.pendingTimeouts
      _ = f.success(7)
      value <- bounded
    yield
      (pending, value, gateway.pendingTimeouts) shouldBe (1, 7, 0)

  atest("within: ServiceUnavailable once the limit passes, f still running"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      f = Promise[Int]()
      err <- gateway.within(f.future, 50.millis).failed
      running = !f.isCompleted
      _ = f.success(7)
    yield
      err shouldBe a [S3Error.ServiceUnavailable]
      running shouldBe true

  atest("within on a stopped gateway: f itself, and a bound pending at the stop waits for f alone"):
    for
      _ <- newService()
      gateway <- Gateway.start(client, config())
      before = Promise[Int]()
      pendingAtStop = gateway.within(before.future, 50.millis)
      _ = gateway.stop()
      after = Promise[Int]()
      unbounded = gateway.within(after.future, 50.millis)
      // Past both limits: neither bound fails
      _ <- client.after(200.millis)
      waited = (pendingAtStop.isCompleted, unbounded.isCompleted)
      _ = before.success(1)
      _ = after.success(2)
      values <- pendingAtStop.zip(unbounded)
    yield
      (unbounded eq after.future) shouldBe true
      waited shouldBe (false, false)
      values shouldBe (1, 2)
