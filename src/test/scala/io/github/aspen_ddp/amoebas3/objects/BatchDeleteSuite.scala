package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** `ObjectStore.deleteMany` of more than one key, by `BatchDelete`: what each mention of a key is answered, what is
  * deleted, and in how many transactions
  */
class BatchDeleteSuite extends AmoebaS3Suite with DeleteFixtures:
  import ObjectStore.{DeleteRecognition, UncertainDelete}

  private type Answer = Either[S3Error, DeleteResult]

  private val ok: Answer = Right(DeleteResult())
  private val denied: Answer = Left(S3Error.AccessDenied())
  private val internalError: Answer = Left(S3Error.InternalError())
  private val noSuchBucket: Answer = Left(S3Error.NoSuchBucket(Bucket))
  private val wrongSize: Answer = Left(S3Error.PreconditionFailed("x-amz-if-match-size"))
  private val wrongEtag: Answer = Left(S3Error.PreconditionFailed("If-Match"))

  private val refused: Authorize = _ => Left(S3Error.AccessDenied())

  /** A condition that no object of these tests meets */
  private val otherSize = Some(DeleteCondition(size = Some(99)))

  private def etagOf(info: ObjectInfo) = Some(DeleteCondition(etag = Some(info.etag)))

  /** A store whose batches run `atPrepared`, given the attempt's number, from 1, and its keys, before each commit, and
    * `beforeReadingAgain`, once, before the first read after an attempt; and `atAside`, given the key, before it
    * deletes a key that was set aside
    */
  private class SeamBatches(f: Fixture, atPrepared: (Int, Seq[String]) => Future[Any] = (_, _) => Future.unit,
                            beforeReadingAgain: () => Future[Any] = () => Future.unit,
                            atAside: String => Future[Any] = _ => Future.unit,
                            registry: Option[BucketRegistry] = None)
      extends SmallTreeStore(f.gateway, registry.getOrElse(f.buckets), Segment, 256):
    private val aside = new ConcurrentLinkedQueue[(String, Option[UncertainDelete])]
    private lazy val readingAgain = beforeReadingAgain()

    private val bulk = new SeamDelete(f, atPrepared, registry, Some(this)):
      override private[objects] def read(tree: TieredKeyValueList, keys: Seq[Key]) =
        readRun(keys.map(k => new String(k.bytes, "UTF-8"))).flatMap: _ =>
          (if this.attempts.isEmpty then Future.unit else readingAgain).flatMap(_ => super.read(tree, keys))

    /** Before the read of a run of keys */
    def readRun(keys: Seq[String]): Future[Unit] = Future.unit

    def attempts: List[Seq[String]] = bulk.attempts

    /** The mentions handed over to the single delete, with the uncertain attempt each took over */
    def handedOver: List[(String, Option[UncertainDelete])] = aside.asScala.toList

    override private[objects] def bulkDelete: BulkDelete = bulk

    override private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                                         uncertain: Option[UncertainDelete]): Future[DeleteResult] =
      aside.add((request.key, uncertain))
      atAside(request.key).flatMap(_ => super.delete(request, deleteId, check, uncertain))

  private def named(keys: Seq[String]): Vector[ObjectIdentifier] = keys.toVector.map(ObjectIdentifier(_))

  /** The answers to `ids`, once checked to be of the identifiers as given */
  private def deleteMany(store: ObjectStore, ids: Vector[ObjectIdentifier],
                         authorize: ObjectIdentifier => Authorize = _ => Authorize.Always): Future[Vector[Answer]] =
    store.deleteMany(DeleteObjectsRequest(authorize, Bucket, ids)).map: results =>
      results.map(_._1) shouldBe ids
      results.map(_._2)

  /** Deletes the bucket, once emptied */
  private def deleteBucket(f: Fixture): Future[Unit] =
    for
      left <- f.objects
      _ <- Future.traverse(left)(f.delete)
      _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
    yield ()

  /** Deletes the bucket and creates it again */
  private def recreateBucket(f: Fixture): Future[Fixture] =
    for
      _ <- deleteBucket(f)
      _ <- f.buckets.create(Bucket, Owner)
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
    yield Fixture(f.gateway, f.buckets, record)

  atest("250 keys, given in random order, go in 3 transactions, and the answers keep the order"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(250))
        store = new SeamBatches(f)
        results <- deleteMany(store, named(new Random(1).shuffle(keys(250))))
        left <- f.objects
        _ <- f.drain()
        after <- f.index
      yield
        results shouldBe Vector.fill(250)(ok)
        store.attempts shouldBe keys(250).grouped(100).toList
        store.handedOver shouldBe empty
        left shouldBe empty
        after shouldBe empty

  atest("no identifier, and one, make no batch"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(2))
        store = new SeamBatches(f)
        none <- deleteMany(store, Vector.empty)
        one <- deleteMany(store, named(Seq("k000")))
        left <- f.objects
        noBucket <- store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, "no-bucket", Vector.empty)).failed
      yield
        none shouldBe empty
        one shouldBe Vector(ok)
        store.attempts shouldBe empty
        left shouldBe Vector("k001")
        noBucket shouldBe S3Error.NoSuchBucket("no-bucket")

  atest("each key of a batch gets its own answer"):
    audited: _ =>
      val ids = Vector(ObjectIdentifier("refused"), ObjectIdentifier("conditional", condition = otherSize),
        ObjectIdentifier("absent"), ObjectIdentifier("damaged"), ObjectIdentifier("absent-refused"),
        ObjectIdentifier("plain-1"), ObjectIdentifier("plain-2"))
      for
        f <- setup()
        _ <- f.putAll(Seq("refused", "conditional", "damaged", "plain-1", "plain-2"))
        _ <- f.overwrite("damaged", Array[Byte](-1, -1))
        store = new SeamBatches(f)
        results <- deleteMany(store, ids, id => if id.key.endsWith("refused") then refused else Authorize.Always)
        left <- f.objects
      yield
        results shouldBe Vector(denied, wrongSize, ok, ok, denied, ok, ok)
        store.attempts shouldBe List(Seq("damaged", "plain-1", "plain-2"))
        store.handedOver shouldBe empty
        left shouldBe Vector("conditional", "refused")

  atest("mentions of one key are judged in order on one entry"):
    audited: _ =>
      def mentions(conditions: Option[DeleteCondition]*) =
        conditions.toVector.map(c => ObjectIdentifier("k000", condition = c))
      // Told apart by their conditions: the last one is refused
      val last = Some(DeleteCondition(size = Some(10)))
      for
        f <- setup()
        _ <- f.putAll(keys(1))
        kept = new SeamBatches(f)
        unmet <- deleteMany(kept, mentions(otherSize, otherSize))
        left <- f.objects
        store = new SeamBatches(f)
        results <- deleteMany(store, mentions(otherSize, None, otherSize, last),
          id => if id.condition == last then refused else Authorize.Always)
        tombstones <- f.tombstones
        purges <- f.purges
      yield
        unmet shouldBe Vector(wrongSize, wrongSize)
        kept.attempts shouldBe empty
        left shouldBe keys(1)
        results shouldBe Vector(wrongSize, ok, ok, denied)
        store.attempts shouldBe List(keys(1))
        tombstones.keySet shouldBe keys(1).toSet
        purges should have size 1

  atest("a key overwritten under a batch is judged as it is then, and the others do not wait"):
    audited: _ =>
      /** The answers, the batches, and what is left */
      def overwritten(f: Fixture, conditional: Boolean): Future[(Vector[Answer], List[Seq[String]], Vector[String])] =
        for
          _ <- f.putAll(keys(5))
          old <- f.put("k002", Array[Byte](1))
          store = new SeamBatches(f, (n, _) => if n == 1 then f.put("k002", Array[Byte](1, 2, 3)) else Future.unit)
          results <- deleteMany(store, named(keys(5)).map: id =>
            if conditional && id.key == "k002" then id.copy(condition = etagOf(old)) else id)
          left <- f.objects
        yield (results, store.attempts, left)
      val attempts = List(keys(5), keys(5).filterNot(_ == "k002"))
      for
        f <- setup()
        plain <- overwritten(f, conditional = false)
        conditional <- overwritten(f, conditional = true)
      yield
        plain shouldBe (Vector.fill(5)(ok), attempts, Vector.empty)
        conditional shouldBe (Vector.fill(5)(ok).updated(2, wrongEtag), attempts, Vector("k002"))

  atest("the mentions of a key set aside are finished by one delete, those answered before left alone"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        old <- f.put("k001", Array[Byte](1))
        store = new SeamBatches(f, (n, _) => if n == 1 then f.put("k001", Array[Byte](1, 2, 3)) else Future.unit)
        k001 = ObjectIdentifier("k001")
        // The first is false at once, the second only on the new object
        results <- deleteMany(store, Vector(k001.copy(condition = otherSize), k001.copy(condition = etagOf(old)),
          ObjectIdentifier("k000"), k001, k001.copy(condition = otherSize), ObjectIdentifier("k002")))
        left <- f.objects
      yield
        results shouldBe Vector(wrongSize, wrongEtag, ok, ok, ok, ok)
        store.handedOver shouldBe List("k001" -> None)
        left shouldBe empty

  /** Deletes `k001` by `mentions` of it, handed over as its tags change under the batch. `atAside`, given the number of
    * the single delete, from 1, runs before it. The answers, how many single deletes were made, and what is left
    */
  private def handedOver(f: Fixture, mentions: Vector[ObjectIdentifier],
                         authorize: ObjectIdentifier => Authorize = _ => Authorize.Always,
                         registry: Option[BucketRegistry] = None)
                        (atAside: Int => Future[Any], afterwards: => Future[Any] = Future.unit)
      : Future[(Vector[Answer], Int, Vector[String])] =
    val deletes = new AtomicInteger
    for
      _ <- f.putAll(keys(2))
      store = new SeamBatches(f, (n, _) => if n == 1 then f.tag("k001", "a" -> "b") else Future.unit,
          atAside = _ => atAside(deletes.incrementAndGet()), registry = registry):
        override private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                                             uncertain: Option[UncertainDelete]) =
          super.delete(request, deleteId, check, uncertain).flatMap(done => afterwards.map(_ => done))
      results <- deleteMany(store, ObjectIdentifier("k000") +: mentions, authorize)
      left <- f.objects
    yield
      results.head shouldBe ok
      (results.tail, deletes.get, left)

  private val twice = Vector(ObjectIdentifier("k001"), ObjectIdentifier("k001", condition = otherSize))

  atest("an object written after the first mention of a key set aside deleted it stays, and the later ones succeed"):
    audited: _ =>
      for
        f <- setup()
        outcome <- handedOver(f, twice)(_ => Future.unit, f.put("k001", Array[Byte](1, 2, 3)))
      yield outcome shouldBe (Vector(ok, ok), 1, Vector("k001"))

  atest("a later mention that its batch refused stays refused, and one whose bucket is gone since succeeds"):
    audited: _ =>
      for
        f <- setup()
        refusal <- handedOver(f, twice, id => if id.condition.isDefined then refused else Authorize.Always):
          _ => Future.unit
        gone <- handedOver(f, twice)(_ => Future.unit, deleteBucket(f))
      yield
        refusal shouldBe (Vector(ok, denied), 1, Vector.empty)
        gone shouldBe (Vector(ok, ok), 1, Vector.empty)

  atest("a later mention that the bucket created again refuses is AccessDenied, though the first deleted the key"):
    audited: _ =>
      val recreated = new AtomicBoolean
      for
        f <- setup()
        again = () =>
          for
            now <- recreateBucket(f)
            _ <- now.put("k001", Array[Byte](1, 2, 3))
          yield recreated.set(true)
        (answers, deletes, _) <- handedOver(f, twice, _ => access =>
          if recreated.get then refused(access) else Right(()))(_ => Future.unit, again())
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        left <- Fixture(f.gateway, f.buckets, record).objects
      yield
        answers shouldBe Vector(ok, denied)
        deletes shouldBe 1
        left shouldBe Vector("k001")

  atest("later mentions whose read of the bucket's record fails get its error, and nothing more is deleted"):
    audited: _ =>
      val unreadable = new AtomicBoolean
      for
        f <- setup()
        registry = new BucketRegistry(f.gateway.service):
          override def get(name: String, check: AccessCheck) =
            if unreadable.get then Future.failed(failure()) else super.get(name, check)
        // `f` writes the new object through its own registry
        outcome <- handedOver(f, twice, registry = Some(registry))(_ => Future.unit,
          f.put("k001", Array[Byte](1, 2, 3)).map(_ => unreadable.set(true)))
      yield outcome shouldBe (Vector(ok, internalError), 1, Vector("k001"))

  atest("a first mention of a key set aside that fails answers the later ones, and nothing more is deleted"):
    audited: _ =>
      for
        f <- setup()
        outcome <- handedOver(f, twice)(n => if n == 1 then Future.failed(failure()) else Future.unit)
      yield outcome shouldBe (Vector(internalError, internalError), 1, Vector("k001"))

  atest("a first mention handed over with a false condition does not stop the second"):
    audited: _ =>
      for
        f <- setup()
        // It holds on the object that the batch judged, no longer on the one that the single delete finds
        ten = Some(DeleteCondition(size = Some(10)))
        outcome <- handedOver(f, Vector(ObjectIdentifier("k001", condition = ten), ObjectIdentifier("k001"))): n =>
          if n == 1 then f.put("k001", Array[Byte](1, 2, 3)) else Future.unit
      yield outcome shouldBe (Vector(wrongSize, ok), 2, Vector.empty)

  atest("a key whose tags change under a batch is still deleted"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(5))
        store = new SeamBatches(f, (n, _) => if n == 1 then f.tag("k002", "a" -> "b") else Future.unit)
        results <- deleteMany(store, named(keys(5)))
        left <- f.objects
      yield
        results shouldBe Vector.fill(5)(ok)
        store.attempts shouldBe List(keys(5), keys(5).filterNot(_ == "k002"))
        store.handedOver shouldBe List("k002" -> None)
        left shouldBe empty

  /** `keys(5)`, with a condition on `k001` that holds on `old` alone if `conditional` */
  private def five(old: ObjectInfo, conditional: Boolean): Vector[ObjectIdentifier] =
    named(keys(5)).map: id =>
      if conditional && id.key == "k001" then id.copy(condition = etagOf(old)) else id

  atest("an unknown outcome that committed"):
    audited: _ =>
      def committed(f: Fixture, conditional: Boolean, overwrite: Boolean): Future[(Vector[Answer], Vector[String])] =
        for
          _ <- f.putAll(keys(5))
          old <- f.put("k001", Array[Byte](1))
          _ <- waitForTransactionsToComplete()
          _ = net.reportCommitAsUnknown(_ => true)
          store = new SeamBatches(f, beforeReadingAgain = () =>
            if overwrite then f.put("k001", Array[Byte](1, 2, 3)) else Future.unit)
          results <- deleteMany(store, five(old, conditional))
          left <- f.objects
        yield
          net.pendingUnknownCommits shouldBe 0
          store.attempts shouldBe List(keys(5))
          store.handedOver shouldBe empty
          (results, left)
      for
        f <- setup()
        alone <- committed(f, conditional = true, overwrite = false)
        plain <- committed(f, conditional = false, overwrite = true)
        // The tombstones of the others prove that the object the condition held on was deleted
        conditional <- committed(f, conditional = true, overwrite = true)
      yield
        alone shouldBe (Vector.fill(5)(ok), Vector.empty)
        plain shouldBe (Vector.fill(5)(ok), Vector("k001"))
        conditional shouldBe (Vector.fill(5)(ok), Vector("k001"))

  /** Deletes `keys(5)`, the first attempt failing Unknown, never sent, once `first` ran; `second` runs before the
    * commit of the second attempt. The answers, and what is left
    */
  private def unsent(f: Fixture, conditional: Boolean)(first: => Future[Any], second: => Future[Any])
      : Future[(Vector[Answer], Vector[String])] =
    for
      _ <- f.putAll(keys(5))
      old <- f.put("k001", Array[Byte](1))
      store = new SeamBatches(f, (n, _) => n match
        case 1 => first.flatMap(_ => Future.failed(unknown()))
        case 2 => second
        case _ => Future.unit)
      results <- deleteMany(store, five(old, conditional))
      left <- f.objects
    yield (results, left)

  atest("an unknown outcome without proof"):
    audited: _ =>
      for
        f <- setup()
        overwrite = () => f.put("k001", Array[Byte](1, 2, 3))
        alone <- unsent(f, conditional = true)(Future.unit, Future.unit)
        plain <- unsent(f, conditional = false)(overwrite(), Future.unit)
        conditional <- unsent(f, conditional = true)(overwrite(), Future.unit)
      yield
        alone shouldBe (Vector.fill(5)(ok), Vector.empty)
        plain shouldBe (Vector.fill(5)(ok), Vector("k001"))
        conditional shouldBe (Vector.fill(5)(ok).updated(1, internalError), Vector("k001"))

  atest("an attempt that commits only after its keys were read again leaves what was written since"):
    audited: _ =>
      for
        f <- setup()
        late = () =>
          for
            _ <- f.overwrite("k001", IndexEntries.tombstone(UUID.randomUUID(), 1).toByteArray)
            _ <- f.put("k001", Array[Byte](1, 2, 3))
          yield ()
        plain <- unsent(f, conditional = false)(Future.unit, late())
        conditional <- unsent(f, conditional = true)(Future.unit, late())
      yield
        plain shouldBe (Vector.fill(5)(ok), Vector("k001"))
        conditional shouldBe (Vector.fill(5)(ok).updated(1, internalError), Vector("k001"))

  atest("a key that fails for a while is deleted after the others"):
    audited: _ =>
      val bad = "k006"
      val leftThen = new ConcurrentLinkedQueue[Vector[String]]
      for
        f <- setup()
        _ <- f.putAll(keys(10))
        store = new SeamBatches(f,
          (_, keys) => if keys.contains(bad) then Future.failed(failure()) else Future.unit,
          atAside = _ => f.objects.map(leftThen.add))
        results <- deleteMany(store, named(keys(10)))
        left <- f.objects
      yield
        results shouldBe Vector.fill(10)(ok)
        store.handedOver shouldBe List(bad -> None)
        leftThen.asScala.toList shouldBe List(Vector(bad))
        left shouldBe empty

  atest("a key set aside keeps the check it passed"):
    audited: _ =>
      val revoked = new AtomicBoolean
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        store = new SeamBatches(f, (n, _) => if n == 1 then f.tag("k001", "a" -> "b") else Future.unit,
          atAside = _ => Future.successful(revoked.set(true)))
        results <- deleteMany(store, named(keys(3)), _ => access => if revoked.get then refused(access) else Right(()))
        left <- f.objects
      yield
        store.handedOver shouldBe List("k001" -> None)
        results shouldBe Vector.fill(3)(ok)
        left shouldBe empty

  atest("keys that cannot be read are deleted one by one, at most 16 at once"):
    audited: _ =>
      val running = new AtomicInteger
      val most = new AtomicInteger
      for
        f <- setup()
        _ <- f.putAll(keys(40))
        store = new SeamBatches(f, atAside = _ =>
            most.accumulateAndGet(running.incrementAndGet(), math.max)
            client.after(50.millis).map(_ => running.decrementAndGet())):
          override def readRun(keys: Seq[String]) = Future.failed(failure())
        results <- deleteMany(store, named(keys(40)))
        left <- f.objects
      yield
        results shouldBe Vector.fill(40)(ok)
        store.attempts shouldBe empty
        store.handedOver.map(_._1).sorted shouldBe keys(40)
        most.get shouldBe ObjectStore.DeleteConcurrency
        left shouldBe empty

  atest("a refused mention whose key cannot be read is AccessDenied, whether there is an object or not"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(2))
        store = new SeamBatches(f):
          override def readRun(keys: Seq[String]) = Future.failed(failure())
        results <- deleteMany(store, named(Seq("k000", "absent", "k001")),
          id => if id.key == "k001" then Authorize.Always else refused)
        left <- f.objects
      yield
        results shouldBe Vector(denied, denied, ok)
        store.handedOver.map(_._1).toSet shouldBe Set("k000", "absent", "k001")
        left shouldBe Vector("k000")

  atest("several mentions of a key set aside go on from the attempt whose outcome is unknown"):
    audited: _ =>
      val k001 = ObjectIdentifier("k001")
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        writeId <- f.items.map(items => IndexEntries.writeId(items(1).entry))
        store = new SeamBatches(f, (n, _) =>
          if n == 1 then f.tag("k001", "a" -> "b").flatMap(_ => Future.failed(unknown())) else Future.unit)
        results <- deleteMany(store, Vector(k001.copy(condition = otherSize), k001, ObjectIdentifier("k000"),
          k001.copy(condition = otherSize), k001, ObjectIdentifier("k002")))
        left <- f.objects
      yield
        results shouldBe Vector(wrongSize, ok, ok, ok, ok, ok)
        store.handedOver.map((key, uncertain) => (key, uncertain.map(_.writeId))) shouldBe
          List("k001" -> Some(writeId))
        left shouldBe empty

  atest("a batch whose read of the bucket's record fails answers its keys that failure, logged once, and the next " +
    "one goes"):
    audited: _ =>
      val lines = new ConcurrentLinkedQueue[String]
      val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
      for
        f <- setup()
        _ <- f.putAll(keys(150))
        reads = new AtomicInteger
        // The first read is the call's own, before any batch
        registry = new BucketRegistry(f.gateway.service):
          override def get(name: String, check: AccessCheck) =
            if reads.incrementAndGet() == 2 then Future.failed(failure()) else super.get(name, check)
        store = new SeamBatches(f, registry = Some(registry))
        results <- LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.objects.BatchDelete", handler):
          deleteMany(store, named(keys(150)))
        left <- f.objects
      yield
        results shouldBe Vector.fill(100)(internalError) ++ Vector.fill(50)(ok)
        left shouldBe keys(100)
        lines.asScala.toList.count(_.contains("a test's failure")) shouldBe 1

  atest("the bucket deleted between batches"):
    audited: _ =>
      /** Deletes 150 keys, the bucket deleted by the second batch's first attempt, which then fails with `err` */
      def deleted(f: Fixture, err: => Throwable): Future[Vector[Answer]] =
        for
          _ <- f.putAll(keys(150))
          store = new SeamBatches(f, (n, _) =>
            if n == 2 then deleteBucket(f).flatMap(_ => Future.failed(err)) else Future.unit)
          results <- deleteMany(store, named(keys(150)))
        yield results
      for
        f <- setup()
        aborted <- deleted(f, failure())
        _ <- f.buckets.create(Bucket, Owner)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        uncertain <- deleted(Fixture(f.gateway, f.buckets, record), unknown())
      yield
        aborted shouldBe Vector.fill(100)(ok) ++ Vector.fill(50)(noSuchBucket)
        uncertain shouldBe Vector.fill(150)(ok)

  atest("the bucket deleted and created again between batches: its new objects are judged by its new record, or left " +
    "alone if the old ones may have been deleted"):
    audited: _ =>
      // Both refused by the new bucket, which has an object at the first alone
      val refusedLater = Set("k120", "k130")

      /** Deletes 150 keys, the bucket created again, with objects at `k120` and `k121`, by the second batch's first
        * attempt, which then fails with `err`. The answers, what is left, and the new bucket
        */
      def recreated(f: Fixture, err: => Throwable): Future[(Vector[Answer], Vector[String], Fixture)] =
        val done = new AtomicBoolean
        val once: Authorize = access => if done.get then refused(access) else Right(())
        def again(): Future[Unit] =
          for
            now <- recreateBucket(f)
            _ <- now.putAll(Seq("k120", "k121"))
          yield done.set(true)
        for
          _ <- f.putAll(keys(150))
          store = new SeamBatches(f, (n, _) =>
            if n == 2 then again().flatMap(_ => Future.failed(err)) else Future.unit)
          results <- deleteMany(store, named(keys(150)), id =>
            if refusedLater(id.key) then once else Authorize.Always)
          record <- f.buckets.getUnchecked(Bucket).map(_.get)
          now = Fixture(f.gateway, f.buckets, record)
          left <- now.objects
        yield (results, left, now)

      for
        f <- setup()
        (aborted, leftAborted, now) <- recreated(f, failure())
        (uncertain, leftUncertain, _) <- recreated(now, unknown())
      yield
        aborted shouldBe Vector.fill(150)(ok).updated(120, denied).updated(130, denied)
        leftAborted shouldBe Vector("k120")
        uncertain shouldBe Vector.fill(150)(ok)
        leftUncertain shouldBe Vector("k120", "k121")

  atest("a refusal that follows an uncertain attempt is ServiceUnavailable"):
    audited: _ =>
      /** The answer to `k002`, set aside as uncertain. The bucket is created again, refusing it, before the single
        * delete recognises what became of it, or after
        */
      def refusedLater(f: Fixture, recognised: Boolean): Future[Answer] =
        val recreated = new AtomicBoolean
        def again(): Future[Unit] = recreateBucket(f).map(_ => recreated.set(true))
        for
          _ <- f.putAll(keys(5))
          store = new SeamBatches(f,
              (n, _) =>
                if n == 1 then f.tag("k002", "a" -> "b").flatMap(_ => Future.failed(unknown())) else Future.unit,
              atAside = _ => if recognised then Future.unit else again()):
            override private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                                           writeId: UUID) =
              super.recognisedDelete(name, record, key, writeId).flatMap: found =>
                if recognised then
                  found shouldBe a [DeleteRecognition.NotCommitted]
                  again().map(_ => found)
                else
                  Future.successful(found)
          results <- deleteMany(store, named(keys(5)),
            _ => access => if recreated.get then refused(access) else Right(()))
        yield
          store.handedOver.map((key, uncertain) => (key, uncertain.map(_.record.creationId))) shouldBe
            List("k002" -> Some(f.record.creationId))
          results.patch(2, Nil, 1) shouldBe Vector.fill(4)(ok)
          results(2)
      for
        f <- setup()
        before <- refusedLater(f, recognised = false)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        after <- refusedLater(Fixture(f.gateway, f.buckets, record), recognised = true)
      yield
        // Its object went with its bucket; or that is not known, as it is only seen that the new bucket refuses
        before shouldBe ok
        after shouldBe Left(S3Error.ServiceUnavailable())

  atest("two mentions of a key set aside as uncertain, its bucket created again and refusing: neither is " +
    "AccessDenied, and the new bucket keeps its object"):
    audited: _ =>
      /** The answers to the two mentions of `k001`, how many single deletes were made, and the new bucket's objects.
        * The bucket is created again before the single delete recognises what became of the key, or after
        */
      def refusedLater(f: Fixture, recognised: Boolean): Future[(Vector[Answer], Int, Vector[String])] =
        val recreated = new AtomicBoolean
        def again(): Future[Unit] =
          for
            now <- recreateBucket(f)
            _ <- now.put("k001", Array[Byte](1, 2, 3))
          yield recreated.set(true)
        for
          _ <- f.putAll(keys(2))
          store = new SeamBatches(f, (n, _) =>
              if n == 1 then f.tag("k001", "a" -> "b").flatMap(_ => Future.failed(unknown())) else Future.unit):
            override private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                                           writeId: UUID) =
              if recognised then
                super.recognisedDelete(name, record, key, writeId).flatMap: found =>
                  found shouldBe a [DeleteRecognition.NotCommitted]
                  again().map(_ => found)
              else
                again().flatMap(_ => super.recognisedDelete(name, record, key, writeId))
          results <- deleteMany(store, named(Seq("k000", "k001", "k001")),
            _ => access => if recreated.get then refused(access) else Right(()))
          record <- f.buckets.getUnchecked(Bucket).map(_.get)
          left <- Fixture(f.gateway, f.buckets, record).objects
        yield
          results.head shouldBe ok
          (results.tail, store.handedOver.size, left)
      val unavailable: Answer = Left(S3Error.ServiceUnavailable())
      for
        f <- setup()
        before <- refusedLater(f, recognised = false)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        after <- refusedLater(Fixture(f.gateway, f.buckets, record), recognised = true)
      yield
        // The object went with its bucket, which only the first mention found before the new one refused the second
        before shouldBe (Vector(ok, unavailable), 1, Vector("k001"))
        after shouldBe (Vector(unavailable, unavailable), 1, Vector("k001"))

  atest("20 requests of 4 keys at once on a fresh gateway, its queues empty, all succeed"):
    audited: _ =>
      // The first attempts wait until all are staged. There are 16 queues, so at least four queues have two attempts
      // that create their first node, and one of them fails
      val staged = Promise[Unit]()
      for
        f <- setup()
        _ <- f.putAll(keys(80))
        before <- queued(f.gateway)
        store = new SeamBatches(f, (n, _) =>
          if n >= 20 then staged.trySuccess(())
          staged.future)
        results <- Future.traverse(keys(80).grouped(4).toVector)(some => deleteMany(store, named(some)))
        left <- f.objects
        purges <- f.purges
      yield
        before shouldBe empty
        results shouldBe Vector.fill(20)(Vector.fill(4)(ok))
        store.attempts.size should be > 20
        left shouldBe empty
        purges.flatMap(_.keys).map(_.toStringUtf8).sorted shouldBe keys(80)

  atest("two requests at once over the same keys both succeed, and each object's data is freed once"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(30), size = 5000)
        data <- f.items.flatMap(Future.traverse(_)(f.objectsOf)).map(_.flatten)
        results <- Future.traverse(Vector(1, 2))(_ => deleteMany(f.store, named(keys(30))))
        left <- f.objects
        queue <- queued(f.gateway)
        _ <- f.drain()
        gone <- freed(data)
      yield
        results shouldBe Vector.fill(2)(Vector.fill(30)(ok))
        left shouldBe empty
        data should have size 30
        queue.flatMap(_._2.entry.freeData).flatMap(_.segments) should have size 30
        gone.distinct shouldBe Seq(true)

  atest("100 keys of 1,000 bytes and up, to S3's longest, go in one transaction"):
    audited: _ =>
      val long = Vector.tabulate(100)(i => f"k$i%03d" + "x" * (996 + i % 25))
      for
        f <- setup()
        _ <- f.putAll(long)
        store = new SeamBatches(f)
        results <- deleteMany(store, named(long))
        left <- f.objects
      yield
        long.map(_.length).max shouldBe 1024
        results shouldBe Vector.fill(100)(ok)
        store.attempts shouldBe List(long)
        left shouldBe empty

  atest("an object and its copies, deleted in one batch, free the data they share"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.put("shared", new Array[Byte](3 * Segment))
        _ <- f.copy("shared", "copy-1")
        _ <- f.copy("shared", "copy-2")
        _ <- waitForTransactionsToComplete()
        data <- f.items.flatMap(items => f.objectsOf(items.find(_.key == "shared").get))
        store = new SeamBatches(f)
        results <- deleteMany(store, named(Seq("shared", "copy-1", "copy-2")))
        queue <- queued(f.gateway)
        _ <- f.drain()
        gone <- freed(data)
      yield
        results shouldBe Vector.fill(3)(ok)
        store.attempts should have size 1
        queue.count(_._2.entry.isFreeObject) shouldBe 3
        // The root object, its segments, and at least one node
        data.size should be > 4
        gone.distinct shouldBe Seq(true)

  atest("a request of which nothing is to be deleted makes no transaction and queues nothing"):
    audited: _ =>
      for
        f <- setup()
        store = new SeamBatches(f)
        absent <- deleteMany(store, named(keys(20)))
        _ <- f.putAll(keys(20))
        denials <- deleteMany(store, named(keys(20)), _ => refused)
        left <- f.objects
        queue <- queued(f.gateway)
      yield
        absent shouldBe Vector.fill(20)(ok)
        denials shouldBe Vector.fill(20)(denied)
        store.attempts shouldBe empty
        store.handedOver shouldBe empty
        left shouldBe keys(20)
        queue shouldBe empty
