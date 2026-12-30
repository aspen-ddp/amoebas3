package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSetting, BucketSettings, Buckets,
  BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{BackgroundWork, Gateway, GatewayRemoved, LifecycleLimits, OtherProcess,
  StampFixtures}
import io.github.aspen_ddp.amoebas3.objects.IndexEntries
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{ReadTimeout, StopRetrying, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard, TransactionDescription}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt}
import scala.jdk.CollectionConverters.*

/** A lifecycle run from its claim to its end, and what ends or interrupts it. Everything a test writes is 3 days old by
  * the clock of its gateways
  */
class LifecycleTaskSuite extends LifecycleFixtures:
  private val All = expire("all", "")

  private def keys(n: Int): Vector[String] = Vector.tabulate(n)(i => f"k$i%03d")

  private def idBytes(id: UUID): ByteString = ByteString.copyFrom(uuid2byte(id))

  private def runningIn(gatewayId: UUID): LifecycleRun =
    LifecycleRun().withRunning(LifecycleRun.Running(idBytes(UUID.randomUUID()), idBytes(gatewayId)))

  /** `body`, given what the runs of `gateway` have logged so far at `level` or above */
  private def logging[A](level: scribe.Level)(body: (Gateway => List[String]) => Future[A]): Future[A] =
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(level)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.lifecycle.LifecycleTask", handler):
      body(gateway => lines.asScala.toList.filter(_.contains(gateway.id.toString)))

  /** The numbers of the summaries in `lines`: entries passed over, deleted, spared, failed on and aborted */
  private def summaries(lines: List[String]): List[List[Int]] =
    val pattern = (raw"(\d+) entries passed over, (\d+) objects deleted, (\d+) entries spared, " +
      raw"(\d+) failed, (\d+) uploads").r
    lines.flatMap(pattern.findFirstMatchIn).map(_.subgroups.map(_.toInt))

  // Claims

  atest("a run deletes what has expired and aborts what is to be given up, and ends done, its task object free"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(expire("logs", "logs/"), expire("later", "later/", days = 30),
            abortUploads("uploads", "up/"))()
          _ <- f.putAll(Seq("a", "later/1", "logs/1", "logs/2", "logs/3", "z"))
          _ <- f.begin("up/1")
          _ <- f.begin("logs/4")
          id <- f.rulesId
          claimed <- f.claim()
          done <- f.done()
          _ <- f.idle()
          objects <- f.objects
          uploads <- f.liveUploads
        yield
          claimed shouldBe true
          objects shouldBe Vector("a", "later/1", "z")
          uploads shouldBe Vector("logs/4")
          done shouldBe LifecycleRun.Done(ThreeDaysOn() / 1.day.toMillis, id)
          summaries(logged(f.gateway)) shouldBe List(List(5, 3, 0, 0, 1))

  atest("what expires later than the clock says stays"):
    ending: _ =>
      for
        f <- lifecycleSetup(All, abortUploads("uploads", ""))()
        _ <- f.put("k")
        _ <- f.begin("up")
        _ = f.gateway.lifecycleClock = () => System.currentTimeMillis()
        _ <- f.claim()
        _ <- f.done()
        objects <- f.objects
        uploads <- f.liveUploads
      yield
        objects shouldBe Vector("k")
        uploads shouldBe Vector("up")

  atest("of two claims at once by two gateways one wins"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        other <- startGateway()
        hold = Promise[Unit]()
        _ = List(f.gateway, other).foreach(_.beforeLifecyclePage = _ => hold.future)
        claims <- Future.sequence(List(f.claim(), f.over(other).claim()))
        winner = if claims.head then f.gateway else other
        run <- f.run
        running = List(f.gateway, other).map(_.lifecycleRunning)
        _ = hold.success(())
        _ <- f.done()
      yield
        claims.count(identity) shouldBe 1
        run.get.getRunning.gatewayId shouldBe idBytes(winner.id)
        running.sum shouldBe 1
        winner.lifecycleRunning should be <= 1

  atest("a claim of a bucket being deleted, gone, or without sound rules is false, and writes nothing"):
    ending: _ =>
      for
        f <- lifecycleSetup()()
        none <- f.claim()
        _ <- f.setRules(All)
        gone <- LifecycleRuns.claim(f.gateway, f.buckets, f.settings, "no-such-bucket")
        record <- f.record
        settings = Buckets.settingsObject(record)
        sound <- f.held.map(_.contents(BucketSetting.Lifecycle.key).value.bytes)
        _ <- setKey(client, settings, BucketSetting.Lifecycle.key, Some(Array[Byte](-1)))
        damaged <- f.claim()
        _ <- setKey(client, settings, BucketSetting.Lifecycle.key, Some(sound))
        scanning = Promise[Unit]()
        _ = f.gateway.beforeScanPage = _ =>
          scanning.trySuccess(())
          Future.never
        _ = f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- scanning.future
        deleting <- f.claim()
        run <- f.runKey
      yield
        List(none, gone, damaged, deleting) shouldBe List(false, false, false, false)
        run shouldBe empty

  atest("a removed gateway claims nothing"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- StampFixtures.removeId(f.gateway)
        err <- f.claim().failed
        run <- f.runKey
      yield
        err shouldBe GatewayRemoved(f.gateway.id)
        run shouldBe empty
        f.gateway.lifecycleRunning shouldBe 0

  atest("a run under way keeps others out, but not one of a gateway that is gone, a damaged one or one that is done"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        other <- startGateway()
        _ <- f.setRun(runningIn(other.id).toByteArray)
        busy <- f.claim()
        id <- f.rulesId
        others <- Future.successful(List(
          runningIn(UUID.randomUUID()).toByteArray,
          Array[Byte](-1, -1),
          LifecycleRun().withRunning(LifecycleRun.Running(ByteString.EMPTY, idBytes(other.id))).toByteArray,
          LifecycleRun().withDone(LifecycleRun.Done(LifecycleRuns.today(f.gateway), id)).toByteArray))
        claims <- others.foldLeft(Future.successful(List.empty[Boolean])): (done, value) =>
          for
            acc <- done
            _ <- f.setRun(value)
            claimed <- f.claim()
            _ <- f.done()
            _ <- f.idle()
          yield acc :+ claimed
      yield
        busy shouldBe false
        claims shouldBe List(true, true, true, true)

  /** Whether `txd` requires a revision of `key`, as one that writes it does; in the object `of` if given */
  private def writes(key: Key, of: Option[ObjectId] = None)(txd: TransactionDescription): Boolean =
    txd.requirements.exists:
      case u: KeyValueUpdate => of.forall(_ == u.objectPointer.id) && u.requirements.exists:
        case KeyValueUpdate.KeyRevision(k, _) => k == key
        case _ => false
      case _ => false

  atest("a claim, a save and an end of unknown outcome that committed are taken for what they are"):
    ending: audit =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.putAll(keys(3))
        settings <- f.record.map(r => Buckets.settingsObject(r).id)
        _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
        _ <- waitForTransactionsToComplete()
        ofRun = writes(BucketSettings.RunKey, Some(settings))
        // The claim, then the end
        _ = net.reportCommitAsUnknown(ofRun, count = 2)
        _ = net.reportCommitAsUnknown(txd => !ofRun(txd) && writes(LifecycleTask.PositionKey)(txd) &&
          txd.requirements.size == 1)
        claimed <- f.claim()
        _ <- f.done()
        _ <- f.idle()
        objects <- f.objects
      yield
        claimed shouldBe true
        net.pendingUnknownCommits shouldBe 0
        audit.built.count(b => ofRun(b.description)) shouldBe 2
        objects shouldBe empty

  atest("a claim of unknown outcome whose run is over before the claim looks again begins no second one"):
    ending: audit =>
      for
        f <- lifecycleSetup(All)()
        settings <- f.record.map(r => Buckets.settingsObject(r).id)
        ofRun = writes(BucketSettings.RunKey, Some(settings))
        waited = new AtomicInteger
        armed = new AtomicBoolean
        // Once the claim's outcome is unknown, its next look at the bucket waits for the end of the run
        slow = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            val before =
              if armed.get && net.pendingUnknownCommits == 0 && waited.getAndIncrement() == 0 then f.done().map(_ => ())
              else Future.unit
            before.flatMap(_ => super.getUnchecked(name))
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(ofRun)
        _ = armed.set(true)
        claimed <- LifecycleRuns.claim(f.gateway, slow, f.settings, Bucket)
        _ <- f.idle()
      yield
        claimed shouldBe true
        waited.get should be > 0
        // The claim and the end
        audit.built.count(b => ofRun(b.description)) shouldBe 2

  atest("a claim that loses to one whose run is over before the loser looks again begins no second one"):
    ending: audit =>
      for
        f <- lifecycleSetup(All)()
        other <- startGateway()
        winner = f.over(other)
        settings <- f.record.map(r => Buckets.settingsObject(r).id)
        looks = new AtomicInteger
        // The loser's first transaction, its run key read, looks at the bucket once more: by then the winner's run is
        // over
        slow = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            val before =
              if looks.incrementAndGet() == 2 then winner.claim().flatMap(_ => winner.done()).map(_ => ())
              else Future.unit
            before.flatMap(_ => super.getUnchecked(name))
        claimed <- LifecycleRuns.claim(f.gateway, slow, f.settings, Bucket)
        _ <- winner.idle()
        _ <- f.idle()
        run <- f.run
        tasks <- f.tasks
      yield
        claimed shouldBe false
        // Two in the attempt that lost, one in the next
        looks.get shouldBe 3
        run.get.state.isDone shouldBe true
        // The winner's claim and end, and the loser's attempt
        audit.built.count(b => writes(BucketSettings.RunKey, Some(settings))(b.description)) shouldBe 3
        f.gateway.lifecycleRunning shouldBe 0
        tasks shouldBe empty

  atest("a claim whose gateway stopped since its first attempt makes no other"):
    ending: audit =>
      for
        f <- lifecycleSetup(All)()
        settings <- f.record.map(r => Buckets.settingsObject(r).id)
        looks = new AtomicInteger
        // The first attempt fails as its transaction looks at the bucket once more
        failing = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            if looks.incrementAndGet() == 2 then
              f.gateway.stop()
              Future.failed(unknown())
            else
              super.getUnchecked(name)
        claimed <- LifecycleRuns.claim(f.gateway, failing, f.settings, Bucket)
        run <- f.runKey
      yield
        claimed shouldBe false
        looks.get shouldBe 3
        run shouldBe empty

  atest("a claim asks whether a run is due of the run key it found, and writes nothing if not"):
    ending: audit =>
      for
        f <- lifecycleSetup(All)()
        other <- startGateway()
        winner = f.over(other)
        today = LifecycleRuns.today(f.gateway)
        asked = new ConcurrentLinkedQueue[Option[LifecycleRun]]()
        due = (run: Option[LifecycleRun]) =>
          asked.add(run)
          !run.flatMap(_.state.done).exists(_.day == today)
        claim = () => LifecycleRuns.claim(f.gateway, f.buckets, f.settings, Bucket, due)
        _ <- winner.claim()
        done <- winner.done()
        _ <- winner.idle()
        before <- f.held
        refused <- claim()
        after <- f.held
        _ <- f.setRun(Array.emptyByteArray)
        begun <- claim()
        _ <- f.done()
      yield
        refused shouldBe false
        after.contents shouldBe before.contents
        begun shouldBe true
        asked.asScala.toList shouldBe List(Some(LifecycleRun().withDone(done)), None)

  // Changes of the rules

  /** A run whose first batch is staged when `change` of the rules is made: nothing goes */
  private def changedInCommit(change: LifecycleFixture => Future[Unit]) =
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.putAll(keys(5))
        old <- f.rulesId
        batches = new AtomicInteger
        _ = f.gateway.beforeLifecycleCommit = _ =>
          if batches.incrementAndGet() == 1 then change(f) else Future.unit
        _ <- f.claim()
        done <- f.done()
        _ <- f.idle()
        objects <- f.objects
      yield
        batches.get shouldBe 1
        objects shouldBe keys(5)
        done.rulesId shouldBe old

  atest("nothing is deleted once a change of the rules is answered, and the run is over, by the old ones"):
    changedInCommit(_.setRules(expire("others", "k00")))

  atest("nor once a removal of the rules is"):
    changedInCommit(_.removeRules())

  private def turnOn(f: LifecycleFixture): Future[Unit] =
    new Versioning(f.gateway.service, f.buckets, f.settings)
      .set(Bucket, new AccessCheck(Authorize.Always), BucketVersioning.Enabled)

  atest("nor once versioning is set: until runs know versions, everything in the bucket stays"):
    changedInCommit(turnOn)

  atest("a run whose bucket's versioning is set before it reads a page deletes nothing, and ends"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.putAll(keys(5))
        turned = new AtomicBoolean
        _ = f.gateway.beforeLifecyclePage = _ =>
          if turned.compareAndSet(false, true) then turnOn(f).flatMap(_ => f.put("k000")) else Future.unit
        _ <- f.claim()
        _ <- f.done()
        _ <- f.idle()
        objects <- f.objects
      yield
        objects shouldBe keys(5)

  atest("rules damaged during a run end it"):
    changedInCommit: f =>
      f.record.flatMap: r =>
        setKey(client, Buckets.settingsObject(r), BucketSetting.Lifecycle.key, Some(Array[Byte](-1)))

  // Changes of what was judged

  atest("an object put anew, or whose tags changed, after it was judged is judged again"):
    ending: _ =>
      val tagged = LifecycleRule("tagged", enabled = true, LifecycleFilter(tags = Vector("keep" -> "no")),
        Some(LifecycleExpiration.Days(1)))
      def tag(f: LifecycleFixture, key: String, value: String): Future[Unit] =
        f.store.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, ObjectTags.stored(Seq("keep" -> value))))
          .map(_ => ())
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(tagged)()
          _ <- f.putAll(keys(4))
          _ <- Future.traverse(keys(4))(tag(f, _, "no"))
          batches = new AtomicInteger
          _ = f.gateway.beforeLifecycleCommit = _ =>
            if batches.incrementAndGet() == 1 then f.put("k001").flatMap(_ => tag(f, "k002", "yes")) else Future.unit
          _ <- f.claim()
          _ <- f.done()
          _ <- f.idle()
          objects <- f.objects
        yield
          objects shouldBe Vector("k001", "k002")
          summaries(logged(f.gateway)) shouldBe List(List(4, 2, 2, 0, 0))

  atest("abortAt ends an upload only at the revision judged and while its guard holds, whatever it hears"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        record <- f.record
        guardAt = (revision: ObjectRevision) => (tx: Transaction) =>
          tx.guardKeys(Buckets.settingsObject(record), None,
            List(SharedKeyGuard.Item.Present(BucketSetting.Lifecycle.key, revision)))
        inForce <- f.held.map(_.contents(BucketSetting.Lifecycle.key).revision)
        abort = (key: Key, at: ObjectRevision, rules: ObjectRevision) =>
          f.uploads.abortAt(Bucket, record, key, at)(guardAt(rules)(summon[Transaction]))
        keys <- Future.traverse(List("a", "b"))(f.begin)
        revisions <- Future.traverse(keys)(k => f.buckets.uploadsTree(Bucket, record).get(k).map(_.get.revision))
        List(a, b) = keys: @unchecked
        List(atA, atB) = revisions: @unchecked
        moved <- abort(a, atB, inForce)
        refused <- abort(a, atA, atA).failed
        still <- f.liveUploads
        done <- abort(a, atA, inForce)
        again <- abort(a, atA, inForce)
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        unknown <- abort(b, atB, inForce)
        left <- f.liveUploads
      yield
        List(moved, done, again, unknown) shouldBe List(false, true, false, true)
        refused.isInstanceOf[TransactionAborted] shouldBe true
        still shouldBe Vector("a", "b")
        left shouldBe empty

  atest("abortAt fails at once, as its last read did, if that cannot tell what became of the upload"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)(_.copy(readDeadline = 300.millis))
        key <- f.begin("a")
        record <- f.record
        tree = f.buckets.uploadsTree(Bucket, record)
        revision <- tree.get(key).map(_.get.revision)
        node <- tree.getContainingNode(key)
        _ <- waitForTransactionsToComplete()
        err <- silenced(ObjectId(node.get.nodeUUID)):
          f.uploads.abortAt(Bucket, record, key, revision)(throw new Exception("test: a guard that fails")).failed
      yield
        err.isInstanceOf[StopRetrying] shouldBe true
        err.asInstanceOf[StopRetrying].reason.isInstanceOf[ReadTimeout] shouldBe true

  atest("an upload whose abort leaves a read failing is read again, not passed over"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(abortUploads("uploads", ""))(_.copy(readDeadline = 300.millis))
          key <- f.begin("a")
          record <- f.record
          node <- f.buckets.uploadsTree(Bucket, record).getContainingNode(key)
          pages = new AtomicInteger
          again = Promise[Unit]()
          _ = f.gateway.beforeLifecyclePage = _ =>
            if pages.incrementAndGet() == 2 then again.trySuccess(())
            Future.unit
          _ <- waitForTransactionsToComplete()
          // From the abort's commit on, whose outcome is unknown, no read of the record is answered until the page is
          // read again
          _ = net.reportCommitAsUnknown: txd =>
            val aborts = txd.requirements.exists:
              case u: KeyValueUpdate => u.objectPointer.id == ObjectId(node.get.nodeUUID)
              case _ => false
            if aborts then
              silenced(ObjectId(node.get.nodeUUID)):
                Future.firstCompletedOf(List(again.future, client.after(10.seconds)))
            aborts
          _ <- f.claim()
          _ <- f.done()
          _ <- f.idle()
          live <- f.liveUploads
        yield
          pages.get shouldBe 2
          live shouldBe empty
          summaries(logged(f.gateway)) shouldBe List(List(2, 0, 0, 0, 0))

  // Interruptions

  /** Puts `objects` objects and claims a run, whose gateway stops as it is about to read its second page of two */
  private def stopped(f: LifecycleFixture, objects: Int): Future[Unit] =
    val pages = new AtomicInteger
    f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
    f.gateway.beforeLifecyclePage = _ =>
      if pages.incrementAndGet() == 2 then f.gateway.stop()
      Future.unit
    for
      _ <- f.putAll(keys(objects))
      _ <- f.claim()
      _ <- eventuallySo("the gateway stopped")(Gateway.lookup(f.gateway.id).isEmpty)
      _ <- eventuallySo("the run stopped")(f.gateway.lifecycleRunning == 0)
      _ <- waitForTransactionsToComplete()
    yield ()

  private def resumed(gateway: Gateway): Gateway =
    gateway.lifecycleLimits = LifecycleLimits(page = 2)
    ahead(gateway)

  atest("a run stopped with its gateway goes on after its position when the gateway starts again"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(All)()
          _ <- stopped(f, 6)
          left <- f.objects
          positions <- f.positions
          again <- startGateway(f.gateway.id)
          _ = resumed(again).executor.resumeTasks()
          g = f.over(again)
          _ <- g.done()
          _ <- g.idle()
          objects <- g.objects
        yield
          left shouldBe keys(6).drop(2)
          positions shouldBe List((0, "k001"))
          objects shouldBe empty
          summaries(logged(f.gateway)).last shouldBe List(4, 4, 0, 0, 0)

  atest("a run of a dead gateway is finished by its caretaker, after its position"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(All)(configured)
          _ <- stopped(f, 6)
          other <- startGateway(configure = configured)
          caretaken = Promise[Gateway]()
          w = Watcher(other, BackgroundWork.start, Some(config =>
            Gateway.start(client, config, resume = false, register = false).map: g =>
              caretaken.success(resumed(g))
              g))
          _ <- w.lookAfter(0)
          taken <- w.lookAfter(TakeOverAfter)
          g <- caretaken.future.map(f.over)
          _ <- g.done()
          _ <- g.idle()
          objects <- g.objects
        yield
          taken shouldBe Some(f.gateway.id)
          objects shouldBe empty
          summaries(logged(f.gateway)).last shouldBe List(4, 4, 0, 0, 0)

  atest("a run resumed after a change of the rules deletes nothing more"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        old <- f.rulesId
        _ <- stopped(f, 6)
        _ <- f.setRules(expire("again", ""))
        again <- startGateway(f.gateway.id)
        _ = resumed(again).executor.resumeTasks()
        g = f.over(again)
        done <- g.done()
        _ <- g.idle()
        objects <- g.objects
      yield
        objects shouldBe keys(6).drop(2)
        done.rulesId shouldBe old

  atest("a run that ends on a later day is done for the day it began"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        began = LifecycleRuns.today(f.gateway)
        _ = f.gateway.beforeLifecyclePage = _ =>
          f.gateway.lifecycleClock = () => System.currentTimeMillis() + 5.days.toMillis
          Future.unit
        _ <- f.claim()
        done <- f.done()
      yield
        done.day shouldBe began

  atest("two processes running one task both end, and each object's data is freed once"):
    ending: audit =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(All)()
          _ <- f.putAll(keys(6), size = 5000)
          segments <- Future.traverse(keys(6))(f.entryOf).map(_.flatMap(IndexEntries.segment))
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
          both = Promise[Unit]()
          begun = new AtomicInteger
          _ = f.gateway.beforeLifecyclePage = _ =>
            if begun.incrementAndGet() == 2 then both.success(())
            both.future
          _ <- f.claim()
          _ <- eventuallySo("the first one is under way")(begun.get == 1)
          other <- OtherProcess.of(f.gateway, f.gateway.config)
          _ = other.executor.resumeTasks()
          _ <- f.done()
          _ <- eventuallySo("both have ended")(summaries(logged(f.gateway)).size == 2)
          _ <- f.idle()
          objects <- f.objects
          _ = f.now = System.currentTimeMillis() + 1.day.toMillis
          _ <- f.drain()
          freed <- freed(segments.toList)
        yield
          objects shouldBe empty
          summaries(logged(f.gateway)).map(_(1)).sum shouldBe 6
          freed shouldBe List.fill(6)(true)
          segments.map(freesOf(audit, _)) shouldBe Vector.fill(6)(1)

  atest("a run whose bucket is deleted ends and writes nothing, and one recreated under the name is untouched"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(All)()
          _ <- f.putAll(keys(2))
          record <- f.record
          held = Promise[Unit]()
          reached = Promise[Unit]()
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
          _ = f.gateway.beforeLifecyclePage = after =>
            if after.isEmpty then Future.unit
            else
              reached.trySuccess(())
              held.future
          _ <- f.claim()
          _ <- reached.future
          before <- client.settledReader.read(Buckets.settingsObject(record))
          _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
          _ <- f.buckets.create(Bucket, Owner)
          _ <- f.setRules(All)
          _ <- f.putAll(keys(4))
          _ = held.success(())
          _ <- f.idle()
          after <- client.settledReader.read(Buckets.settingsObject(record))
          run <- f.runKey
          objects <- f.objects
        yield
          after.contents shouldBe before.contents
          run shouldBe empty
          objects shouldBe keys(4)
          logged(f.gateway).last should include ("the bucket is gone")

  // Damage

  atest("a damaged entry and a damaged upload record never expire, and what is beside them does"):
    ending: _ =>
      for
        f <- lifecycleSetup(All, abortUploads("uploads", ""))()
        _ <- f.putAll(keys(4))
        uploads <- Future.traverse(List("a", "b"))(f.begin)
        record <- f.record
        index = f.buckets.indexTree(Bucket, record, settled = false)
        entry <- f.entryOf("k001")
        timeless = IndexValue().withEntry(entry.copy(lastModifiedMillis = 0))
        _ <- overwrite(index, IndexEntries.indexKey("k001"), timeless.toByteArray)
        _ <- overwrite(index, IndexEntries.indexKey("k002"), Array[Byte](-1, -1))
        _ <- overwrite(f.buckets.uploadsTree(Bucket, record, settled = false), uploads.head, Array[Byte](-1, -1))
        _ <- f.claim()
        _ <- f.done()
        objects <- f.objects
        left <- f.buckets.uploadsTree(Bucket, record).get(uploads.head)
        live <- f.liveUploads
      yield
        objects shouldBe Vector("k001", "k002")
        left.get.value.bytes shouldBe Array[Byte](-1, -1)
        live shouldBe empty

  // Pacing

  atest("while the cleanup is behind no batch commits, the position is saved, and later the run finishes"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.putAll(keys(150))
        batches = new AtomicInteger
        _ = f.gateway.beforeLifecycleCommit = _ =>
          batches.incrementAndGet()
          f.gateway.cleanupLag = () => 2.minutes
          Future.unit
        _ <- f.claim()
        _ <- eventually("the position is saved")(f.positions.map(_ == List((0, "k099"))))
        _ <- client.after(1500.millis)
        paused <- f.objects
        attempts = batches.get
        _ = f.gateway.beforeLifecycleCommit = _ => Future.unit
        _ = f.gateway.cleanupLag = () => Duration.Zero
        _ <- f.done()
        objects <- f.objects
      yield
        paused shouldBe keys(150).drop(100)
        attempts shouldBe 1
        objects shouldBe empty

  atest("the position is saved between the batches of a page once saveEvery has passed"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.putAll(keys(150))
        seen = new ConcurrentLinkedQueue[List[(Int, String)]]()
        _ = f.gateway.lifecycleLimits = LifecycleLimits(saveEvery = Duration.Zero)
        _ = f.gateway.beforeLifecycleCommit = _ => f.positions.map(p => seen.add(p)).map(_ => ())
        _ <- f.claim()
        _ <- f.done()
      yield
        seen.asScala.toList shouldBe List(List((0, "")), List((0, "k099")))

  // Failing reads

  /** `body` while no read of the objects `ids` is answered */
  private def silenced[A](ids: ObjectId*)(body: => Future[A]): Future[A] = net.withObjectReadsSilenced(ids.toSet)(body)

  atest("a run whose reads of the index keep failing is given up, done for the day, with an error"):
    ending: _ =>
      logging(scribe.Level.Error): logged =>
        for
          f <- lifecycleSetup(All)(_.copy(readDeadline = 300.millis))
          _ <- f.putAll(keys(3))
          _ <- waitForTransactionsToComplete()
          record <- f.record
          node <- f.buckets.indexTree(Bucket, record).getContainingNode(IndexEntries.indexKey("k000"))
          _ = f.gateway.lifecycleLimits = LifecycleLimits(giveUpAfter = 1.second)
          done <- silenced(ObjectId(node.get.nodeUUID)):
            f.claim().flatMap(_ => f.done())
          _ <- f.idle()
          id <- f.rulesId
          objects <- f.objects
        yield
          done.rulesId shouldBe id
          objects shouldBe keys(3)
          logged(f.gateway).count(_.contains("given up after failing for 1 second")) shouldBe 1

  atest("a run whose reads fail twice finishes with nothing skipped"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(All)()
          _ <- f.putAll(keys(4))
          calls = new AtomicInteger
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
          _ = f.gateway.beforeLifecyclePage = _ =>
            if Set(2, 3)(calls.incrementAndGet()) then Future.failed(new Exception("test: a read that fails"))
            else Future.unit
          _ <- f.claim()
          _ <- f.done()
          _ <- f.idle()
          objects <- f.objects
        yield
          objects shouldBe empty
          summaries(logged(f.gateway)) shouldBe List(List(4, 4, 0, 0, 0))

  atest("a run whose end keeps colliding gives its place to others, and ends once it no longer does"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ = f.gateway.lifecycleLimits = LifecycleLimits(giveUpAfter = 1.second)
        attempts = new AtomicInteger
        colliding = new AtomicBoolean(true)
        // Moves the run key's revision under the transaction
        _ = f.gateway.beforeLifecycleEnd = () =>
          attempts.incrementAndGet()
          if colliding.get then f.runKey.flatMap(f.setRun) else Future.unit
        _ <- f.claim()
        _ <- eventuallySo("it tried to end")(attempts.get > 0)
        before = f.gateway.lifecycleRunning
        _ <- eventuallySo("its place is free")(f.gateway.lifecycleRunning == 0)
        run <- f.run
        _ = colliding.set(false)
        _ <- f.done()
        _ <- f.idle()
      yield
        before shouldBe 1
        attempts.get should be > 1
        run.get.state.isRunning shouldBe true

  atest("a run that cannot even write that it is over gives its place to others, and does so once it can"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)(_.copy(readDeadline = 300.millis))
        settings <- f.record.map(r => Buckets.settingsObject(r).id)
        reached = Promise[Unit]()
        hold = Promise[Unit]()
        _ = f.gateway.lifecycleLimits = LifecycleLimits(giveUpAfter = 1.second)
        _ = f.gateway.beforeLifecyclePage = _ =>
          reached.trySuccess(())
          hold.future.flatMap(_ => Future.failed(new Exception("test: a read that fails")))
        _ <- f.claim()
        _ <- reached.future
        _ <- waitForTransactionsToComplete()
        before = f.gateway.lifecycleRunning
        _ <- silenced(settings):
          hold.success(())
          eventuallySo("its place is free")(f.gateway.lifecycleRunning == 0)
        run <- f.run
        _ <- f.done()
        _ <- f.idle()
      yield
        before shouldBe 1
        run.get.state.isRunning shouldBe true
