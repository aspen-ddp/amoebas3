package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, QueueEntry}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.TreeSlot
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

/** Which waiting rewrites a gateway runs, and when. Most tests run a `HeldRepack`, over entries that name no object */
class RepackerSuite extends RepackFixtures:

  /** Of two parts, in segments of `SmallSegment`: 4 used, 3 needed */
  private lazy val Small = Seq(5 * MiB, 1000)
  private lazy val SmallSegment = 2 * MiB

  /** Records the rewrites run. Each waits for `hold`, given its key, and unless that fails removes its entry */
  private class HeldRepack(f: RepackFixture, hold: Key => Future[Unit] = _ => Future.unit)
      extends Repack(f.gateway, f.store):
    private val begun = new ConcurrentLinkedQueue[Key]()
    private val running = new AtomicInteger(0)
    private val highest = new AtomicInteger(0)

    /** The keys of the entries run, in the order they were */
    def started: List[Key] = begun.asScala.toList

    /** The most that ran at once */
    def most: Int = highest.get

    override def run(entry: QueueEntry): Future[Repack.Outcome] =
      begun.add(entry.key)
      highest.accumulateAndGet(running.incrementAndGet(), math.max)
      val ended =
        for
          _ <- hold(entry.key)
          _ <- client.transactUntilSuccessful: tx =>
            given Transaction = tx
            f.gateway.waiting(settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(entry.key -> entry.revision))
        yield
          Repack.Outcome.Gone
      ended.andThen(_ => running.decrementAndGet())

  /** Adds an entry holding `bytes` for each of `dues`; answers their keys */
  private def enlist(f: RepackFixture, dues: Seq[Long], bytes: Array[Byte] = Array[Byte](1)): Future[List[Key]] =
    val keys = dues.toList.map(Gateway.newKeyDue)
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: waiting list entries under new keys")
      f.gateway.waiting(settled = false)
        .prepareUpdates(keys.map(k => TKVLInsert(k, Value(bytes), requireDoesNotExist = true)), Nil)
    .map(_ => keys)

  /** The keys in the waiting list, in no order */
  private def listed(f: RepackFixture): Future[List[Key]] =
    f.gateway.waiting().foldLeft(List.empty[Key])((acc, contents) => acc ++ contents.keys)

  private def repacker(f: RepackFixture, repack: Repack): Repacker =
    Repacker.create(f.gateway, f.store, () => f.now, Some(repack))

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration = 10.seconds)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  private def startedAre(repack: HeldRepack, keys: List[Key]): Future[Unit] =
    eventually(s"$keys started")(Future.successful(repack.started == keys))

  /** What `Repacker` logs, of `level`, while `f` runs */
  private def logged[A](level: scribe.Level)(f: => Future[A]): Future[(A, List[String])] =
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(level)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.repack.Repacker", handler)(f)
      .map(a => (a, lines.asScala.toList))

  atest("only due entries run, in key order, and never more than repackParallelism at once"):
    audited: _ =>
      val firstTwo = Promise[Unit]()
      for
        f <- setup()
        keys <- enlist(f, (1 to 10).map(f.now - 10 + _))
        later <- enlist(f, List(f.now + 1))
        repack = new HeldRepack(f, _ => firstTwo.future)
        running = repacker(f, repack).runDue()
        _ <- startedAre(repack, keys.take(2))
        _ <- client.after(200.millis)
        whileHeld = repack.started
        _ = firstTwo.success(())
        ended <- running
        left <- listed(f)
      yield
        whileHeld shouldBe keys.take(2)
        ended shouldBe 10
        repack.started shouldBe keys
        repack.most shouldBe 2
        left shouldBe later

  atest("a failed entry is skipped for 5 s, doubling to 5 min, and the entries after it run"):
    audited: _ =>
      for
        f <- setup()
        List(bad, good) <- enlist(f, List(f.now - 1, f.now))
        repack = new HeldRepack(f, k => if k == bad then Future.failed(new Exception("test: fails")) else Future.unit)
        r = repacker(f, repack)
        ((first, afterFirst), lines) <- logged(scribe.Level.Warn)(r.runDue().map(_ -> repack.started))
        // For each backoff: what ran just before its end, and at it
        attempts <- List(5, 10, 20, 40, 80, 160, 300, 300).foldLeft(Future.successful(List.empty[(Int, Int)])):
          (done, seconds) =>
            for
              acc <- done
              count = repack.started.size
              _ = f.now += seconds * 1000 - 1
              _ <- r.runDue()
              before = repack.started.size - count
              _ = f.now += 1
              _ <- r.runDue()
            yield acc :+ (before, repack.started.size - count)
        left <- listed(f)
      yield
        first shouldBe 1
        afterFirst.toSet shouldBe Set(bad, good)
        lines.count(l => l.contains("5 seconds") && l.contains("test: fails")) shouldBe 1
        attempts should contain only (0 -> 1)
        left shouldBe List(bad)

  atest("an entry that does not parse is logged and skipped, and the entries after it run"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        List(bad) <- enlist(f, List(0L), Array[Byte](-1))
        _ = f.now = System.currentTimeMillis() + 2 * f.grace
        r = Repacker.create(f.gateway, f.store, () => f.now)
        (ended, lines) <- logged(scribe.Level.Info)(r.runDue())
        again <- r.runDue()
        info <- f.rootInfo("k")
        left <- listed(f)
      yield
        ended shouldBe 1
        again shouldBe 0
        info.live shouldBe TreeSlot.Second
        left shouldBe List(bad)
        r.skipped shouldBe Map(bad -> (f.now + CleanupDrainer.FirstBackoff.toMillis))
        lines.count(_.contains("does not parse")) shouldBe 1
        lines.count(_.contains(s"Rewrote root object ${root.id}: 4 segments into 3")) shouldBe 1

  atest("a slow rewrite does not keep a newly due entry from the other place"):
    audited: _ =>
      val release = Promise[Unit]()
      for
        // Only the due time, not the poll, can start the second in time
        f <- setup(configure = _.copy(cleanupPollInterval = 5.minutes))
        now = System.currentTimeMillis()
        List(slow, next) <- enlist(f, List(now, now + 1000))
        repack = new HeldRepack(f, k => if k == slow then release.future else Future.unit)
        _ = Repacker.create(f.gateway, f.store, repack = Some(repack)).startLoop()
        _ <- startedAre(repack, List(slow, next))
        startedAt = System.currentTimeMillis()
        _ <- eventually("the second is done")(listed(f).map(_ == List(slow)))
        _ = release.success(())
        _ <- eventually("the slow one is done")(listed(f).map(_.isEmpty))
      yield
        startedAt should be >= now + 1000

  atest("many waiting entries do not hold up the cleanup queue"):
    audited: _ =>
      val release = Promise[Unit]()
      for
        f <- setup()
        keys <- (0 until 10).foldLeft(Future.successful(List.empty[Key])): (done, i) =>
          done.flatMap(acc => enlist(f, (0 until 20).map(n => f.now - 200 + i * 20 + n)).map(acc ++ _))
        repack = new HeldRepack(f, _ => release.future)
        _ = repacker(f, repack).startLoop()
        _ <- startedAre(repack, keys.take(2))
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: purges of no entry")
          f.gateway.prepareQueueAll(List.fill(10)(InFlightEntries.purge(f.gateway.id, UUID.randomUUID()) -> f.now))
        removed <- CleanupDrainer.create(f.gateway, f.buckets, () => f.now).drainOnce()
        queue <- queued(f.gateway)
        waiting <- listed(f)
        whileHeld = repack.started
        _ = f.gateway.stop()
        _ = release.success(())
        _ <- eventually("the two held are done")(listed(f).map(_.size == 198))
      yield
        removed shouldBe 10
        queue shouldBe empty
        waiting should contain theSameElementsAs keys
        whileHeld shouldBe keys.take(2)

  atest("a loop over a restarted gateway finishes what the one before began"):
    audited: _ =>
      val reached = Promise[Unit]()
      @volatile var written = List.empty[Long]
      for
        f <- setup(SmallSegment, _.copy(cleanupPollInterval = 100.millis))
        _ <- f.upload("k", Small*)
        due = () => System.currentTimeMillis() + 2 * f.grace
        // As a process killed before it sends the second segment
        killed = new Repack(f.gateway, f.store):
          override private[repack] def stepPrepared(offset: Long): Future[Unit] =
            if offset == 0 then Future.unit
            else
              reached.trySuccess(())
              Promise[Unit]().future
        _ = Repacker.create(f.gateway, f.store, due, Some(killed)).startLoop()
        _ <- reached.future
        _ = f.gateway.stop()
        next <- f.another(_ => f.gateway.config)
        resumed = new Repack(next.gateway, next.store):
          override private[repack] def stepPrepared(offset: Long): Future[Unit] =
            written = written :+ offset
            Future.unit
        _ = Repacker.create(next.gateway, next.store, due, Some(resumed)).startLoop()
        _ <- eventually("the object is rewritten")(listed(next).map(_.isEmpty))
        info <- next.rootInfo("k")
        bytes <- next.bytes("k")
      yield
        written shouldBe List(2L * MiB, 4L * MiB)
        info.live shouldBe TreeSlot.Second
        java.util.Arrays.equals(bytes, content(Small*)) shouldBe true

  atest("a stopped gateway starts no further rewrite"):
    audited: _ =>
      val release = Promise[Unit]()
      for
        f <- setup(configure = _.copy(repackParallelism = 1, cleanupPollInterval = 50.millis))
        List(first, second) <- enlist(f, List(f.now - 1, f.now))
        repack = new HeldRepack(f, _ => release.future)
        r = repacker(f, repack)
        _ = r.startLoop()
        _ <- startedAre(repack, List(first))
        _ = f.gateway.stop()
        _ = release.success(())
        // The one running goes on to its end
        _ <- eventually("the running one is done")(listed(f).map(_ == List(second)))
        _ <- client.after(300.millis)
        ended <- r.runDue()
      yield
        repack.started shouldBe List(first)
        ended shouldBe 0

  atest("the loop looks again as each rewrite ends"):
    audited: _ =>
      for
        f <- setup(configure = _.copy(repackParallelism = 1, cleanupPollInterval = 5.minutes))
        keys <- enlist(f, (1 to 5).map(f.now - 5 + _))
        repack = new HeldRepack(f)
        _ = repacker(f, repack).startLoop()
        _ <- eventually("all are done")(listed(f).map(_.isEmpty))
      yield
        repack.started shouldBe keys
        repack.most shouldBe 1

  atest("the loop goes on after a look that fails, and a rewrite that throws"):
    audited: _ =>
      val calls = new AtomicInteger(0)
      for
        f <- setup(configure = _.copy(cleanupPollInterval = 100.millis))
        List(bad, good) <- enlist(f, List(f.now - 1, f.now))
        repack = new HeldRepack(f, k => if k == bad then throw new Exception("test: throws") else Future.unit)
        // The first look's first read of the clock throws
        clock = () =>
          if calls.incrementAndGet() == 1 then throw new IllegalStateException("test: the clock fails once")
          f.now
        (_, lines) <- logged(scribe.Level.Warn):
          Repacker.create(f.gateway, f.store, clock, Some(repack)).startLoop()
          eventually("the entry after the bad one is done")(listed(f).map(_ == List(bad)))
        next <- enlist(f, List(f.now))
        _ <- eventually("a later entry is done")(listed(f).map(_ == List(bad)))
      yield
        repack.started shouldBe List(bad, good) ++ next
        lines.count(_.contains("test: the clock fails once")) shouldBe 1
        lines.count(_.contains("test: throws")) shouldBe 1
