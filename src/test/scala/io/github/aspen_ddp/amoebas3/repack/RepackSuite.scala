package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketSettings, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupHandlers, Finish, Frees, QueueEntry, RacingHandlers, Walked}
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, OtherProcess}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.uploads.UploadKeys
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.{InvalidObject, StopRetrying, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard, TransactionDescription}

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt

/** The rewrite of one object, from its waiting list entry to the free of the tree it replaced */
class RepackSuite extends RepackFixtures:

  /** In segments of `SmallSegment`, 3 needed and 4 used: those at 0, 2, 4 and 5 MiB. As small as an object rewritten in
    * several steps can be, as a part but the last has at least 5 MiB, and the suites share a small heap
    */
  private lazy val Small = Seq(5 * MiB, 1000)
  private lazy val SmallSegment = 2 * MiB
  private lazy val SmallSize = 5L * MiB + 1000
  private lazy val SmallOffsets = List(0L, 2L * MiB, 4L * MiB)
  private val SmallBefore = 4
  private val SmallAfter = 3
  private lazy val SmallContent = content(Small*)

  /** A rewrite waiting for `onStep` and `onSwitch` before it sends the transactions */
  private class SeamedRepack(f: RepackFixture, onStep: Long => Future[Unit] = _ => Future.unit,
                             onSwitch: () => Future[Unit] = () => Future.unit) extends Repack(f.gateway, f.store):
    override private[repack] def stepPrepared(offset: Long): Future[Unit] = onStep(offset)
    override private[repack] def switchPrepared(): Future[Unit] = onSwitch()

  /** `f` the first time it is asked, then nothing */
  private def once(f: => Future[Unit]): () => Future[Unit] =
    val done = new AtomicBoolean(false)
    () => if done.compareAndSet(false, true) then f else Future.unit

  /** The waiting list's one entry */
  private def entryOf(f: RepackFixture): Future[QueueEntry] =
    f.gateway.waiting().foldLeft(List.empty[QueueEntry]): (acc, contents) =>
      acc ++ contents.toList.map((k, vs) => QueueEntry(k, vs.revision, Gateway.dueOf(k), vs.value.bytes))
    .map: entries =>
      entries.size shouldBe 1
      entries.head

  /** Rewrites the one object waiting */
  private def rewrite(f: RepackFixture): Future[Repack.Outcome] =
    entryOf(f).flatMap(new Repack(f.gateway, f.store).run)

  /** The gateway of `f` as its process's next start has it */
  private def restarted(f: RepackFixture): Future[RepackFixture] =
    f.gateway.stop()
    f.another(_ => f.gateway.config)

  private def treeIn(root: KeyValueObjectPointer, slot: TreeSlot): Future[Walked] =
    for
      _ <- waitForTransactionsToComplete()
      state <- client.settledReader.read(root)
      tree <- walk(client, Root(client, state.contents(slot.key).value.bytes))
    yield tree

  private def replacedTrees(f: RepackFixture): Future[List[(Long, KeyValueObjectPointer)]] =
    queued(f.gateway).map(_.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.FreeReplacedTree(t), _)) =>
        due -> KeyValueObjectPointer(t.rootObject.toByteArray))

  /** Fails unless the object at `key` is rewritten: full segments in the second slot, live, nothing waiting, and one
    * `FreeReplacedTree` holding a reference beside `references` others
    */
  private def isRewritten(f: RepackFixture, key: String, size: Long, references: Int = 1): Future[Assertion] =
    for
      root <- f.rootOf(key)
      info <- f.rootInfo(key)
      tree <- treeIn(root, TreeSlot.Second)
      sizes <- Future.traverse(tree.segments)(p => client.read(DataObjectPointer(p.toArray)).map(_.size))
      waiting <- f.waitingEntries
      replaced <- replacedTrees(f)
    yield
      val offsets = 0L until size by f.segment
      info.live shouldBe TreeSlot.Second
      info.uniform shouldBe true
      info.segmentSize shouldBe f.segment
      info.rewrite shouldBe None
      info.count shouldBe references + 1
      tree.entries.map((k, _) => RootObjects.offsetOf(k)) shouldBe offsets
      sizes shouldBe offsets.map(at => math.min(f.segment, size - at))
      waiting shouldBe empty
      replaced.map(_._2) shouldBe List(root)

  /** Fails unless nothing is left of an object: `objects` freed, no entry waiting, none to free data */
  private def nothingLeft(f: RepackFixture, objects: List[ObjectPointer]): Future[Assertion] =
    for
      gone <- freed(objects)
      waiting <- f.waitingEntries
      free <- f.freeObjects
      replaced <- replacedTrees(f)
    yield
      gone should contain only true
      waiting shouldBe empty
      free shouldBe empty
      replaced shouldBe empty

  /** Lets everything queued fall due, and handles it */
  private def drainAll(f: RepackFixture): Future[Unit] =
    f.now = math.max(f.now, System.currentTimeMillis()) + 1.day.toMillis
    f.drain()

  /** Fails unless the object at `key`, uploaded in parts of `sizes`, reads whole */
  private def reads(f: RepackFixture, key: String, sizes: Seq[Int]): Future[Assertion] =
    val expected = if sizes == Small then SmallContent else content(sizes*)
    f.bytes(key).map(java.util.Arrays.equals(_, expected) shouldBe true)

  /** The steps built: they guard the waiting list's entry and allocate */
  private def steps(audit: PinAudit): Int =
    audit.built.count(b => isStep(b.description))

  private def isStep(txd: TransactionDescription): Boolean =
    val keySize = Gateway.newKeyDue(0).bytes.length
    txd.allocatingObjects.nonEmpty && txd.requirements.exists:
      case guard: SharedKeyGuard => guard.items.exists(_.key.bytes.length == keySize)
      case _ => false

  private def isFirstStep(txd: TransactionDescription): Boolean =
    keyRequirements(txd).contains(KeyValueUpdate.DoesNotExist(RootObjects.SecondTreeKey))

  /** Whether `txd` writes the layout and removes the rewrite key. Both, as other objects have keys of the same bytes */
  private def isSwitch(txd: TransactionDescription): Boolean =
    val held = keyRequirements(txd).collect { case KeyValueUpdate.KeyRevision(k, _) => k }
    held.contains(RootObjects.LayoutKey) && held.contains(RootObjects.RewriteKey)

  private def md5(bytes: Array[Byte]): String =
    MessageDigest.getInstance("MD5").digest(bytes).map("%02x".format(_)).mkString

  /** What a client sees of the object at `key`: HEAD, the listing, and what GETs of the whole object, of `ranges` and
    * of each of its `parts` parts answer
    */
  private def view(f: RepackFixture, key: String, ranges: List[ByteRange], parts: Int): Future[List[String]] =
    def got(request: GetObjectRequest): Future[String] =
      f.store.get(request).flatMap: data =>
        ByteStream.readAll(data.body, 64L * MiB).map: bytes =>
          s"${data.info} ${data.range} ${data.partChecksum} ${bytes.length} ${md5(bytes)}"
      .recover(err => s"$err")
    val whole = GetObjectRequest(Authorize.Always, Bucket, key)
    val requests = whole :: ranges.map(r => whole.copy(select = _ => Right(Some(r)))) :::
      (1 to parts + 1).toList.map(n => whole.copy(partNumber = Some(n)))
    for
      head <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, key))
      listing <- f.store.list(ListObjectsRequest(Authorize.Always, Bucket))
      gets <- requests.foldLeft(Future.successful(List.empty[String])): (done, request) =>
        done.flatMap(acc => got(request).map(_ :: acc))
    yield
      head.toString :: listing.toString :: gets

  atest("an object is rewritten into full segments, and reads as before"):
    audited: audit =>
      def rewritten(f: RepackFixture, key: String, sizes: Seq[Int], before: Int): Future[Assertion] =
        val size = sizes.map(_.toLong).sum
        val ranges = List(ByteRange(0, 0), ByteRange(100, 5000), ByteRange(4L * MiB - 10, 4L * MiB + 10),
          ByteRange(5L * MiB - 1, 13L * MiB + 77), ByteRange(8L * MiB, 12L * MiB - 1), ByteRange(size - 1, size - 1))
        val built = steps(audit)
        for
          _ <- f.upload(key, sizes*)
          seen <- view(f, key, ranges, sizes.size)
          outcome <- rewrite(f)
          _ <- isRewritten(f, key, size)
          root <- f.rootOf(key)
          walkedBefore <- treeIn(root, TreeSlot.First).map(_.segments.size)
          walkedAfter <- treeIn(root, TreeSlot.Second).map(_.segments.size)
          seenAfter <- view(f, key, ranges, sizes.size)
          _ <- reads(f, key, sizes)
          _ <- drainAll(f)
          seenLast <- view(f, key, ranges, sizes.size)
        yield
          val after = ((size + f.segment - 1) / f.segment).toInt
          outcome shouldBe Repack.Outcome.Rewritten(before, after)
          outcome shouldBe Repack.Outcome.Rewritten(walkedBefore, walkedAfter)
          steps(audit) - built shouldBe after
          seenAfter shouldBe seen
          seenLast shouldBe seen
      for
        f <- setup()
        _ <- rewritten(f, "aligned", Seq.fill(4)(5 * MiB), before = 8)
        _ <- rewritten(f, "uneven", Seq(5 * MiB + 1000, 6 * MiB, 7 * MiB + 1, 0), before = 6)
      yield
        audit.replaySafeWith("the second slot, once written, is never removed").size shouldBe 2

  atest("the replaced tree is freed after the grace period, and the count is 1"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        old <- treeIn(root, TreeSlot.First)
        before = System.currentTimeMillis()
        _ <- rewrite(f)
        after = System.currentTimeMillis()
        table <- f.rootInfo("k").map(_.partTable.get)
        due <- replacedTrees(f).map(_.head._1)
        made <- treeIn(root, TreeSlot.Second)
        _ = f.now = due - 1
        _ <- f.drain()
        early <- freed(old.segments ++ old.nodes)
        countEarly <- f.rootInfo("k").map(_.count)
        _ = f.now = due
        _ <- f.drain()
        late <- freed(old.segments ++ old.nodes)
        kept <- freed(root :: table :: made.segments ++ made.nodes)
        info <- f.rootInfo("k")
        replaced <- replacedTrees(f)
        _ <- reads(f, "k", Small)
      yield
        due should (be >= before + f.grace and be <= after + f.grace)
        old.segments.size shouldBe SmallBefore
        early should contain only false
        countEarly shouldBe 2
        late should contain only true
        kept should contain only false
        info.count shouldBe 1
        info.live shouldBe TreeSlot.Second
        replaced shouldBe empty

  atest("an object that fits one segment ends as one"):
    audited: _ =>
      val sizes = Seq(5 * MiB, 3 * MiB)
      for
        f <- setup(segment = 8 * MiB)
        _ <- f.upload("k", sizes*)
        outcome <- rewrite(f)
        _ <- isRewritten(f, "k", 8L * MiB)
        _ <- drainAll(f)
        _ <- reads(f, "k", sizes)
      yield
        outcome shouldBe Repack.Outcome.Rewritten(2, 1)

  atest("a last segment exactly full is written once"):
    audited: audit =>
      val sizes = Seq(5 * MiB, 5 * MiB, 6 * MiB)
      for
        f <- setup()
        _ <- f.upload("k", sizes*)
        outcome <- rewrite(f)
        _ <- isRewritten(f, "k", 16L * MiB)
        _ <- reads(f, "k", sizes)
      yield
        outcome shouldBe Repack.Outcome.Rewritten(6, 4)
        steps(audit) shouldBe 4

  /** Rewrites the one object waiting, stopping before the transaction that writes the segment at `at` is sent, or
    * before the switch (None); then goes on in a restarted gateway. Answers that gateway, the offsets it wrote and its
    * outcome
    */
  private def stoppedAt(f: RepackFixture, at: Option[Long]): Future[(RepackFixture, List[Long], Repack.Outcome)] =
    val stop = StopRetrying(new Exception("test: stopped"))
    @volatile var written = List.empty[Long]
    val stopping = new SeamedRepack(f,
      offset => if at.contains(offset) then Future.failed(stop) else Future.unit,
      () => if at.isEmpty then Future.failed(stop) else Future.unit)
    for
      entry <- entryOf(f)
      _ <- stopping.run(entry).failed
      next <- restarted(f)
      again <- entryOf(next)
      outcome <- new SeamedRepack(next, offset => { written = written :+ offset; Future.unit }).run(again)
    yield
      again.key shouldBe entry.key
      (next, written, outcome)

  atest("a rewrite stopped after any step goes on from the last segment written"):
    audited: audit =>
      for
        f <- setup(SmallSegment)
        _ <- (SmallOffsets.map(Some(_)) :+ None).zipWithIndex.foldLeft(Future.successful(f)):
          case (done, (at, i)) =>
            val key = s"k$i"
            for
              f <- done
              before = steps(audit)
              _ <- f.upload(key, Small*)
              root <- f.rootOf(key)
              (next, written, outcome) <- stoppedAt(f, at)
              _ <- isRewritten(next, key, SmallSize)
              _ <- reads(next, key, Small)
              objects <- objectsOf(root)
              _ <- next.delete(key)
              _ <- drainAll(next)
              _ <- nothingLeft(next, objects)
            yield
              withClue(s"stopped at $at: "):
                written shouldBe SmallOffsets.filter(offset => at.exists(offset >= _))
                outcome shouldBe Repack.Outcome.Rewritten(SmallBefore, SmallAfter)
                steps(audit) - before shouldBe SmallAfter
              next
      yield
        succeed

  atest("a rewrite whose new tree has several nodes resumes at the right segment"):
    audited: audit =>
      val sizes = Seq.fill(3)(5 * MiB + 1000)
      for
        f <- setup(segment = MiB)
        _ <- f.upload("k", sizes*)
        root <- f.rootOf("k")
        (next, written, outcome) <- stoppedAt(f, Some(11L * MiB))
        made <- treeIn(root, TreeSlot.Second)
        _ <- isRewritten(next, "k", 15L * MiB + 3000)
        _ <- reads(next, "k", sizes)
      yield
        made.tier should be > 0
        made.nodes.size should be > 3
        written shouldBe (11L to 15L).map(_ * MiB)
        outcome shouldBe Repack.Outcome.Rewritten(18, 16)
        steps(audit) shouldBe 16

  for
    what <- Seq("first step", "last step", "switch")
    committed <- Seq(true, false)
  do
    atest(s"each transaction reported Unknown, committed or not, is made once: the $what, " +
      s"${if committed then "committed" else "not committed"}"):
      audited: audit =>
        val attempts = new AtomicInteger(0)
        def attempt(is: Boolean): Future[Unit] =
          if is && attempts.incrementAndGet() == 1 && !committed then Future.failed(unknown()) else Future.unit
        for
          f <- setup(SmallSegment)
          _ <- f.upload("k", Small*)
          root <- f.rootOf("k")
          entry <- entryOf(f)
          _ = if committed then net.reportCommitAsUnknown: txd =>
            what match
              case "first step" => isFirstStep(txd)
              case "last step" => isStep(txd) && steps(audit) == SmallAfter
              case _ => isSwitch(txd)
          outcome <- new SeamedRepack(f,
            offset => attempt(offset == (what match
              case "first step" => 0L
              case "last step" => SmallOffsets.last
              case _ => -1L)),
            () => attempt(what == "switch")).run(entry)
          _ = net.pendingUnknownCommits shouldBe 0
          _ <- isRewritten(f, "k", SmallSize)
          _ <- reads(f, "k", Small)
          objects <- objectsOf(root)
          _ <- f.delete("k")
          _ <- drainAll(f)
          _ <- nothingLeft(f, objects)
        yield
          outcome shouldBe Repack.Outcome.Rewritten(SmallBefore, SmallAfter)
          attempts.get shouldBe (if committed then 1 else 2)
          steps(audit) shouldBe SmallAfter
          audit.built.count(b => isSwitch(b.description)) shouldBe 1
          freesOf(audit, root) shouldBe 1

  atest("two processes rewriting one entry leave one result and nothing over"):
    audited: _ =>
      import Repack.Outcome
      // What the other process's whole rewrite races: a step of this one's, its switch, or all of it (None)
      val races = SmallOffsets.map(Some(_)) ::: List(Some(-1L), None)
      for
        f <- setup(SmallSegment)
        process <- OtherProcess.of(f.gateway, f.gateway.config)
        other = new RepackFixture(process, f.buckets, f.segment)
        _ <- races.zipWithIndex.foldLeft(Future.unit):
          case (done, (at, i)) =>
            val key = s"k$i"
            @volatile var others = Option.empty[Outcome]
            for
              _ <- done
              _ <- f.upload(key, Small*)
              root <- f.rootOf(key)
              entry <- entryOf(f)
              run = () => new Repack(other.gateway, other.store).run(entry).map(o => others = Some(o))
              race = once(run())
              racing = new SeamedRepack(f, offset => if at.contains(offset) then race() else Future.unit,
                () => if at.contains(-1L) then race() else Future.unit)
              atOnce = if at.isEmpty then race() else Future.unit
              outcome <- racing.run(entry)
              _ <- atOnce
              _ <- isRewritten(f, key, SmallSize)
              _ <- reads(f, key, Small)
              objects <- objectsOf(root)
              _ <- f.delete(key)
              _ <- drainAll(f)
              _ <- nothingLeft(f, objects)
            yield
              withClue(s"racing at $at: "):
                val both = List(outcome, others.get)
                both should contain (Outcome.Rewritten(SmallBefore, SmallAfter))
                if at.isDefined then
                  both should contain (Outcome.Gone)
              ()
      yield
        process.stop()
        succeed

  private lazy val Keys = List("source", "before", "during", "after")

  // A test for each, as the in-memory stores keep much of what a test frees until it ends
  for first <- Keys do
    atest("copies made before, during and after a rewrite read whole, and all deleted, in each order, free " +
      s"everything: the $first deleted first"):
      audited: audit =>
        for
          f <- setup(SmallSegment)
          _ <- Keys.permutations.filter(_.head == first).foldLeft(Future.unit): (done, order) =>
            for
              _ <- done
              _ <- f.upload("source", Small*)
              root <- f.rootOf("source")
              _ <- f.copy("source", "before")
              entry <- entryOf(f)
              _ <- new SeamedRepack(f, offset =>
                if offset == SmallOffsets(1) then f.copy("source", "during") else Future.unit).run(entry)
              _ <- f.copy("source", "after")
              _ <- isRewritten(f, "source", SmallSize, references = 4)
              objects <- objectsOf(root)
              _ <- order.tails.toList.init.foldLeft(Future.unit): (deleted, left) =>
                for
                  _ <- deleted
                  // The copies share the data: each is read once, then one of those left
                  read = if left.size == order.size then left else left.takeRight(1)
                  _ <- read.foldLeft(Future.successful(succeed)): (done, key) =>
                    done.flatMap(_ => reads(f, key, Small))
                  _ <- f.delete(left.head)
                  _ <- drainAll(f)
                yield ()
              _ <- nothingLeft(f, objects)
            yield
              withClue(s"$order: "):
                freesOf(audit, root) shouldBe 1
              ()
        yield
          succeed

  atest("CopyObject and UploadPartCopy from an object being rewritten succeed"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        // Runs once the first segment of the next object read has been handed out
        duringRead = new java.util.concurrent.atomic.AtomicReference[() => Future[Unit]](() => Future.unit)
        backend = new AspenBackend(f.gateway, f.buckets, f.store):
          override def getObject(request: GetObjectRequest): Future[ObjectData] =
            super.getObject(request).map: data =>
              val reads = new AtomicInteger(0)
              data.copy(body = new ByteStream:
                def read(): Future[Option[ByteBuffer]] =
                  if reads.incrementAndGet() == 2 then duringRead.get()().flatMap(_ => data.body.read())
                  else data.body.read()
                def cancel(): Unit = data.body.cancel())
        copied = (key: String) => backend.copyObject(
          CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, key, CopySource(Bucket, "k"), Owner, None,
            _ => Right(()), None))
        upload <- f.uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "parts", Owner))
        part = (n: Int) => backend.uploadPartCopy(
          UploadPartCopyRequest(Authorize.Always, Authorize.Always, Bucket, "parts", upload.uploadId, n,
            CopySource(Bucket, "k")))
          .map(p => CompletedPart(n, p.etag))
        _ <- f.upload("k", Small*)
        entry <- entryOf(f)
        parts = new java.util.concurrent.ConcurrentLinkedQueue[CompletedPart]()
        // The third part is read across the rest of the rewrite and the free of the old tree
        across = once:
          for
            _ <- new SeamedRepack(f,
              offset => if offset == SmallOffsets(1) then
                for
                  _ <- copied("copied")
                  p <- part(1)
                yield parts.add(p)
              else Future.unit,
              () => part(2).map(p => parts.add(p))).run(entry).map(_ shouldBe a [Repack.Outcome.Rewritten])
            _ <- drainAll(f)
          yield ()
        _ = duringRead.set(across)
        third <- part(3)
        old <- f.rootOf("k").flatMap(treeIn(_, TreeSlot.First))
        _ <- f.uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "parts", upload.uploadId,
          Vector(parts.poll(), parts.poll(), third)))
        assembled <- f.bytes("parts")
        _ <- reads(f, "copied", Small)
        _ <- reads(f, "k", Small)
      yield
        old.entries shouldBe empty
        val once = SmallContent
        assembled.sameElements(once ++ once ++ once) shouldBe true

  private def overwrite(f: RepackFixture, key: String): Future[Unit] =
    val bytes = Array.fill[Byte](50)(9)
    f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner))
      .map(_ => ())

  for (what, remove) <- Seq[(String, (RepackFixture, String) => Future[Unit])](
    "deleted" -> (_.delete(_)), "overwritten" -> (overwrite(_, _)))
  do
    atest(s"an object $what while waiting, during the copy, before the switch, and after it"):
      audited: audit =>
        import Repack.Outcome

        /** Removes the object at the moment `rewriting` chooses, which it is given with the entry waiting; what it
          * answers is freed in the end, once
          */
        def removedAt(f: RepackFixture, moment: String, expected: Outcome)
                     (rewriting: (QueueEntry, () => Future[Unit]) => Future[Outcome]): Future[Unit] =
          @volatile var objects = List.empty[ObjectPointer]
          for
            _ <- f.upload(moment, Small*)
            root <- f.rootOf(moment)
            entry <- entryOf(f)
            removing = once:
              for
                found <- objectsOf(root)
                _ = objects = found
                _ <- remove(f, moment)
              yield ()
            outcome <- rewriting(entry, removing)
            // What the rewrite made since, unless it is freed already
            more <- objectsOf(root).recover { case _: InvalidObject => Nil }
            _ <- drainAll(f)
            _ <- nothingLeft(f, (objects ++ more).distinct)
          yield
            withClue(s"$moment: "):
              outcome shouldBe expected
              objects.size should be > SmallBefore
              freesOf(audit, root) shouldBe 1
            ()

        def cancelled(f: RepackFixture, removing: () => Future[Unit]): () => Future[Unit] =
          once(removing().flatMap(_ => drainAll(f)))

        for
          f <- setup(SmallSegment)
          _ <- removedAt(f, "waiting", Outcome.Gone): (entry, removing) =>
            cancelled(f, removing)().flatMap(_ => new Repack(f.gateway, f.store).run(entry))
          _ <- SmallOffsets.foldLeft(Future.unit): (done, at) =>
            done.flatMap: _ =>
              removedAt(f, s"copying $at", Outcome.Gone): (entry, removing) =>
                val cancel = cancelled(f, removing)
                new SeamedRepack(f, offset => if offset == at then cancel() else Future.unit).run(entry)
          _ <- removedAt(f, "before the switch", Outcome.Gone): (entry, removing) =>
            new SeamedRepack(f, onSwitch = cancelled(f, removing)).run(entry)
          // Its FreeObject falls due only after the rewrite ended
          _ <- removedAt(f, "during, due later", Outcome.Rewritten(SmallBefore, SmallAfter)): (entry, removing) =>
            new SeamedRepack(f, offset => if offset > 0 then removing() else Future.unit).run(entry)
          _ <- removedAt(f, "after the switch", Outcome.Rewritten(SmallBefore, SmallAfter)): (entry, removing) =>
            new Repack(f.gateway, f.store).run(entry).flatMap(o => removing().map(_ => o))
          _ <- removedAt(f, "after the free", Outcome.Rewritten(SmallBefore, SmallAfter)): (entry, removing) =>
            for
              outcome <- new Repack(f.gateway, f.store).run(entry)
              _ <- drainAll(f)
              _ <- removing()
            yield outcome
        yield
          succeed

  atest("a step or a switch sent once its rewrite was cancelled does not commit, though nothing is freed yet"):
    audited: _ =>
      def cancelledAt(f: RepackFixture, at: Option[Long]): Future[Unit] =
        val key = s"at $at"
        for
          _ <- f.upload(key, Small*)
          root <- f.rootOf(key)
          entry <- entryOf(f)
          // The FreeObject's first handling alone, which only cancels
          cancel = once:
            for
              _ <- f.delete(key)
              free <- gatewayEntries(f).map(_.filter(cleanupEntry(_).entry.isFreeObject).head)
              _ <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(free), remove(free))
            yield ()
          outcome <- new SeamedRepack(f, offset => if at.contains(offset) then cancel() else Future.unit,
            () => if at.isEmpty then cancel() else Future.unit).run(entry)
          info <- rootInfoOf(root)
          written <- if info.hasSecond then treeIn(root, TreeSlot.Second).map(_.segments.size) else Future.successful(0)
          objects <- objectsOf(root)
          _ <- drainAll(f)
          _ <- nothingLeft(f, objects)
        yield
          withClue(s"$key: "):
            outcome shouldBe Repack.Outcome.Gone
            info.count shouldBe 1
            info.live shouldBe TreeSlot.First
            written shouldBe at.fold(SmallAfter)(offset => (offset / f.segment).toInt)
          ()
      for
        f <- setup(SmallSegment)
        _ <- List(Some(SmallOffsets(0)), Some(SmallOffsets(1)), None).foldLeft(Future.unit)((done, at) =>
          done.flatMap(_ => cancelledAt(f, at)))
      yield
        succeed

  atest("an entry whose root object is gone is removed"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        entry <- entryOf(f)
        _ <- Frees.free(client, List(root))
        outcome <- new Repack(f.gateway, f.store).run(entry)
        waiting <- f.waitingEntries
      yield
        outcome shouldBe Repack.Outcome.Gone
        waiting shouldBe empty

  for
    copied <- Seq(false, true)
    moment <- Seq("waiting", "copying", "switched")
  do
    atest(s"the bucket deleted during a rewrite, with and without a copy in another bucket: ${
      if copied then "with" else "without"} one, $moment"):
      audited: _ =>
        val Other = "bucket-b"
        @volatile var objects = List.empty[ObjectPointer]
        for
          f <- setup(SmallSegment)
          _ <- f.buckets.create(Other, Owner)
          _ <- f.upload("k", Small*)
          root <- f.rootOf("k")
          _ <-
            if copied then
              f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Other, "copy", CopySource(Bucket, "k"),
                Owner, None, _ => Right(()), None))
            else Future.unit
          entry <- entryOf(f)
          deleting = once:
            for
              found <- objectsOf(root)
              _ = objects = found
              _ <- f.delete("k")
              _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
              _ <- drainAll(f)
            yield ()
          _ <- if moment == "waiting" then deleting() else Future.unit
          waiting <- f.waitingEntries
          outcome <- new SeamedRepack(f, offset =>
            if moment == "copying" && offset > 0 then deleting() else Future.unit).run(entry)
          _ <- if moment == "switched" then deleting() else Future.unit
          gone <- f.buckets.getUnchecked(Bucket)
          more <- if copied then objectsOf(root) else Future.successful(Nil)
          _ <- drainAll(f)
          _ <-
            if copied then
              for
                read <- f.store.get(GetObjectRequest(Authorize.Always, Other, "copy"))
                  .flatMap(data => ByteStream.readAll(data.body, 64L * MiB))
                info <- rootInfoOf(root)
                _ = read.sameElements(SmallContent) shouldBe true
                _ = info.count shouldBe 1
                _ = info.live shouldBe TreeSlot.Second
                _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Other, "copy"))
                _ <- drainAll(f)
              yield ()
            else Future.unit
          _ <- nothingLeft(f, (objects ++ more).distinct)
        yield
          gone shouldBe None
          waiting.size shouldBe (if moment == "waiting" && !copied then 0 else 1)
          outcome shouldBe (
            if copied || moment == "switched" then Repack.Outcome.Rewritten(SmallBefore, SmallAfter)
            else Repack.Outcome.Gone)

  atest("a download begun before the switch still reads after the old tree is freed, every byte once"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        old <- treeIn(root, TreeSlot.First)
        data <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
        first <- data.body.read().map(_.get)
        head = new Array[Byte](first.remaining())
        _ = first.get(head)
        _ <- rewrite(f)
        _ <- drainAll(f)
        gone <- freed(old.segments)
        rest <- ByteStream.readAll(data.body, 64L * MiB)
      yield
        gone should contain only true
        (head ++ rest).sameElements(SmallContent) shouldBe true

  /** A store that runs `before` once a request's entry is read and before its root object is */
  private def beforeRoot(f: RepackFixture)(before: () => Future[Any]): SmallTreeStore =
    new SmallTreeStore(f.gateway, f.buckets, f.segment, 256):
      override private[amoebas3] def rootOf(entry: IndexValue.ObjectEntry) =
        before().flatMap(_ => super.rootOf(entry))

  private def listedAfter(f: RepackFixture)(before: () => Future[Any]): Future[ListObjectPartsResult] =
    beforeRoot(f)(before).listParts(ListObjectPartsRequest(Authorize.Always, Bucket, "k"))

  atest("an object lists the same parts before its rewrite, after it and when it is rewritten during the call"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        info <- f.upload("k", Small*)
        before <- listedAfter(f)(() => Future.unit)
        during <- listedAfter(f)(() => rewrite(f).flatMap(_ => drainAll(f)))
        rewritten <- f.rootInfo("k").map(_.live)
        after <- listedAfter(f)(() => Future.unit)
      yield
        before.info shouldBe info
        before.parts.map(p => p.partNumber -> p.size) shouldBe Vector(1 -> 5L * MiB, 2 -> 1000L)
        rewritten shouldBe TreeSlot.Second
        during shouldBe before
        after shouldBe before

  atest("a listing whose object is deleted and freed before its root object is read fails as a GET of a part does"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("listed", Small*)
        _ <- f.upload("got", Small*)
        gone = (key: String) => () => f.delete(key).flatMap(_ => drainAll(f))
        ofList <- beforeRoot(f)(gone("listed"))
          .listParts(ListObjectPartsRequest(Authorize.Always, Bucket, "listed")).failed
        ofGet <- beforeRoot(f)(gone("got"))
          .get(GetObjectRequest(Authorize.Always, Bucket, "got", partNumber = Some(1))).failed
      yield
        ofList shouldBe an [InvalidObject]
        ofGet shouldBe an [InvalidObject]

  atest("an unreadable segment fails the rewrite, which stays listed; deleting the object cancels it"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        old <- treeIn(root, TreeSlot.First)
        // The segment at 4 MiB: the last new one, there too, needs it
        _ <- Frees.free(client, List(old.segments(2)))
        entry <- entryOf(f)
        err <- new Repack(f.gateway, f.store).run(entry).failed
        again <- new Repack(f.gateway, f.store).run(entry).failed
        listed <- entryOf(f)
        info <- f.rootInfo("k")
        made <- treeIn(root, TreeSlot.Second)
        readable <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k",
          _ => Right(Some(ByteRange(0, 4L * MiB - 1)))))
          .flatMap(data => ByteStream.readAll(data.body, 64L * MiB))
        objects <- objectsOf(root)
        _ <- f.delete("k")
        _ <- drainAll(f)
        _ <- nothingLeft(f, objects)
      yield
        err shouldBe an [InvalidObject]
        again shouldBe an [InvalidObject]
        listed.key shouldBe entry.key
        info.count shouldBe 2
        info.live shouldBe TreeSlot.First
        info.rewrite.map(_.key) shouldBe Some(entry.key)
        made.segments.size shouldBe 2
        readable.sameElements(SmallContent.take(4 * MiB)) shouldBe true

  private def cleanupEntry(q: (Int, QueueEntry)): CleanupEntry = CleanupEntry.parseFrom(q._2.bytes)

  /** The queue's one entry freeing a replaced tree */
  private def replacedEntry(f: RepackFixture): Future[(Int, QueueEntry)] =
    gatewayEntries(f).map(_.filter(cleanupEntry(_).entry.isFreeReplacedTree)).map: found =>
      found.size shouldBe 1
      found.head

  /** Whether `txd` changes a root object's count */
  private def changesCount(txd: TransactionDescription): Boolean = keyRequirements(txd).exists:
    case KeyValueUpdate.KeyRevision(k, _) => k == RootObjects.CountKey
    case _ => false

  atest("FreeReplacedTree interrupted at each step and run again lowers the count once"):
    audited: _ =>
      val interrupted = new Exception("test: interrupted")
      def interruptedAt(f: RepackFixture, step: String): Future[Unit] =
        def failing(at: String): () => Future[Unit] =
          () => if step == at then Future.failed(interrupted) else Future.unit
        for
          _ <- f.upload(step, Small*)
          root <- f.rootOf(step)
          old <- treeIn(root, TreeSlot.First)
          _ <- rewrite(f)
          q <- replacedEntry(f)
          handlers = new RacingHandlers(f.gateway, f.buckets, afterRootRead = failing("the root object read"),
            beforeFinish = failing("the count lowered, unsent"), afterTree = failing("the tree freed"))
          // Freed, its entry not yet removed from the tree
          _ <-
            if step == "a segment freed" then Frees.free(client, List(old.segments.head)).flatMap(_ =>
              Future.failed(interrupted)).recover { case `interrupted` => () }
            else Future.unit
          _ = if step == "committed, Unknown" then net.reportCommitAsUnknown(changesCount)
          failure <-
            if step == "a segment freed" then Future.successful(interrupted)
            else handlers.handle(cleanupEntry(q), remove(q)).failed
          between <- rootInfoOf(root).map(_.count)
          _ <- drainAll(f)
          // As a process does that read the entry before it was removed
          _ <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(q), remove(q))
          after <- rootInfoOf(root)
          gone <- freed(old.segments ++ old.nodes)
          replaced <- replacedTrees(f)
          _ <- reads(f, step, Small)
        yield
          withClue(s"$step: "):
            if step == "committed, Unknown" then
              failure shouldBe a [TransactionOutcomeUnknown]
              between shouldBe 1
            else
              failure shouldBe interrupted
              between shouldBe 2
            net.pendingUnknownCommits shouldBe 0
            after.count shouldBe 1
            gone should contain only true
            replaced shouldBe empty
          ()
      for
        f <- setup(SmallSegment)
        _ <- List("the root object read", "a segment freed", "the tree freed", "the count lowered, unsent",
          "committed, Unknown").foldLeft(Future.unit)((done, step) => done.flatMap(_ => interruptedAt(f, step)))
      yield
        succeed

  atest("FreeReplacedTree holding the last reference frees everything"):
    audited: audit =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        _ <- rewrite(f)
        objects <- objectsOf(root)
        _ <- f.delete("k")
        free <- gatewayEntries(f).map(_.filter(cleanupEntry(_).entry.isFreeObject).head)
        _ <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(free), remove(free))
        count <- rootInfoOf(root).map(_.count)
        kept <- freed(objects)
        q <- replacedEntry(f)
        _ <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(q), remove(q))
        _ <- nothingLeft(f, objects)
        // Of a root object freed already the entry just goes
        _ <- f.gateway.service.client.transact: tx =>
          tx.replaySafe("test: queued once")
          f.gateway.prepareQueue(cleanupEntry(q), System.currentTimeMillis())(using tx)
        _ <- drainAll(f)
        _ <- nothingLeft(f, objects)
      yield
        count shouldBe 1
        kept should contain only false
        freesOf(audit, root) shouldBe 1

  atest("a FreeReplacedTree for an object not switched frees nothing, and stays queued"):
    audited: _ =>
      for
        f <- setup(SmallSegment)
        _ <- f.upload("k", Small*)
        root <- f.rootOf("k")
        // So that only the entry in question is left to handle
        _ <- f.drain()
        _ <- f.gateway.service.client.transact: tx =>
          tx.replaySafe("test: queued once")
          val free = CleanupEntry.FreeReplacedTree(ByteString.copyFrom(root.toArray))
          f.gateway.prepareQueue(CleanupEntry(CleanupEntry.Entry.FreeReplacedTree(free)), f.now)(using tx)
        objects <- objectsOf(root)
        q <- replacedEntry(f)
        failure <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(q), remove(q)).failed
        _ <- f.pass()
        still <- replacedEntry(f)
        gone <- freed(objects)
        info <- f.rootInfo("k")
        _ <- reads(f, "k", Small)
      yield
        failure shouldBe an [IllegalStateException]
        still._2.key shouldBe q._2.key
        gone should contain only false
        info.count shouldBe 2
        info.live shouldBe TreeSlot.First

  /** How many part records the bucket of `f` holds */
  private def partRecords(f: RepackFixture): Future[Int] =
    for
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      count <- f.buckets.uploadsTree(Bucket, record).foldLeft(0): (n, contents) =>
        n + contents.keys.count(UploadKeys.isPartKey)
    yield count

  /** Fails unless the two part records of the object rewritten are left though its old tree is freed: handles its
    * `FreeReplacedTree` alone, so the upload's remainder stays queued. Answers what the new tree takes, with the root
    * object
    */
  private def freedBeforeRemainder(f: RepackFixture, root: KeyValueObjectPointer): Future[List[ObjectPointer]] =
    for
      old <- treeIn(root, TreeSlot.First)
      made <- treeIn(root, TreeSlot.Second)
      q <- replacedEntry(f)
      _ <- new CleanupHandlers(f.gateway, f.buckets).handle(cleanupEntry(q), remove(q))
      gone <- freed(old.segments ++ old.nodes)
      left <- partRecords(f)
      remainders <- queued(f.gateway).map(_.count(_._2.entry.isFreeUploadRemainder))
    yield
      old.segments should not be empty
      gone should contain only true
      left shouldBe 2
      remainders shouldBe 1
      root :: made.segments ++ made.nodes

  for (parts, segment, sizes) <- Seq(
    ("one-segment parts", 8 * MiB, Seq(5 * MiB, 3 * MiB)), ("parts that are trees", 2 * MiB, Seq(5 * MiB, 5 * MiB)))
  do
    atest(s"the upload's remainder freed after the replaced tree leaves the new one whole: $parts"):
      audited: _ =>
        for
          f <- setup(segment)
          _ <- f.upload("k", sizes*)
          root <- f.rootOf("k")
          _ <- rewrite(f)
          live <- freedBeforeRemainder(f, root)
          _ <- drainAll(f)
          left <- partRecords(f)
          gone <- freed(live)
          info <- f.rootInfo("k")
          _ <- reads(f, "k", sizes)
        yield
          left shouldBe 0
          gone should contain only false
          info.count shouldBe 1

    atest(s"the bucket deleted after the replaced tree was freed, its part records left, leaves a copy whole: $parts"):
      audited: _ =>
        val Other = "bucket-b"
        for
          f <- setup(segment)
          _ <- f.buckets.create(Other, Owner)
          _ <- f.upload("k", sizes*)
          root <- f.rootOf("k")
          _ <- f.store.copy(
            CopyObjectRequest(Authorize.Always, Authorize.Always, Other, "copy", CopySource(Bucket, "k"), Owner, None,
              _ => Right(()), None))
          _ <- rewrite(f)
          live <- freedBeforeRemainder(f, root)
          _ <- f.delete("k")
          left <- partRecords(f)
          _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
          deleted <- f.buckets.getUnchecked(Bucket)
          _ <- drainAll(f)
          gone <- freed(live)
          info <- rootInfoOf(root)
          read <- f.store.get(GetObjectRequest(Authorize.Always, Other, "copy"))
            .flatMap(data => ByteStream.readAll(data.body, 64L * MiB))
        yield
          left shouldBe 2
          deleted shouldBe None
          gone should contain only false
          info.count shouldBe 1
          read.sameElements(content(sizes*)) shouldBe true

  // -- Versions --

  atest("multipart versions, current, archived and null, read whole, by range and by part, also once rewritten"):
    audited: _ =>
      val first = Seq(5 * MiB, 1000)
      val second = Seq(5 * MiB, 2000)
      val third = Seq(5 * MiB, 3000)
      for
        f <- setup(segment = 2 * MiB)
        _ <- f.upload("k", first*)
        _ <- new Versioning(f.gateway.service, f.buckets, new BucketSettings(f.gateway.service, f.buckets))
          .set(Bucket, new AccessCheck(Authorize.Always), BucketVersioning.Enabled)
        archived <- f.upload("k", second*)
        current <- f.upload("k", third*)
        versions = List(Some(VersionIds.Null) -> first, archived.versionId -> second, current.versionId -> third,
          None -> third)
        check = () => versions.foldLeft(Future.unit): (done, version) =>
          val (id, sizes) = version
          val whole = content(sizes*)
          def read(part: Option[Int] = None, range: Option[ByteRange] = None): Future[Array[Byte]] =
            f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k", _ => Right(range), id, part))
              .flatMap(data => ByteStream.readAll(data.body, 64L * MiB))
          for
            _ <- done
            all <- read()
            across <- read(range = Some(ByteRange(5 * MiB - 10, 5 * MiB + 9)))
            one <- read(part = Some(1))
            two <- read(part = Some(2))
          yield
            withClue(s"$id: "):
              java.util.Arrays.equals(all, whole) shouldBe true
              across.toSeq shouldBe whole.slice(5 * MiB - 10, 5 * MiB + 10).toSeq
              java.util.Arrays.equals(one, whole.take(5 * MiB)) shouldBe true
              two.toSeq shouldBe whole.drop(5 * MiB).toSeq
        _ <- check()
        waiting <- f.waitingEntries
        _ = f.now += 3 * f.grace
        _ <- Repacker.create(f.gateway, f.store, () => f.now).runDue()
        left <- f.waitingEntries
        _ <- check()
        _ = f.now += 3 * f.grace
        _ <- f.drain()
        _ <- check()
      yield
        waiting should have size 3
        left shouldBe empty

  for sourceFirst <- List(true, false) do
    atest("copies of an archived version made before, during and after its rewrite share its data, and all deleted, " +
      s"the version ${if sourceFirst then "first" else "last"}, free it once"):
      audited: audit =>
        def copyTo(f: RepackFixture, to: String): Future[(String, Option[String])] =
          f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, to,
            CopySource(Bucket, "source", Some(VersionIds.Null)), Owner, None, _ => Right(()), None))
            .map(info => to -> info.versionId)
        for
          f <- setup(SmallSegment)
          _ <- f.upload("source", Small*)
          root <- f.rootOf("source")
          _ <- new Versioning(f.gateway.service, f.buckets, new BucketSettings(f.gateway.service, f.buckets))
            .set(Bucket, new AccessCheck(Authorize.Always), BucketVersioning.Enabled)
          // A marker over it: it is archived
          _ <- f.delete("source")
          before <- copyTo(f, "before")
          entry <- entryOf(f)
          during = Promise[(String, Option[String])]()
          outcome <- new SeamedRepack(f, offset =>
            if offset == SmallOffsets(1) then during.completeWith(copyTo(f, "during")).future.map(_ => ())
            else Future.unit)
            .run(entry)
          copied <- during.future
          after <- copyTo(f, "after")
          _ <- isRewritten(f, "after", SmallSize, references = 4)
          objects <- objectsOf(root)
          source = "source" -> Some(VersionIds.Null)
          copies = List(before, copied, after)
          _ <- (if sourceFirst then source :: copies else copies :+ source).tails.toList.init
            .foldLeft(Future.unit): (deleted, left) =>
              for
                _ <- deleted
                _ <- left.foldLeft(Future.unit): (done, version) =>
                  for
                    _ <- done
                    data <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, version._1, versionId = version._2))
                    bytes <- ByteStream.readAll(data.body, 64L * MiB)
                  yield
                    withClue(s"$version: ")(java.util.Arrays.equals(bytes, SmallContent) shouldBe true)
                    ()
                _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, left.head._1,
                  versionId = left.head._2))
                _ <- drainAll(f)
              yield ()
          _ <- nothingLeft(f, objects)
        yield
          outcome shouldBe Repack.Outcome.Rewritten(SmallBefore, SmallAfter)
          freesOf(audit, root) shouldBe 1
