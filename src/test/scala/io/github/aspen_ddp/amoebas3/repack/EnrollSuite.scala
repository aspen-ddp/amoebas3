package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupHandlers, Finish, QueueEntry, RacingHandlers}
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.RootObjects
import io.github.aspen_ddp.amoebas3.uploads.HeldCommitUploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, PutObjectRequest, WritePrecondition}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Delete, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** Complete's enrolling of a rewrite, and the cancelling of it by the `FreeObject` of the object's last reference */
class EnrollSuite extends RepackFixtures:

  /** Four parts of 5 MiB: 8 slots of 4 MiB, 5 needed */
  private lazy val Wasting = Seq.fill(4)(5 * MiB)

  private def freeObject(root: KeyValueObjectPointer): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(ByteString.copyFrom(root.toArray))))

  /** The queue entry of `f`'s gateway that frees `root` */
  private def queueEntryOf(f: RepackFixture, root: KeyValueObjectPointer): Future[(Int, QueueEntry)] =
    gatewayEntries(f).map(_.filter(q => CleanupEntry.parseFrom(q._2.bytes) == freeObject(root)).head)

  /** Fails unless the object at `key` holds one reference and a rewrite one, and its rewrite names the one entry
    * waiting
    */
  private def enrolled(f: RepackFixture, key: String) =
    for
      root <- f.rootOf(key)
      info <- f.rootInfo(key)
      waiting <- f.waitingEntries
      rewrite = info.rewrite.getOrElse(fail("no rewrite key"))
      named <- f.gateway.waiting().get(rewrite.key)
    yield
      info.count shouldBe 2
      rewrite.waitingList shouldBe f.gateway.waitingList
      waiting.map((_, e) => KeyValueObjectPointer(e.rootObject.toByteArray)) shouldBe List(root)
      named.map(_.value.bytes.toSeq) shouldBe Some(waiting.head._2.toByteArray.toSeq)
      Gateway.dueOf(rewrite.key) shouldBe waiting.head._1

  atest("a qualifying Complete counts 2, names its entry in the root object and lists it, due two grace periods on"):
    audited: _ =>
      for
        f <- setup()
        request <- f.parts("k", Wasting*)
        before = System.currentTimeMillis()
        _ <- f.uploads.complete(request)
        after = System.currentTimeMillis()
        _ <- enrolled(f, "k")
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        (due, entry) <- f.waitingEntries.map(_.head)
        read <- f.bytes("k")
      yield
        due should (be >= before + 2 * f.grace and be <= after + 2 * f.grace)
        entry.size shouldBe 20L * MiB
        entry.indexAllocator shouldBe record.indexAllocator
        entry.dataAllocator shouldBe record.dataAllocator
        read.sameElements(content(Wasting*)) shouldBe true

  atest("a Complete that does not qualify counts 1, has no rewrite key and lists nothing"):
    audited: _ =>
      for
        f <- setup()
        off <- f.another(_.copy(repackMinSavings = 100))
        _ <- f.upload("uniform", 8 * MiB, 5 * MiB)
        _ <- off.upload("off", 5 * MiB, 5 * MiB, 5 * MiB)
        uniform <- f.rootInfo("uniform")
        turnedOff <- f.rootInfo("off")
        waiting <- f.waitingEntries
        waitingOff <- off.waitingEntries
      yield
        (uniform.count, uniform.rewrite) shouldBe (1, None)
        (turnedOff.count, turnedOff.rewrite) shouldBe (1, None)
        waiting shouldBe empty
        waitingOff shouldBe empty

  atest("the first write of a new gateway may be a qualifying Complete"):
    audited: _ =>
      for
        f <- setup()
        request <- f.parts("k", Wasting*)
        fresh <- f.another()
        _ <- fresh.uploads.complete(request)
        _ <- enrolled(fresh, "k")
        elsewhere <- f.waitingEntries
      yield
        elsewhere shouldBe empty

  atest("a qualifying Complete reported Unknown, committed or not, lists one entry and counts 2"):
    audited: _ =>
      val commits = new AtomicInteger(0)
      for
        f <- setup()
        request <- f.parts("committed", Wasting*)
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown: txd =>
          keyRequirements(txd).contains(KeyValueUpdate.DoesNotExist(RootObjects.RewriteKey))
        _ <- f.uploads.complete(request)
        _ = net.pendingUnknownCommits shouldBe 0
        _ <- enrolled(f, "committed")
        // Another gateway, so that its list holds the second object's entry only
        g <- f.another()
        failingFirst = new HeldCommitUploads(g.gateway, g.buckets, g.store, () =>
          if commits.incrementAndGet() == 1 then Future.failed(unknown()) else Future.unit)
        second <- g.parts("not", Wasting*)
        _ <- failingFirst.complete(second)
        _ <- enrolled(g, "not")
      yield
        commits.get shouldBe 2

  atest("an assembly abandoned before its commit is freed, though it counts 2"):
    audited: _ =>
      val other = Array.fill[Byte](50)(9)
      for
        f <- setup()
        request <- f.parts("k", Wasting*)
        racing = new HeldCommitUploads(f.gateway, f.buckets, f.store, () =>
          f.store.put(PutObjectRequest(Authorize.Always, Bucket, "k", other.length, ByteStream(other),
            Future.successful(BodyDigests(other.length, MessageDigest.getInstance("MD5").digest(other), None)), Owner))
            .map(_ => ()))
        err <- racing.complete(request.copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
        abandoned <- queued(f.gateway).map(_.collect:
          case (_, CleanupEntry(CleanupEntry.Entry.FreeTree(t), _)) => KeyValueObjectPointer(t.rootObject.toByteArray))
        root = abandoned.head
        info <- rootInfoOf(root)
        tree <- objectsOf(root).flatMap(_ => segmentTree(client, root))
        waiting <- f.waitingEntries
        _ = f.now = System.currentTimeMillis()
        _ <- f.drain()
        built <- freed(root :: tree.nodes)
        // The segments are the parts': the upload still completes
        segments <- freed(tree.segments)
        _ <- f.uploads.complete(request)
        _ <- enrolled(f, "k")
        read <- f.bytes("k")
      yield
        err shouldBe a [S3Error.PreconditionFailed]
        abandoned.size shouldBe 1
        info.count shouldBe 2
        info.rewrite shouldBe None
        waiting shouldBe empty
        tree.segments.size shouldBe 8
        built should contain only true
        segments should contain only false
        read.sameElements(content(Wasting*)) shouldBe true

  atest("a deleted object's rewrite is cancelled when its FreeObject falls due, and everything is freed"):
    audited: audit =>
      for
        f <- setup()
        _ <- f.upload("k", Wasting*)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        _ <- f.delete("k")
        // Not due yet
        _ = f.now = System.currentTimeMillis()
        _ <- f.drain()
        countBefore <- rootInfoOf(root).map(_.count)
        waitingBefore <- f.waitingEntries
        freedBefore <- freed(objects)
        _ = f.now += 1.day.toMillis
        _ <- f.drain()
        waiting <- f.waitingEntries
        queue <- f.freeObjects
        freedAfter <- freed(objects)
      yield
        countBefore shouldBe 2
        waitingBefore.size shouldBe 1
        freedBefore should contain only false
        // The root object, 8 segments, the nodes and the part table
        objects.size should be > 10
        waiting shouldBe empty
        queue shouldBe empty
        freedAfter should contain only true
        freesOf(audit, root) shouldBe 1

  atest("an object deleted just under a grace period after its upload is freed before its rewrite falls due"):
    audited: audit =>
      for
        f <- setup()
        request <- f.parts("k", Wasting*)
        completing = System.currentTimeMillis()
        _ <- f.uploads.complete(request)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        _ <- f.delete("k")
        // The deletion's entry as a DELETE 1 ms short of a grace period after the Complete began queues it
        due = completing + f.grace - 1 + f.grace
        q <- queueEntryOf(f, root)
        _ <- client.transact: tx =>
          given Transaction = tx
          f.gateway.cleanupQueue(q._1, settled = false)
            .prepareUpdates(f.gateway.queueInserts(List(freeObject(root) -> due)), Nil,
              deletesAtRevision = List(q._2.key -> q._2.revision))
        rewriteDue <- f.waitingEntries.map(_.head._1)
        _ = f.now = due
        rewritten <- Repacker.create(f.gateway, f.store, () => f.now).runDue()
        info <- rootInfoOf(root)
        _ <- f.drain()
        waiting <- f.waitingEntries
        queue <- f.freeObjects
        freedAfter <- freed(objects)
      yield
        rewriteDue should be > due
        rewritten shouldBe 0
        info.hasSecond shouldBe false
        waiting shouldBe empty
        queue shouldBe empty
        freedAfter should contain only true
        freesOf(audit, root) shouldBe 1

  atest("with a copy left, the source's FreeObject only lowers the count, and the entry stays"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.upload("k", Wasting*)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        _ <- f.copy("k", "copy")
        shared <- f.rootInfo("copy")
        _ <- f.delete("k")
        _ = f.now += 1.day.toMillis
        _ <- f.drain()
        _ <- enrolled(f, "copy")
        kept <- freed(objects)
        read <- f.bytes("copy")
        _ <- f.delete("copy")
        _ = f.now += 1.day.toMillis
        _ <- f.drain()
        waiting <- f.waitingEntries
        freedAfter <- freed(objects)
      yield
        shared.count shouldBe 3
        kept should contain only false
        read.sameElements(content(Wasting*)) shouldBe true
        waiting shouldBe empty
        freedAfter should contain only true

  atest("a FreeObject handled again after it dropped its reference cancels nothing, though the count is 2"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.upload("k", Wasting*)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        _ <- f.copy("k", "copy")
        _ <- f.delete("k")
        q <- queueEntryOf(f, root)
        handlers = new CleanupHandlers(f.gateway, f.buckets)
        _ <- handlers.handle(freeObject(root), remove(q))
        // As a process does that read the entry before it was removed
        err <- handlers.handle(freeObject(root), remove(q)).failed
        _ <- enrolled(f, "copy")
        queue <- f.freeObjects
        kept <- freed(objects)
      yield
        err shouldBe a [KeyNotAtRevision]
        queue shouldBe empty
        kept should contain only false

  atest("the FreeObject that takes the place of one that cancelled a rewrite stays in its queue, and is handled there"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.upload("k", Wasting*)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        _ <- f.delete("k")
        q <- queueEntryOf(f, root)
        // Moved to another queue, as a transaction updates an object once, and not to the one whose turn is next
        other = (q._1 + Gateway.CleanupQueues / 2) % Gateway.CleanupQueues
        _ <- client.transact: tx =>
          given Transaction = tx
          for
            _ <- f.gateway.cleanupQueue(q._1, settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(q._2.key -> q._2.revision))
            _ <- f.gateway.cleanupQueue(other, settled = false)
              .prepareUpdates(f.gateway.queueInserts(List(freeObject(root) -> f.now)), Nil)
          yield ()
        moved <- queueEntryOf(f, root)
        _ <- new CleanupHandlers(f.gateway, f.buckets).handle(freeObject(root), remove(moved))
        cancelled <- queueEntryOf(f, root)
        waiting <- f.waitingEntries
        kept <- freed(objects)
        _ = f.now = System.currentTimeMillis() + 1000
        _ <- f.drain()
        gone <- freed(objects)
      yield
        (moved._1, cancelled._1) shouldBe (other, other)
        cancelled._2.key should not be moved._2.key
        waiting shouldBe empty
        kept should contain only false
        gone should contain only true

  atest("another gateway's cleanup cancels a rewrite in a stopped gateway's list"):
    audited: _ =>
      for
        stopped <- setup()
        _ <- stopped.upload("k", Wasting*)
        root <- stopped.rootOf("k")
        objects <- objectsOf(root)
        _ = stopped.gateway.stop()
        f <- stopped.another()
        _ <- f.delete("k")
        waitingBefore <- stopped.waitingEntries
        _ = f.now += 1.day.toMillis
        _ <- f.drain()
        waiting <- stopped.waitingEntries
        freedAfter <- freed(objects)
      yield
        waitingBefore.size shouldBe 1
        waiting shouldBe empty
        freedAfter should contain only true

  /** Whether `txd` cancels a rewrite: it requires a root object's rewrite key at a revision */
  private def isCancel(txd: TransactionDescription): Boolean = keyRequirements(txd).exists:
    case KeyValueUpdate.KeyRevision(k, _) => k == RootObjects.RewriteKey
    case _ => false

  for committed <- Seq(true, false) do
    atest(s"a cancel reported Unknown, ${if committed then "committed" else "not committed"}, frees everything once"):
      audited: audit =>
        val finishes = new AtomicInteger(0)
        for
          f <- setup()
          _ <- f.upload("k", Wasting*)
          root <- f.rootOf("k")
          objects <- objectsOf(root)
          _ <- f.delete("k")
          _ = f.now += 1.day.toMillis
          q <- queueEntryOf(f, root)
          _ = if committed then net.reportCommitAsUnknown(isCancel)
          handlers = new RacingHandlers(f.gateway, f.buckets, beforeFinish = () =>
            if !committed && finishes.incrementAndGet() == 1 then Future.failed(unknown()) else Future.unit)
          err <- handlers.handle(freeObject(root), remove(q)).failed
          countBetween <- rootInfoOf(root).map(_.count)
          waitingBetween <- f.waitingEntries
          queueBetween <- f.freeObjects
          freedBetween <- freed(objects)
          _ <- f.drain()
          waiting <- f.waitingEntries
          queue <- f.freeObjects
          freedAfter <- freed(objects)
        yield
          err shouldBe a [TransactionOutcomeUnknown]
          net.pendingUnknownCommits shouldBe 0
          countBetween shouldBe (if committed then 1 else 2)
          waitingBetween.size shouldBe (if committed then 0 else 1)
          queueBetween.size shouldBe 1
          freedBetween should contain only false
          waiting shouldBe empty
          queue shouldBe empty
          freedAfter should contain only true
          freesOf(audit, root) shouldBe 1

  /** Removes the entry of `root` from the waiting list as the end of its rewrite does: with the rewrite key, the
    * reference handed to a cleanup entry due at `due`
    */
  private def handOver(f: RepackFixture, root: KeyValueObjectPointer, due: Long): Future[Unit] =
    for
      rewrite <- rootInfoOf(root).map(_.rewrite.get)
      held <- f.gateway.waiting().get(rewrite.key).map(_.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.update(root, None, None, List(KeyValueUpdate.KeyRevision(RootObjects.RewriteKey, rewrite.revision)),
          List(Delete(RootObjects.RewriteKey)))
        for
          _ <- f.gateway.waiting(settled = false)
            .prepareUpdates(Nil, Nil, deletesAtRevision = List(rewrite.key -> held.revision))
          _ <- f.gateway.prepareQueue(freeObject(root), due)
        yield ()
    yield ()

  atest("a cancel racing the removal of the entry leaves both entries for a later pass, and frees nothing yet"):
    audited: audit =>
      def raced(f: RepackFixture, key: String, beforeLookup: Boolean): Future[Unit] =
        val done = new AtomicBoolean(false)
        for
          _ <- f.upload(key, Wasting*)
          root <- f.rootOf(key)
          objects <- objectsOf(root)
          _ <- f.delete(key)
          q <- queueEntryOf(f, root)
          race = () =>
            if done.compareAndSet(false, true) then handOver(f, root, f.now + 2.days.toMillis) else Future.unit
          // The entry goes after the root object was read, before the entry is, or once its removal is staged
          handlers =
            if beforeLookup then new RacingHandlers(f.gateway, f.buckets, afterRootRead = race)
            else new RacingHandlers(f.gateway, f.buckets, beforeFinish = race)
          err <- handlers.handle(freeObject(root), remove(q)).failed
          count <- rootInfoOf(root).map(_.count)
          waiting <- f.waitingEntries
          both <- f.freeObjects
          kept <- freed(objects)
          _ = f.now += 3.days.toMillis
          _ <- f.drain()
          queue <- f.freeObjects
          freedAfter <- freed(objects)
        yield
          withClue(s"$key: "):
            done.get shouldBe true
            if beforeLookup then
              err shouldBe a [KeyNotAtRevision]
            count shouldBe 2
            waiting shouldBe empty
            both.size shouldBe 2
            kept should contain only false
            queue shouldBe empty
            freedAfter should contain only true
            freesOf(audit, root) shouldBe 1
          ()
      for
        f <- setup()
        _ <- raced(f, "before the entry is read", beforeLookup = true)
        _ <- raced(f, "before the commit", beforeLookup = false)
      yield
        succeed
