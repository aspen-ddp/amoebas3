package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, RetryCounters}
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, Buckets}
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future

/** `ObjectStore.putTags`, alone and against what else writes the entry, and the tags of what a PUT or a copy wrote */
class ObjectTaggingSuite extends AmoebaS3Suite, EntryFixtures:
  import CannedAcl.PublicRead
  import EntryFixtures.Kind

  private def tags(entries: (String, String)*): ObjectTags = ObjectTags.of(entries).fold(throw _, identity)

  private val Untagged = ObjectTags.Empty
  private val Ab = tags("a" -> "1", "b" -> "")
  private val C = tags("c" -> "3")
  private val D = tags("d" -> "4")

  // Alone

  for kind <- Kind.values do
    atest(s"the tags of ${kind.name} change alone, and are not written again if they are so"):
      audited: _ =>
        for
          f <- holding(kind, ObjectAcl(PublicRead, bucketOwnerFullControl = true), Ab)
          _ <- f.copyTo(Bucket -> "copy")
          _ <- f.copyTo(Other -> "copy")
          (entry, first) <- f.held()
          info <- f.head()
          count <- f.count()
          copies <- Future.sequence(List(f.held("copy"), f.held("copy", Other)))
          store = f.seamed()
          _ <- f.setTags(C, through = store)
          (changed, second) <- f.held()
          changedInfo <- f.head()
          _ <- f.setTags(C, through = store)
          (_, third) <- f.held()
          written = store.prepares.get
          _ <- f.setTags(Untagged, through = store)
          (last, _) <- f.held()
          countAfter <- f.count()
          copiesAfter <- Future.sequence(List(f.held("copy"), f.held("copy", Other)))
          queue <- f.queue()
        yield
          info.tags shouldBe Ab
          // With the write id, times, ACL, metadata and data it had
          changed shouldBe entry.copy(tags = Seq(codec.Tag("c", "3")))
          changedInfo shouldBe info.copy(tags = C)
          second should not be first
          third shouldBe second
          written shouldBe 1
          last shouldBe entry.copy(tags = Nil)
          count shouldBe Option.when(kind == Kind.Tree)(3L)
          countAfter shouldBe count
          copiesAfter shouldBe copies
          queue shouldBe empty

  atest("a missing or deleted object, a missing bucket and one being deleted fail it, and write nothing"):
    audited: _ =>
      for
        f <- holding(Kind.Inline)
        _ <- f.delete()
        _ <- f.put(Kind.Inline, key = "kept", tags = Ab)
        store = f.seamed()
        deleted <- f.setTags(C, through = store).failed
        absent <- f.setTags(C, "absent", store).failed
        noBucket <- store.putTags(PutObjectTagsRequest(Authorize.Always, "missing", "k", C)).failed
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        (_, revision) <- f.buckets.readState(record)
        _ <- client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit
        deleting <- f.setTags(C, "kept", store).failed
        kept <- f.head("kept")
      yield
        deleted shouldBe S3Error.NoSuchKey("k")
        absent shouldBe S3Error.NoSuchKey("absent")
        noBucket shouldBe S3Error.NoSuchBucket("missing")
        deleting shouldBe S3Error.OperationAborted()
        kept.tags shouldBe Ab
        store.prepares.get shouldBe 0

  atest("a caller refused learns nothing of the object, and changes nothing"):
    audited: _ =>
      val refuse: Authorize = _ => Left(S3Error.AccessDenied())
      for
        f <- holding(Kind.Inline, tags = Ab)
        there <- f.store.putTags(PutObjectTagsRequest(refuse, Bucket, "k", C)).failed
        absent <- f.store.putTags(PutObjectTagsRequest(refuse, Bucket, "absent", C)).failed
        info <- f.head()
      yield
        there shouldBe a[S3Error.AccessDenied]
        absent shouldBe a[S3Error.AccessDenied]
        info.tags shouldBe Ab

  // Raced by what else writes the entry, or requires it

  for kind <- Kind.values do
    atest(s"${kind.name} overwritten while it is tagged: the new object gets the tags"):
      audited: _ =>
        for
          f <- holding(kind, tags = Ab)
          store = f.seamed({ case 1 => f.put(kind, seed = 2, tags = D) })
          _ <- f.setTags(C, through = store)
          info <- f.head()
          count <- f.count()
          queue <- f.queue()
          expected <- f.put(kind, seed = 2, key = "same")
        yield
          store.prepares.get shouldBe 2
          info.etag shouldBe expected.etag
          info.tags shouldBe C
          count shouldBe Option.when(kind == Kind.Tree)(1L)
          queue.size shouldBe (if kind == Kind.Inline then 0 else 1)

    atest(s"${kind.name} tagged while it is overwritten: the new object has its own tags"):
      audited: _ =>
        for
          f <- holding(kind, tags = Ab)
          store = f.seamed()
          _ = store.beforeConfirm = { case 1 => f.setTags(C) }
          info <- f.put(kind, seed = 2, through = store, tags = D)
          now <- f.head()
          count <- f.count()
          queue <- f.queue()
        yield
          store.confirms.get shouldBe 2
          now shouldBe info
          now.tags shouldBe D
          count shouldBe Option.when(kind == Kind.Tree)(1L)
          queue.size shouldBe (if kind == Kind.Inline then 0 else 1)

    atest(s"${kind.name} deleted while it is tagged is NoSuchKey, and stays deleted"):
      audited: _ =>
        for
          f <- holding(kind)
          store = f.seamed({ case 1 => f.delete() })
          err <- f.setTags(C, through = store).failed
          gone <- f.head().failed
          queue <- f.queue()
        yield
          store.prepares.get shouldBe 1
          err shouldBe S3Error.NoSuchKey("k")
          gone shouldBe S3Error.NoSuchKey("k")
          // The tombstone's purge, and the data
          queue.size shouldBe (if kind == Kind.Inline then 1 else 2)

    atest(s"${kind.name} tagged while it is deleted: it is deleted"):
      audited: _ =>
        for
          f <- holding(kind)
          store = f.seamed()
          writes = new AtomicInteger
          _ = store.beforeIndexWrite = () =>
            if writes.incrementAndGet() == 1 then f.setTags(C) else Future.unit
          _ <- f.delete(through = store)
          gone <- f.head().failed
          queue <- f.queue()
        yield
          writes.get shouldBe 2
          gone shouldBe S3Error.NoSuchKey("k")
          queue.size shouldBe (if kind == Kind.Inline then 1 else 2)

    for to <- List(Bucket -> "copy", Other -> "copy") do
      atest(s"${kind.name} copied to ${to._1} while it is tagged, and the other way round: both are made"):
        audited: _ =>
          for
            f <- holding(kind, tags = Ab)
            _ <- f.setTags(C, through = f.seamed({ case 1 => f.copyTo(to) }))
            tagged <- f.head()
            copied <- f.head(to._2, to._1)
            count <- f.count()
            seen = ArrayBuffer.empty[ObjectTags]
            store = f.seamed({ case 1 => f.setTags(D) })
            answered <- f.copyTo(to._1 -> "second", store, info => { seen += info.tags; Right(()) })
            taggedAgain <- f.head()
            second <- f.head("second", to._1)
            countAfter <- f.count()
          yield
            tagged.tags shouldBe C
            copied.tags shouldBe Ab
            count shouldBe Option.when(kind == Kind.Tree)(2L)
            taggedAgain.tags shouldBe D
            // Only a copy that shares its data requires the source's entry; it is then shown the source again
            seen.toList shouldBe (if kind == Kind.Tree then List(C, D) else List(C))
            second.tags shouldBe seen.last
            answered shouldBe second
            countAfter shouldBe Option.when(kind == Kind.Tree)(3L)

  atest("tags and an ACL changed at once, either first, both hold"):
    audited: _ =>
      val before = RetryCounters.snapshot()
      for
        f <- holding(Kind.Tree)
        tagging = f.seamed({ case 1 => f.setAcl(PublicRead) })
        _ <- f.setTags(Ab, through = tagging)
        first <- f.head()
        closing = f.seamed({ case 1 => f.setTags(C) })
        _ <- f.setAcl(CannedAcl.Private, through = closing)
        second <- f.head()
        count <- f.count()
      yield
        (tagging.prepares.get, closing.prepares.get) shouldBe (2, 2)
        (first.tags, first.acl) shouldBe (Ab, ObjectAcl(PublicRead))
        (second.tags, second.acl) shouldBe (C, ObjectAcl())
        count shouldBe Some(1)
        RetryCounters.delta(before, RetryCounters.snapshot()).keys.map(_._1) should contain("object.tags")

  // Unknown outcomes

  atest("a change that committed, its outcome unknown, is recognised"):
    audited: _ =>
      for
        f <- holding(Kind.Tree)
        store = f.seamed()
        _ <- nextCommitReportedUnknown()
        _ <- f.setTags(C, through = store)
        info <- f.head()
        count <- f.count()
      yield
        net.pendingUnknownCommits shouldBe 0
        store.prepares.get shouldBe 1
        info.tags shouldBe C
        count shouldBe Some(1)

  private val unavailable = Left(S3Error.ServiceUnavailable())

  // What happens before the first attempt fails Unknown, never sent: the outcome, the attempts, and the tags then
  // held, if there is an object
  for (what, meanwhile, expected) <- List[(String, Fixture => Future[Any],
      (Either[Throwable, Unit], Int, Option[ObjectTags]))](
      ("unchanged is written", _ => Future.unit, (Right(()), 2, Some(C))),
      ("overwritten by one that is as wanted is success", _.put(Kind.Inline, seed = 2, tags = C),
        (Right(()), 1, Some(C))),
      ("tagged otherwise is ServiceUnavailable, and left", _.setTags(D), (unavailable, 1, Some(D))),
      ("given an ACL is ServiceUnavailable, and left", _.setAcl(PublicRead), (unavailable, 1, Some(Ab))),
      ("overwritten is ServiceUnavailable, and left", _.put(Kind.Inline, seed = 2), (unavailable, 1, Some(Untagged))),
      ("deleted is ServiceUnavailable", _.delete(), (unavailable, 1, None))) do
    atest(s"after an attempt of unknown outcome, an entry $what"):
      audited: _ =>
        for
          f <- holding(Kind.Inline, tags = Ab)
          store = f.seamed({ case 1 => meanwhile(f).flatMap(_ => Future.failed(unknown())) })
          outcome <- f.setTags(C, through = store).map(Right(_)).recover(Left(_))
          now <- f.head().map(info => Some(info.tags)).recover:
            case _: S3Error.NoSuchKey => None
        yield
          (outcome, store.prepares.get, now) shouldBe expected

  // `sent`: whether the attempt under which the bucket is recreated is sent, or fails Unknown
  for (what, owner, sent, expected) <- List[(String, AccountId, Boolean, S3Error => Boolean)](
      ("for the caller is NoSuchBucket", Owner, true, _ == S3Error.NoSuchBucket(Bucket)),
      ("for the caller is NoSuchBucket after an unknown outcome too", Owner, false, _ == S3Error.NoSuchBucket(Bucket)),
      ("for another owner is AccessDenied", Stranger, true, _.isInstanceOf[S3Error.AccessDenied])) do
    atest(s"a bucket recreated under the name $what, and its object is not changed"):
      audited: _ =>
        val ofOwner: Authorize = access => Either.cond(access.owner == Owner, (), S3Error.AccessDenied())
        for
          f <- holding(Kind.Inline)
          store = f.seamed({ case 1 =>
            for
              _ <- f.delete()
              _ <- recreate(f.service, f.gateway, owner)
              _ <- f.put(Kind.Inline, tags = Ab)
              _ <- if sent then Future.unit else Future.failed(unknown())
            yield () })
          err <- store.putTags(PutObjectTagsRequest(ofOwner, Bucket, "k", C)).failed
          info <- f.head()
        yield
          err match
            case err: S3Error => withClue(err)(expected(err) shouldBe true)
            case err => fail(err)
          info.tags shouldBe Ab

  // Other writes

  for kind <- Kind.values do
    atest(s"a PUT of ${kind.name}, its outcome unknown too, has the tags it was sent, never the replaced object's"):
      audited: _ =>
        for
          f <- holding(kind, tags = Ab)
          _ <- nextCommitReportedUnknown(staged = kind == Kind.Tree)
          put <- f.put(kind, seed = 2, tags = C)
          pending = net.pendingUnknownCommits
          tagged <- f.head()
          _ <- nextCommitReportedUnknown(staged = kind == Kind.Tree)
          _ <- f.put(kind, seed = 3)
          untagged <- f.head()
        yield
          (pending, net.pendingUnknownCommits) shouldBe (0, 0)
          put.tags shouldBe C
          tagged shouldBe put
          untagged.tags shouldBe Untagged

  // The library judges the tags of the answer against the right to read the source's
  for kind <- Kind.values do
    atest(s"a copy of ${kind.name} recognised after it was tagged anew answers the tags it copied"):
      audited: _ =>
        for
          f <- holding(kind, tags = Ab)
          store = f.seamed()
          _ = store.beforeRecognition = () => f.setTags(D, "new")
          _ <- nextCommitReportedUnknown()
          copy <- f.copyTo(Bucket -> "new", store)
          now <- f.head("new")
          count <- f.count()
        yield
          net.pendingUnknownCommits shouldBe 0
          store.prepares.get shouldBe 1
          copy.tags shouldBe Ab
          now shouldBe copy.copy(tags = D)
          count shouldBe Option.when(kind == Kind.Tree)(2L)
