package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, RetryCounters}
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets, SettingsFixtures}
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.util.Random

object EntryFixtures:
  val Segment = 8192

  /** How the data of an object is held */
  enum Kind(val name: String, val size: Int):
    case Inline extends Kind("an inline object", 10)
    case OneSegment extends Kind("a one-segment object", 5000)
    case Tree extends Kind("a segmented object", 2 * Segment + 5)

/** For the suites of what changes an index entry's own properties: objects whose ACL and tags are changed, alone and
  * against what else writes the entry
  */
trait EntryFixtures extends SettingsFixtures:
  this: AmoebaS3Suite =>
  import EntryFixtures.*

  protected val Other = "bucket-b"

  protected def bytesOf(kind: Kind, seed: Int): Array[Byte] =
    val b = new Array[Byte](kind.size)
    new Random(seed).nextBytes(b)
    b

  protected case class Fixture(service: Service, gateway: Gateway, buckets: BucketRegistry):
    val store = new SmallTreeStore(gateway, buckets, Segment, 256)

    /** A store whose writes run what `at` gives for the number of an attempt, once it is staged */
    def seamed(at: PartialFunction[Int, Future[Any]] = PartialFunction.empty): Seamed = new Seamed(this, at)

    def put(kind: Kind, acl: ObjectAcl = ObjectAcl(), seed: Int = 1, key: String = "k", through: ObjectStore = store,
            tags: ObjectTags = ObjectTags.Empty): Future[ObjectInfo] =
      val bytes = bytesOf(kind, seed)
      through.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner,
        ObjectMetadata(contentType = Some("text/plain")), acl = acl, tags = tags))

    def setAcl(acl: CannedAcl, key: String = "k", through: ObjectStore = store): Future[Unit] =
      through.putAcl(PutObjectAclRequest(Authorize.Always, Bucket, key, acl)).map(_ => ())

    def setTags(tags: ObjectTags, key: String = "k", through: ObjectStore = store): Future[Unit] =
      through.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, tags)).map(_ => ())

    def copyTo(to: (String, String), through: ObjectStore = store,
               select: ObjectInfo => Either[S3Error, Unit] = _ => Right(())): Future[ObjectInfo] =
      through.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, to._1, to._2, CopySource(Bucket, "k"),
        Stranger, selectSource = select))

    def delete(key: String = "k", through: ObjectStore = store): Future[DeleteResult] =
      through.delete(DeleteObjectRequest(Authorize.Always, Bucket, key))

    def head(key: String = "k", bucket: String = Bucket): Future[ObjectInfo] =
      store.head(HeadObjectRequest(Authorize.Always, bucket, key))

    def held(key: String = "k", bucket: String = Bucket): Future[(IndexValue.ObjectEntry, ObjectRevision)] =
      store.readHeld(bucket, key, always).map(held => (held.entry, held.revision))

    /** The references the root object of `k` counts; `None` without one */
    def count(): Future[Option[Long]] =
      held().flatMap((entry, _) => store.rootOf(entry)).map(_.map(_._2.count))

    /** The cleanups queued, but those of the in-flight entries that writes of trees leave */
    def queue(): Future[List[CleanupEntry]] = queued(gateway).map(_.map(_._2).filterNot(_.entry.isPurgeInFlight))

    /** Writes `bytes` over the value at `k` */
    def rewrite(bytes: Array[Byte]): Future[Unit] =
      for
        now <- store.readHeld(Bucket, "k", always)
        _ <- client.transact: tx =>
          given Transaction = tx
          buckets.indexTree(Bucket, now.record, settled = false).prepareUpdates(List(
            TKVLInsert(IndexEntries.indexKey("k"), Value(bytes), requiredRevision = Some(now.revision))), Nil)
      yield ()

  protected class Seamed(f: Fixture, at: PartialFunction[Int, Future[Any]])
      extends SeamStore(f.gateway, f.buckets, Segment, 256):
    val prepares = new AtomicInteger
    prepared = () => at.applyOrElse(prepares.incrementAndGet(), _ => Future.unit)
    val confirms = new AtomicInteger
    /** Given the number of a write's settled read of the entry it replaces, once the leaf that holds it was read */
    @volatile var beforeConfirm: PartialFunction[Int, Future[Any]] = PartialFunction.empty
    override private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key)
        : Future[Option[ValueState]] =
      beforeConfirm.applyOrElse(confirms.incrementAndGet(), _ => Future.unit)
        .flatMap(_ => super.confirmHeld(name, record, key))

  protected def start(): Future[Fixture] =
    for
      (service, buckets, _) <- setup()
      _ <- buckets.create(Other, Owner)
      gateway <- startGateway(service)
    yield
      Fixture(service, gateway, buckets)

  /** `start`, and an object of `kind` at `k` with `acl` and `tags` */
  protected def holding(kind: Kind, acl: ObjectAcl = ObjectAcl(), tags: ObjectTags = ObjectTags.Empty)
      : Future[Fixture] =
    for
      f <- start()
      _ <- f.put(kind, acl, tags = tags)
    yield f

  /** Reports the next transaction Unknown though it commits, or, if `staged`, the commit of the next segmented PUT:
    * only that transaction requires the Staging key's revision
    */
  protected def nextCommitReportedUnknown(staged: Boolean = false): Future[Unit] =
    def matches(txd: TransactionDescription): Boolean =
      !staged || txd.requirements.exists:
        case update: KeyValueUpdate => update.requirements.exists:
          case KeyValueUpdate.KeyRevision(key, _) => key == RootObjects.StagingKey
          case _ => false
        case _ => false
    waitForTransactionsToComplete().map(_ => net.reportCommitAsUnknown(matches))

/** `ObjectStore.putAcl`, alone and against what else writes the entry */
class ObjectAclsSuite extends AmoebaS3Suite, EntryFixtures:
  import CannedAcl.{AuthenticatedRead, Private, PublicRead}
  import EntryFixtures.Kind

  // Alone

  for kind <- Kind.values do
    atest(s"the ACL of ${kind.name} changes alone, and is not written again if it is so"):
      audited: _ =>
        for
          f <- holding(kind, ObjectAcl(Private, bucketOwnerFullControl = true))
          _ <- f.copyTo(Bucket -> "copy")
          _ <- f.copyTo(Other -> "copy")
          (entry, first) <- f.held()
          info <- f.head()
          count <- f.count()
          copies <- Future.sequence(List(f.held("copy"), f.held("copy", Other)))
          store = f.seamed()
          _ <- f.setAcl(PublicRead, through = store)
          (changed, second) <- f.held()
          changedInfo <- f.head()
          _ <- f.setAcl(PublicRead, through = store)
          (_, third) <- f.held()
          written = store.prepares.get
          _ <- f.setAcl(AuthenticatedRead, through = store)
          last <- f.head()
          countAfter <- f.count()
          copiesAfter <- Future.sequence(List(f.held("copy"), f.held("copy", Other)))
          queue <- f.queue()
        yield
          changed shouldBe entry.copy(acl = codec.CannedAcl.ACL_PUBLIC_READ)
          changedInfo shouldBe info.copy(acl = ObjectAcl(PublicRead, bucketOwnerFullControl = true))
          second should not be first
          third shouldBe second
          written shouldBe 1
          last shouldBe info.copy(acl = ObjectAcl(AuthenticatedRead, bucketOwnerFullControl = true))
          count shouldBe Option.when(kind == Kind.Tree)(3L)
          countAfter shouldBe count
          copiesAfter shouldBe copies
          queue shouldBe empty

  atest("a missing or deleted object, a missing bucket and one being deleted fail it, and write nothing"):
    audited: _ =>
      for
        f <- holding(Kind.Inline)
        _ <- f.delete()
        _ <- f.put(Kind.Inline, key = "kept")
        store = f.seamed()
        deleted <- f.setAcl(PublicRead, through = store).failed
        absent <- f.setAcl(PublicRead, "absent", store).failed
        noBucket <- store.putAcl(PutObjectAclRequest(Authorize.Always, "missing", "k", PublicRead)).failed
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        (_, revision) <- f.buckets.readState(record)
        _ <- client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit
        deleting <- f.setAcl(PublicRead, "kept", store).failed
        kept <- f.head("kept")
      yield
        deleted shouldBe S3Error.NoSuchKey("k")
        absent shouldBe S3Error.NoSuchKey("absent")
        noBucket shouldBe S3Error.NoSuchBucket("missing")
        deleting shouldBe S3Error.OperationAborted()
        kept.acl shouldBe ObjectAcl()
        store.prepares.get shouldBe 0

  atest("a caller refused learns nothing of the object, and changes nothing"):
    audited: _ =>
      val refuse: Authorize = _ => Left(S3Error.AccessDenied())
      for
        f <- holding(Kind.Inline)
        there <- f.store.putAcl(PutObjectAclRequest(refuse, Bucket, "k", PublicRead)).failed
        absent <- f.store.putAcl(PutObjectAclRequest(refuse, Bucket, "absent", PublicRead)).failed
        info <- f.head()
      yield
        there shouldBe a[S3Error.AccessDenied]
        absent shouldBe a[S3Error.AccessDenied]
        info.acl shouldBe ObjectAcl()

  atest("a damaged entry fails it and stays; an ACL that is not known is private, and is written over"):
    for
      f <- holding(Kind.Inline)
      (entry, _) <- f.held()
      _ <- f.rewrite(IndexValue().withEntry(entry.copy(acl = codec.CannedAcl.Unrecognized(9))).toByteArray)
      unknownAcl <- f.head()
      _ <- f.setAcl(Private)
      (closed, _) <- f.held()
      _ <- f.rewrite(Array[Byte](-1, -1, -1))
      err <- f.setAcl(PublicRead).failed
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      left <- f.buckets.indexTree(Bucket, record).get(IndexEntries.indexKey("k"))
    yield
      unknownAcl.acl shouldBe ObjectAcl()
      closed shouldBe entry
      err shouldBe an[IllegalStateException]
      left.get.value.bytes shouldBe Array[Byte](-1, -1, -1)

  atest("an entry holding a checksum that cannot be read fails it, whether or not it has the ACL, and stays"):
    for
      f <- holding(Kind.Inline)
      (entry, _) <- f.held()
      damaged = entry.copy(checksum = Some(codec.Checksum(algorithm = "none")))
      _ <- f.rewrite(IndexValue().withEntry(damaged).toByteArray)
      (_, revision) <- f.held()
      store = f.seamed()
      head <- f.head().failed
      changing <- f.setAcl(PublicRead, through = store).failed
      same <- f.setAcl(Private, through = store).failed
      (left, leftRevision) <- f.held()
    yield
      head shouldBe an[IllegalStateException]
      changing shouldBe an[IllegalStateException]
      same shouldBe an[IllegalStateException]
      store.prepares.get shouldBe 0
      left shouldBe damaged
      leftRevision shouldBe revision

  // Raced by what else writes the entry, or requires it

  for kind <- Kind.values do
    atest(s"${kind.name} overwritten while its ACL is changed: the new object gets the ACL"):
      audited: _ =>
        for
          f <- holding(kind)
          // Once between the read of the entry and that of its leaf, and once when the next attempt is staged
          store = f.seamed({ case 2 => f.put(kind, seed = 2) })
          writes = new AtomicInteger
          _ = store.beforeIndexWrite = () =>
            if writes.incrementAndGet() == 1 then
              // Applied, so that the leaf is read with the new object
              f.put(kind, seed = 3).flatMap(_ => waitForTransactionsToComplete())
            else
              Future.unit
          _ <- f.setAcl(PublicRead, through = store)
          info <- f.head()
          count <- f.count()
          queue <- f.queue()
          expected <- f.put(kind, seed = 2, key = "same")
        yield
          writes.get shouldBe 3
          store.prepares.get shouldBe 3
          info.etag shouldBe expected.etag
          info.acl shouldBe ObjectAcl(PublicRead)
          count shouldBe Option.when(kind == Kind.Tree)(1L)
          // The two objects replaced, once each
          queue.size shouldBe (if kind == Kind.Inline then 0 else 2)

    atest(s"the ACL of ${kind.name} changed while it is overwritten: the new object has its own"):
      audited: _ =>
        for
          f <- holding(kind)
          // Once more when the next attempt is staged, for which a tree's commit has no seam
          store = f.seamed({ case 1 => f.setAcl(AuthenticatedRead) })
          _ = store.beforeConfirm = { case 1 => f.setAcl(PublicRead) }
          info <- f.put(kind, seed = 2, through = store)
          now <- f.head()
          count <- f.count()
          queue <- f.queue()
        yield
          store.confirms.get shouldBe (if kind == Kind.Tree then 2 else 3)
          store.prepares.get shouldBe (if kind == Kind.Tree then 0 else 2)
          now shouldBe info
          now.acl shouldBe ObjectAcl()
          count shouldBe Option.when(kind == Kind.Tree)(1L)
          queue.size shouldBe (if kind == Kind.Inline then 0 else 1)

    atest(s"${kind.name} deleted while its ACL is changed is NoSuchKey, and stays deleted"):
      audited: _ =>
        for
          f <- holding(kind)
          store = f.seamed({ case 1 => f.delete() })
          err <- f.setAcl(PublicRead, through = store).failed
          gone <- f.head().failed
          queue <- f.queue()
        yield
          store.prepares.get shouldBe 1
          err shouldBe S3Error.NoSuchKey("k")
          gone shouldBe S3Error.NoSuchKey("k")
          // The tombstone's purge, and the data
          queue.size shouldBe (if kind == Kind.Inline then 1 else 2)

    atest(s"the ACL of ${kind.name} changed while it is deleted: it is deleted"):
      audited: _ =>
        for
          f <- holding(kind)
          store = f.seamed()
          writes = new AtomicInteger
          _ = store.beforeIndexWrite = () =>
            if writes.incrementAndGet() == 1 then f.setAcl(PublicRead) else Future.unit
          _ <- f.delete(through = store)
          gone <- f.head().failed
          queue <- f.queue()
        yield
          writes.get shouldBe 2
          gone shouldBe S3Error.NoSuchKey("k")
          queue.size shouldBe (if kind == Kind.Inline then 1 else 2)

    for to <- List(Bucket -> "copy", Other -> "copy") do
      atest(s"${kind.name} copied to ${to._1} while its ACL is changed, and the other way round: both are made"):
        audited: _ =>
          for
            f <- holding(kind)
            _ <- f.setAcl(PublicRead, through = f.seamed({ case 1 => f.copyTo(to) }))
            changed <- f.head()
            copied <- f.head(to._2, to._1)
            count <- f.count()
            seen = ArrayBuffer.empty[CannedAcl]
            store = f.seamed({ case 1 => f.setAcl(AuthenticatedRead) })
            _ <- f.copyTo(to._1 -> "second", store, info => { seen += info.acl.canned; Right(()) })
            changedAgain <- f.head()
            second <- f.head("second", to._1)
            countAfter <- f.count()
          yield
            changed.acl shouldBe ObjectAcl(PublicRead)
            copied.acl shouldBe ObjectAcl()
            count shouldBe Option.when(kind == Kind.Tree)(2L)
            changedAgain.acl shouldBe ObjectAcl(AuthenticatedRead)
            second.acl shouldBe ObjectAcl()
            countAfter shouldBe Option.when(kind == Kind.Tree)(3L)
            // Only a copy that shares its data requires the source's entry; it is then shown the source again
            seen.toList shouldBe (if kind == Kind.Tree then List(PublicRead, AuthenticatedRead) else List(PublicRead))

  atest("a shared object made private before its copy commits is not copied for who may read it by its ACL alone"):
    audited: _ =>
      def select(info: ObjectInfo) = Either.cond(info.acl.canned != Private, (), S3Error.AccessDenied())
      for
        f <- holding(Kind.Tree, ObjectAcl(PublicRead))
        store = f.seamed({ case 1 => f.setAcl(Private) })
        err <- f.copyTo(Other -> "copy", store, select).failed
        absent <- f.head("copy", Other).failed
        count <- f.count()
      yield
        err shouldBe a[S3Error.AccessDenied]
        absent shouldBe S3Error.NoSuchKey("copy")
        count shouldBe Some(1)

  atest("changes, copies and an overwrite of one object at once all take effect, and the count is right"):
    audited: _ =>
      val before = RetryCounters.snapshot()
      for
        f <- holding(Kind.Tree)
        root <- f.held().map((entry, _) => IndexEntries.rootObject(entry).get)
        _ <- Future.sequence(List(f.setAcl(PublicRead), f.copyTo(Other -> "one"), f.setAcl(AuthenticatedRead),
          f.copyTo(Bucket -> "two"), f.setAcl(PublicRead)))
        shared <- f.count()
        _ <- Future.sequence(List(f.setAcl(PublicRead), f.put(Kind.Tree, seed = 2), f.setAcl(PublicRead)))
        count <- f.count()
        kept <- RootObjects.read(client, root, client.settledReader).map(_.count)
        queue <- f.queue()
      yield
        shared shouldBe Some(3)
        count shouldBe Some(1)
        // The copies' two references, and the replaced entry's, now its FreeObject's
        kept shouldBe 3
        queue.count(_.entry.isFreeObject) shouldBe 1
        RetryCounters.delta(before, RetryCounters.snapshot()).keys.map(_._1) should contain("object.acl")

  // Unknown outcomes

  atest("a change that committed, its outcome unknown, is recognised"):
    audited: _ =>
      for
        f <- holding(Kind.Tree)
        store = f.seamed()
        _ <- nextCommitReportedUnknown()
        _ <- f.setAcl(PublicRead, through = store)
        info <- f.head()
        count <- f.count()
      yield
        net.pendingUnknownCommits shouldBe 0
        store.prepares.get shouldBe 1
        info.acl shouldBe ObjectAcl(PublicRead)
        count shouldBe Some(1)

  private val unavailable = Left(S3Error.ServiceUnavailable())

  // What happens before the first attempt fails Unknown, never sent: the outcome, the attempts, and the ACL then held,
  // if there is an object
  for (what, meanwhile, expected) <- List[(String, Fixture => Future[Any],
      (Either[Throwable, Unit], Int, Option[CannedAcl]))](
      ("unchanged is written", _ => Future.unit, (Right(()), 2, Some(PublicRead))),
      ("overwritten by one that is as wanted is success", _.put(Kind.Inline, ObjectAcl(PublicRead), seed = 2),
        (Right(()), 1, Some(PublicRead))),
      ("given another ACL is ServiceUnavailable, and left", _.setAcl(AuthenticatedRead),
        (unavailable, 1, Some(AuthenticatedRead))),
      ("overwritten is ServiceUnavailable, and left", _.put(Kind.Inline, seed = 2), (unavailable, 1, Some(Private))),
      ("deleted is ServiceUnavailable", _.delete(), (unavailable, 1, None))) do
    atest(s"after an attempt of unknown outcome, an entry $what"):
      audited: _ =>
        for
          f <- holding(Kind.Inline)
          store = f.seamed({ case 1 => meanwhile(f).flatMap(_ => Future.failed(unknown())) })
          outcome <- f.setAcl(PublicRead, through = store).map(Right(_)).recover(Left(_))
          now <- f.head().map(info => Some(info.acl.canned)).recover:
            case _: S3Error.NoSuchKey => None
        yield
          (outcome, store.prepares.get, now) shouldBe expected

  // `sent`: whether the attempt under which the bucket is recreated is sent, or fails Unknown
  for (what, owner, sent, expected) <- List[(String, AccountId, Boolean, S3Error => Boolean)](
      ("for the caller is NoSuchBucket", Owner, true, _ == S3Error.NoSuchBucket(Bucket)),
      ("for another owner is AccessDenied", Stranger, true, _.isInstanceOf[S3Error.AccessDenied]),
      ("for another owner is ServiceUnavailable after an unknown outcome", Stranger, false,
        _ == S3Error.ServiceUnavailable())) do
    atest(s"a bucket recreated under the name $what, and is not changed"):
      audited: _ =>
        val ofOwner: Authorize = access => Either.cond(access.owner == Owner, (), S3Error.AccessDenied())
        for
          f <- holding(Kind.Inline)
          store = f.seamed({ case 1 =>
            for
              _ <- f.delete()
              _ <- recreate(f.service, f.gateway, owner)
              _ <- f.put(Kind.Inline)
              _ <- if sent then Future.unit else Future.failed(unknown())
            yield () })
          err <- store.putAcl(PutObjectAclRequest(ofOwner, Bucket, "k", PublicRead)).failed
          info <- f.head()
        yield
          err match
            case err: S3Error => withClue(err)(expected(err) shouldBe true)
            case err => fail(err)
          info.acl shouldBe ObjectAcl()

  atest("a PUT and a copy that committed, their outcomes unknown, are recognised though the ACL was changed since"):
    audited: _ =>
      for
        f <- holding(Kind.Tree)
        store = f.seamed()
        _ = store.beforeRecognition = () => f.setAcl(PublicRead, "new")
        _ <- nextCommitReportedUnknown()
        put <- f.put(Kind.OneSegment, key = "new", through = store)
        _ <- f.delete("new")
        _ <- nextCommitReportedUnknown()
        copy <- f.copyTo(Bucket -> "new", store)
        now <- f.head("new")
        count <- f.count()
      yield
        store.prepares.get shouldBe 2
        put.acl shouldBe ObjectAcl(PublicRead)
        copy shouldBe now
        now.acl shouldBe ObjectAcl(PublicRead)
        count shouldBe Some(2)

  atest("a delete of unknown outcome that did not commit deletes the object though its ACL was changed since"):
    audited: _ =>
      for
        f <- holding(Kind.OneSegment)
        info <- f.head()
        store = f.seamed()
        writes = new AtomicInteger
        _ = store.beforeIndexWrite = () =>
          if writes.incrementAndGet() % 2 == 1 then
            f.setAcl(PublicRead).flatMap(_ => Future.failed(unknown()))
          else
            Future.unit
        _ <- f.delete(through = store)
        gone <- f.head().failed
        _ <- f.put(Kind.OneSegment)
        _ <- store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k",
          condition = Some(DeleteCondition(etag = Some(info.etag)))))
        goneAgain <- f.head().failed
      yield
        writes.get shouldBe 4
        gone shouldBe S3Error.NoSuchKey("k")
        goneAgain shouldBe S3Error.NoSuchKey("k")
