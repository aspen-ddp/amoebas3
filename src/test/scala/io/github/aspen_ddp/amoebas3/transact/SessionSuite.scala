package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketPublicAccess, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleRules
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown,
  TransactionSizeLimitExceeded}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

/** The transactions that a session makes itself, with their reruns, and its reads */
class SessionSuite extends TransactFixtures:

  override def testTimeout: FiniteDuration = 3.minutes

  private val Bytes = bytesOf(5000, 1)
  private val Newer = bytesOf(5000, 2)
  private val Mib8 = 8 << 20

  // -- run --

  prepares("run commits its changes"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      results <- s.owner.run(Move(Bucket -> "k", OtherBucket -> "k"), Put(Bucket, "a", Newer))
      moved <- s.bytesAt(OtherBucket, "k")
      gone <- s.head(Bucket, "k").failed
      put <- s.head(Bucket, "a")
    yield
      results.head shouldBe a [ChangeResult.Moved]
      results.last shouldBe ChangeResult.Written(put)
      moved shouldBe Bytes.toSeq
      gone shouldBe a [S3Error.NoSuchKey]

  prepares("run of changes that come to nothing succeeds"): s =>
    for
      // In buckets without a node, and with one
      _ <- s.owner.run(Delete(Bucket, "none"), Require(OtherBucket, "none", Requirement.Absent))
      _ <- s.httpPut(Bucket, "k", Bytes)
      deleted <- s.owner.run(Delete(Bucket, "none"))
      found <- s.owner.run(Require(Bucket, "k", Requirement.Exists))
      _ <- refused(0, "PreconditionFailed")(s.owner.run(Require(Bucket, "k", Requirement.Absent)))
      none <- s.owner.run().failed
      stored <- s.stored(Bucket)
    yield
      deleted shouldBe Vector(ChangeResult.Deleted(DeleteResult()))
      found.head shouldBe a [ChangeResult.Found]
      none shouldBe a [S3Error.InvalidRequest]
      stored.size shouldBe 1

  prepares("run makes the changes it was given, whatever becomes of the caller's array"): s =>
    val changes = Array[Change](Put(Bucket, "k", Bytes))
    // Scala passes an array as it is, not a copy
    val done = s.owner.run(changes*)
    changes(0) = Put(Bucket, "other", Newer)
    for
      _ <- done
      keys <- s.stored(Bucket).map(_.size)
      read <- s.bytesAt(Bucket, "k")
      other <- s.head(Bucket, "other").failed
    yield
      keys shouldBe 1
      read shouldBe Bytes.toSeq
      other shouldBe a [S3Error.NoSuchKey]

  prepares("and makes the same ones when it runs again"): s =>
    val changes = Array[Change](Put(Bucket, "k", Bytes))
    @volatile var conflicts = 0
    s.store.beforeIndexWrite = _ =>
      s.store.beforeIndexWrite = _ => Future.unit
      conflicts += 1
      changes(0) = Put(Bucket, "other", Newer)
      s.httpPut(Bucket, "k", Newer)
    for
      _ <- s.owner.run(changes*)
      read <- s.bytesAt(Bucket, "k")
      other <- s.head(Bucket, "other").failed
    yield
      conflicts shouldBe 1
      read shouldBe Bytes.toSeq
      other shouldBe a [S3Error.NoSuchKey]

  // -- transact --

  /** `transact` by `s3` of the application's change and what `change` adds in the run of the number it is given, from
    * 1, with how often it ran
    */
  private def counted[T](s: Setup, s3: S3Session)(change: Int => Transaction ?=> Future[T]): Future[(Int, Future[T])] =
    val runs = new AtomicInteger
    val done = s3.transact: tx =>
      given Transaction = tx
      val run = runs.incrementAndGet()
      s.changeOwn().flatMap(_ => change(run))
    done.transform(_ => scala.util.Success((runs.get, done)))

  prepares("transact runs again after a conflict"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      // Found by the commit
      (atCommit, done) <- counted(s, s.owner): run =>
        for
          results <- s.owner.prepare(Put(Bucket, "k", Newer))
          _ <- if run == 1 then s.httpPut(Bucket, "k", Bytes) else Future.unit
        yield
          results
      results <- done
      head <- s.head(Bucket, "k")
      once <- s.owned
      // Found by prepare
      _ = s.store.beforeIndexWrite = _ =>
        s.store.beforeIndexWrite = _ => Future.unit
        s.httpPut(Bucket, "new", Bytes)
      (inPrepare, again) <- counted(s, s.owner)(_ => s.owner.prepare(Put(Bucket, "new", Newer)))
      _ <- again
      read <- s.bytesAt(Bucket, "new")
      twice <- s.owned
      // As the block fails with it
      (wrapped, third) <- counted(s, s.owner): run =>
        if run == 1 then Future.failed(new Exception("wrapped", new S3Conflict(failure()))) else Future.unit
      _ <- third
      thrice <- s.owned
    yield
      (atCommit, once) shouldBe (2, 1)
      results shouldBe Vector(ChangeResult.Written(head))
      (inPrepare, twice) shouldBe (2, 2)
      read shouldBe Newer.toSeq
      (wrapped, thrice) shouldBe (2, 3)

  prepares("transact runs again if guards contradict each other only as they are put together"): s =>
    val key = Key("k")
    for
      allocator <- s.gateway.service.indexAllocator
      pointer <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an object that nothing else names")
        allocator.allocateKeyValueObject(Map.empty)
      _ <- waitForTransactionsToComplete()
      (runs, done) <- counted(s, s.owner): run =>
        val tx = summon[Transaction]
        tx.guardKeys(pointer, None, List(
          if run == 1 then SharedKeyGuard.Item.Present(key, tx.revision) else SharedKeyGuard.Item.Absent(key)))
        tx.update(pointer, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))
        Future.unit
      _ <- done
      owned <- s.owned
    yield
      (runs, owned) shouldBe (2, 1)

  prepares("and after nothing else"): s =>
    val own = failure()
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      (refusals, refusal) <- counted(s, s.owner)(_ => s.owner.prepare(Delete(Bucket, "k", Some("none"))))
      _ <- refused(0, "InvalidArgument")(refusal)
      (failures, failed) <- counted(s, s.owner)(_ => s.owner.prepare(Delete(Bucket, "k")).map(_ => throw own))
      ownFailure <- failed.failed
      (throws, thrown) <- counted(s, s.owner)(_ => throw own)
      thrownFailure <- thrown.failed
      nothing <- s.owned
      _ = net.reportCommitAsUnknown(writes("k"))
      (unknowns, uncertain) <- counted(s, s.owner)(_ => s.owner.prepare(Put(Bucket, "k", Newer)))
      unknown <- uncertain.failed
      _ <- waitForTransactionsToComplete()
      once <- s.owned
      read <- s.bytesAt(Bucket, "k")
    yield
      (refusals, failures, throws, unknowns) shouldBe (1, 1, 1, 1)
      ownFailure shouldBe own
      thrownFailure shouldBe own
      nothing shouldBe 0
      unknown shouldBe a [TransactionOutcomeUnknown]
      once shouldBe 1
      read shouldBe Newer.toSeq

  prepares("nor after a conflict that a block fails with once its transaction was committed"): s =>
    val conflict = new S3Conflict(failure())
    for
      (runs, done) <- counted(s, s.owner)(_ => summon[Transaction].commit().map(_ => throw conflict))
      failed <- done.failed
      owned <- s.owned
    yield
      (runs, owned) shouldBe (1, 1)
      failed shouldBe conflict

  prepares("a run of a block whose access key was disabled meanwhile is refused"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      (runs, done) <- counted(s, s.owner): run =>
        for
          _ <- s.owner.prepare(Put(Bucket, "k", Newer))
          _ <- if run > 1 then Future.unit else
            for
              _ <- s.httpPut(Bucket, "k", Bytes)
              _ <- new AccessKeys(s.gateway.service).setEnabled(s.keyIds(Owner), enabled = false)
              _ = s.ticks.addAndGet(s.gateway.config.credentialCacheTtl.toNanos + 1)
            yield ()
        yield ()
      failed <- done.failed
      owned <- s.owned
    yield
      (runs, owned) shouldBe (2, 0)
      failed shouldBe a [S3Error.InvalidAccessKeyId]

  prepares("it gives up after 10 s"): s =>
    val s3 = s.session(Owner, s.seams(), limit = 300.millis)
    val conflicts = new ConcurrentLinkedQueue[S3Conflict]
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      (commits, aborted) <- counted(s, s3): _ =>
        s3.prepare(Put(Bucket, "k", Newer)).flatMap(_ => s.httpPut(Bucket, "k", Bytes))
      last <- aborted.failed
      (runs, conflicted) <- counted(s, s3): _ =>
        conflicts.add(new S3Conflict(failure()))
        Future.failed(conflicts.asScala.last)
      conflict <- conflicted.failed
      owned <- s.owned
    yield
      commits should be > 1
      last shouldBe a [TransactionAborted]
      runs should be > 1
      conflicts.size shouldBe runs
      conflict shouldBe conflicts.asScala.last
      owned shouldBe 0

  prepares("over Aspen's limit nothing is stored"): s =>
    val store = new NotingStore(s.gateway, s.buckets):
      override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Mib8)
    val s3 = s.through(new Combined(s.gateway, s.buckets, store))
    val bytes = new Array[Byte](Mib8)
    for
      before <- s.everything
      (runs, done) <- counted(s, s3)(_ => s3.prepare(Vector.tabulate(5)(i => Put(Bucket, s"k$i", bytes))*))
      failed <- done.failed
      after <- s.everything
      _ = s.store.segments.addAll(store.segments)
    yield
      runs shouldBe 1
      failed shouldBe a [TransactionSizeLimitExceeded]
      after shouldBe before
      store.segments.size shouldBe 5

  // -- Reads --

  private def code(read: Future[Any]): Future[String] = read.failed.map:
    case err: S3Error => err.code
    case other => fail(s"no S3 error: $other", other)

  private def readAll(data: ObjectData): Future[Seq[Byte]] = ByteStream.readAll(data.body, 1L << 24).map(_.toSeq)

  /** The codes that every kind of read by `account` fails with */
  private def codes(s: Setup, account: AccountId, key: String, id: Option[String] = None): Future[Vector[String]] =
    val s3 = s.as(account)
    each(List(() => s3.get(Bucket, key, id), () => s3.head(Bucket, key, id)))(read => code(read()))

  prepares("a read is refused as over HTTP, and a missing key told only to who may list"): s =>
    for
      _ <- s.f.turn(Enabled)
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.httpPut(Bucket, "marked", Bytes)
      marker <- s.f.remove("marked")
      stranger <- each(List("k", "none", "marked"))(codes(s, Stranger, _))
      writer <- each(List("k", "none", "marked"))(codes(s, Writer, _))
      reader <- each(List("none", "marked"))(codes(s, Reader, _))
      version = Some("0" * 32)
      versions <- each(List(Stranger, Writer, Reader))(codes(s, _, "k", version))
      markers <- each(List(Stranger, Writer, Reader))(codes(s, _, "marked", marker.versionId))
      malformed <- codes(s, Reader, "k", Some("none"))
      empty <- codes(s, Reader, "")
      long <- codes(s, Reader, "k" * 1025)
      lists <- each(List(Stranger, Writer))(account => code(s.as(account).list(Bucket)))
      versionLists <- each(List(Stranger, Writer))(account => code(s.as(account).listVersions(Bucket)))
      bucket <- each(List(() => s.owner.head("missing", "k"), () => s.owner.list("missing")))(read => code(read()))
      _ <- s.as(Reader).head(Bucket, "k")
    yield
      (stranger ++ writer).flatten.toSet shouldBe Set("AccessDenied")
      reader.flatten.toSet shouldBe Set("NoSuchKey")
      versions.map(_.toSet) shouldBe Vector(Set("AccessDenied"), Set("AccessDenied"), Set("NoSuchVersion"))
      markers.map(_.toSet) shouldBe Vector(Set("AccessDenied"), Set("AccessDenied"), Set("MethodNotAllowed"))
      malformed.toSet shouldBe Set("InvalidArgument")
      empty.toSet shouldBe Set("InvalidArgument")
      long.toSet shouldBe Set("KeyTooLongError")
      (lists ++ versionLists).toSet shouldBe Set("AccessDenied")
      bucket.toSet shouldBe Set("NoSuchBucket")

  prepares("tags and lock are shown only with the rights to them, and the owner as the bucket shows it"): s =>
    val access = new BucketPublicAccess(s.gateway.service, s.buckets, new BucketSettings(s.gateway.service, s.buckets))
    val tags = ObjectTags.stored(Vector("a" -> "1"))
    val lock = ObjectLock(hold = Some(LegalHold.On))
    def seen(account: AccountId, key: String = "open"): Future[(ObjectInfo, ObjectInfo)] =
      for
        head <- s.as(account).head(Bucket, key)
        data <- s.as(account).get(Bucket, key)
        read <- readAll(data)
      yield
        read shouldBe Bytes.toSeq
        (head, data.info)
    for
      _ <- s.f.turn(Enabled)
      _ <- s.f.turnLocksOn()
      _ <- s.as(Writer).run(Put(Bucket, "closed", Bytes))
      enforced <- seen(Owner, "closed")
      _ <- access.setOwnership(Bucket, new AccessCheck(Authorize.Always), Some(ObjectOwnership.ObjectWriter))
      _ <- access.setBlock(Bucket, new AccessCheck(Authorize.Always), None)
      public = Some(ObjectAcl(CannedAcl.PublicRead))
      _ <- s.owner.run(Put(Bucket, "open", Bytes, tags = tags, lock = lock, acl = public))
      owner <- seen(Owner)
      reader <- seen(Reader)
      stranger <- seen(Stranger)
      written <- seen(Owner, "closed")
      denied <- codes(s, Stranger, "closed")
      listed <- s.as(Reader).list(Bucket)
      versions <- s.as(Reader).listVersions(Bucket)
      // The check of the bucket passes these, as the object's ACL might allow them: what is missing must be hidden
      _ <- s.httpPut(Bucket, "marked", Bytes)
      marker <- s.f.remove("marked")
      hidden <- each(List("none" -> None, "marked" -> None, "marked" -> marker.versionId, "open" -> Some("0" * 32))):
        (key, id) => codes(s, Stranger, key, id)
      _ <- s.store.putLegalHold(PutObjectLegalHoldRequest(Authorize.Always, Bucket, "open", LegalHold.Off))
    yield
      for (head, got) <- List(owner, reader) do
        got shouldBe head
        (head.tags, head.lock, head.acl) shouldBe (tags, lock, ObjectAcl())
      stranger._1 shouldBe stranger._2
      stranger._1 shouldBe owner._1.copy(tags = ObjectTags.Empty, lock = ObjectLock.None)
      enforced._1.owner shouldBe Owner
      written._1.owner shouldBe Writer
      (denied +: hidden).flatten.toSet shouldBe Set("AccessDenied")
      val shown = listed.objects ++ versions.versions.collect { case ListedVersion.Object(info, _) => info }
      shown.map(info => (info.key, info.owner)).distinct shouldBe Vector("closed" -> Writer, "open" -> Owner)
      shown.foreach(info => (info.tags, info.lock, info.acl) shouldBe (ObjectTags.Empty, ObjectLock.None, ObjectAcl()))

  prepares("a range is served, and cut short at the end"): s =>
    each(Sizes): (form, size) =>
      val bytes = bytesOf(size, 3).toSeq
      def ranged(first: Long, last: Long): Future[(Option[ByteRange], Seq[Byte])] =
        s.owner.get(Bucket, form, range = Some(ByteRange(first, last))).flatMap: data =>
          readAll(data).map(data.range -> _)
      for
        _ <- s.httpPut(Bucket, form, bytes.toArray)
        inside <- ranged(2, size - 2)
        over <- ranged(size - 3, size + 100)
        wrong <- each(List(size -> size, -1 -> 1, 2 -> 1))((first, last) => code(ranged(first, last)))
      yield
        inside shouldBe (Some(ByteRange(2, size - 2)), bytes.slice(2, size - 1))
        over shouldBe (Some(ByteRange(size - 3, size - 1)), bytes.drop(size - 3))
        wrong.toSet shouldBe Set("InvalidRange")

  prepares("a version is read by its id, and answers say when an object expires"): s =>
    val rules = LifecycleConfiguration(Vector(LifecycleRule("one", enabled = true, LifecycleFilter(),
      Some(LifecycleExpiration.Days(1)))))
    val lifecycle = new LifecycleRules(s.gateway.service, s.buckets, new BucketSettings(s.gateway.service, s.buckets))
    for
      _ <- s.f.turn(Enabled)
      a <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.httpPut(Bucket, "k", Newer)
      _ <- lifecycle.set(Bucket, new AccessCheck(Authorize.Always), Some(rules))
      old <- s.as(Reader).get(Bucket, "k", a.versionId)
      bytes <- readAll(old)
      head <- s.as(Reader).head(Bucket, "k", a.versionId)
      current <- s.as(Reader).head(Bucket, "k")
      http <- s.head(Bucket, "k")
    yield
      bytes shouldBe Bytes.toSeq
      head.versionId shouldBe a.versionId
      current.expiration should not be empty
      current.expiration shouldBe http.expiration

  prepares("listings go page by page, a page of up to 1000 items"): s =>
    @volatile var asked = List.empty[Int]
    val backend = new AspenBackend(s.gateway, s.buckets, s.store):
      override def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] =
        asked = request.maxKeys :: asked
        super.listObjects(request)
      override def listObjectVersions(request: ListObjectVersionsRequest): Future[ListObjectVersionsResult] =
        asked = request.maxKeys :: asked
        super.listObjectVersions(request)
    val s3 = new S3Session(s.process.credentials, s.keyIds(Reader), s.seams(), backend, new Reruns(client))
    for
      _ <- s.f.turn(Enabled)
      _ <- each(List("a", "b/1", "b/2", "c"))(s.httpPut(Bucket, _, Bytes))
      marker <- s.f.remove("a")
      _ <- s3.list(Bucket, maxKeys = 1001)
      _ <- s3.listVersions(Bucket, maxKeys = Int.MaxValue)
      negative <- code(s3.list(Bucket, maxKeys = -1))
      negativeVersions <- code(s3.listVersions(Bucket, maxKeys = -1))
      sizes = asked
      none <- s3.list(Bucket, maxKeys = 0)
      first <- s3.list(Bucket, delimiter = Some("/"), maxKeys = 1)
      rest <- s3.list(Bucket, delimiter = Some("/"), after = first.nextAfter)
      inside <- s3.list(Bucket, prefix = "b/", delimiter = Some(""), after = Some(""))
      versions <- s3.listVersions(Bucket, maxKeys = 1)
      later <- s3.listVersions(Bucket, afterKey = versions.nextAfterKey, afterVersionId = versions.nextAfterVersionId,
        delimiter = Some("/"))
      keyless <- code(s3.listVersions(Bucket, afterVersionId = marker.versionId))
    yield
      sizes shouldBe List(1000, 1000)
      List(negative, negativeVersions, keyless).toSet shouldBe Set("InvalidArgument")
      (none.objects, none.truncated) shouldBe (Vector.empty, false)
      (first.objects, first.commonPrefixes, first.truncated) shouldBe (Vector.empty, Vector("b/"), true)
      (rest.objects.map(_.key), rest.commonPrefixes, rest.truncated) shouldBe (Vector("c"), Vector.empty, false)
      inside.objects.map(_.key) shouldBe Vector("b/1", "b/2")
      versions.versions.map:
        case m: ListedVersion.Marker => (m.key, Some(m.versionId), m.owner)
        case other => other
      .shouldBe(Vector(("a", marker.versionId, Owner)))
      later.versions.collect { case ListedVersion.Object(info, _) => info.key } shouldBe Vector("a", "c")
      later.commonPrefixes shouldBe Vector("b/")

  prepares("a read by a key that is unknown or was disabled is InvalidAccessKeyId"): s =>
    val unknown = s.process.as("AKIANONE")
    def reads(s3: S3Session): Future[Vector[String]] =
      each(List(() => s3.get(Bucket, "k"), () => s3.head(Bucket, "k"), () => s3.list(Bucket),
        () => s3.listVersions(Bucket)))(read => code(read()))
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      none <- reads(unknown)
      _ <- s.owner.head(Bucket, "k")
      _ <- new AccessKeys(s.gateway.service).setEnabled(s.keyIds(Owner), enabled = false)
      _ = s.ticks.addAndGet(s.gateway.config.credentialCacheTtl.toNanos + 1)
      disabled <- reads(s.owner)
    yield
      (none ++ disabled).toSet shouldBe Set("InvalidAccessKeyId")
