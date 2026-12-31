package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketPublicAccess, BucketSettings, Buckets,
  BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.objects.VersionFixtures
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction, UnpinnedTransaction}

import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

/** `S3Session.prepare`: S3 changes in a transaction of the application's */
class PrepareSuite extends TransactFixtures:

  override def testTimeout: FiniteDuration = 3.minutes

  private val Bytes = bytesOf(5000, 1)

  private def md5(bytes: Array[Byte]): String =
    MessageDigest.getInstance("MD5").digest(bytes).map(b => f"$b%02x").mkString

  private def infoOf(result: ChangeResult): ObjectInfo = result match
    case ChangeResult.Written(info) => info
    case other => fail(s"$other")

  /** The errors that the combining step logs during `f` */
  private def errorsOf[A](f: => Future[A]): Future[(A, List[String])] =
    val lines = new ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.transact.Combined", handler)(f)
      .map((_, lines.asScala.toList))

  // -- What commits --

  prepares("puts, deletes and the application's change commit together"): s =>
    val contents = List(0, 4096, 4097, 8192).map(size => bytesOf(size, size))
    val puts = contents.zipWithIndex.map((bytes, i) => (if i % 2 == 0 then Bucket else OtherBucket, s"k$i", bytes))
    for
      _ <- s.httpPut(Bucket, "gone", Bytes)
      results <- s.transact(puts.map((bucket, key, bytes) => Put(bucket, key, bytes)) :+ Delete(Bucket, "gone")*)
      read <- each(puts)((bucket, key, _) => s.bytesAt(bucket, key))
      heads <- each(puts)((bucket, key, _) => s.head(bucket, key))
      gone <- s.head(Bucket, "gone").failed
      owned <- s.owned
    yield
      read shouldBe contents.map(_.toSeq)
      heads.map(_.etag) shouldBe contents.map(md5)
      results.init.map(infoOf) shouldBe heads.map(_.copy(expiration = None))
      results.last shouldBe ChangeResult.Deleted(DeleteResult())
      gone shouldBe a [S3Error.NoSuchKey]
      owned shouldBe 1

  prepares("what a put carries is stored as a PUT stores it"): s =>
    val metadata = ObjectMetadata(contentType = Some("text/plain"), user = Vector("Name" -> "x"))
    for
      Vector(result) <- s.transact(Put(Bucket, "k", Bytes, metadata = metadata,
        tags = ObjectTags.stored(Vector("b" -> "2", "a" -> "1")), acl = Some(ObjectAcl())))(using s.as(Writer))
      info <- s.head(Bucket, "k")
    yield
      infoOf(result) shouldBe info
      info.owner shouldBe Writer
      info.metadata shouldBe metadata.copy(user = Vector("name" -> "x"))
      Right(info.tags) shouldBe ObjectTags.of(Vector("a" -> "1", "b" -> "2"))
      info.checksum.isDefined shouldBe true

  prepares("a put over the segment size is EntityTooLarge"): s =>
    for
      err <- refused(1, "EntityTooLarge"):
        s.transact(Put(Bucket, "a", Bytes), Put(Bucket, "b", new Array[Byte](Segment + 1)))
      (owned, stored, _) <- s.everything
    yield
      err.error shouldBe S3Error.EntityTooLarge(Segment + 1, Segment)
      err.change shouldBe a [Put]
      owned shouldBe 0
      stored shouldBe empty

  prepares("neighbouring keys of one leaf, and a leaf that splits, beside guards in it"): s =>
    val names = Vector.tabulate(99)(i => f"k$i%03d")
    for
      _ <- VersionFixtures.onSmallNodes(s.gateway.service, s.buckets, Bucket)(Future.unit)
      _ <- each(List("k000x", "k050x", "k098x"))(s.httpPut(Bucket, _, Array[Byte](1)))
      _ <- s.transact(names.map(Put(Bucket, _, Array[Byte](2))) :+ Require(Bucket, "k050x", Requirement.Exists)*)
      _ <- waitForTransactionsToComplete()
      _ <- s.transact(names.map(Put(Bucket, _, Array[Byte](3))) :+ Require(Bucket, "k050y", Requirement.Absent)*)
      _ <- waitForTransactionsToComplete()
      objects <- s.f.objects
      read <- each(names)(s.bytesAt(Bucket, _))
    yield
      objects shouldBe (names ++ Vector("k000x", "k050x", "k098x")).sorted
      read.toSet shouldBe Set(Seq[Byte](3))

  prepares("the first objects of two buckets, and their first archived versions"): s =>
    for
      _ <- s.transact(Put(Bucket, "k", Bytes), Put(OtherBucket, "k", Bytes),
        Require(Bucket, "other", Requirement.Absent), Delete(OtherBucket, "nothing"))
      _ <- each(List(Bucket, OtherBucket))(turnOn(s, _))
      _ <- s.transact(Put(Bucket, "k", bytesOf(10, 2)), Put(OtherBucket, "k", bytesOf(10, 2)))
      a <- s.stored(Bucket)
      b <- s.stored(OtherBucket)
    yield
      a.keys.count(_._1) shouldBe 1
      a.size shouldBe 2
      b.size shouldBe 2

  prepares("the empty nodes left by a transaction that made no first objects after all do no harm"): s =>
    val combined = s.seams()
    val failure = new Exception("the application's")
    combined.atPrepared = () => Future.failed(failure)
    for
      err <- s.transact(Put(Bucket, "k", Bytes), Put(OtherBucket, "k", Bytes))(using s.through(combined)).failed
      _ <- waitForTransactionsToComplete()
      objects <- s.stored(OtherBucket)
      _ <- s.transact(Require(OtherBucket, "k", Requirement.Absent), Put(Bucket, "k", Bytes))
      _ <- s.buckets.delete(OtherBucket, s.gateway, Authorize.Always)
    yield
      err shouldBe failure
      objects shouldBe empty

  /** Turns versioning on in `bucket` */
  private def turnOn(s: Setup, bucket: String): Future[Unit] =
    val settings = new BucketSettings(s.gateway.service, s.buckets)
    new Versioning(s.gateway.service, s.buckets, settings).set(bucket, new AccessCheck(Authorize.Always), Enabled)

  prepares("in each versioning state a transaction leaves the versions that HTTP's requests leave"): s =>
    val f = s.f
    val seeds = (1 to 4).map(seed => bytesOf(5000, seed).toSeq -> seed).toMap
    val What = List("put", "delete", "null", "current", "absent")

    def keysOf(state: String, by: String) = What.map(what => s"$state-$by-$what")
    def http(state: String): Future[Any] =
      val List(put, delete, isNull, current, absent) = keysOf(state, "http"): @unchecked
      for
        _ <- f.put(put, bytesOf(5000, 4))
        _ <- f.remove(delete)
        _ <- f.remove(isNull, Some("null"))
        ids <- idsOf(f, current)
        _ <- f.remove(current, Some(ids.head))
        _ <- f.remove(absent)
      yield ()
    def native(state: String): Future[Any] =
      val List(put, delete, isNull, current, absent) = keysOf(state, "native"): @unchecked
      for
        ids <- idsOf(f, current)
        archived <- idsOf(f, isNull)
        results <- s.transact(Put(Bucket, put, bytesOf(5000, 4)), Delete(Bucket, delete),
          Delete(Bucket, isNull, Some("null")), Delete(Bucket, current, Some(ids.head)), Delete(Bucket, absent))
        written <- idsOf(f, put)
        markers <- idsOf(f, delete)
        absents <- idsOf(f, absent)
      yield
        if state == "never" then
          results.tail.toSet shouldBe Set(ChangeResult.Deleted(DeleteResult()))
        else
          infoOf(results.head).versionId shouldBe Some(written.head)
          results(1) shouldBe ChangeResult.Deleted(DeleteResult(Some(markers.head), deleteMarker = true))
          results(2) shouldBe ChangeResult.Deleted(DeleteResult(Some("null")))
          results(3) shouldBe ChangeResult.Deleted(DeleteResult(Some(ids.head)))
          results(4) shouldBe ChangeResult.Deleted(DeleteResult(Some(absents.head), deleteMarker = true))
    def putAll(states: List[String], seed: Int): Future[Any] =
      each(for state <- states; by <- List("http", "native"); key <- keysOf(state, by).init yield key):
        f.put(_, bytesOf(5000, seed))
    def compare(state: String): Future[Any] =
      for
        a <- each(keysOf(state, "http"))(f.shape(_, seeds))
        b <- each(keysOf(state, "native"))(f.shape(_, seeds))
      yield
        withClue(s"$state: ")(b shouldBe a)

    for
      _ <- putAll(List("never", "enabled", "suspended"), 1)
      _ <- http("never")
      _ <- native("never")
      _ <- compare("never")
      _ <- f.turn(Enabled)
      _ <- putAll(List("enabled", "suspended"), 2)
      _ <- http("enabled")
      _ <- native("enabled")
      _ <- compare("enabled")
      _ <- f.turn(Suspended)
      _ <- http("suspended")
      _ <- native("suspended")
      _ <- compare("suspended")
    yield ()

  prepares("a version is deleted for good by its id, archived or current; one that is not there is no failure"): s =>
    for
      _ <- s.f.turn(Enabled)
      _ <- each(1 to 3)(seed => s.httpPut(Bucket, "k", bytesOf(5000, seed)))
      _ <- s.httpPut(Bucket, "other", Bytes)
      ids <- idsOf(s.f, "k")
      absent = "0" * 32
      _ <- refused(0, "InvalidArgument")(s.transact(Delete(Bucket, "k", Some("none"))))
      results <- s.transact(Delete(Bucket, "k", Some(ids(1))), Delete(Bucket, "other", Some(absent)))
      left <- idsOf(s.f, "k")
      _ <- s.transact(Delete(Bucket, "k", Some(ids(0))))
      last <- s.bytesAt(Bucket, "k")
      others <- idsOf(s.f, "other")
    yield
      results shouldBe Vector(ChangeResult.Deleted(DeleteResult(Some(ids(1)))), ChangeResult.Deleted(DeleteResult()))
      left shouldBe Vector(ids(0), ids(2))
      last shouldBe bytesOf(5000, 1).toSeq
      others.size shouldBe 1

  prepares("a key that is written may be required too, as it was before"): s =>
    for
      _ <- s.f.turn(Enabled)
      _ <- each(1 to 2)(seed => s.httpPut(Bucket, "k", bytesOf(5000, seed)))
      _ <- s.httpPut(Bucket, "old", Bytes)
      info <- s.head(Bucket, "old")
      ids <- idsOf(s.f, "k")
      _ <- s.transact(Require(Bucket, "new", Requirement.Absent), Put(Bucket, "new", Bytes),
        Put(Bucket, "old", bytesOf(10, 2)), Require(Bucket, "old", Requirement.Version(info.versionId.get)),
        Delete(Bucket, "k", Some(ids(1))), Require(Bucket, "k", Requirement.Exists))
      _ <- refused(1, "NoSuchKey"):
        s.transact(Put(Bucket, "newer", Bytes), Require(Bucket, "newer", Requirement.Exists))
      left <- idsOf(s.f, "k")
      objects <- s.f.objects
    yield
      left shouldBe Vector(ids.head)
      objects shouldBe Vector("k", "new", "old")

  // -- What is refused --

  prepares("a refusal stores nothing, also if it is swallowed"): s =>
    val hold = ObjectLock(hold = Some(LegalHold.On))
    val PublicRead = Some(ObjectAcl(CannedAcl.PublicRead))
    val tags = ObjectTags.stored(Vector("a" -> "b"))

    // The application's change and `changes`, whose failure the block swallows
    def swallowed(s3: S3Session, changes: Change*): Future[(Throwable, Throwable)] =
      val failure = Promise[Throwable]()
      for
        committed <- client.transact: tx =>
          given Transaction = tx
          for
            _ <- s.changeOwn()
            _ <- s3.prepare(changes*).recover: err =>
              failure.success(err)
              Vector.empty
          yield ()
        .failed
        prepared <- failure.future
      yield
        (prepared, committed)

    for
      _ <- s.httpPut(Bucket, "there", Bytes)
      _ <- s.f.turn(Enabled)
      _ <- s.f.turnLocksOn()
      _ <- s.httpPut(Bucket, "locked", Bytes, hold)
      ids <- idsOf(s.f, "locked")
      ok = Put(OtherBucket, "ok", Bytes)
      before <- s.everything
      cases = List(
        (Stranger, Put(Bucket, "k", Bytes), "AccessDenied"),
        (Stranger, Require(Bucket, "there", Requirement.Exists), "AccessDenied"),
        (Reader, Put(Bucket, "k", Bytes), "AccessDenied"),
        (Reader, Put(Bucket, "k", Bytes, tags = tags), "AccessDenied"),
        (Reader, Delete(Bucket, "there"), "AccessDenied"),
        (Writer, Put(Bucket, "k", Bytes, acl = PublicRead), "AccessDenied"),
        (Writer, Put(Bucket, "there", Bytes, Some(WritePrecondition.IfMatch("*"))), "AccessDenied"),
        (Writer, Delete(Bucket, "there", Some("null")), "AccessDenied"),
        (Owner, Put(Bucket, "k", Bytes, acl = PublicRead), "AccessControlListNotSupported"),
        (Owner, Put(OtherBucket, "k", Bytes, lock = hold), "InvalidRequest"),
        (Owner, Put(Bucket, "there", Bytes, Some(WritePrecondition.IfNoneMatch)), "PreconditionFailed"),
        (Owner, Put(Bucket, "none", Bytes, Some(WritePrecondition.IfMatch("*"))), "NoSuchKey"),
        (Owner, Delete(Bucket, "there", condition = Some(DeleteCondition(etag = Some("x")))), "PreconditionFailed"),
        (Owner, Delete(Bucket, "locked", Some(ids.head)), "AccessDenied"),
        (Owner, Delete(Bucket, "locked", Some(ids.head), bypassGovernance = true), "AccessDenied"),
        (Owner, Put("missing", "k", Bytes), "NoSuchBucket"),
        (Owner, Require("missing", "k", Requirement.Absent), "NoSuchBucket"),
        (Owner, Require(Bucket, "there", Requirement.Absent), "PreconditionFailed"))
      _ <- each(cases): (account, change, code) =>
        // The first change is one that the account may make, if it may make any
        val changes = if account == Owner || account == Writer then Vector(ok, change) else Vector(change)
        for
          (prepared, committed) <- swallowed(s.as(account), changes*)
          after <- s.everything
        yield
          withClue(s"$account, $change: "):
            prepared match
              case refusal: ChangeRefused =>
                (refusal.index, refusal.change, refusal.error.code) shouldBe (changes.size - 1, change, code)
              case other => fail(s"not refused: $other", other)
            committed shouldBe prepared
            after shouldBe before
    yield ()

  prepares("a version under governance goes only by a bypass that its account has the right to"): s =>
    val until = Instant.now().plusSeconds(3600)
    val lock = ObjectLock(retention = Some(ObjectRetention(RetentionMode.Governance, until)))
    for
      _ <- s.f.turn(Enabled)
      _ <- s.f.turnLocksOn()
      Vector(result) <- s.transact(Put(Bucket, "k", Bytes, lock = lock))
      id = infoOf(result).versionId
      _ <- refused(0, "AccessDenied")(s.transact(Delete(Bucket, "k", id)))
      _ <- s.transact(Delete(Bucket, "k", id, bypassGovernance = true))
      left <- idsOf(s.f, "k")
    yield
      left shouldBe empty

  prepares("Require"): s =>
    val none = "0" * 32
    def met(requirement: Requirement, key: String = "k", bucket: String = Bucket): Future[Option[ObjectInfo]] =
      s.transact(Require(bucket, key, requirement)).map:
        case Vector(ChangeResult.Found(info)) => info
        case other => fail(s"$other")
    def unmet(code: String, requirement: Requirement, key: String = "k", bucket: String = Bucket): Future[Any] =
      withClue(s"$requirement of $key: ")(refused(0, code)(s.transact(Require(bucket, key, requirement))))
    for
      _ <- s.httpPut(OtherBucket, "k", Bytes)
      never <- met(Requirement.Version("null"), bucket = OtherBucket)
      _ <- unmet("PreconditionFailed", Requirement.Version(none), bucket = OtherBucket)
      _ <- s.f.turn(Enabled)
      info <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.httpPut(Bucket, "marked", Bytes)
      _ <- s.f.remove("marked")
      found <- each(List(Requirement.Exists, Requirement.Matches(info.etag), Requirement.Version(info.versionId.get))):
        met(_)
      absent <- each(List("none", "marked"))(met(Requirement.Absent, _))
      _ <- unmet("PreconditionFailed", Requirement.Absent)
      _ <- unmet("PreconditionFailed", Requirement.Matches("x"))
      _ <- unmet("PreconditionFailed", Requirement.Version(none))
      _ <- unmet("PreconditionFailed", Requirement.Version("null"))
      _ <- each(for key <- List("none", "marked")
                    requirement <- List(Requirement.Exists, Requirement.Matches(info.etag), Requirement.Version("null"))
                yield (key, requirement)):
        (key, requirement) => unmet("NoSuchKey", requirement, key)
      writer = s.as(Writer)
      _ <- refused(0, "AccessDenied")(s.transact(Require(Bucket, "none", Requirement.Absent))(using writer))
      _ <- refused(0, "AccessDenied")(s.transact(Require(Bucket, "none", Requirement.Exists))(using writer))
      _ <- s.transact(Require(Bucket, "none", Requirement.Absent))(using s.as(Reader))
    yield
      never.map(_.versionId) shouldBe Some(None)
      found.map(_.map(_.etag)).toSet shouldBe Set(Some(info.etag))
      absent shouldBe Vector(None, None)

  prepares("an object that its own ACL lets a stranger read can be required by one, and no missing one"): s =>
    val access = new BucketPublicAccess(s.gateway.service, s.buckets, new BucketSettings(s.gateway.service, s.buckets))
    given S3Session = s.as(Stranger)
    for
      _ <- access.setOwnership(Bucket, new AccessCheck(Authorize.Always), Some(ObjectOwnership.ObjectWriter))
      _ <- access.setBlock(Bucket, new AccessCheck(Authorize.Always), None)
      _ <- s.transact(Put(Bucket, "open", Bytes, acl = Some(ObjectAcl(CannedAcl.PublicRead))),
        Put(Bucket, "closed", Bytes))(using s.owner)
      _ <- s.transact(Require(Bucket, "open", Requirement.Exists))
      _ <- refused(0, "AccessDenied")(s.transact(Require(Bucket, "closed", Requirement.Exists)))
      _ <- refused(0, "AccessDenied")(s.transact(Require(Bucket, "closed", Requirement.Matches("x"))))
      _ <- refused(0, "AccessDenied")(s.transact(Require(Bucket, "none", Requirement.Absent)))
    yield ()

  prepares("a damaged object fails a requirement, and is no missing one"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.f.overwrite("k", Array[Byte](1, 2, 3))
      failures <- each(List(Requirement.Exists, Requirement.Absent)): requirement =>
        s.transact(Require(Bucket, "k", requirement)).failed
      _ <- s.f.remove("k")
      // What it named is not known any more
      _ = s.store.segments.clear()
    yield
      failures.foreach(_ shouldBe an [IllegalStateException])

  prepares("no changes are refused"): s =>
    for
      err <- s.transact().failed
      owned <- s.owned
    yield
      err shouldBe a [S3Error.InvalidRequest]
      owned shouldBe 0

  // -- The transaction --

  prepares("a second prepare aborts"): s =>
    each(List(s.owner, s.as(Writer))): second =>
      for
        err <- client.transact: tx =>
          given Transaction = tx
          for
            _ <- s.changeOwn()
            _ <- s.owner.prepare(Put(Bucket, "a", Bytes))
            _ <- second.prepare(Put(OtherBucket, "b", Bytes)).recover(_ => Vector.empty)
          yield ()
        .failed
        (owned, a, b) <- s.everything
      yield
        err shouldBe an [IllegalStateException]
        owned shouldBe 0
        a shouldBe empty
        b shouldBe empty

  prepares("a prepare in a transaction that has ended fails"): s =>
    val aborted = client.newTransaction()
    val reason = new Exception("the application's")
    aborted.abort(reason)
    for
      err <- s.owner.prepare(Put(Bucket, "a", Bytes))(using aborted).failed
      _ <- s.f.objects.map(_ shouldBe empty)
    yield
      err shouldBe reason

  prepares("a key disabled or unknown is InvalidAccessKeyId"): s =>
    for
      unknown <- s.transact(Put(Bucket, "a", Bytes))(using s.process.as("AKIANONE")).failed
      _ <- s.transact(Put(Bucket, "a", Bytes))
      _ <- new AccessKeys(s.gateway.service).setEnabled(s.keyIds(Owner), enabled = false)
      _ <- s.transact(Put(Bucket, "b", Bytes))
      _ = s.ticks.addAndGet(s.gateway.config.credentialCacheTtl.toNanos + 1)
      disabled <- s.transact(Put(Bucket, "c", Bytes)).failed
      objects <- s.f.objects
      owned <- s.owned
    yield
      unknown shouldBe a [S3Error.InvalidAccessKeyId]
      disabled shouldBe a [S3Error.InvalidAccessKeyId]
      objects shouldBe Vector("a", "b")
      owned shouldBe 2

  atest("a prepare that writes nothing leaves the pin to the application"):
    for
      s <- setupTransact()
      changes = Vector(Delete(Bucket, "none"), Require(OtherBucket, "none", Requirement.Absent))
      _ <- s.transact(changes*)
      err <- client.transact: tx =>
        given Transaction = tx
        s.owner.prepare(changes*)
      .failed
      _ <- s.httpPut(Bucket, "none", Bytes)
    yield
      err shouldBe an [UnpinnedTransaction]

  prepares("a commit without waiting for prepare is logged"): s =>
    val combined = s.seams()
    val staged, committed = Promise[Unit]()
    combined.atPrepared = () =>
      staged.success(())
      committed.future
    val tx = client.newTransaction()
    for
      ((), errors) <- errorsOf:
        val prepared = s.through(combined).prepare(Put(Bucket, "k", Bytes))(using tx)
        for
          _ <- staged.future
          _ <- tx.commit()
          _ = committed.success(())
          _ <- prepared.transform(scala.util.Success(_))
        yield ()
    yield
      errors.count(_.contains(tx.id.uuid.toString)) shouldBe 1
      errors.size shouldBe 1

  prepares("a commit under way as prepare is refused is logged, as the application's part is stored alone"): s =>
    val combined = s.seams()
    val staged, committed = Promise[Unit]()
    combined.atPrepared = () =>
      staged.success(())
      committed.future.flatMap(_ => Future.failed(new Exception("late")))
    val tx = client.newTransaction()
    for
      ((), errors) <- errorsOf:
        val prepared = s.through(combined).prepare(Put(Bucket, "k", Bytes))(using tx)
        for
          _ <- staged.future
          done = tx.commit()
          _ = committed.success(())
          _ <- prepared.failed
          _ <- done
          _ <- client.after(20.millis)
        yield ()
    yield
      errors.count(_.contains(tx.id.uuid.toString)) shouldBe 1

  prepares("nothing holds a transaction after its commit"): s =>
    val before = s.gateway.pendingTimeouts
    def settled(left: Int): Future[Int] =
      val pending = s.gateway.pendingTimeouts
      if pending <= before || left == 0 then Future.successful(pending)
      else client.after(10.millis).flatMap(_ => settled(left - 1))
    for
      _ <- each(1 to 50)(i => s.transact(Put(Bucket, s"k${i % 5}", Array[Byte](i.toByte))))
      _ <- refused(0, "NoSuchBucket")(s.transact(Put("missing", "k", Bytes)))
      after <- settled(500)
    yield
      after shouldBe before
      s.gateway.transactionsClaimed shouldBe 0

  prepares("a lost settings object fails prepare"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      settings <- client.settledReader.read(Buckets.settingsObject(s.f.record))
      _ <- client.transact: tx =>
        tx.setRefcount(settings.pointer, settings.refcount, settings.refcount.decrement())
        Future.unit
      _ <- waitForTransactionsToComplete()
      err <- s.transact(Put(Bucket, "k", bytesOf(10, 2))).failed
      _ <- s.transact(Require(Bucket, "k", Requirement.Exists), Put(OtherBucket, "k", Bytes))
      read <- s.bytesAt(Bucket, "k")
    yield
      err shouldBe an [InvalidObject]
      read shouldBe Bytes.toSeq

  prepares("the data of what a transaction replaces is kept for the grace period and the minute"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      begun = System.currentTimeMillis()
      _ <- s.transact(Put(Bucket, "k", Bytes))
      ended = System.currentTimeMillis()
      _ <- waitForTransactionsToComplete()
      entries <- queued(s.gateway)
    yield
      val grace = s.gateway.config.dataGracePeriod.toMillis + 1.minute.toMillis
      val List((due, _)) = entries.filter(_._2.entry.isFreeData): @unchecked
      due should (be >= begun + grace and be <= ended + grace)
