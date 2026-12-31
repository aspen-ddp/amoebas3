package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketGrants, BucketRegistry, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleRules
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** What happens between `prepare` and the commit, or between the reads of `prepare` */
class PrepareRaceSuite extends TransactFixtures:

  override def testTimeout: FiniteDuration = 3.minutes

  private val Bytes = bytesOf(5000, 1)
  private val Newer = bytesOf(5000, 2)

  /** One transaction of the application's change and `changes`, with `meanwhile` run once all is staged */
  private def racing(s: Setup, changes: Change*)(meanwhile: => Future[Any]): Future[Vector[ChangeResult]] =
    val combined = s.seams()
    combined.atPrepared = () => meanwhile
    s.transact(changes*)(using s.through(combined))

  /** `racing`, whose commit must abort, and store nothing */
  private def aborts(s: Setup, changes: Change*)(meanwhile: => Future[Any]): Future[Any] =
    @volatile var before: Option[Any] = None
    for
      err <- racing(s, changes*)(meanwhile.flatMap(_ => s.everything).map(all => before = Some(all))).failed
      after <- s.everything
    yield
      withClue(s"${changes.mkString(", ")}: "):
        err shouldBe a [TransactionAborted]
        Some(after) shouldBe before

  prepares("an HTTP put of a key that is put, deleted or required aborts the commit"): s =>
    val etag = Requirement.Matches(BodyDigests.of(Bytes).md5Hex)
    val changes = List[String => Change](Put(Bucket, _, Array[Byte](1)), Delete(Bucket, _),
      Delete(Bucket, _, Some("null")), Require(Bucket, _, Requirement.Exists), Require(Bucket, _, etag),
      Require(Bucket, _, Requirement.Version("null")))
    each(List(false, true)): versioned =>
      for
        _ <- if versioned then s.f.turn(Enabled) else Future.unit
        _ <- each(changes.zipWithIndex): (change, i) =>
          val key = s"k$versioned$i"
          for
            _ <- if versioned then s.f.turn(Suspended) else Future.unit
            _ <- s.httpPut(Bucket, key, Bytes)
            _ <- if versioned then s.f.turn(Enabled) else Future.unit
            _ <- aborts(s, change(key))(s.httpPut(Bucket, key, Newer))
          yield ()
      yield ()

  prepares("an HTTP put of a key found absent aborts the commit, in an empty bucket too"): s =>
    val changes = List[String => Change](Put(Bucket, _, Array[Byte](1)), Delete(Bucket, _),
      Delete(Bucket, _, Some("null")), Require(Bucket, _, Requirement.Absent))
    def all(name: String): Future[Any] = each(changes.zipWithIndex): (change, i) =>
      aborts(s, change(s"$name$i"))(s.httpPut(Bucket, s"$name$i", Newer))
    for
      // The first of them finds the bucket empty
      _ <- aborts(s, Delete(Bucket, "first"))(s.httpPut(Bucket, "first", Newer))
      _ <- aborts(s, Require(OtherBucket, "first", Requirement.Absent))(s.httpPut(OtherBucket, "first", Newer))
      _ <- all("never")
      _ <- s.f.turn(Enabled)
      _ <- all("enabled")
      absent = Delete(Bucket, "first", Some("0" * 32))
      _ <- aborts(s, absent)(s.httpPut(Bucket, "first", Newer))
      conditional = Delete(Bucket, "none", condition = Some(DeleteCondition(etag = Some("*"))))
      _ <- aborts(s, conditional)(s.httpPut(Bucket, "none", Newer))
    yield ()

  prepares("a change of a copy's source aborts the commit"): s =>
    def tag(key: String, id: Option[String] = None): Future[Any] = s.f.tagged(key, id, "a" -> "1")
    val changes = List[String => Future[Any]](s.httpPut(Bucket, _, Newer), s.f.remove(_), tag(_))
    each(Sizes): (form, size) =>
      each(changes.zipWithIndex): (change, i) =>
        val key = s"$form$i"
        for
          _ <- s.httpPut(Bucket, key, bytesOf(size, 1))
          _ <- aborts(s, Copy(Bucket -> key, Bucket -> "copy"))(change(key))
          _ <- s.httpPut(Bucket, key, bytesOf(size, 1))
          _ <- aborts(s, Move(Bucket -> key, OtherBucket -> "copy"))(change(key))
          _ <- s.httpPut(Bucket, key, bytesOf(size, 1))
          // Its data is taken over
          _ <- aborts(s, Copy(Bucket -> key, Bucket -> key, metadata = Some(ObjectMetadata())))(change(key))
        yield ()

  prepares("a copied version deleted, tagged or current again, or archived since, aborts the commit"): s =>
    each(Sizes): (form, size) =>
      def versions(name: String): Future[(Option[String], Option[String])] =
        for
          a <- s.httpPut(Bucket, name, bytesOf(size, 1))
          b <- s.httpPut(Bucket, name, bytesOf(size, 2))
        yield
          (a.versionId, b.versionId)
      def raced(name: String)(change: (Option[String], Option[String]) => Future[Any]): Future[Any] =
        val key = s"$form $name"
        for
          (a, b) <- versions(key)
          _ <- aborts(s, Copy(Bucket -> key, OtherBucket -> "copy", a))(change(a, b))
        yield ()
      for
        _ <- s.f.turn(Enabled)
        _ <- raced("deleted")((a, _) => s.f.remove(s"$form deleted", a))
        _ <- raced("tagged")((a, _) => s.f.tagged(s"$form tagged", a, "a" -> "1"))
        _ <- raced("current again")((_, b) => s.f.remove(s"$form current again", b))
        (_, b) <- versions(s"$form archived")
        _ <- aborts(s, Copy(Bucket -> s"$form archived", OtherBucket -> "copy", b)):
          s.httpPut(Bucket, s"$form archived", Newer)
      yield ()

  prepares("another copy of a root object aborts the commit of its count"): s =>
    for
      _ <- s.httpPut(Bucket, "k", bytesOf(Segment + 10, 1))
      _ <- aborts(s, Copy(Bucket -> "k", Bucket -> "a"))(s.f.copy("k", "b"))
      count <- s.countOf(Bucket, "k")
    yield
      count shouldBe 2

  prepares("a copy's source deleted and freed before its data is read is S3Conflict"): s =>
    each(Sizes.tail): (form, size) =>
      each(List(false, true)): recreated =>
        val key = s"$form$recreated"
        for
          _ <- s.httpPut(Bucket, key, bytesOf(size, 1))
          _ = s.store.beforeSourceData = () =>
            s.store.beforeSourceData = () => Future.unit
            for
              _ <- s.f.remove(key)
              _ <- s.f.drain()
              _ <- if recreated then s.httpPut(Bucket, key, Newer) else Future.unit
            yield ()
          err <- s.transact(Copy(Bucket -> key, Bucket -> "copy"), Put(OtherBucket, "a", Bytes)).failed
        yield
          err shouldBe an [S3Conflict]

  prepares("versions of one key found otherwise than it was read first are S3Conflict"): s =>
    for
      _ <- s.f.turn(Enabled)
      a <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.httpPut(Bucket, "k", Newer)
      _ = s.store.beforeIndexRead = _ =>
        s.store.beforeIndexRead = _ => Future.unit
        s.httpPut(Bucket, "k", Bytes)
      index <- s.transact(Copy(Bucket -> "k", Bucket -> "copy", a.versionId)).failed
    yield
      index shouldBe an [S3Conflict]

  prepares("a null version deleted since its key was read first is S3Conflict"): s =>
    /** A copy of the null version of `key`, which is deleted once `prepare` has read the key */
    def raced(key: String): Future[Any] =
      s.store.beforeIndexRead = _ =>
        s.store.beforeIndexRead = _ => Future.unit
        s.f.remove(key, Some("null"))
      s.transact(Copy(Bucket -> key, Bucket -> "copy", Some("null"))).failed.map: err =>
        withClue(s"$key: ")(err shouldBe an [S3Conflict])
    for
      _ <- s.httpPut(Bucket, "current", Bytes)
      _ <- s.httpPut(Bucket, "archived", Bytes)
      _ <- s.f.turn(Enabled)
      _ <- s.httpPut(Bucket, "archived", Newer)
      _ <- raced("current")
      _ <- raced("archived")
    yield ()

  prepares("a version changed between its reads by a copy and another change is S3Conflict"): s =>
    for
      _ <- s.f.turn(Enabled)
      a <- s.httpPut(Bucket, "k", Bytes)
      _ <- s.httpPut(Bucket, "k", Newer)
      others = List(Copy(Bucket -> "k", Bucket -> "b", a.versionId), Delete(Bucket, "k", a.versionId))
      failures <- each(others): other =>
        // The other change waits to read the versions tree until the copy has read it and the version is changed
        val waits, changed = Promise[Unit]()
        s.store.betweenTrees = _ => if waits.trySuccess(()) then changed.future else Future.unit
        val steps = Step.of(List(Copy(Bucket -> "k", Bucket -> "a", a.versionId), other), Owner, Instant.now())
          .toOption.get
        val copy = steps.head.asInstanceOf[Step.Copy]
        val gated = copy.copy(reading = new Step.Reading:
          def apply[T](read: => Future[T]): Future[T] =
            for
              _ <- waits.future
              found <- copy.reading(read)
              _ <- s.f.tagged("k", a.versionId, "a" -> other.getClass.getSimpleName)
            yield
              changed.success(())
              found)
        client.transact: tx =>
          given Transaction = tx
          s.changeOwn().flatMap(_ => s.seams().prepare(gated +: steps.tail))
        .failed
      _ = s.store.betweenTrees = _ => Future.unit
      objects <- s.f.objects
    yield
      failures.foreach(_ shouldBe an [S3Conflict])
      objects shouldBe Vector("k")

  prepares("a legal hold put on the version that is replaced or deleted aborts the commit"): s =>
    def hold(key: String): Future[Any] =
      s.store.putLegalHold(PutObjectLegalHoldRequest(Authorize.Always, Bucket, key, LegalHold.On))
    for
      _ <- s.f.turn(Enabled)
      _ <- s.f.turnLocksOn()
      a <- s.httpPut(Bucket, "a", Bytes)
      b <- s.httpPut(Bucket, "b", Bytes)
      _ <- aborts(s, Put(Bucket, "a", Bytes))(hold("a"))
      _ <- aborts(s, Delete(Bucket, "b", b.versionId))(hold("b"))
      kept <- idsOf(s.f, "b")
    yield
      kept shouldBe b.versionId.toVector

  prepares("versioning turned on, or suspended, aborts the commit"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- aborts(s, Put(Bucket, "k", Newer))(s.f.turn(Enabled))
      _ <- aborts(s, Put(Bucket, "k", Newer))(s.f.turn(Suspended))
      _ <- aborts(s, Delete(Bucket, "k"))(s.f.turn(Enabled))
    yield ()

  // A bucket is locked for good, so each case has a bucket of its own
  for (what, before) <- List("turned on" -> None, "whose default retention changes" ->
      Some(DefaultRetention(RetentionMode.Governance, RetentionPeriod.Days(1)))) do
    prepares(s"Object Lock $what aborts the commit, and the block run again goes by it"): s =>
      val default = DefaultRetention(RetentionMode.Compliance, RetentionPeriod.Days(30))
      val runs = new AtomicInteger
      val combined = s.seams()
      combined.atPrepared = () =>
        if runs.incrementAndGet() == 1 then s.f.turnLocksOn(Some(default)) else Future.unit
      for
        _ <- s.f.turn(Enabled)
        _ <- before.fold(Future.unit)(old => s.f.turnLocksOn(Some(old)))
        // With a first node in the index, whose creation would write the bucket's record, as Object Lock does. The
        // keys put below are new, so that none is archived, which would create the first node of the versions tree
        _ <- s.httpPut(Bucket, "k", Bytes)
        // The same settings again write nothing
        _ <- racing(s, Put(Bucket, "same", Bytes))(before.fold(Future.unit)(old => s.f.turnLocksOn(Some(old))))
        started = Instant.now()
        _ <- s.through(combined).transact: tx =>
          given Transaction = tx
          s.through(combined).prepare(Put(Bucket, "new", Newer))
        retention <- s.head(Bucket, "new").map(_.lock.retention)
        versions <- idsOf(s.f, "new")
        other = DefaultRetention(RetentionMode.Compliance, RetentionPeriod.Days(60))
        _ <- aborts(s, Put(Bucket, "once", Newer))(s.f.turnLocksOn(Some(other)))
      yield
        runs.get shouldBe 2
        versions should have size 1
        retention.map(_.mode) shouldBe Some(RetentionMode.Compliance)
        retention.get.until.isBefore(started.plusSeconds(30L * 24 * 3600 - 1)) shouldBe false

  prepares("new lifecycle rules abort the commit"): s =>
    val rules = LifecycleConfiguration(Vector(LifecycleRule("one", enabled = true, LifecycleFilter(),
      Some(LifecycleExpiration.Days(1)))))
    val lifecycle = new LifecycleRules(s.gateway.service, s.buckets, new BucketSettings(s.gateway.service, s.buckets))
    for
      // With a first node in the index, whose creation would write the bucket's record, as the rules do
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- aborts(s, Put(Bucket, "k", Newer)):
        lifecycle.set(Bucket, new AccessCheck(Authorize.Always), Some(rules))
    yield ()

  prepares("a DeleteBucket of a written bucket aborts the commit"): s =>
    for
      // Leaves the index a node, whose creation would write the bucket's record, which its deletion removes
      _ <- s.httpPut(OtherBucket, "k", Bytes)
      _ <- s.store.delete(DeleteObjectRequest(Authorize.Always, OtherBucket, "k"))
      err <- racing(s, Put(OtherBucket, "k", Bytes)):
        s.buckets.delete(OtherBucket, s.gateway, Authorize.Always)
      .failed
      owned <- s.owned
      gone <- s.head(OtherBucket, "k").failed
    yield
      err shouldBe a [TransactionAborted]
      owned shouldBe 0
      gone shouldBe a [S3Error.NoSuchBucket]

  prepares("a bucket in which a key must be absent, recreated with that key, aborts the commit"): s =>
    for
      // Leaves the index a node, which its guard finds unchanged until the deletion's cleanup frees it
      _ <- s.httpPut(OtherBucket, "k", Bytes)
      _ <- s.store.delete(DeleteObjectRequest(Authorize.Always, OtherBucket, "k"))
      _ <- aborts(s, Require(OtherBucket, "k", Requirement.Absent)):
        for
          _ <- s.buckets.delete(OtherBucket, s.gateway, Authorize.Always)
          _ <- s.buckets.create(OtherBucket, Owner)
          _ <- s.httpPut(OtherBucket, "k", Bytes)
        yield ()
      owned <- s.owned
    yield
      owned shouldBe 0

  prepares("a DeleteBucket under way refuses a key that must be absent, not one that must exist"): s =>
    def marked(changes: Change*): Future[Vector[ChangeResult]] =
      val registry = new BucketRegistry(s.gateway.service):
        override def prepareGuardLive(name: String, check: AccessCheck)(using Transaction): Future[BucketRecord] =
          Future.failed(S3Error.OperationAborted(name))
      s.transact(changes*)(using
        s.through(new Combined(s.gateway, registry, s.store)))
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- marked(Require(Bucket, "k", Requirement.Exists))
      _ <- refused(0, "OperationAborted")(marked(Require(Bucket, "a", Requirement.Absent)))
    yield ()

  prepares("a limit that passes while prepare still runs is CommitTooLate"): s =>
    val combined = s.seams(100.millis)
    @volatile var preparing: Option[Throwable] = None
    for
      err <- client.transact: tx =>
        given Transaction = tx
        // Held until the timer has aborted the transaction, which nothing else does
        combined.atPrepared = () => tx.result.failed
        for
          _ <- s.changeOwn()
          failure <- s.through(combined).prepare(Put(Bucket, "k", Bytes)).failed
          _ = preparing = Some(failure)
        yield ()
      .failed
      _ <- waitForTransactionsToComplete()
      (owned, stored, _) <- s.everything
    yield
      preparing.get shouldBe a [CommitTooLate]
      err shouldBe a [CommitTooLate]
      owned shouldBe 0
      stored shouldBe empty
      s.gateway.transactionsClaimed shouldBe 0

  prepares("a commit after the limit is CommitTooLate"): s =>
    val limit = 100.millis
    val s3 = s.through(s.seams(limit))
    for
      err <- client.transact: tx =>
        given Transaction = tx
        for
          _ <- s.changeOwn()
          _ <- s3.prepare(Put(Bucket, "k", Bytes))
          // The timer aborts the transaction, which nothing else does
          _ <- tx.result.failed
        yield ()
      .failed
      (owned, stored, _) <- s.everything
    yield
      err shouldBe a [CommitTooLate]
      owned shouldBe 0
      stored shouldBe empty

  prepares("a revoked grant and a put of another key do not stop the commit"): s =>
    val combined = s.seams()
    val writer = s.session(Writer, combined)
    combined.atPrepared = () =>
      for
        _ <- new BucketGrants(s.gateway.service).set(Bucket, Writer, Set.empty)
        _ <- s.httpPut(Bucket, "k2", Bytes)
      yield ()
    for
      _ <- s.httpPut(Bucket, "k1", Bytes)
      _ <- s.transact(Put(Bucket, "k", Newer))(using writer)
      read <- s.bytesAt(Bucket, "k")
      _ <- refused(0, "AccessDenied")(s.transact(Put(Bucket, "k", Bytes))(using s.as(Writer)))
    yield
      read shouldBe Newer.toSeq

  prepares("a key changed between the reads of prepare is S3Conflict, or aborts the commit"): s =>
    def raced(changes: Change*)(meanwhile: => Future[Any]): Future[Throwable] =
      // The put that `meanwhile` makes comes here too
      s.store.beforeIndexWrite = _ =>
        s.store.beforeIndexWrite = _ => Future.unit
        meanwhile
      s.transact(changes*).failed
    def conflict(changes: Change*)(meanwhile: => Future[Any]): Future[Any] =
      raced(changes*)(meanwhile).map: err =>
        withClue(s"${changes.mkString(", ")}: ")(err shouldBe an [S3Conflict])
        S3Conflict.matches(err) shouldBe true
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      _ <- conflict(Put(Bucket, "new", Newer))(s.httpPut(Bucket, "new", Bytes))
      _ <- conflict(Put(Bucket, "a", Newer), Require(Bucket, "k", Requirement.Exists))(s.httpPut(Bucket, "k", Bytes))
      _ <- conflict(Put(Bucket, "a", Newer), Require(Bucket, "b", Requirement.Absent))(s.httpPut(Bucket, "b", Bytes))
      _ <- conflict(Put(Bucket, "a", Newer), Delete(Bucket, "c"))(s.httpPut(Bucket, "c", Bytes))
      // The leaf is not compared with the revision that the update of a key requires
      late <- raced(Put(Bucket, "k", Newer))(s.httpPut(Bucket, "k", Bytes))
      _ <- s.f.turn(Enabled)
      // Between the one read of the key and that by which the version is found
      ids <- idsOf(s.f, "k")
      _ = s.store.beforeIndexRead = _ =>
        s.store.beforeIndexRead = _ => Future.unit
        s.httpPut(Bucket, "k", Bytes)
      err <- s.transact(Delete(Bucket, "k", Some(ids.head))).failed
      owned <- s.owned
    yield
      late shouldBe a [TransactionAborted]
      err shouldBe an [S3Conflict]
      owned shouldBe 0

  /** A session of `account` that runs `meanwhile` before it reads a bucket's record the second time, by which the
    * transaction goes
    */
  private def beforeLastRecord(s: Setup, account: AccountId)(meanwhile: => Future[Any]): S3Session =
    val reads = new AtomicInteger
    val registry = new BucketRegistry(s.gateway.service):
      override def getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)] =
        (if reads.incrementAndGet() == 2 then meanwhile else Future.unit)
          .flatMap(_ => super.getRevised(name, check))
    s.session(account, new Combined(s.gateway, registry, s.store))

  prepares("a grant revoked before the record is read that the transaction goes by is refused"): s =>
    given S3Session = beforeLastRecord(s, Writer):
      new BucketGrants(s.gateway.service).set(Bucket, Writer, Set.empty)
    refused(0, "AccessDenied")(s.transact(Put(Bucket, "k", Bytes)))

  prepares("versioning turned on between the reads of a bucket aborts the commit"): s =>
    for
      _ <- s.httpPut(Bucket, "k", Bytes)
      err <- s.transact(Put(Bucket, "k", Newer))(using beforeLastRecord(s, Owner)(s.f.turn(Enabled))).failed
      read <- s.bytesAt(Bucket, "k")
    yield
      (err.isInstanceOf[TransactionAborted] || err.isInstanceOf[S3Conflict]) shouldBe true
      read shouldBe Bytes.toSeq

  prepares("a bucket recreated between the reads of its record is S3Conflict"): s =>
    val s3 = beforeLastRecord(s, Owner):
      for
        _ <- s.buckets.delete(OtherBucket, s.gateway, Authorize.Always)
        _ <- s.buckets.create(OtherBucket, Owner)
      yield ()
    s.transact(Put(OtherBucket, "k", Bytes))(using s3).failed.map(_ shouldBe an [S3Conflict])
