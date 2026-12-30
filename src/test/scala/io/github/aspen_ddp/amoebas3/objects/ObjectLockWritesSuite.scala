package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, ObjectLockSettings}
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled

import java.security.MessageDigest
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future

/** The lock that PUT, copy and Complete give a version, what reads show of it, and what it costs */
class ObjectLockWritesSuite extends VersionFixtures:

  private val Inline = Sizes(0)._2
  private val OneSegment = Sizes(1)._2
  private val Large = Sizes(2)._2

  private val Daily = DefaultRetention(RetentionMode.Governance, RetentionPeriod.Days(1))
  private val Asked = ObjectRetention(RetentionMode.Compliance,
    Instant.now().plus(400, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MILLIS))
  private val Passed = ObjectRetention(RetentionMode.Compliance, Instant.parse("2020-01-01T00:00:00Z"))
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))

  private def putRequest(key: String, bytes: Array[Byte], lock: ObjectLock): PutObjectRequest =
    val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes), Future.successful(digests), Owner,
      lock = lock)

  private def put(size: Int)(f: Fixture, key: String, lock: ObjectLock): Future[ObjectInfo] =
    f.store.put(putRequest(key, bytesOf(size, 1), lock))

  /** A copy of an object that has another lock */
  private def copied(size: Int)(f: Fixture, key: String, lock: ObjectLock): Future[ObjectInfo] =
    val source = s"source of $key"
    for
      _ <- put(size)(f, source, ObjectLock(Some(Passed), Some(LegalHold.Off)))
      made <- f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, key,
        CopySource(Bucket, source), Owner, lock = lock))
    yield made

  private def uploadsOf(f: Fixture): Uploads = new Uploads(f.gateway, f.buckets, f.store)

  /** An upload of `key` that asks for `lock`, in one part, ready to complete */
  private def uploaded(f: Fixture, key: String, size: Int, lock: ObjectLock): Future[CompleteUploadRequest] =
    val bytes = bytesOf(size, 1)
    val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
    val uploads = uploadsOf(f)
    for
      created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner, lock = lock))
      part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, 1, bytes.length,
        ByteStream(bytes), Future.successful(digests)))
    yield
      CompleteUploadRequest(Authorize.Always, Bucket, key, created.uploadId,
        Vector(CompletedPart(part.partNumber, part.etag)))

  private def complete(size: Int)(f: Fixture, key: String, lock: ObjectLock): Future[ObjectInfo] =
    uploaded(f, key, size, lock).flatMap(uploadsOf(f).complete)

  /** Every way to write an object, given its key and the lock it asks for */
  private val writers = List[(String, (Fixture, String, ObjectLock) => Future[ObjectInfo])](
    ("a PUT of an inline object", put(Inline)),
    ("a PUT of one segment", put(OneSegment)),
    ("a large PUT", put(Large)),
    ("a Complete of one segment", complete(OneSegment)),
    ("a Complete of an assembled object", complete(Large)),
    ("a copy of an inline object", copied(Inline)),
    ("a copy of one segment", copied(OneSegment)),
    ("a copy of a root object", copied(Large)))

  private def lockOf(entry: IndexValue.ObjectEntry): ObjectLock =
    IndexEntries.info("k", entry).lock

  private def daily(info: ObjectInfo): Option[ObjectRetention] =
    Some(ObjectRetention(RetentionMode.Governance, info.lastModified.plus(1, ChronoUnit.DAYS)))

  // -- What a new version gets --

  for (what, write) <- writers do

    tested(s"$what has the lock it asks for, and else the bucket's default, counted from its time"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn()
        none <- write(f, "none", ObjectLock.None)
        held <- write(f, "held", OnHold)
        _ <- f.turnLocksOn(Some(Daily))
        default <- write(f, "default", ObjectLock.None)
        both <- write(f, "both", ObjectLock(hold = Some(LegalHold.Off)))
        own <- write(f, "own", ObjectLock(Some(Asked), Some(LegalHold.On)))
        infos = Vector(none, held, default, both, own)
        heads <- each(infos)(info => f.head(info.key))
        entries <- each(infos)(info => f.versionsOf(info.key).map(_.head.entry))
      yield
        none.lock shouldBe ObjectLock.None
        held.lock shouldBe OnHold
        default.lock shouldBe ObjectLock(daily(default))
        both.lock shouldBe ObjectLock(daily(both), Some(LegalHold.Off))
        own.lock shouldBe ObjectLock(Some(Asked), Some(LegalHold.On))
        heads.map(_.lock) shouldBe infos.map(_.lock)
        entries.map(lockOf) shouldBe infos.map(_.lock)
        entries.map(_.lastModifiedMillis) shouldBe infos.map(_.lastModified.toEpochMilli)

    tested(s"$what that names no retention fails while the bucket's default is damaged, one that does passes"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn()
        // Days without a mode
        _ <- f.changeRecord(_.withObjectLock(ObjectLockSettings(defaultDays = 1)))
        without <- write(f, "k", ObjectLock.None).failed
        held <- write(f, "k", OnHold).failed
        nothing <- f.versionsOf("k")
        own <- write(f, "k", ObjectLock(Some(Asked)))
      yield
        List(without, held).foreach(_ shouldBe an[IllegalStateException])
        nothing shouldBe empty
        own.lock shouldBe ObjectLock(Some(Asked))

  for (what, write) <- writers do
    tested(s"a default set between two attempts of $what counts for the second"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn()
        seams = new VersionSeams(f.gateway, f.buckets)
        isFirst = new AtomicBoolean(true)
        // The source of a copy is written first
        _ = seams.beforeIndexWrite = _ =>
          if seams.stagesNow("k") && isFirst.getAndSet(false) then
            f.turnLocksOn(Some(Daily)).flatMap(_ => Future.failed(unknown()))
          else
            Future.unit
        info <- write(f.through(seams), "k", ObjectLock.None)
        versions <- f.versionsOf("k")
      yield
        val attempts = seams.inserted.flatten.filter(_.key == IndexEntries.indexKey("k"))
          .map(insert => lockOf(IndexEntries.parse(insert.value.bytes).getEntry))
        attempts shouldBe List(info.lock, ObjectLock.None)
        info.lock shouldBe ObjectLock(daily(info))
        versions.map(v => lockOf(v.entry)) shouldBe Vector(info.lock)

  tested("a PUT of unknown outcome that committed shows the lock that its object has by then"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      _ <- f.put("other", bytesOf(Inline, 1))
      seams = new VersionSeams(f.gateway, f.buckets)
      _ = net.reportCommitAsUnknown(writes("k"))
      _ = seams.beforeRecognition = _ => f.versionsOf("k").flatMap(versions => f.lock("k", versions.head, OnHold))
      info <- put(Inline)(f.through(seams), "k", ObjectLock.None)
    yield
      net.pendingUnknownCommits shouldBe 0
      info.lock shouldBe OnHold

  for (what, size) <- List("one segment" -> OneSegment, "an assembled object" -> Large) do
    tested(s"a Complete of $what goes by the bucket's default at the Complete, and keeps a date that has passed"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn()
        plain <- uploaded(f, "plain", size, OnHold)
        own <- uploaded(f, "own", size, ObjectLock(Some(Passed)))
        _ <- f.turnLocksOn(Some(Daily))
        before = System.currentTimeMillis()
        completed <- uploadsOf(f).complete(plain)
        kept <- uploadsOf(f).complete(own)
        entries <- each(List("plain", "own"))(key => f.versionsOf(key).map(_.head.entry))
      yield
        completed.lastModified.toEpochMilli should be >= before
        completed.lock shouldBe ObjectLock(daily(completed), Some(LegalHold.On))
        kept.lock shouldBe ObjectLock(Some(Passed))
        entries.map(lockOf) shouldBe Vector(completed.lock, kept.lock)

  // -- Copies --

  for (form, size) <- Sizes; default <- List(None, Some(Daily)) do
    tested(s"a locked object copied onto itself is archived with its lock, the new version has " +
        s"${default.fold("none")(_ => "the default")}, of the $form"): f =>
      val lock = ObjectLock(Some(Asked), Some(LegalHold.On))
      for
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn(default)
        _ <- put(size)(f, "k", lock)
        copy <- f.copyOntoItself("k", ObjectMetadata(contentType = Some("x/y")))
        versions <- f.versionsOf("k")
      yield
        copy.lock shouldBe ObjectLock(default.flatMap(_ => daily(copy)))
        versions.map(v => lockOf(v.entry)) shouldBe Vector(copy.lock, lock)
        versions.map(_.entry.metadata.flatMap(_.contentType)) shouldBe Vector(Some("x/y"), None)

  // -- Room --

  /** A PUT of `key` whose entry a Content-Disposition of `length` characters fills up */
  private def filled(f: Fixture, key: String, length: Int): Future[ObjectInfo] =
    f.store.put(putRequest(key, Array[Byte](1), ObjectLock.None)
      .copy(metadata = ObjectMetadata(contentDisposition = Some("d" * length))))

  /** The longest Content-Disposition that `filled` takes, from its refusal of a longer one */
  private def longest(f: Fixture, key: String): Future[Int] =
    val tooLong = 16000
    filled(f, key, tooLong).failed.map: err =>
      val numbers = "(\\d+) bytes, of at most (\\d+)".r.findFirstMatchIn(err.getMessage).get
      tooLong - (numbers.group(1).toInt - numbers.group(2).toInt)

  tested("the largest entry of a bucket with Object Lock has room for a lock, one from before may have none"): f =>
    val lock = ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, EntryLocks.NoEnd)), Some(LegalHold.On))

    def room(key: String)(change: IndexValue.ObjectEntry => IndexValue.ObjectEntry): Future[Either[S3Error, Unit]] =
      for
        version <- f.versionsOf(key).map(_.head)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
      yield
        f.store.versions.roomForChange(record, key, IndexValue().withEntry(change(version.entry)), version.value)

    for
      _ <- f.turn(Enabled)
      before <- longest(f, "a")
      _ <- filled(f, "a", before)
      _ <- f.turnLocksOn()
      most <- longest(f, "b")
      _ <- filled(f, "b", most)
      tooLong <- filled(f, "c", most + 1).failed
      locked <- room("b")(EntryLocks.set(_, lock))
      older <- room("a")(EntryLocks.set(_, lock))
      // Over one that is larger than any may be, which it archives and does not replace
      _ <- filled(f, "d", 1)
      small <- f.versionsOf("d").map(_.head)
      _ <- f.changeEntry("d", small)(_.withMetadata(codec.Metadata(contentDisposition = Some("d" * (before + 100)))))
      over <- filled(f, "d", most + 1).failed
      _ <- filled(f, "d", most)
      // What takes no more than was there is let be
      same <- room("a")(_.copy(tags = Nil))
      grown <- room("a")(_.copy(tags = Seq(codec.Tag("a", "b"))))
    yield
      // Three tags of 2 bytes, two of the values 1 byte and one 9
      before - most should be >= 17
      List(tooLong, over).foreach(_ shouldBe a[S3Error.InvalidRequest])
      locked shouldBe Right(())
      older.left.toOption.get shouldBe a[S3Error.InvalidRequest]
      same shouldBe Right(())
      grown.left.toOption.get shouldBe a[S3Error.InvalidRequest]

  // -- What reads show --

  tested("a damaged lock is shown as what it counts as, logged once by each read, and the object is read"): f =>
    val key = "read-damaged-lock"
    for
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      _ <- put(Inline)(f, key, ObjectLock.None)
      version <- f.versionsOf(key).map(_.head)
      _ <- f.changeEntry(key, version)(_.withRetainUntilMillis(5).withLegalHold(codec.LegalHold.fromValue(9)))
      (head, ofHead) <- errorsWith(key)(f.head(key))
      ((got, bytes), ofGet) <- errorsWith(key):
        for
          got <- f.get(key)
          bytes <- ByteStream.readAll(got.body, 100)
        yield (got, bytes.toSeq)
    yield
      head.lock shouldBe ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, EntryLocks.NoEnd)),
        Some(LegalHold.On))
      got.info shouldBe head
      bytes shouldBe bytesOf(Inline, 1).toSeq
      for lines <- List(ofHead, ofGet) do
        lines.map(line => List("retention", "hold").filter(line.contains)) shouldBe
          List(List("retention"), List("hold"))
        lines.foreach(_ should include(Bucket))

  // -- Costs --

  atest("requests read and write the same in a bucket with Object Lock as in one that only keeps versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        // One node each for the trees of segments: no splits, whose transactions follow at any time
        store = new SmallTreeStore(base.gateway, buckets, Segment, 16 * 1024)
        f = Fixture(base.gateway, buckets, base.record, Some(store))
        _ <- createQueueNodes(f.gateway)
        _ <- f.turn(Enabled)
        // The first node of every tree
        _ <- each(List(put(Large), complete(OneSegment)))(write => write(f, "first", ObjectLock.None))

        costs = (prefix: String) =>
          val key = s"$prefix-k"
          def lastId(place: Int): Future[Option[String]] =
            f.versionsOf(key).map(versions => Some(Versions.shownId(versions(place).value)))
          def cost(what: String)(request: => Future[Any]): Future[(String, Cost)] =
            buckets.costOf(audit)(request).map((cost, _) => what -> cost)
          def removal(what: String, place: Int): Future[(String, Cost)] =
            lastId(place).flatMap(id => cost(what)(f.remove(key, id, bypass = _ => true)))
          for
            puts <- each(Sizes): (form, size) =>
              cost(s"PUT $form")(put(size)(f, key, ObjectLock.None))
            copy <- cost("copy")(f.copy(key, s"$prefix-copy"))
            onto <- cost("copy onto itself")(f.copyOntoItself(key))
            upload <- uploaded(f, key, OneSegment, ObjectLock.None)
            completed <- cost("Complete")(uploadsOf(f).complete(upload))
            head <- cost("HEAD")(f.head(key))
            got <- cost("GET")(f.get(key))
            id <- lastId(2)
            old <- cost("GET of a version")(f.get(key, id))
            archived <- removal("DELETE archived", 1)
            current <- removal("DELETE current", 0)
            marker <- cost("DELETE")(f.remove(key))
          yield puts ++ Vector(copy, onto, completed, head, got, old, archived, current, marker)

        without <- costs("a")
        _ <- f.turnLocksOn(Some(Daily))
        locked <- costs("b")
        entries <- f.versionsOf("b-k")
      yield
        locked shouldBe without
        // They had locks to judge
        entries.filter(_.value.value.isEntry).map(v => lockOf(v.entry).retention.isDefined).distinct shouldBe
          Vector(true)
