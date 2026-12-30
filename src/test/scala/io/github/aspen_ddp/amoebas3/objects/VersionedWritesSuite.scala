package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.AccessCheck
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, Versioning as StoredVersioning}
import io.github.aspen_ddp.amoebas3.gateway.InFlightEntries
import io.github.aspen_ddp.amoebas3.uploads.{UnknownCommitUploads, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future

/** PUT, Complete and copy as versions have changed them */
class VersionedWritesSuite extends VersionFixtures:

  /** An upload of `key` in one part of `bytes`, ready to complete */
  private def uploaded(uploads: Uploads, key: String, bytes: Array[Byte]): Future[CompleteUploadRequest] =
    for
      created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
      digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, 1, bytes.length,
        ByteStream(bytes), Future.successful(digests)))
    yield
      CompleteUploadRequest(Authorize.Always, Bucket, key, created.uploadId,
        Vector(CompletedPart(part.partNumber, part.etag)))

  private val Inline = Sizes(0)._2
  private val OneSegment = Sizes(1)._2
  private val Large = Sizes(2)._2

  private def uploadsOf(f: Fixture): Uploads = new Uploads(f.gateway, f.buckets, f.store)

  private def complete(size: Int)(f: Fixture, key: String, seed: Int): Future[ObjectInfo] =
    val uploads = uploadsOf(f)
    uploaded(uploads, key, bytesOf(size, seed)).flatMap(uploads.complete)

  private def put(size: Int)(f: Fixture, key: String, seed: Int): Future[ObjectInfo] = f.put(key, bytesOf(size, seed))

  private def copied(size: Int)(f: Fixture, key: String, seed: Int): Future[ObjectInfo] =
    f.put(s"source of $key", bytesOf(size, seed)).flatMap(_ => f.copy(s"source of $key", key))

  /** Every way to write an object, with the size of what it writes: given its key and the seed of its bytes */
  private val writers = List[(String, Int, (Fixture, String, Int) => Future[ObjectInfo])](
    ("a PUT of an inline object", Inline, put(Inline)),
    ("a PUT of one segment", OneSegment, put(OneSegment)),
    ("a large PUT", Large, put(Large)),
    ("a Complete of one segment", OneSegment, complete(OneSegment)),
    ("a Complete of an assembled object", Large, complete(Large)),
    ("a copy of an inline object", Inline, copied(Inline)),
    ("a copy of one segment", OneSegment, copied(OneSegment)),
    ("a copy of a root object", Large, copied(Large)))

  /** Runs `f` over `values`, one after the other */
  private def each[A, B](values: Seq[A])(f: A => Future[B]): Future[Vector[B]] =
    values.foldLeft(Future.successful(Vector.empty[B])): (done, value) =>
      done.flatMap(all => f(value).map(all :+ _))

  private def writtenAt(entry: IndexValue.ObjectEntry): Long = entry.lastModifiedMillis

  for (what, size, write) <- writers do

    atest(s"$what when Enabled: what was there is archived, and nothing is freed"):
      audited: _ =>
        for
          f <- setup()
          // Each form of an object, as written before versioning was set, and after
          _ <- each(Sizes)((form, old) => put(old)(f, s"before $form", 1))
          _ <- f.turn(Enabled)
          _ <- each(Sizes)((form, old) => put(old)(f, s"after $form", 1))
          keys = "new" :: List("before", "after").flatMap(when => Sizes.map((form, _) => s"$when $form"))
          infos <- each(keys)(write(f, _, 2))
          frees <- f.frees
          versions <- f.versions
          _ <- f.drain()
          contents <- each(keys)(f.contents)
        yield
          frees shouldBe empty
          for ((key, info), contents) <- keys.zip(infos).zip(contents) do
            withClue(s"$key: "):
              val now :: older = versions(key).toList: @unchecked
              info.versionId shouldBe Some(now.id.render)
              info.lastModified.toEpochMilli shouldBe writtenAt(now.entry)
              Versions.isNull(now.value) shouldBe false
              older.map(v => Versions.isNull(v.value)) shouldBe
                (if key == "new" then Nil else List(key.startsWith("before")))
              older.foreach(_.message.noncurrentMillis shouldBe writtenAt(now.entry))
              contents.head shouldBe bytesOf(size, 2).toSeq
              contents.tail shouldBe Sizes.collect:
                case (form, old) if key.endsWith(form) => bytesOf(old, 1).toSeq
          succeed

    atest(s"$what when Suspended: an object with an id is archived, the null version leaves and is freed"):
      audited: _ =>
        for
          f <- setup()
          _ <- each(Sizes)((form, old) => put(old)(f, s"null $form", 1))
          _ <- each(Sizes)((form, old) => put(old)(f, s"both $form", 1))
          _ <- f.turn(Enabled)
          _ <- each(Sizes)((form, old) => put(old)(f, s"id $form", 3))
          _ <- each(Sizes)((form, old) => put(old)(f, s"both $form", 3))
          _ <- f.turn(Suspended)
          keys = "new" :: List("null", "id", "both").flatMap(what => Sizes.map((form, _) => s"$what $form"))
          before <- f.versions
          infos <- each(keys)(write(f, _, 2))
          frees <- f.frees
          versions <- f.versions
          _ <- f.drain()
          contents <- each(keys)(f.contents)
        yield
          val gone = keys.flatMap(before.getOrElse(_, Vector.empty)).filter(v => Versions.isNull(v.value))
          frees.toSet shouldBe gone.flatMap(v => dataOf(v.entry)).toSet
          frees should have size 4
          for ((key, info), contents) <- keys.zip(infos).zip(contents) do
            withClue(s"$key: "):
              val now :: older = versions(key).toList: @unchecked
              info.versionId shouldBe Some("null")
              Versions.isNull(now.value) shouldBe true
              older.map(_.id) shouldBe before.getOrElse(key, Vector.empty).filterNot(v => Versions.isNull(v.value))
                .map(_.id).toList
              contents.head shouldBe bytesOf(size, 2).toSeq
              contents.tail shouldBe Sizes.collect:
                case (form, old) if key == s"id $form" || key == s"both $form" => bytesOf(old, 3).toSeq
          succeed

  // -- Versioning turned on under a write --

  for (what, size, write) <- writers do
    atest(s"versioning turned on after $what read the bucket's record: a version with an id is archived"):
      audited: _ =>
        for
          base <- setup()
          seams = new VersionSeams(base.gateway, base.buckets)
          f = base.through(seams)
          _ <- base.put("k", bytesOf(OneSegment, 1))
          // The source of a copy, the parts of a Complete: only the write of `k` itself is raced
          racing = new AtomicBoolean
          _ = seams.beforeIndexWrite = _ =>
            if seams.stagesNow("k") && racing.compareAndSet(false, true) then
              base.turn(Enabled).flatMap(_ => base.put("k", bytesOf(OneSegment, 3)))
            else Future.unit
          info <- write(f, "k", 2)
          versions <- f.versionsOf("k")
          frees <- f.frees
          contents <- f.contents("k")
        yield
          racing.get shouldBe true
          versions should have size 3
          info.versionId shouldBe Some(versions.head.id.render)
          Versions.isNull(versions.last.value) shouldBe true
          frees shouldBe empty
          contents shouldBe Vector(bytesOf(size, 2), bytesOf(OneSegment, 3), bytesOf(OneSegment, 1)).map(_.toSeq)

  atest("versioning turned on under a PUT over the null version or nothing: it counts as written before"):
    audited: _ =>
      for
        base <- setup()
        _ <- base.put("k", bytesOf(OneSegment, 1))
        seams = new VersionSeams(base.gateway, base.buckets)
        _ = seams.beforeIndexWrite = n => if n == 1 then base.turn(Enabled) else Future.unit
        info <- base.through(seams).put("k", bytesOf(Inline, 2))
        replaced <- base.versionsOf("k")
        frees <- base.frees
        _ <- base.put("k", bytesOf(Inline, 3))
        contents <- base.contents("k")
      yield
        info.versionId shouldBe None
        replaced.map(_.entry.version) shouldBe Vector(None)
        frees should have size 1
        contents shouldBe Vector(3, 2).map(bytesOf(Inline, _).toSeq)

  atest("versioning turned on under a PUT, over a value damaged since: what is archived shows it, and is kept"):
    audited: _ =>
      for
        base <- setup()
        seams = new VersionSeams(base.gateway, base.buckets)
        _ = seams.beforeIndexWrite = n =>
          if n > 1 then Future.unit
          else
            for
              _ <- base.put("k", bytesOf(Inline, 1))
              _ <- base.turn(Enabled)
              _ <- base.put("k", bytesOf(Inline, 2))
              _ <- base.overwrite("k", Array[Byte](-1, -1, -1))
            yield ()
        info <- base.through(seams).put("k", bytesOf(Inline, 3))
        versions <- base.versionsOf("k")
        contents <- base.contents("k")
      yield
        info.versionId shouldBe Some(versions.head.id.render)
        contents shouldBe Vector(3, 1).map(bytesOf(Inline, _).toSeq)

  atest("a record that says for good that versions were never kept fails a PUT over a version"):
    for
      f <- setup()
      _ <- f.turn(Enabled)
      _ <- f.put("k", bytesOf(Inline, 1))
      (record, revision) <- f.buckets.getRevised(Bucket, new AccessCheck(Authorize.Always))
      _ <- client.transact: tx =>
        given Transaction = tx
        f.buckets.prepareRewrite(Bucket, record.withVersioning(StoredVersioning.VERSIONING_NEVER), revision)
      err <- f.put("k", bytesOf(Inline, 2)).failed
      contents <- f.contents("k")
    yield
      err shouldBe an[IllegalStateException]
      contents shouldBe Vector(bytesOf(Inline, 1).toSeq)

  // -- Writes that race --

  atest("PUTs of one key at once each make a version, whichever is current in the end"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        infos <- Future.traverse((1 to 6).toList)(seed => f.put("k", bytesOf(OneSegment, seed)))
        versions <- f.versionsOf("k")
        contents <- f.contents("k")
        frees <- f.frees
      yield
        versions.map(_.id.render).toSet shouldBe infos.flatMap(_.versionId).toSet
        versions should have size 6
        contents.toSet shouldBe (1 to 6).map(bytesOf(OneSegment, _).toSeq).toSet
        frees shouldBe empty

  for
    (what, there) <- List("a new key" -> false, "a key with a version" -> true)
    (when, staged) <- List("before" -> false, "after" -> true)
  do
    atest(s"a PUT of $what that is written $when the PUT stages its entry archives that version too"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.turn(Enabled)
          _ <- if there then f.put("k", bytesOf(Inline, 1)) else f.put("other", bytesOf(Inline, 1))
          seams = new VersionSeams(f.gateway, f.buckets)
          race = (n: Int) => if n == 1 then f.put("k", bytesOf(Inline, 2)) else Future.unit
          _ = if staged then seams.atPrepared = race else seams.beforeIndexWrite = race
          _ <- f.through(seams).put("k", bytesOf(Inline, 3))
          contents <- f.contents("k")
        yield
          contents shouldBe (if there then Vector(3, 2, 1) else Vector(3, 2)).map(bytesOf(Inline, _).toSeq)

  // -- Unknown outcomes --

  /** Whether a transaction writes or requires `key` of the index: the commit of a write of it */
  private def writes(key: String)(txd: TransactionDescription): Boolean =
    val indexKey = IndexEntries.indexKey(key)
    txd.requirements.collect { case update: KeyValueUpdate => update.requirements }.flatten.exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == indexKey
      case KeyValueUpdate.DoesNotExist(k) => k == indexKey
      case _ => false

  for (what, size, write) <- writers do
    atest(s"$what of unknown outcome that committed answers its own id, though it be overwritten since"):
      audited: _ =>
        for
          base <- setup()
          _ <- base.turn(Enabled)
          _ <- base.put("k", bytesOf(Inline, 1))
          seams = new VersionSeams(base.gateway, base.buckets)
          f = base.through(seams)
          _ = net.reportCommitAsUnknown(writes("k"))
          _ = seams.beforeRecognition = _ => base.put("k", bytesOf(Inline, 3))
          info <- write(f, "k", 2)
          versions <- f.versionsOf("k")
          contents <- f.contents("k")
        yield
          net.pendingUnknownCommits shouldBe 0
          val mine = contents.indexOf(bytesOf(size, 2).toSeq)
          contents.count(_ == bytesOf(size, 2).toSeq) shouldBe 1
          info.versionId shouldBe Some(versions(mine).id.render)
          info.size shouldBe size

  atest("a PUT of unknown outcome that did not commit is made again, once"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(Inline, 1))
        seams = new VersionSeams(f.gateway, f.buckets)
        _ = seams.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
        info <- f.through(seams).put("k", bytesOf(OneSegment, 2))
        versions <- f.versionsOf("k")
        contents <- f.contents("k")
      yield
        seams.staged should have size 2
        info.versionId shouldBe Some(versions.head.id.render)
        contents shouldBe Vector(bytesOf(OneSegment, 2).toSeq, bytesOf(Inline, 1).toSeq)

  for (when, overwritten) <- List("" -> false, " and is overwritten" -> true) do
    atest(s"a PUT of unknown outcome that commits$when only once its retry has begun makes no second version"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.turn(Enabled)
          _ <- f.put("other", bytesOf(Inline, 1))
          seams = new VersionSeams(f.gateway, f.buckets)
          _ = seams.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
          // The retry's first read of the key: what the first attempt staged arrives just before it
          _ = seams.beforeView = n =>
            if n != 2 then Future.unit
            else
              val late = Value(IndexValue().withEntry(seams.staged.last.entry).toByteArray)
              for
                _ <- client.transact: tx =>
                  given Transaction = tx
                  tx.replaySafe("test: a key absent until now")
                  f.buckets.indexTree(Bucket, f.record, settled = false).prepareUpdates(
                    List(TKVLInsert(IndexEntries.indexKey("k"), late, requireDoesNotExist = true)), Nil)
                _ <- if overwritten then f.put("k", bytesOf(Inline, 3)) else Future.unit
              yield ()
          info <- f.through(seams).put("k", bytesOf(Inline, 2))
          versions <- f.versionsOf("k")
          contents <- f.contents("k")
        yield
          contents shouldBe (if overwritten then Vector(3, 2) else Vector(2)).map(bytesOf(Inline, _).toSeq)
          info.versionId shouldBe Some(versions.last.id.render)
          info.versionId shouldBe seams.staged.last.info.versionId

  atest("a PUT of unknown outcome whose version another null version replaced since fails: it cannot tell"):
    audited: _ =>
      for
        f <- setup()
        // The index has a node, so that the PUT of `k` requires the key
        _ <- f.put("other", bytesOf(Inline, 1))
        _ <- f.turn(Suspended)
        seams = new VersionSeams(f.gateway, f.buckets)
        _ = net.reportCommitAsUnknown(writes("k"))
        _ = seams.beforeRecognition = _ => f.put("k", bytesOf(Inline, 3))
        err <- f.through(seams).put("k", bytesOf(Inline, 2)).failed
        contents <- f.contents("k")
      yield
        err shouldBe a[S3Error.InternalError]
        contents shouldBe Vector(bytesOf(Inline, 3).toSeq)

  atest("a large PUT with two attempts of unknown outcome answers the id of the one that committed"):
    val writeId = UUID.randomUUID()
    for
      f <- setup()
      _ <- f.turn(Enabled)
      seams = new VersionSeams(f.gateway, f.buckets)
      // Neither attempt is sent. Before the second is looked for, the first one's commit is made up, as far as the
      // recognition reads it: the Staging key gone, the in-flight entry ended at its time
      _ = seams.onStaged = (_, tx) => tx.abort(unknown())
      _ = seams.beforeStagingRead = n =>
        if n != 2 then Future.unit
        else
          val first = seams.staged.last.entry
          val key = InFlightEntries.key(writeId)
          for
            held <- f.gateway.inFlight().get(key).map(_.get)
            _ <- client.transact: tx =>
              given Transaction = tx
              val tombstone = InFlightEntries.tombstone(first.lastModifiedMillis, committed = true)
              f.gateway.inFlight(settled = false).prepareUpdates(List(TKVLInsert(key,
                Value(tombstone.toByteArray), requiredRevision = Some(held.revision))), Nil)
            _ <- setKey(client, IndexEntries.rootObject(first).get, RootObjects.StagingKey, None)
          yield ()
      bytes = bytesOf(Large, 1)
      digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      info <- seams.put(PutObjectRequest(Authorize.Always, Bucket, "k", bytes.length, ByteStream(bytes),
        Future.successful(digests), Owner), writeId)
    yield
      seams.staged should have size 2
      seams.staged.map(_.info.versionId).distinct should have size 2
      info.versionId shouldBe seams.staged.last.info.versionId

  atest("a Complete with two attempts of unknown outcome answers the id of the one that committed"):
    for
      f <- setup()
      _ <- f.turn(Enabled)
      uploads = new UnknownCommitUploads(f.gateway, f.buckets, f.store, () => unknown())
      request <- uploaded(uploads, "k", bytesOf(OneSegment, 1))
      info <- uploads.complete(request)
    yield
      uploads.answers should have size 2
      uploads.answers.map(_.versionId).distinct should have size 2
      info.versionId shouldBe uploads.answers.last.versionId

  // -- Copies of an object onto itself --

  for (form, size) <- Sizes do
    atest(s"a copy of an object onto itself when Enabled is a second version, of the $form"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.turn(Enabled)
          _ <- f.put("k", bytesOf(size, 1))
          _ <- f.copyOntoItself("k", ObjectMetadata(contentType = Some("a/b")))
          versions <- f.versionsOf("k")
          counts <- countsOf(versions)
          _ <- f.drain()
          contents <- f.contents("k")
        yield
          contents shouldBe Vector.fill(2)(bytesOf(size, 1).toSeq)
          versions.map(_.entry.metadata.flatMap(_.contentType)) shouldBe Vector(Some("a/b"), None)
          counts shouldBe (if size == Large then Set(2L) else Set.empty)
          if size == OneSegment then versions.flatMap(v => dataOf(v.entry)).distinct should have size 2
          succeed

    atest(s"a copy of the null version onto itself when Suspended keeps the $form"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.put("k", bytesOf(size, 1))
          before <- f.versionsOf("k")
          _ <- f.turn(Suspended)
          _ <- f.copyOntoItself("k")
          frees <- f.frees
          versions <- f.versionsOf("k")
          counts <- countsOf(versions)
          _ <- f.drain()
          contents <- f.contents("k")
        yield
          frees shouldBe empty
          contents shouldBe Vector(bytesOf(size, 1).toSeq)
          versions.flatMap(v => dataOf(v.entry)) shouldBe before.flatMap(v => dataOf(v.entry))
          counts shouldBe (if size == Large then Set(1L) else Set.empty)

    atest(s"a copy of a version with an id onto itself when Suspended frees the archived null version, not the $form"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.put("k", bytesOf(OneSegment, 1))
          before <- f.versionsOf("k")
          _ <- f.turn(Enabled)
          _ <- f.put("k", bytesOf(size, 2))
          _ <- f.turn(Suspended)
          _ <- f.copyOntoItself("k")
          frees <- f.frees
          _ <- f.drain()
          contents <- f.contents("k")
        yield
          frees shouldBe before.flatMap(v => dataOf(v.entry)).toList
          contents shouldBe Vector.fill(2)(bytesOf(size, 2).toSeq)

    atest(s"versioning turned on under a copy of an object onto itself: both versions keep the $form"):
      audited: _ =>
        for
          base <- setup()
          _ <- base.put("k", bytesOf(size, 1))
          seams = new VersionSeams(base.gateway, base.buckets):
            override private[objects] def copyRead(): Future[Unit] = base.turn(Enabled)
          _ <- base.through(seams).copyOntoItself("k")
          versions <- base.versionsOf("k")
          counts <- countsOf(versions)
          _ <- base.drain()
          contents <- base.contents("k")
        yield
          contents shouldBe Vector.fill(2)(bytesOf(size, 1).toSeq)
          // Each version has data of its own, or a reference counted
          counts shouldBe (if size == Large then Set(2L) else Set.empty)
          if size == OneSegment then versions.flatMap(v => dataOf(v.entry)).distinct should have size 2
          succeed

  /** The counts of the root objects that `versions` name */
  private def countsOf(versions: Vector[Stored]): Future[Set[Long]] =
    val roots = versions.flatMap(v => IndexEntries.rootObject(v.entry)).distinct
    Future.traverse(roots)(RootObjects.read(client, _, client.settledReader)).map(_.map(_.count).toSet)

  // -- Conditions --

  atest("a condition is judged on the current version, and a delete marker is no object"):
    def conditional(f: Fixture, key: String, seed: Int, condition: WritePrecondition): Future[Any] =
      val bytes = bytesOf(Inline, seed)
      val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(digests), Owner, precondition = Some(condition)))
    audited: _ =>
      for
        base <- setup()
        // Without the early check, so that the commit's is the one that judges
        f = base.through(new VersionSeams(base.gateway, base.buckets):
          override private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                                    condition: Option[WritePrecondition]) = Future.unit)
        _ <- f.turn(Enabled)
        old <- f.put("k", bytesOf(Inline, 1))
        _ <- f.put("k", bytesOf(Inline, 2))
        none <- conditional(f, "k", 3, WritePrecondition.IfNoneMatch).failed
        archived <- conditional(f, "k", 3, WritePrecondition.IfMatch(old.etag)).failed
        _ <- f.change("k", VersionChange.Delete(Owner, UUID.randomUUID()))
        gone <- conditional(f, "k", 3, WritePrecondition.IfMatch("*")).failed
        _ <- conditional(f, "k", 3, WritePrecondition.IfNoneMatch)
        versions <- f.versionsOf("k")
      yield
        none shouldBe a[S3Error.PreconditionFailed]
        archived shouldBe a[S3Error.PreconditionFailed]
        gone shouldBe S3Error.NoSuchKey("k")
        versions.map(_.value.value.isMarker) shouldBe Vector(false, true, false, false)

  // -- Room --

  /** A PUT of `key` whose entry a Content-Disposition of `length` characters fills up */
  private def filled(f: Fixture, key: String, length: Int): Future[ObjectInfo] =
    val digests = BodyDigests(1, MessageDigest.getInstance("MD5").digest(Array[Byte](1)), None)
    f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, 1, ByteStream(Array[Byte](1)),
      Future.successful(digests), Owner, ObjectMetadata(contentDisposition = Some("d" * length))))

  /** The longest Content-Disposition that `filled` takes, from its refusal of a longer one */
  private def longest(f: Fixture, key: String): Future[Int] =
    val tooLong = 16000
    filled(f, key, tooLong).failed.map: err =>
      val numbers = "(\\d+) bytes, of at most (\\d+)".r.findFirstMatchIn(err.getMessage).get
      tooLong - (numbers.group(1).toInt - numbers.group(2).toInt)

  for (what, key) <- List("a short key" -> "k", "the longest tree key" -> "\u0000" * 1024) do
    atest(s"the largest entry, at $what, is archived and becomes current again, whenever it was written"):
      audited: _ =>
        for
          f <- setup()
          before <- longest(f, key)
          _ <- filled(f, key, before)
          _ <- f.turn(Enabled)
          // The new entry counts what it may get later
          sameKey <- longest(f, key)
          _ <- filled(f, key, sameKey)
          refused <- filled(f, "x" + key.drop(1), sameKey + 1).failed
          _ <- f.put(key, bytesOf(Inline, 1))
          archived <- f.versionsOf(key)
          first <- f.change(key, VersionChange.Remove(Set(archived(0).id)))
          one <- f.versionsOf(key)
          _ <- f.change(key, VersionChange.Remove(Set(archived(1).id)))
          two <- f.versionsOf(key)
        yield
          before - sameKey should be >= 16 + 8 + 2
          refused shouldBe a[S3Error.InvalidRequest]
          archived should have size 3
          one.map(_.id) shouldBe archived.tail.map(_.id)
          one.head.message.lastPromotion should not be 0
          one.head.message.nullVersion.size shouldBe 16
          two.map(_.id) shouldBe archived.drop(2).map(_.id)
          two.head.entry.metadata.flatMap(_.contentDisposition).map(_.length) shouldBe Some(before)
          two.head.message.lastPromotion should not be one.head.message.lastPromotion

  // -- Damage --

  for state <- List(Enabled, Suspended) do
    atest(s"a damaged current value is overwritten when $state, and the archived null version is found"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.put("k", bytesOf(OneSegment, 1))
          _ <- f.turn(Enabled)
          // Two archived with an id, on both sides of what a walk keeps
          _ <- f.put("k", bytesOf(OneSegment, 2))
          _ <- f.put("k", bytesOf(OneSegment, 3))
          _ <- f.put("k", bytesOf(OneSegment, 4))
          before <- f.versionsOf("k")
          _ <- f.overwrite("k", Array[Byte](-1, -1, -1))
          _ <- f.turn(state)
          _ <- f.put("k", bytesOf(OneSegment, 5))
          after <- f.versionsOf("k")
          frees <- f.frees
          _ <- f.drain()
          contents <- f.contents("k")
        yield
          after.head.id.ordinal should be > before(1).id.ordinal
          after.head.message.lastPromotion should not be 0
          if state == Enabled then
            // `versions` checked that the current one names the null version
            contents shouldBe Vector(5, 3, 2, 1).map(bytesOf(OneSegment, _).toSeq)
            frees shouldBe empty
          else
            contents shouldBe Vector(5, 3, 2).map(bytesOf(OneSegment, _).toSeq)
            frees shouldBe dataOf(before.last.entry)

  // -- What a view reads and a plan stages, beyond writes --

  atest("the removal of all versions leaves a tombstone, which a drain purges with their data"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        _ <- each(1 to 4)(seed => f.put("k", bytesOf(OneSegment, seed)))
        _ <- f.put("k2", bytesOf(Inline, 1))
        before <- f.versionsOf("k")
        _ <- f.change("k", VersionChange.Remove(before.map(_.id).toSet))
        tombstones <- f.tombstones
        frees <- f.frees
        _ <- f.drain()
        left <- f.versions
        index <- f.index
      yield
        tombstones.keySet shouldBe Set("k")
        frees.toSet shouldBe before.flatMap(v => dataOf(v.entry)).toSet
        left.keySet shouldBe Set("k2")
        index.map(_._1) shouldBe Vector("k2")

  atest("keys that start alike have their versions apart"):
    val keys = List("a", "a\u0000", "a\u0000b", "\u00e9", "ab")
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        _ <- each(1 to 3)(seed => each(keys)(key => f.put(key, bytesOf(Inline, seed))))
        ids <- each(keys)(key => f.versionsOf(key).map(_.map(_.id)))
        // The two newest of each
        _ <- each(keys.zip(ids))((key, ids) => f.change(key, VersionChange.Remove(ids.take(2).toSet)))
        contents <- each(keys)(f.contents)
      yield
        contents shouldBe Vector.fill(keys.size)(Vector(bytesOf(Inline, 1).toSeq))

  // -- Costs --

  atest("when Enabled, a PUT reads its key once, and an overwrite writes a leaf of each tree and queues nothing"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(Inline, 1))
        _ <- f.put("k", bytesOf(Inline, 2))
        (first, _) <- buckets.costOf(audit)(f.put("new", bytesOf(Inline, 1)))
        (second, _) <- buckets.costOf(audit)(f.put("k", bytesOf(Inline, 3)))
      yield
        first shouldBe Cost(records = 2, states = 1, index = 1, versions = 0, uploads = 0, List(2))
        second shouldBe Cost(2, 1, 1, 0, 0, List(3))

  atest("in a bucket whose versioning was never set, writes read and write what they did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        // One node each for the trees of segments: no splits, whose transactions follow at any time
        store = new SmallTreeStore(base.gateway, buckets, Segment, 16 * 1024)
        uploads = new Uploads(base.gateway, buckets, store)
        f = Fixture(base.gateway, buckets, base.record, Some(store))
        // The first node of every tree
        _ <- createQueueNodes(f.gateway)
        _ <- f.putAll(List("inline", "inline2"), Inline)
        _ <- f.putAll(List("segment", "segment2"), OneSegment)
        _ <- f.putAll(List("large", "large2"), Large)
        small <- uploaded(uploads, "new-complete", new Array[Byte](OneSegment))
        assembled <- uploaded(uploads, "segment2", new Array[Byte](Large))
        costs <- List[(String, () => Future[Any])](
          "PUT inline" -> (() => f.put("new-inline", new Array[Byte](Inline))),
          "PUT segment" -> (() => f.put("new-segment", new Array[Byte](OneSegment))),
          "PUT large" -> (() => f.put("new-large", new Array[Byte](Large))),
          "overwrite inline" -> (() => f.put("inline", new Array[Byte](Inline))),
          "overwrite segment" -> (() => f.put("segment", new Array[Byte](OneSegment))),
          "overwrite large" -> (() => f.put("large", new Array[Byte](Large))),
          "copy" -> (() => f.copy("inline2", "new-copy")),
          "copy onto itself" -> (() => f.copyOntoItself("large2")),
          "Complete" -> (() => uploads.complete(small)),
          "Complete assembled, overwriting" -> (() => uploads.complete(assembled)))
        .foldLeft(Future.successful(Vector.empty[(String, Cost)])):
          case (done, (what, request)) =>
            for
              all <- done
              (cost, _) <- buckets.costOf(audit)(request())
            yield all :+ (what -> cost)
        entries <- f.items
      yield
        // Counted before there were versions
        costs shouldBe Vector(
          "PUT inline" -> Cost(records = 2, states = 1, index = 0, versions = 0, uploads = 0, List(2)),
          "PUT segment" -> Cost(2, 1, 0, 0, 0, List(3)),
          "PUT large" -> Cost(2, 1, 0, 0, 0, List(4, 7)),
          "overwrite inline" -> Cost(2, 1, 1, 0, 0, List(2)),
          "overwrite segment" -> Cost(2, 1, 1, 0, 0, List(4)),
          "overwrite large" -> Cost(2, 1, 1, 0, 0, List(4, 7)),
          "copy" -> Cost(2, 1, 1, 0, 0, List(2)),
          "copy onto itself" -> Cost(2, 1, 2, 0, 0, List(2)),
          "Complete" -> Cost(2, 1, 0, 0, 2, List(4)),
          "Complete assembled, overwriting" -> Cost(2, 1, 1, 0, 2, List(3, 7)))
        entries.flatMap(_.entry.version) shouldBe empty
