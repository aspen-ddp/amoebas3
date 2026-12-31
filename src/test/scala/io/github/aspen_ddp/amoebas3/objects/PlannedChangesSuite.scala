package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketSetting, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, ObjectVersion}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction, TransactionAborted}

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** The plans of `VersionStore` and `VersionRemovals`, staged by a caller of their own, against the requests that go by
  * the same plans; and what else a transaction of an application's needs beside them
  */
class PlannedChangesSuite extends VersionFixtures:

  override def testTimeout: FiniteDuration = 3.minutes

  private val IfMatch = Some(DeleteCondition(etag = Some("*")))
  private val Unmet = Some(DeleteCondition(etag = Some("other")))
  private val NoBypass: BypassGovernance = _ => false

  // -- The keys that changes are made at --

  /** What a key holds, for each versioning that a bucket can have then (None: never set) */
  private val held: List[(Option[BucketVersioning], List[String])] = List(
    None -> List("absent", "object", "tombstone"),
    Some(Enabled) -> List("absent", "object", "tombstone", "marker", "two objects"),
    Some(Suspended) -> List("absent", "object", "tombstone", "marker", "two objects", "null over null"))

  /** Puts what `what` says at each of `keys`, for each of the `whats`, in a bucket that gets the versioning `state`.
    * The data of each object is a segment
    */
  private def make(f: Fixture, state: Option[BucketVersioning], whats: List[String])(keys: String => List[String])
      : Future[BucketRecord] =
    def at(some: String*)(action: String => Future[Any]): Future[Any] =
      each(whats.filter(some.contains).flatMap(keys))(action)
    def put(seed: Int)(key: String): Future[Any] = f.put(key, bytesOf(5000, seed))
    for
      _ <- at("object", "tombstone", "marker", "two objects", "null over null")(put(1))
      _ <- at("tombstone")(f.remove(_))
      _ <- if state.isDefined then f.turn(Enabled) else Future.unit
      _ <- at("marker")(f.remove(_))
      _ <- at("two objects", "null over null")(put(2))
      _ <- state.fold(Future.unit)(f.turn)
      _ <- at("null over null")(put(3))
      record <- recordOf(f)
    yield
      record

  private def recordOf(f: Fixture): Future[BucketRecord] = f.buckets.getUnchecked(Bucket).map(_.get)

  /** `value` without what differs between two requests alike: ids, times, and where its data is */
  private def alike(value: IndexValue): IndexValue =
    def version(message: Option[ObjectVersion]): Option[ObjectVersion] = message.map: v =>
      ObjectVersion(isNull = v.isNull, lastPromotion = if v.lastPromotion == 0 then 0 else 1,
        noncurrentMillis = v.noncurrentMillis.sign,
        nullVersion = if v.nullVersion.isEmpty then ByteString.EMPTY else ByteString.copyFromUtf8("null"))
    value.value match
      case IndexValue.Value.Entry(entry) =>
        value.withEntry(entry.copy(writeId = ByteString.EMPTY, lastModifiedMillis = 0,
          data = IndexValue.ObjectEntry.Data.Empty, version = version(entry.version)))
      case IndexValue.Value.Marker(marker) =>
        value.withMarker(marker.copy(writeId = ByteString.EMPTY, createdMillis = 0, version = version(marker.version)))
      case _ => IndexEntries.tombstone(new UUID(0, 0), 0)

  /** All that the trees hold of `key`, the current value first, each with its content */
  private def state(f: Fixture, key: String): Future[Vector[(IndexValue, Seq[Byte])]] =
    for
      index <- f.index
      versions <- f.versionsOf(key)
      values = index.collect { case (`key`, value, _) => value } ++ versions.filterNot(_.current).map(_.value)
      contents <- each(values)(value => value.value.entry.fold(Future.successful(Seq.empty[Byte]))(f.content))
    yield
      values.map(alike).zip(contents)

  /** How many segments are queued to be freed, and how many tombstones to be purged */
  private def cleanups(f: Fixture): Future[(Int, Int)] =
    for
      _ <- waitForTransactionsToComplete()
      frees <- f.frees
      purges <- f.purges
    yield
      (frees.size, purges.map(_.keys.size).sum)

  private def minus(a: (Int, Int), b: (Int, Int)): (Int, Int) = (a._1 - b._1, a._2 - b._2)

  // -- Plans, and their staging --

  private def entryOf(bytes: Array[Byte], now: Long = System.currentTimeMillis()): IndexValue.ObjectEntry =
    val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
    IndexEntries.objectEntry("k", bytes.length, digests, Owner, ObjectMetadata(), ObjectAcl(), ObjectTags.Empty,
      UUID.randomUUID(), now, IndexValue.ObjectEntry.Data.Inline(ByteString.copyFrom(bytes)))

  private def planWrite(f: Fixture, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                        precondition: Option[WritePrecondition] = None): Future[(KeyView, VersionStore.PlannedWrite)] =
    val versions = f.store.versions
    for
      seen <- versions.reads.view(Bucket, record, key, VersionChange.Write(entry))
      write <- versions.planWrite(Bucket, record, key, seen, entry, precondition, takesOver = false)
    yield
      (seen, write)

  private def planDelete(f: Fixture, record: BucketRecord, key: String, condition: Option[DeleteCondition] = None,
                         deleteId: UUID = UUID.randomUUID(), now: Long = System.currentTimeMillis())
      : Future[Option[VersionRemovals.PlannedDelete]] =
    val versions = f.store.versions
    for
      seen <- versions.reads.view(Bucket, record, key, VersionChange.Delete(Owner, deleteId))
      delete <- versions.removals.planDelete(Bucket, record, key, seen, condition, deleteId, now)
    yield
      delete

  private def planRemoval(f: Fixture, record: BucketRecord, key: String, versionId: String,
                          condition: Option[DeleteCondition] = None, bypass: BypassGovernance = NoBypass)
      : Future[VersionRemovals.PlannedDelete] =
    val versions = f.store.versions
    for
      named <- VersionStore.Named.parse(versionId)
      found <- versions.reads.find(Bucket, record, key, named): (held, target) =>
        val id = target match
          case VersionStore.Target.Current(current) => Versions.idOf(current.value)
          case VersionStore.Target.Archived(id) => id
        versions.reads.viewOver(Bucket, record, key, VersionChange.Remove(Set(id)), held)
          .map(VersionStore.removalOf(_, named))
      removal <- versions.removals.planRemoval(Bucket, record, key, found.get, versionId, condition, bypass,
        System.currentTimeMillis())
    yield
      removal

  /** Stages `plan` alone, with `beside`, and commits it once `beforeCommit` completed. Answers the cleanups */
  private def commit(f: Fixture, record: BucketRecord, key: String, seen: KeyView, plan: VersionPlan,
                     dueFrom: Option[Long] = None, now: Long = System.currentTimeMillis())
                    (beside: Transaction => Unit = _ => (), beforeCommit: => Future[Any] = Future.unit)
      : Future[List[(CleanupEntry, Long)]] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: a key without a version")
      beside(tx)
      for
        cleanups <- f.store.versions.stage(Bucket, record, Vector((key, seen, plan)), UUID.randomUUID(), now, dueFrom)
        _ <- f.store.prepareCleanups(cleanups)
        _ <- beforeCommit
      yield
        cleanups

  /** Has `planned` and `requested` do the same to a key each, for all that a key can hold, and compares what they
    * answer, what the trees hold then, and what is queued. They are given what the key held
    */
  private def compared[A](f: Fixture, state: Option[BucketVersioning], whats: List[String])
                         (planned: (BucketRecord, String, String) => Future[A])
                         (requested: (String, String) => Future[A]): Future[Unit] =
    for
      record <- make(f, state, whats)(what => List(s"$what, planned", s"$what, requested"))
      _ <- each(whats): what =>
        for
          first <- cleanups(f)
          answer <- planned(record, s"$what, planned", what)
          second <- cleanups(f)
          expected <- requested(s"$what, requested", what)
          third <- cleanups(f)
          left <- this.state(f, s"$what, planned")
          expectedLeft <- this.state(f, s"$what, requested")
        yield
          withClue(s"$what, versioning $state: "):
            answer shouldBe expected
            left shouldBe expectedLeft
            minus(second, first) shouldBe minus(third, second)
    yield ()

  for (state, whats) <- held do
    val versioning = state.fold("never set")(_.toString)

    tested(s"a planned write staged alone does what a put does, versioning $versioning"): f =>
      val bytes = bytesOf(10, 9)
      // As far as two objects can be compared
      def shown(info: ObjectInfo): ObjectInfo =
        info.copy(key = "", lastModified = Instant.EPOCH, versionId = info.versionId.map(id => (id == "null").toString))
      compared(f, state, whats): (record, key, _) =>
        for
          (seen, write) <- planWrite(f, record, key, entryOf(bytes))
          _ <- commit(f, record, key, seen, write.plan)()
          held <- f.index.map(_.collectFirst { case (`key`, value, _) => value.getEntry })
        yield
          held shouldBe Some(write.entry)
          shown(write.info)
      .apply: (key, _) =>
        f.put(key, bytes).map(shown)

    tested(s"a planned delete does what a delete does, versioning $versioning"): f =>
      def shown(result: DeleteResult): (Option[Boolean], Boolean) =
        (result.versionId.map(_ == "null"), result.deleteMarker)
      compared(f, state, whats): (record, key, _) =>
        planDelete(f, record, key).flatMap:
          case None => Future.successful(shown(DeleteResult()))
          case Some(delete) =>
            commit(f, record, key, delete.seen, delete.plan)().map(_ => shown(delete.result))
      .apply: (key, _) =>
        f.remove(key).map(shown)

    tested(s"a planned removal does what a delete of a version does, versioning $versioning"): f =>
      // The current version, and then the null version, if there is one
      def ids(key: String): Future[List[String]] =
        f.versionsOf(key).map: versions =>
          (versions.headOption ++ versions.find(v => Versions.isNull(v.value))).map(v => Versions.shownId(v.value))
            .toList.distinct
      def shown(results: Vector[DeleteResult]): Vector[(Option[Boolean], Boolean)] =
        results.map(result => (result.versionId.map(_ == "null"), result.deleteMarker))
      compared(f, state, whats.filterNot(Set("absent", "tombstone"))): (record, key, _) =>
        ids(key).flatMap: named =>
          each(named): id =>
            planRemoval(f, record, key, id).flatMap: removal =>
              commit(f, record, key, removal.seen, removal.plan)().map(_ => removal.result)
        .map(shown)
      .apply: (key, _) =>
        ids(key).flatMap(named => each(named)(id => f.remove(key, Some(id)))).map(shown)

  // -- Data taken over --

  for state <- List(None, Some(Suspended)); (form, size) <- Sizes.tail do
    tested(s"a planned write that takes the data over frees none of it, versioning ${state.getOrElse("never set")}, " +
        s"of the $form"): f =>
      for
        _ <- state.fold(Future.unit)(_ => f.turn(Enabled))
        // Of an id, which stays
        _ <- state.fold(Future.unit)(_ => f.put("k", bytesOf(size, 1)).map(_ => ()))
        _ <- state.fold(Future.unit)(f.turn)
        _ <- f.put("k", bytesOf(size, 2))
        record <- recordOf(f)
        held <- f.versionsOf("k").map(_.head)
        entry = IndexEntries.copyEntry(held.entry, Owner, Some(ObjectMetadata(contentType = Some("a/b"))), ObjectAcl(),
          None, UUID.randomUUID(), System.currentTimeMillis(), held.entry.data)
        seen <- f.store.versions.reads.view(Bucket, record, "k", VersionChange.Write(entry))
        freeing <- f.store.versions.planWrite(Bucket, record, "k", seen, entry, None, takesOver = false)
        write <- f.store.versions.planWrite(Bucket, record, "k", seen, entry, None, takesOver = true)
        _ <- commit(f, record, "k", seen, write.plan)()
        _ <- waitForTransactionsToComplete()
        frees <- f.frees
        _ <- f.drain()
        contents <- f.contents("k")
        head <- f.head("k")
        counts <- f.versionsOf("k").flatMap(countsOf)
      yield
        // The plan would have freed it, so it is the flag that keeps it
        freeing.plan.freed should have size 1
        write.plan.freed shouldBe empty
        frees shouldBe empty
        contents shouldBe (2 :: state.toList.map(_ => 1)).map(bytesOf(size, _).toSeq).toVector
        head.metadata.contentType shouldBe Some("a/b")
        counts shouldBe (if form == "root object" then Set(1L) else Set.empty)

  tested("a planned write over a version that it archives leaves its data to that version"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.put("k", bytesOf(5000, 1))
      record <- recordOf(f)
      (seen, write) <- planWrite(f, record, "k", entryOf(bytesOf(10, 2)))
      held <- f.versionsOf("k").map(_.head)
    yield
      write.plan.freed shouldBe empty
      SourceContent.isReplaced(ObjectStore.HeldEntry(record, held.value, seen.indexRevision.get, Place.Index),
        record) shouldBe false

  // -- What plans refuse --

  tested("a planned removal of a locked version fails as ObjectLockRules.refusal, after its condition"): f =>
    val governance = ObjectLock(Some(ObjectRetention(RetentionMode.Governance, Instant.now().plusSeconds(3600))))
    for
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      info <- f.put("k", bytesOf(10, 1), governance)
      record <- recordOf(f)
      id = info.versionId.get
      denied <- planRemoval(f, record, "k", id).failed
      unmet <- planRemoval(f, record, "k", id, Unmet).failed
      passed <- planRemoval(f, record, "k", id, bypass = _ => true)
      // A marker over it destroys nothing
      marker <- planDelete(f, record, "k")
    yield
      denied shouldBe ObjectLockRules.refusal
      unmet shouldBe a[S3Error.PreconditionFailed]
      passed.result shouldBe DeleteResult(Some(id))
      marker.map(_.result.deleteMarker) shouldBe Some(true)

  for (state, whats) <- held do
    tested(s"conditions fail with their S3Error, versioning ${state.fold("never set")(_.toString)}"): f =>
      val entry = entryOf(bytesOf(10, 1))
      for
        record <- make(f, state, whats)(List(_))
        exists <- planWrite(f, record, "object", entry, Some(WritePrecondition.IfNoneMatch)).failed
        other <- planWrite(f, record, "object", entry, Some(WritePrecondition.IfMatch("other"))).failed
        missing <- each(whats.filterNot(what => what.contains("object") || what.contains("over"))): what =>
          for
            unmet <- planWrite(f, record, what, entry, Some(WritePrecondition.IfMatch("*"))).failed
            _ <- planWrite(f, record, what, entry, Some(WritePrecondition.IfNoneMatch))
          yield
            unmet shouldBe S3Error.NoSuchKey(what)
        unmet <- planDelete(f, record, "object", Unmet).failed
        met <- planDelete(f, record, "object", IfMatch)
        absent <- planDelete(f, record, "absent", IfMatch)
        emptied <- planDelete(f, record, "tombstone", IfMatch)
        marked <-
          if whats.contains("marker") then planDelete(f, record, "marker", Unmet).failed.map(Some(_))
          else Future.successful(None)
      yield
        exists shouldBe S3Error.PreconditionFailed("If-None-Match")
        other shouldBe S3Error.PreconditionFailed("If-Match")
        missing should not be empty
        unmet shouldBe S3Error.PreconditionFailed("If-Match")
        met should not be empty
        (absent, emptied) shouldBe (None, None)
        marked.foreach(_ shouldBe Unmet.get.overDeleteMarker)

  for state <- List(None, Some(Enabled)) do
    tested("a planned write too large for the index is InvalidRequest, after its condition, versioning " +
        state.fold("never set")(_.toString)): f =>
      val entry = entryOf(bytesOf(10, 1))
        .withInline(ByteString.copyFrom(new Array[Byte](2 * Service.TreeNodeSize)))
      for
        record <- make(f, state, List("object"))(List(_))
        tooLarge <- planWrite(f, record, "object", entry).failed
        unmet <- planWrite(f, record, "object", entry, Some(WritePrecondition.IfNoneMatch)).failed
      yield
        tooLarge shouldBe a[S3Error.InvalidRequest]
        unmet shouldBe a[S3Error.PreconditionFailed]

  // -- When cleanups are due --

  tested("dueFrom moves due times only"): f =>
    val now = 1_000_000L
    for
      record <- make(f, None, List("object"))(_ => List("a", "b"))
      a <- planDelete(f, record, "a", now = now)
      b <- planDelete(f, record, "b", now = now)
      without <- commit(f, record, "a", a.get.seen, a.get.plan, now = now)()
      moved <- commit(f, record, "b", b.get.seen, b.get.plan, Some(now + 60000), now)()
      index <- f.index
    yield
      without should have size 2
      moved.map(_._1.entry.getClass) shouldBe without.map(_._1.entry.getClass)
      moved.map(_._2) shouldBe without.map(_._2 + 60000)
      index.map(_._2.getTombstone.deletedMillis) shouldBe Vector(now, now)

  // -- What a transaction that commits late needs besides --

  tested("a guard of the lifecycle rules' key lets a write commit, unless the versioning changed"): f =>
    val settings = new BucketSettings(f.gateway.service, f.buckets)
    def write(key: String, beforeCommit: => Future[Any]): Future[Any] =
      for
        record <- recordOf(f)
        read <- settings.readObject(Bucket, record, BucketSetting.Lifecycle)
        (seen, planned) <- planWrite(f, record, key, entryOf(bytesOf(10, 1)))
        _ <- commit(f, record, key, seen, planned.plan)(
          tx => BucketSettings.prepareGuardLifecycle(read)(using tx), beforeCommit)
      yield ()
    for
      _ <- write("a", Future.unit)
      _ <- waitForTransactionsToComplete()
      err <- write("b", f.turn(Enabled).flatMap(_ => waitForTransactionsToComplete())).failed
      objects <- f.objects
    yield
      err shouldBe a[TransactionAborted]
      objects shouldBe Vector("a")

  tested("a guard of a lifecycle rules' key that is missing fails"): f =>
    val settings = new BucketSettings(f.gateway.service, f.buckets)
    for
      read <- settings.readObject(Bucket, f.record, BucketSetting.Lifecycle)
      without = new KeyValueObjectState(read.pointer, read.revision, read.refcount, read.timestamp, read.readTimestamp,
        read.ida, read.minimum, read.maximum, read.left, read.right, read.contents - BucketSetting.Lifecycle.key)
      err <- client.transact: tx =>
        BucketSettings.prepareGuardLifecycle(without)(using tx)
        Future.unit
      .failed
    yield
      err shouldBe an[IllegalStateException]

  tested("a timeout runs once its limit passed, unless it is called off, which drops it from the timer"): f =>
    val ran = new AtomicInteger
    val before = f.gateway.pendingTimeouts
    val callOff = f.gateway.timeout(100.millis)(ran.addAndGet(1))
    val calledOff = f.gateway.timeout(30.seconds)(ran.addAndGet(10))
    val pending = f.gateway.pendingTimeouts
    calledOff()
    val left = f.gateway.pendingTimeouts
    for
      _ <- client.after(500.millis)
      _ = callOff()
    yield
      (pending - before, left - before) shouldBe (2, 1)
      ran.get shouldBe 1

  atest("a timeout of a stopped gateway is IllegalStateException, and one pending as it stopped never runs"):
    val ran = new AtomicInteger
    for
      f <- setup()
      _ = f.gateway.timeout(100.millis)(ran.incrementAndGet())
      _ = f.gateway.stop()
      _ <- client.after(300.millis)
    yield
      an[IllegalStateException] should be thrownBy f.gateway.timeout(1.milli)(ran.incrementAndGet())
      ran.get shouldBe 0
