package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Future

/** Copies of a version named by its id, and copies whose outcome is unknown and whose source refuses them then */
class VersionedCopySuite extends VersionFixtures:

  private val Null = Some(VersionIds.Null)
  private val NoVersion = "0" * 32
  private val Garbage = Array[Byte](-1, -1, -1)
  private val Other = "bucket-b"

  private val Large = Sizes(2)._2

  private def seams(f: Fixture): VersionSeams = f.store.asInstanceOf[VersionSeams]

  /** `k` with the null version 1 and then 2 and 3, under ids, in a bucket that is Enabled. Answers those ids */
  private def threeVersions(f: Fixture, size: Int): Future[(Some[String], Some[String])] =
    for
      _ <- f.put("k", bytesOf(size, 1))
      _ <- f.turn(Enabled)
      second <- f.put("k", bytesOf(size, 2))
      third <- f.put("k", bytesOf(size, 3))
    yield
      (Some(second.versionId.get), Some(third.versionId.get))

  private def seeds(size: Int, seeds: Int*): Vector[Seq[Byte]] = seeds.toVector.map(bytesOf(size, _).toSeq)

  // -- Of every place and form --

  for (form, size) <- Sizes do
    tested(s"a copy of a version, archived, null or current, to another key and bucket, of the $form"): f =>
      def bytesIn(bucket: String, key: String): Future[Seq[Byte]] =
        f.store.get(GetObjectRequest(Authorize.Always, bucket, key))
          .flatMap(data => ByteStream.readAll(data.body, 1L << 24)).map(_.toSeq)
      for
        _ <- f.buckets.create(Other, Owner)
        (second, third) <- threeVersions(f, size)
        _ <- f.tagged("k", second, "a" -> "1")
        before <- f.versionsOf("k")
        _ <- each(List(Null -> 1, second -> 2, third -> 3)): (id, seed) =>
          @volatile var seen = List.empty[ObjectInfo]
          def select(info: ObjectInfo) =
            seen = info :: seen
            Right(())
          for
            source <- f.head("k", id)
            here <- f.copyVersion("k", id, s"copy $seed", select = select)
            there <- f.copyVersion("k", id, s"copy $seed", Other, select)
            read <- each(List(Bucket, Other))(bytesIn(_, s"copy $seed"))
            headed <- f.head(s"copy $seed")
          yield
            withClue(s"$id: "):
              seen shouldBe List(source, source)
              read shouldBe Vector.fill(2)(bytesOf(size, seed).toSeq)
              headed shouldBe here
              here.versionId.get should not be id.get
              there.versionId shouldBe None
              for made <- List(here, there) do
                (made.etag, made.size, made.tags) shouldBe (source.etag, source.size, source.tags)
        after <- f.versionsOf("k")
        counts <- countsOf(after)
        // What a copy in a bucket of its own holds goes with it
        _ <- each(1 to 3)(i => f.store.delete(DeleteObjectRequest(Authorize.Always, Other, s"copy $i")))
        _ <- f.drain()
        countsAfter <- countsOf(after)
      yield
        after shouldBe before
        counts shouldBe (if size == Large then Set(3L) else Set.empty)
        countsAfter shouldBe (if size == Large then Set(2L) else Set.empty)

    tested(s"an old version restored onto its key when Enabled is the current version again, of the $form"): f =>
      for
        (second, third) <- threeVersions(f, size)
        _ <- f.tagged("k", second, "a" -> "1")
        restored <- f.copyVersion("k", second, "k")
        first <- f.copyVersion("k", Null, "k")
        // The current version by its id is archived, as by any write
        again <- f.copyVersion("k", first.versionId, "k")
        frees <- f.frees
        versions <- f.versionsOf("k")
        counts <- countsOf(versions)
        contents <- f.contents("k")
      yield
        frees shouldBe empty
        contents shouldBe seeds(size, 1, 1, 2, 3, 2, 1)
        restored.tags shouldBe ObjectTags.stored(Seq("a" -> "1"))
        List(again, first, restored).map(_.versionId.get) shouldBe versions.take(3).map(_.id.render)
        counts shouldBe (if size == Large then Set(1L, 2L, 3L) else Set.empty)

    tested(s"an old version restored onto its key when Suspended, its data and no other's kept, of the $form"): f =>
      for
        (second, third) <- threeVersions(f, size)
        _ <- f.turn(Suspended)
        // The null version is archived, and the copy removes it, though it is what is copied
        ofNull <- f.copyVersion("k", Null, "k")
        contentsOfNull <- f.contents("k")
        _ <- f.drain()
        countsOfNull <- f.versionsOf("k").flatMap(countsOf)
        readOfNull <- f.contents("k")
        ofId <- f.copyVersion("k", second, "k")
        _ <- f.drain()
        versions <- f.versionsOf("k")
        counts <- countsOf(versions)
        contents <- f.contents("k")
      yield
        (ofNull.versionId, ofId.versionId) shouldBe (Null, Null)
        contentsOfNull shouldBe seeds(size, 1, 3, 2)
        readOfNull shouldBe contentsOfNull
        countsOfNull shouldBe (if size == Large then Set(1L) else Set.empty)
        contents shouldBe seeds(size, 2, 3, 2)
        counts shouldBe (if size == Large then Set(1L, 2L) else Set.empty)

  atest("the commit of a copy that shares data requires its source once: guarded, replaced or removed"):
    audited: audit =>
      /** What the transactions built from the `from`th on require of `key`, but for its node to have it in its range */
      def required(key: Key, from: Int): List[Any] =
        audit.built.toList.drop(from).flatMap(_.description.requirements).collect:
          case update: KeyValueUpdate => update.requirements.filter(_.key == key)
            .filterNot(_.isInstanceOf[KeyValueUpdate.WithinRange])
          case guard: SharedKeyGuard => guard.items.filter(_.key == key)
        .flatten
      for
        base <- setup()
        f = base.through(new VersionSeams(base.gateway, base.buckets))
        (second, third) <- threeVersions(f, Large)
        stored <- f.versionsOf("k")
        archived = stored.tail.map(v => VersionId.treeKey("k", v.id))
        copies = List((Enabled, second, "copy", archived(0)), (Enabled, second, "k", archived(0)),
          (Enabled, None, "copy", IndexEntries.indexKey("k")), (Enabled, None, "k", IndexEntries.indexKey("k")),
          (Suspended, second, "copy", archived(0)), (Suspended, Null, "copy", archived(1)),
          (Suspended, Null, "k", archived(1)))
        seen <- each(copies): (state, id, to, key) =>
          for
            _ <- f.turn(state)
            _ <- waitForTransactionsToComplete()
            before = audit.built.size
            _ <- f.copyVersion("k", id, to)
          yield
            (state, id, to) -> required(key, before)
      yield
        seen.filter(_._2.size != 1) shouldBe empty

  // -- Refusals --

  tested("a delete marker or a version that is not there is no source, and what is no id is refused"): f =>
    for
      (second, _) <- threeVersions(f, 10)
      marker <- f.remove("k").map(_.versionId)
      byId <- f.copyVersion("k", marker, "copy").failed
      read <- f.head("k", marker).failed
      plain <- f.copyVersion("k", None, "copy").failed
      missing <- f.copyVersion("k", Some(NoVersion), "copy").failed
      notIds <- each(List("", "x", "A" * 32, "0" * 31, "0" * 33, "Null"))(id =>
        f.copyVersion("k", Some(id), "copy").failed.map(id -> _))
      // Without a word on the target, whose condition would fail
      conditional <- f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, "copy",
        CopySource(Bucket, "k", Some(NoVersion)), Owner, precondition = Some(WritePrecondition.IfMatch("x")))).failed
      nothing <- f.head("copy").failed
      // Restores the object
      _ <- f.copyVersion("k", second, "k")
      bytes <- f.bytes("k")
    yield
      byId shouldBe read
      byId shouldBe a[S3Error.DeleteMarkerRead]
      plain shouldBe S3Error.NoSuchKey("k", marker = marker)
      missing shouldBe S3Error.NoSuchVersion("k", NoVersion)
      conditional shouldBe missing
      for (id, failed) <- notIds do
        failed shouldBe S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> id))
      nothing shouldBe S3Error.NoSuchKey("copy")
      bytes shouldBe bytesOf(10, 2).toSeq

  tested("in a bucket whose versioning was never set null is the source, and neither it nor the copy shows an id"): f =>
    @volatile var seen = List.empty[Option[String]]
    for
      _ <- f.put("k", bytesOf(Large, 1))
      made <- f.copyVersion("k", Null, "copy", select = info => { seen = info.versionId :: seen; Right(()) })
      ontoItself <- f.copyVersion("k", Null, "k")
      stored <- f.versionsOf("k").map(_.head.id.render)
      byId <- f.copyVersion("k", Some(stored), "copy").failed
      counts <- f.versionsOf("k").flatMap(countsOf)
      frees <- f.frees
    yield
      seen shouldBe List(None)
      (made.versionId, ontoItself.versionId) shouldBe (None, None)
      byId shouldBe S3Error.NoSuchVersion("k", stored)
      counts shouldBe Set(2L)
      frees shouldBe empty

  tested("a damaged version is no source, archived or current again, and nothing is written"): f =>
    for
      (second, third) <- threeVersions(f, 10)
      _ <- f.overwriteArchived("k", VersionId.parse(second.value).get, Garbage)
      archived <- f.copyVersion("k", second, "k").failed
      _ <- f.remove("k", third)
      current <- each(List(second, None))(f.copyVersion("k", _, "copy").failed)
      // Another version is
      _ <- f.copyVersion("k", Null, "copy")
      versions <- f.versionsOf("k")
    yield
      archived shouldBe an[IllegalStateException]
      all(current) shouldBe an[IllegalStateException]
      versions should have size 2

  // -- The source changed under the copy --

  /** Where a copy is when its source changes: its entry is read; its data is, and its own key is about to be; what it
    * writes is about to be staged; all is staged
    */
  private enum When:
    case EntryRead, DataRead, Staging, Prepared

  /** Runs `change` once, when the next copy is there */
  private def meanwhile(f: Fixture, when: When)(change: => Future[Any]): AtomicBoolean =
    val done = new AtomicBoolean
    val once: Int => Future[Any] = _ => if done.compareAndSet(false, true) then change else Future.unit
    when match
      case When.EntryRead => seams(f).atCopyRead = once
      case When.DataRead => seams(f).beforeView = once
      case When.Staging => seams(f).beforeIndexWrite = once
      case When.Prepared => seams(f).atPrepared = once
    done

  for (form, size) <- Sizes; when <- When.values; to <- List("copy", "k") do
    val target = if to == "k" then "its own key" else "another"

    tested(s"a version that becomes current again under its copy onto $target ($when) is copied, of the $form"): f =>
      for
        (second, third) <- threeVersions(f, size)
        done = meanwhile(f, when)(f.remove("k", third))
        made <- f.copyVersion("k", second, to)
        contents <- f.contents(to)
        source <- f.bytes("k", second)
        counts <- f.versionsOf(to).flatMap(countsOf)
      yield
        done.get shouldBe true
        contents shouldBe (if to == "k" then seeds(size, 2, 2, 1) else seeds(size, 2))
        source shouldBe bytesOf(size, 2).toSeq
        if size == Large then counts should contain (2L) else counts shouldBe empty

    tested(s"a current version archived under its copy onto $target ($when) is copied, of the $form"): f =>
      for
        (_, third) <- threeVersions(f, size)
        done = meanwhile(f, when)(f.put("k", bytesOf(size, 4)))
        made <- f.copyVersion("k", third, to)
        contents <- f.contents(to)
        counts <- f.versionsOf(to).flatMap(countsOf)
      yield
        done.get shouldBe true
        contents shouldBe (if to == "k" then seeds(size, 3, 4, 3, 2, 1) else seeds(size, 3))
        if size == Large then counts should contain (2L) else counts shouldBe empty

    // A copy that has data of its own needs its source no more once it was read
    val made = size != Large
    tested(s"a version deleted under its copy onto $target ($when) is ${if made then "copied as it was read" else
        "NoSuchVersion, and nothing is written"}, of the $form"): f =>
      for
        (second, _) <- threeVersions(f, size)
        done = meanwhile(f, when)(f.remove("k", second))
        outcome <- f.copyVersion("k", second, to).map(Right(_)).recover(Left(_))
        contents <- f.contents(to)
        left <- f.contents("k")
      yield
        done.get shouldBe true
        contents shouldBe (if made then seeds(size, 2) else Vector.empty) ++
          (if to == "k" then seeds(size, 3, 1) else Vector.empty)
        if made then
          outcome.isRight shouldBe true
        else
          outcome shouldBe Left(S3Error.NoSuchVersion("k", second.value))
          left shouldBe seeds(size, 3, 1)

  for (form, size) <- Sizes; when <- When.values do
    tested(s"the null version tagged anew under a copy that removes it ($when): the copy has the new tags, $form"): f =>
      for
        _ <- threeVersions(f, size)
        _ <- f.tagged("k", Null, "a" -> "1")
        _ <- f.turn(Suspended)
        done = meanwhile(f, when)(f.tagged("k", Null, "a" -> "2"))
        made <- f.copyVersion("k", Null, "k")
        contents <- f.contents("k")
      yield
        done.get shouldBe true
        made.tags shouldBe ObjectTags.stored(Seq("a" -> "2"))
        contents shouldBe seeds(size, 1, 3, 2)

    tested(s"the null version current again under a copy that would remove it, and tagged ($when), $form"): f =>
      // Data of its own, and what goes with it, a copy takes as it was read, if its write finds the change already made
      val isAsRead = size != Large && (when == When.EntryRead || when == When.DataRead)
      for
        (second, third) <- threeVersions(f, size)
        _ <- f.turn(Suspended)
        done = meanwhile(f, when)(each(List(second, third))(f.remove("k", _))
          .flatMap(_ => f.tagged("k", None, "a" -> "2")))
        made <- f.copyVersion("k", Null, "k")
        contents <- f.contents("k")
        counts <- f.versionsOf("k").flatMap(countsOf)
      yield
        done.get shouldBe true
        made.tags shouldBe (if isAsRead then ObjectTags.Empty else ObjectTags.stored(Seq("a" -> "2")))
        contents shouldBe seeds(size, 1)
        counts shouldBe (if size == Large then Set(1L) else Set.empty)

  for (form, size) <- Sizes.tail do
    tested(s"a version deleted and its data freed before its copy reads that is NoSuchVersion, of the $form"): f =>
      for
        (second, _) <- threeVersions(f, size)
        done = meanwhile(f, When.EntryRead)(f.remove("k", second).flatMap(_ => f.drain()))
        failed <- f.copyVersion("k", second, "copy").failed
      yield
        done.get shouldBe true
        failed shouldBe S3Error.NoSuchVersion("k", second.value)

  tested("copies of the versions of a key at once, onto it and others, while it is written: every count is right"): f =>
    for
      (second, third) <- threeVersions(f, Large)
      base = f.copy(through = None)
      _ <- Future.sequence(List(base.copyVersion("k", second, "k"), base.copyVersion("k", second, "a"),
        base.copyVersion("k", Null, "k"), base.copyVersion("k", third, "b"), base.put("k", bytesOf(Large, 4)),
        base.copyVersion("k", second, "b"), base.tagged("k", second, "a" -> "1"), base.remove("k", third)))
      _ <- f.drain()
      versions <- f.versions.map(_.values.flatten.toVector)
      naming = versions.flatMap(v => IndexEntries.rootObject(v.entry)).groupBy(identity)
      counts <- each(naming.toSeq)((root, named) =>
        RootObjects.read(client, root, client.settledReader).map(info => (named.size.toLong, info.count)))
    yield
      counts should have size 4
      for (named, count) <- counts do count shouldBe named

  // -- Unknown outcomes --

  /** A store that takes the first attempt of unknown outcome for one that did not commit: it had not yet when the retry
    * looked. `beforeRetry` runs then
    */
  private class LateStore(gateway: Gateway, buckets: BucketRegistry, beforeRetry: () => Future[Any])
      extends VersionSeams(gateway, buckets):
    val recognitions = new AtomicInteger
    override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                                required: Option[ObjectRevision])
        : Future[ObjectStore.PutRecognition] =
      if recognitions.incrementAndGet() == 1 then
        beforeRetry().map(_ => ObjectStore.PutRecognition.NotCommitted)
      else
        super.recognisedPut(name, record, key, writeId, required)

  /** `f` through a LateStore. Its next copy to `to` commits if `committed`, and is told in either case that the outcome
    * is unknown
    */
  private def late(f: Fixture, to: String, committed: Boolean)(beforeRetry: => Future[Any])
      : Future[(LateStore, Fixture)] =
    waitForTransactionsToComplete().map: _ =>
      val store = new LateStore(f.gateway, f.buckets, () => beforeRetry)
      if committed then net.reportCommitAsUnknown(writes(to))
      else store.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
      (store, f.through(store))

  private val states = List(None, Some(Enabled), Some(Suspended))

  for state <- states; (form, size) <- Sizes do
    val versioning = state.getOrElse("never set")

    tested(s"a copy onto itself that commits late is not refused for its own object by x-amz-copy-source-if-" +
        s"unmodified-since, versioning $versioning, of the $form"): f =>
      for
        old <- f.put("k", bytesOf(size, 1))
        _ <- state.fold(Future.unit)(f.turn)
        (store, retried) <- late(f, "k", committed = true)(Future.unit)
        request = CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, "k", CopySource(Bucket, "k"), Owner,
          Some(ObjectMetadata(contentType = Some("a/b"))), info =>
            Either.cond(!info.lastModified.isAfter(old.lastModified), (),
              S3Error.PreconditionFailed("x-amz-copy-source-If-Unmodified-Since")))
        // Else the copy may be no later than its source
        _ = while !Instant.now().isAfter(old.lastModified.plusMillis(1)) do Thread.sleep(1)
        made <- retried.store.copy(request)
        now <- f.head("k")
        contents <- f.contents("k")
      yield
        net.pendingUnknownCommits shouldBe 0
        store.recognitions.get shouldBe 1
        store.staged should have size 1
        made shouldBe now
        made.metadata.contentType shouldBe Some("a/b")
        contents shouldBe seeds(size, List.fill(if state.contains(Enabled) then 2 else 1)(1)*)

    for committed <- List(true, false) do
      tested(s"a copy of unknown outcome that ${if committed then "commits late" else "did not commit"}, its source " +
          s"deleted since, ${if committed then "is answered as made" else "says so"}, versioning $versioning, " +
          s"of the $form"): f =>
        for
          source <- f.put("k", bytesOf(size, 1))
          _ <- state.fold(Future.unit)(f.turn)
          id = state.fold(None)(_ => Null)
          (store, retried) <- late(f, "copy", committed)(f.remove("k", Null))
          outcome <- retried.copyVersion("k", id, "copy").map(Right(_)).recover(Left(_))
          contents <- f.contents("copy")
          head <- f.head("copy").map(Right(_)).recover(Left(_))
        yield
          store.recognitions.get shouldBe 1
          store.staged should have size 1
          if committed then
            outcome shouldBe head
            outcome.isRight shouldBe true
            contents shouldBe seeds(size, 1)
          else
            outcome shouldBe Left(id.fold(S3Error.NoSuchKey("k"))(S3Error.NoSuchVersion("k", _)))
            contents shouldBe empty

  for state <- states; committed <- List(true, false) do
    tested(s"a copy of unknown outcome that ${if committed then "commits late" else "did not commit"}, its source " +
        s"private since: ${if committed then "answered as made" else "ServiceUnavailable"}, versioning " +
        s"${state.getOrElse("never set")}"): f =>
      def select(info: ObjectInfo) = Either.cond(info.acl.canned == CannedAcl.PublicRead, (), S3Error.AccessDenied())
      for
        _ <- f.put("k", bytesOf(10, 1))
        _ <- f.closed("k", None, CannedAcl.PublicRead)
        _ <- state.fold(Future.unit)(f.turn)
        (_, retried) <- late(f, "copy", committed)(f.closed("k", None, CannedAcl.Private))
        outcome <- retried.copyVersion("k", None, "copy", select = select).map(Right(_)).recover(Left(_))
        head <- f.head("copy").map(Right(_)).recover(Left(_))
      yield
        if committed then
          outcome.isRight shouldBe true
          outcome shouldBe head
        else
          outcome shouldBe Left(S3Error.ServiceUnavailable())
          head shouldBe Left(S3Error.NoSuchKey("copy"))

  tested("a copy that commits late, and is overwritten before its source refuses the retry, is answered as made"): f =>
    for
      (second, _) <- threeVersions(f, Large)
      (_, retried) <- late(f, "copy", committed = true)(
        f.put("copy", bytesOf(10, 5)).flatMap(_ => f.remove("k", second)))
      made <- retried.copyVersion("k", second, "copy")
      versions <- f.versionsOf("copy")
      contents <- f.contents("copy")
    yield
      contents shouldBe Vector(bytesOf(10, 5).toSeq, bytesOf(Large, 2).toSeq)
      made.versionId shouldBe Some(versions.last.id.render)

  for to <- List("copy", "k") do
    tested(s"a copy of a version onto $to whose outcome is unknown, committed or not, is made and counted once"): f =>
      for
        (second, _) <- threeVersions(f, Large)
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(writes(to))
        committed <- f.copyVersion("k", second, to)
        first <- f.versionsOf("k").flatMap(vs => countsOf(vs.filter(v => second.contains(v.id.render))))
        prepares = new AtomicInteger
        _ = seams(f).atPrepared = _ =>
          if prepares.incrementAndGet() == 1 then Future.failed(unknown()) else Future.unit
        again <- f.copyVersion("k", second, to)
        counts <- f.versionsOf("k").flatMap(vs => countsOf(vs.filter(v => second.contains(v.id.render))))
        ids <- f.versionsOf(to).map(_.take(2).map(_.id.render))
      yield
        net.pendingUnknownCommits shouldBe 0
        prepares.get shouldBe 2
        ids shouldBe Vector(again.versionId.get, committed.versionId.get)
        (first, counts) shouldBe (Set(2L), Set(3L))
