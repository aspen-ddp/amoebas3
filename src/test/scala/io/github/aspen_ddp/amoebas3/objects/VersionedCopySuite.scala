package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.auth.{CredentialProvider, Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Error, S3Handler}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import java.security.MessageDigest
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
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

    tested("the null version current again under a copy that would remove it, and tagged " +
        s"($when): the copy has the tags, $form"): f =>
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
        made.tags shouldBe ObjectTags.stored(Seq("a" -> "2"))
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

  /** The caller of a copy as the library's core is: it keeps what it judged last, and answers a copy by that. It may
    * read the source by its ACL alone, but in a bucket recreated since (`mayStill` false) by nothing
    */
  private class Caller(mayStill: => Boolean = true):
    @volatile var seen: Option[ObjectInfo] = None
    @volatile var judged = false
    val shown = new AtomicInteger

    val authorizeSource: Authorize = _ =>
      judged = false
      Right(())

    def select(info: ObjectInfo): Either[S3Error, Unit] =
      shown.incrementAndGet()
      seen = Some(info)
      judged = info.acl.canned == CannedAcl.PublicRead && mayStill
      Either.cond(judged, (), S3Error.AccessDenied())

    def copy(f: Fixture, source: CopySource, to: String): Future[Either[Throwable, ObjectInfo]] =
      f.store.copy(CopyObjectRequest(Authorize.Always, authorizeSource, Bucket, to, source, Owner, None, select))
        .map(made => Either.cond(judged, made, S3Error.AccessDenied())).recover(Left(_))

  /** `k` in `bucket`, which its ACL lets anyone read. Answers its info */
  private def readable(f: Fixture, bucket: String, seed: Int): Future[ObjectInfo] =
    val bytes = bytesOf(10, seed)
    val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
    for
      _ <- f.store.put(PutObjectRequest(Authorize.Always, bucket, "k", bytes.length, ByteStream(bytes),
        Future.successful(digests), Owner, acl = ObjectAcl(CannedAcl.PublicRead)))
      info <- f.store.head(HeadObjectRequest(Authorize.Always, bucket, "k"))
    yield info

  for state <- states; committed <- List(true, false) do
    val versioning = state.getOrElse("never set")
    val outcome = if committed then "commits late" else "did not commit"

    tested(s"a copy of unknown outcome that $outcome, its source private since, is " +
        s"${if committed then "judged on what it copied" else "ServiceUnavailable"}, versioning $versioning"): f =>
      val caller = new Caller
      for
        _ <- readable(f, Bucket, 1)
        _ <- state.fold(Future.unit)(f.turn)
        source <- f.head("k")
        (_, retried) <- late(f, "copy", committed)(f.closed("k", None, CannedAcl.Private))
        outcome <- caller.copy(retried, CopySource(Bucket, "k"), "copy")
        head <- f.head("copy").map(Right(_)).recover(Left(_))
      yield
        if committed then
          outcome shouldBe head
          outcome.isRight shouldBe true
          caller.seen shouldBe Some(source)
          caller.shown.get shouldBe 3
        else
          outcome shouldBe Left(S3Error.ServiceUnavailable())
          head shouldBe Left(S3Error.NoSuchKey("copy"))

    // Without versions the retry replaces what committed late by a copy of the new source
    val isFirst = committed && state.isDefined
    tested(s"a copy of unknown outcome that $outcome, its source overwritten since, names the source it is of, " +
        s"versioning $versioning"): f =>
      val caller = new Caller
      for
        _ <- readable(f, Bucket, 1)
        _ <- state.fold(Future.unit)(f.turn)
        first <- f.head("k")
        (_, retried) <- late(f, "copy", committed)(readable(f, Bucket, 2))
        outcome <- caller.copy(retried, CopySource(Bucket, "k"), "copy")
        second <- f.head("k")
        contents <- f.contents("copy")
      yield
        contents shouldBe seeds(10, if isFirst then 1 else 2)
        outcome.map(_.etag) shouldBe Right((if isFirst then first else second).etag)
        caller.seen shouldBe Some(if isFirst then first else second)

    tested(s"a copy onto itself of unknown outcome that $outcome is judged on its source, versioning $versioning"): f =>
      val caller = new Caller
      for
        _ <- readable(f, Bucket, 1)
        _ <- state.fold(Future.unit)(f.turn)
        source <- f.head("k")
        // Private, as a copy is, so that a retry is refused for it
        (_, retried) <- late(f, "k", committed)(Future.unit)
        outcome <- caller.copy(retried, CopySource(Bucket, "k"), "k")
        now <- f.head("k")
      yield
        outcome shouldBe Right(now)
        now.acl.canned shouldBe CannedAcl.Private
        caller.seen shouldBe Some(source)
        caller.shown.get shouldBe (if committed then 3 else 2)

  for isAllowed <- List(true, false) do
    tested("a copy that commits late, its source's bucket recreated since without the source, is " +
        (if isAllowed then "judged again on what it copied" else "ServiceUnavailable if that is refused now")): f =>
      @volatile var isRecreated = false
      val caller = new Caller(isAllowed || !isRecreated)
      for
        _ <- f.buckets.create(Other, Owner)
        source <- readable(f, Other, 1)
        // The index's first node, whose creation `late` does not know for a write of the key
        _ <- f.put("another", bytesOf(10, 9))
        (_, retried) <- late(f, "copy", committed = true):
          for
            _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Other, "k"))
            _ <- f.buckets.delete(Other, f.gateway, Authorize.Always)
            _ <- f.buckets.create(Other, Owner)
          yield
            isRecreated = true
        outcome <- caller.copy(retried, CopySource(Other, "k"), "copy")
        head <- f.head("copy")
      yield
        outcome shouldBe (if isAllowed then Right(head) else Left(S3Error.ServiceUnavailable()))
        caller.seen shouldBe Some(source)
        caller.shown.get shouldBe 2

  /** `PUT /bucket/key` with `headers`, signed with `credentials`, through the library's handler over `f`'s store */
  private def put(f: Fixture, credentials: Credentials, path: String, headers: (String, String)*)
      : Future[HttpResponse] =
    val time = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(Instant.now())
    val (date, region) = (time.take(8), "us-east-1")
    val all = Seq("host" -> "localhost", "x-amz-content-sha256" -> SigV4.EmptySha256, "x-amz-date" -> time) ++ headers
    val names = all.map(_._1).sorted
    val canonical = SigV4.canonicalRequest("PUT", path, "", Headers(all*), names, SigV4.EmptySha256)
    val scope = SigV4.scope(date, region, "s3")
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, region, "s3"),
      SigV4.stringToSign(time, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${names.mkString(";")}, Signature=$signature"
    new S3Handler(S3Config(region = region), CredentialProvider.static(credentials),
        new AspenBackend(f.gateway, f.buckets, f.store))
      .handle(HttpRequest("PUT", path, "", Headers(all :+ ("authorization" -> authorization)*), ByteStream.empty))

  for change <- List("private", "overwritten") do
    tested("over S3, a copy by an account that may read the source by its ACL alone, which commits late, the source " +
        s"$change since, is answered as made, with its source's version id"): f =>
      val reader = Credentials("AKIAREADER", "secret", Stranger)
      val source = "bucket-c"
      val settings = new BucketSettings(f.gateway.service, f.buckets)
      val backend = new AspenBackend(f.gateway, f.buckets, f.store, settings)
      val target = "bucket-d"
      for
        _ <- f.buckets.create(source, Owner, ObjectOwnership.ObjectWriter)
        _ <- f.buckets.create(target, Stranger)
        _ <- backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Authorize.Always, source, PublicAccessBlock()))
        _ <- each(List(source, target))(new Versioning(f.gateway.service, f.buckets, settings)
          .set(_, new AccessCheck(Authorize.Always), Enabled))
        copied <- readable(f, source, 1)
        // As above
        _ <- put(f, reader, s"/$target/another", "x-amz-copy-source" -> s"/$source/k")
        (store, retried) <- late(f, "copy", committed = true):
          if change == "private" then
            f.store.putAcl(PutObjectAclRequest(Authorize.Always, source, "k", CannedAcl.Private))
          else
            readable(f, source, 2)
        response <- put(retried, reader, s"/$target/copy", "x-amz-copy-source" -> s"/$source/k")
        body <- ByteStream.readAll(response.body, 1L << 16)
        made <- f.store.head(HeadObjectRequest(Authorize.Always, target, "copy"))
        refused <- put(f, reader, s"/$target/other", "x-amz-copy-source" -> s"/$source/k")
      yield
        withClue(new String(body)):
          response.status shouldBe 200
        store.recognitions.get shouldBe 1
        new String(body) should include(made.etag)
        made.etag shouldBe copied.etag
        response.headers.get("x-amz-copy-source-version-id") shouldBe copied.versionId
        copied.versionId.isDefined shouldBe true
        refused.status shouldBe (if change == "private" then 403 else 200)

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
