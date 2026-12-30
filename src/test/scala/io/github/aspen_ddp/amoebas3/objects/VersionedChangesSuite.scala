package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future

/** Changes of the tags and ACL of a version, wherever it is, and its parts */
class VersionedChangesSuite extends VersionFixtures:

  private val Null = Some(VersionIds.Null)
  private val NoVersion = "0" * 32
  private val Garbage = Array[Byte](-1, -1, -1)

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  private def seams(f: Fixture): VersionSeams = f.store.asInstanceOf[VersionSeams]

  private def tagged(value: String): ObjectTags = ObjectTags.stored(Seq("v" -> value))

  private def tag(f: Fixture, id: Option[String], value: String): Future[Option[String]] =
    f.tagged("k", id, "v" -> value)

  /** The value of the tag that the version `id` has, None without one */
  private def tagOf(f: Fixture, id: Option[String]): Future[Option[String]] =
    f.head("k", id).map(_.tags.entries.headOption.map(_._2))

  /** The changes, each of the version `id` of `k`, and what each makes of its entry */
  private val changes =
    List[(String, (Fixture, Option[String]) => Future[Option[String]], ObjectInfo => Boolean)](
      ("tags", (f, id) => tag(f, id, "new"), _.tags == tagged("new")),
      ("ACL", (f, id) => f.closed("k", id, CannedAcl.PublicRead), _.acl.canned == CannedAcl.PublicRead))

  /** `k` with the null version 1 and then 2 and 3, under ids, in a bucket that is Enabled. Answers those ids */
  private def threeVersions(f: Fixture, size: Int = 10): Future[(Some[String], Some[String])] =
    for
      _ <- f.put("k", bytesOf(size, 1))
      _ <- f.turn(Enabled)
      second <- f.put("k", bytesOf(size, 2))
      third <- f.put("k", bytesOf(size, 3))
    yield
      (Some(second.versionId.get), Some(third.versionId.get))

  private def indexRevision(f: Fixture): Future[ObjectRevision] = f.index.map(_.find(_._1 == "k").get._3)

  /** `value` without what the changes change */
  private def restOf(value: IndexValue): IndexValue =
    IndexValue().withEntry(value.getEntry.copy(tags = IndexValue.ObjectEntry.defaultInstance.tags,
      acl = IndexValue.ObjectEntry.defaultInstance.acl))

  // -- Alone --

  for (form, size) <- Sizes; (what, change, isMade) <- changes do
    tested(s"the $what of each version change alone, in its place, and stay with it when it comes back, of the $form"):
      f =>
        for
          (second, third) <- threeVersions(f, size)
          _ <- f.put("k", bytesOf(size, 4))
          // The third is current again: it knows of a promotion, and names the null version
          _ <- f.versionsOf("k").flatMap(versions => f.remove("k", Some(versions.head.id.render)))
          _ <- each(List(Null, second, third, None)): id =>
            for
              // The third, changed by its id before, is changed again
              _ <- if id.isEmpty then f.tagged("k", None).flatMap(_ => f.closed("k", None, CannedAcl.Private))
                else Future.unit
              before <- f.versionsOf("k")
              at = id.fold(0)(asked => before.indexWhere(v => Versions.shownId(v.value) == asked))
              revision <- indexRevision(f)
              answered <- change(f, id)
              info <- f.head("k", id)
              after <- f.versionsOf("k")
              revisionAfter <- indexRevision(f)
            yield
              withClue(s"$id: "):
                answered shouldBe id.orElse(third)
                isMade(info) shouldBe true
                after.map(_.id) shouldBe before.map(_.id)
                after.patch(at, Nil, 1) shouldBe before.patch(at, Nil, 1)
                after(at).value should not be before(at).value
                restOf(after(at).value) shouldBe restOf(before(at).value)
                after(at).message shouldBe before(at).message
                (revisionAfter == revision) shouldBe at > 0
          current <- f.versionsOf("k").map(_.head)
          _ <- f.remove("k", third)
          _ <- f.remove("k", second)
          back <- f.head("k")
        yield
          current.message.lastPromotion should not be 0
          current.message.nullVersion.size shouldBe VersionId.Bytes
          back.versionId shouldBe Null
          isMade(back) shouldBe true

  tested("a version that is so already is not written, wherever it is, and its id answered"): f =>
    for
      (second, third) <- threeVersions(f)
      _ <- each(List(second, third, Null))(tag(f, _, "new"))
      before <- f.versionsOf("k")
      revision <- indexRevision(f)
      _ = seams(f).atPrepared = _ => fail("it is written")
      answers <- each(List(second, third, Null, None))(tag(f, _, "new"))
      after <- f.versionsOf("k")
      revisionAfter <- indexRevision(f)
    yield
      answers shouldBe Vector(second, third, Null, third)
      after shouldBe before
      revisionAfter shouldBe revision

  tested("a change by a record from before versioning was set finds the version, and answers its id"): f =>
    def staled(): Fixture =
      val buckets = new StaleRegistry(f.gateway.service, f.record)
      f.copy(buckets = buckets).through(new VersionSeams(f.gateway, buckets))
    for
      (second, third) <- threeVersions(f)
      answers <- each(List(second, third, None))(id => tag(staled(), id, s"$id"))
      found <- each(List(second, third))(tagOf(f, _))
    yield
      answers shouldBe Vector(second, third, third)
      found shouldBe Vector(Some(s"$second"), Some(s"$None"))

  tested("in a bucket whose versioning was never set null is the object, and no id is answered"): f =>
    for
      _ <- f.put("k", bytesOf(10, 1))
      stored <- f.versionsOf("k").map(_.head.id.render)
      answers <- each(List(Null, None))(id => tag(f, id, s"$id"))
      acl <- f.closed("k", Null, CannedAcl.PublicRead)
      parts <- f.parts("k", Null)
      info <- f.head("k")
      byId <- refusals(f, "k", Some(stored))
      absent <- refusals(f, "none", Null)
    yield
      answers :+ acl shouldBe Vector(None, None, None)
      (info.tags, info.acl.canned) shouldBe (tagged("None"), CannedAcl.PublicRead)
      parts shouldBe ListObjectPartsResult(info, Vector.empty, truncated = false)
      info.versionId shouldBe None
      all(byId) shouldBe S3Error.NoSuchVersion("k", stored)
      all(absent) shouldBe S3Error.NoSuchVersion("none", "null")

  // -- Refusals --

  /** The failures of a change of tags, one of the ACL and a listing of the parts */
  private def refusals(f: Fixture, key: String, id: Option[String]): Future[Vector[Throwable]] =
    each(List[() => Future[Any]](() => f.tagged(key, id, "v" -> "no"),
      () => f.closed(key, id, CannedAcl.PublicRead), () => f.parts(key, id)))(_().failed)

  tested("a delete marker has neither tags, an ACL nor parts, and no version or no id is refused as by a GET"): f =>
    for
      (second, _) <- threeVersions(f)
      marker <- f.remove("k").map(_.versionId)
      current <- refusals(f, "k", marker)
      plain <- refusals(f, "k", None)
      _ <- f.put("k", small(4))
      _ <- f.turn(Suspended)
      _ <- f.remove("k")
      stored <- f.versions
      named <- each(List(marker, Null, Some(NoVersion), Some("x"), Some("")))(id =>
        f.head("k", id).failed.flatMap(read => refusals(f, "k", id).map(read -> _)))
      after <- f.versions
    yield
      all(current) shouldBe a[S3Error.DeleteMarkerRead]
      all(plain) shouldBe S3Error.NoSuchKey("k", marker = marker)
      for (read, failed) <- named do all(failed) shouldBe read
      named.map(_._1.getClass.getSimpleName) shouldBe
        Vector("DeleteMarkerRead", "DeleteMarkerRead", "NoSuchVersion", "InvalidArgument", "InvalidArgument")
      after shouldBe stored

  tested("a damaged version is not changed, archived or current again, and one that may be another says so"): f =>
    for
      (second, third) <- threeVersions(f)
      id = VersionId.parse(second.value).get
      _ <- f.overwriteArchived("k", id, Garbage)
      archived <- refusals(f, "k", second)
      _ <- tag(f, Null, "kept")
      left <- f.inArchive("k", id)
      _ <- f.remove("k", third)
      wrapped <- f.inIndex("k")
      current <- each(List(second, None))(refusals(f, "k", _)).map(_.flatten)
      wrappedAfter <- f.inIndex("k")
      _ <- f.put("k", small(4))
      _ <- f.overwrite("k", Garbage)
      unknown <- each(List(Null, Some(NoVersion), None))(refusals(f, "k", _)).map(_.flatten)
      unknownAfter <- f.inIndex("k")
      _ <- f.remove("k", Null)
    yield
      all(archived ++ current ++ unknown) shouldBe an[IllegalStateException]
      left.toSeq shouldBe Garbage.toSeq
      wrappedAfter.toSeq shouldBe wrapped.toSeq
      unknownAfter.toSeq shouldBe Garbage.toSeq

  // -- Room --

  /** The longest tag that the version `id` takes, from the refusal of a longer one */
  private def longest(f: Fixture, id: Option[String]): Future[Int] =
    // The length of a longer one takes as many bytes
    val tooLong = 16000
    tag(f, id, "x" * tooLong).failed.map: err =>
      err shouldBe a[S3Error.InvalidRequest]
      val numbers = "(\\d+) bytes, of at most (\\d+)".r.findFirstMatchIn(err.getMessage).get
      tooLong - (numbers.group(1).toInt - numbers.group(2).toInt)

  tested("a version, archived or current, takes tags as long as the index has room for once it comes back"): f =>
    for
      _ <- f.put("k", small(1))
      never <- longest(f, None)
      (second, third) <- threeVersions(f)
      ids = List(Null, second, third)
      most <- each(ids)(longest(f, _))
      before <- f.versionsOf("k")
      refused <- each(ids.zip(most))((id, length) => tag(f, id, "x" * (length + 1)).failed)
      unchanged <- f.versionsOf("k")
      _ <- each(ids.zip(most))((id, length) => tag(f, id, "x" * length))
      _ <- f.remove("k", third)
      _ <- f.remove("k", second)
      // As long as it can be, and with all the fields it can have
      back <- tagOf(f, None)
    yield
      // The null version's entry has a version by now too, which counts whole
      never - most.head should be >= 16 + 8 + 2
      most.tail.distinct should have size 1
      // Of its id the null version from before stores no random part, but that it is null
      most.head - most.last shouldBe (1 + 8) - 2
      all(refused) shouldBe a[S3Error.InvalidRequest]
      unchanged shouldBe before
      back.map(_.length) shouldBe Some(most.head)

  tested("a version as large as could be before versioning was set may be changed, but not grow"): f =>
    for
      _ <- f.put("k", small(1))
      never <- longest(f, None)
      _ <- tag(f, None, "x" * never)
      _ <- f.turn(Enabled)
      same <- tag(f, Null, "y" * never)
      _ <- f.put("k", small(2))
      _ <- tag(f, Null, "z" * never)
      longer <- tag(f, Null, "z" * (never + 1)).failed
      _ <- tag(f, Null, "y" * (never - 1))
      found <- tagOf(f, Null)
    yield
      same shouldBe Null
      longer shouldBe a[S3Error.InvalidRequest]
      found shouldBe Some("y" * (never - 1))

  // -- The version moved under its change --

  /** Whether a change has read the entry, and is about to stage its write, or has staged all */
  private enum When:
    case Read, Prepared

  /** Runs `move` once, when the next change of a version in the index, or in the versions tree, is there */
  private def meanwhile(f: Fixture, when: When, archived: Boolean)(move: => Future[Any]): AtomicBoolean =
    val done = new AtomicBoolean
    val once: Int => Future[Any] = _ => if done.compareAndSet(false, true) then move else Future.unit
    when match
      case When.Read => if archived then seams(f).beforeArchiveWrite = once else seams(f).beforeIndexWrite = once
      case When.Prepared => seams(f).atPrepared = once
    done

  for when <- When.values do
    for named <- List(true, false) do
      tested(s"a version archived under its change ($when), ${if named then "named: it" else
          "not named: the new one"} is changed"): f =>
        for
          (_, third) <- threeVersions(f)
          done = meanwhile(f, when, archived = false)(f.put("k", small(4)))
          answered <- tag(f, if named then third else None, "new")
          current <- f.head("k").map(_.versionId)
          found <- each(List(third, current))(tagOf(f, _))
          versions <- f.versionsOf("k")
        yield
          done.get shouldBe true
          answered shouldBe (if named then third else current)
          found shouldBe (if named then Vector(Some("new"), None) else Vector(None, Some("new")))
          versions should have size 4

    tested(s"a version that becomes current again under its change ($when) is changed"): f =>
      for
        (second, third) <- threeVersions(f)
        done = meanwhile(f, when, archived = true)(f.remove("k", third))
        answered <- tag(f, second, "new")
        info <- f.head("k")
        versions <- f.versionsOf("k")
      yield
        done.get shouldBe true
        answered shouldBe second
        (info.versionId, info.tags) shouldBe (second, tagged("new"))
        versions should have size 2

    tested(s"a version that becomes current again under its change ($when), and is archived again, is changed"): f =>
      for
        (second, third) <- threeVersions(f)
        done = meanwhile(f, when, archived = true)(f.remove("k", third).flatMap(_ => f.put("k", small(4))))
        answered <- tag(f, second, "new")
        found <- each(List(second, None))(tagOf(f, _))
      yield
        done.get shouldBe true
        answered shouldBe second
        found shouldBe Vector(Some("new"), None)

    for current <- List(true, false) do
      tested(s"a version, ${if current then "current" else "archived"}, deleted under its change ($when) is " +
          "NoSuchVersion, and no other is changed"): f =>
        for
          (second, third) <- threeVersions(f)
          id = if current then third else second
          done = meanwhile(f, when, archived = !current)(f.remove("k", id))
          failed <- tag(f, id, "new").failed
          versions <- f.versionsOf("k")
        yield
          done.get shouldBe true
          failed shouldBe S3Error.NoSuchVersion("k", id.value)
          versions should have size 2
          all(versions.map(_.entry.tags)) shouldBe empty

    for archived <- List(true, false) do
      tested(s"versions${if archived then ", archived," else ""} tagged under a change of their ACL ($when) have " +
          "both"): f =>
        for
          (second, third) <- threeVersions(f)
          id = if archived then second else third
          done = meanwhile(f, when, archived)(tag(f, id, "new"))
          _ <- f.closed("k", id, CannedAcl.PublicRead)
          info <- f.head("k", id)
        yield
          done.get shouldBe true
          (info.tags, info.acl.canned) shouldBe (tagged("new"), CannedAcl.PublicRead)

  tested("a version changed under the write that archives it, and one under the removal that brings it back"): f =>
    for
      (second, third) <- threeVersions(f)
      first = meanwhile(f, When.Prepared, archived = false)(tag(f, third, "third"))
      _ <- f.put("k", small(4))
      _ <- f.remove("k", None)
      marker <- f.versionsOf("k").map(vs => Some(vs.head.id.render))
      fourth <- f.versionsOf("k").map(vs => Some(vs(1).id.render))
      last = meanwhile(f, When.Prepared, archived = false)(tag(f, fourth, "fourth"))
      _ <- f.remove("k", marker)
      found <- each(List(third, None, second))(tagOf(f, _))
    yield
      (first.get, last.get) shouldBe (true, true)
      found shouldBe Vector(Some("third"), Some("fourth"), None)

  // -- Unknown outcomes --

  /** What another request does to the version `id` once an attempt to change it ended, its outcome unknown */
  private val Afterwards = List[(String, (Fixture, Option[String]) => Future[Any])](
    "nothing" -> ((_, _) => Future.unit),
    "archived or left so" -> ((f, _) => f.put("k", small(4))),
    "current again or left so" -> ((f, id) =>
      f.versionsOf("k").flatMap: versions =>
        each(versions.map(v => Some(Versions.shownId(v.value))).takeWhile(_ != id))(f.remove("k", _))),
    "tagged otherwise" -> ((f, id) => tag(f, id, "other")),
    "archived or left so, and then tagged otherwise" -> ((f, id) =>
      f.put("k", small(4)).flatMap(_ => tag(f, id, "other"))),
    "deleted" -> ((f, id) => f.remove("k", id)),
    "deleted, another being current" -> ((f, id) => f.put("k", small(4)).flatMap(_ => f.remove("k", id))))

  for
    (where, isNamed) <- List("second" -> true, "third" -> true, "third" -> false, "null" -> true)
    committed <- List(true, false)
  do
    val what = s"the $where version${if isNamed then "" else ", current and not named"}"
    tested(s"a change of $what, its outcome unknown, that ${if committed then "committed" else "did not commit"}: " +
        "found as wanted it is answered as made, and else only made again if nothing changed"): f =>
      each(Afterwards): (then_, act) =>
        for
          _ <- f.removeAll()
          _ <- f.turn(Enabled)
          (second, third) <- threeVersionsAgain(f)
          id = where match
            case "second" => second
            case "third" => third
            case _ => Null
          before <- f.versionsOf("k")
          stored = before.find(v => Versions.shownId(v.value) == id.get).get
          _ <- waitForTransactionsToComplete()
          store = new VersionSeams(f.gateway, f.buckets)
          _ =
            if committed then net.reportCommitAsUnknown(removes("k", stored.id))
            else store.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
          // The retry's read
          _ = store.beforeIndexRead = n => if n == 2 then act(f, id) else Future.unit
          outcome <- tag(f.through(store), if isNamed then id else None, "new").map(Right(_)).recover(Left(_))
          pending = net.pendingUnknownCommits
          versions <- f.versionsOf("k")
          now = versions.find(_.id == stored.id).map(_.entry.tags.map(_.value).headOption)
          others = versions.filterNot(_.id == stored.id).map(_.entry.tags)
        yield
          withClue(s"$then_: "):
            pending shouldBe 0
            all(others) shouldBe empty
            val isOther = then_.contains("otherwise")
            val isGone = then_.contains("deleted")
            // It changed neither place nor revision
            val isUntouched = then_ == "nothing" || (then_ == "archived or left so" && where != "third") ||
              (then_ == "current again or left so" && where == "third")
            val isMade = !isGone && !isOther && (committed || isUntouched)
            outcome shouldBe (if isMade then Right(id) else Left(S3Error.ServiceUnavailable()))
            now shouldBe (if isGone then None else if isMade then Some(Some("new"))
              else if isOther then Some(Some("other")) else Some(None))

  /** `threeVersions` in a bucket that is Enabled already */
  private def threeVersionsAgain(f: Fixture): Future[(Some[String], Some[String])] =
    for
      _ <- f.turn(Suspended)
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      second <- f.put("k", small(2))
      third <- f.put("k", small(3))
    yield
      (Some(second.versionId.get), Some(third.versionId.get))

  for committed <- List(true, false) do
    tested(s"a change of the null version of unknown outcome, ${if committed then "committed" else "not committed"}, " +
        "that another object or a marker replaced since when Suspended: ServiceUnavailable, and neither changed"): f =>
      each(List[(String, () => Future[Any])]("object" -> (() => f.put("k", small(5))),
          "marker" -> (() => f.remove("k")))): (by, replace) =>
        for
          _ <- f.turn(Suspended)
          _ <- f.put("k", small(1))
          _ <- waitForTransactionsToComplete()
          store = new VersionSeams(f.gateway, f.buckets)
          _ =
            if committed then net.reportCommitAsUnknown(writes("k"))
            else store.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
          _ = store.beforeIndexRead = n => if n == 2 then replace() else Future.unit
          failed <- tag(f.through(store), None, "new").failed
          versions <- f.versionsOf("k")
        yield
          withClue(s"$by: "):
            failed shouldBe S3Error.ServiceUnavailable()
            versions should have size 1
            versions.head.value.value.isMarker shouldBe (by == "marker")
            versions.head.value.value.entry.foreach(_.tags shouldBe empty)

  // -- Costs --

  /** What a request reads and writes at least: the bucket's record and the key */
  private def reading(index: Int, versions: Int) = Cost(1, 0, index, versions, 0, Nil)

  atest("when Enabled, a change of an archived version reads each tree once and writes one leaf"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        (second, third) <- threeVersions(f)
        (archived, _) <- buckets.costOf(audit)(tag(f, second, "new"))
        (current, _) <- buckets.costOf(audit)(tag(f, third, "new"))
        (plain, _) <- buckets.costOf(audit)(tag(f, None, "newer"))
        (parts, _) <- buckets.costOf(audit)(f.parts("k", second))
        (copied, _) <- buckets.costOf(audit)(f.copyVersion("k", second, "copy"))
      yield
        // The bucket's state object too
        archived shouldBe Cost(records = 2, states = 1, index = 1, versions = 1, uploads = 0, List(2))
        current shouldBe Cost(2, 1, 1, 0, 0, List(2))
        plain shouldBe current
        parts shouldBe reading(1, 1)
        copied shouldBe Cost(2, 1, 2, 1, 0, List(2))

  atest("in a bucket whose versioning was never set, changes and copies cost what they did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        // The first node of every queue
        _ <- createQueueNodes(f.gateway)
        _ <- each(Sizes)((form, size) => f.put(form, bytesOf(size, 1)))
        costs <- each(for (form, _) <- Sizes; id <- List(None, Null) yield (form, id)): (form, id) =>
          val name = s"$form $id"
          each(List[(String, () => Future[Any])](
            "tags" -> (() => f.tagged(form, id, "a" -> name)),
            "the same tags" -> (() => f.tagged(form, id, "a" -> name)),
            // The copy onto itself below makes it private again
            "ACL" -> (() => f.closed(form, id, CannedAcl.PublicRead)),
            "copy" -> (() => f.copyVersion(form, id, s"copy of $name")),
            "copy onto itself" -> (() => f.copyVersion(form, id, form)),
            "parts" -> (() => f.parts(form, id)))):
            (what, request) => buckets.costOf(audit)(request()).map((cost, _) => (form, what, cost))
      yield
        // Counted before there were versions
        val change = Cost(records = 2, states = 1, index = 1, versions = 0, uploads = 0, List(2))
        for of <- costs; (form, what, cost) <- of do
          withClue(s"$what, $form: "):
            cost shouldBe (what match
              case "tags" | "ACL" => change
              case "the same tags" | "parts" => reading(1, 0)
              case "copy" => if form == "inline" then change else Cost(2, 1, 1, 0, 0, List(3))
              case "copy onto itself" => Cost(2, 1, 2, 0, 0, List(2)))
        costs should have size 6
