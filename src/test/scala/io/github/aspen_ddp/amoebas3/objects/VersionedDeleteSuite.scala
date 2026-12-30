package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.AccessCheck
import io.github.aspen_ddp.amoebas3.codec.ObjectVersion
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** DELETE, of an object and of a version of it */
class VersionedDeleteSuite extends VersionFixtures:

  /** The tests over all histories of a key make thousands of requests each */
  override def testTimeout: FiniteDuration = 5.minutes

  private val Null = Some(VersionIds.Null)
  private val NoVersion = "0" * 32
  private val Garbage = Array[Byte](-1, -1, -1)
  private val OneSegment = Sizes(1)._2
  private val Large = Sizes(2)._2
  private val Any = Some(DeleteCondition(etag = Some("*")))

  private val seeds: Map[Seq[Byte], Int] =
    (for (_, size) <- Sizes; seed <- 1 to 9 yield bytesOf(size, seed).toSeq -> seed).toMap
      // What is damaged
      + (Seq.empty -> -1)

  private def put(f: Fixture, seed: Int): Future[Option[String]] =
    f.put("k", bytesOf(OneSegment, seed)).map(_.versionId)

  private def shape(f: Fixture): Future[Vector[(String, Int)]] = f.shape("k", seeds)

  /** `f` through another store, which a test disturbs */
  private def seamed(f: Fixture): (VersionSeams, Fixture) =
    val seams = new VersionSeams(f.gateway, f.buckets)
    (seams, f.through(seams))

  private def shown(version: Stored): String = Versions.shownId(version.value)

  // -- Every history of a key --

  /** A version made: the null version or one with an id, and the seed of its content, 0 of a marker */
  private type Made = (String, Int)

  /** Every history of `length` versions made of one key, the oldest first */
  private def histories(length: Int): List[List[Made]] =
    if length == 0 then List(Nil)
    else
      for
        before <- histories(length - 1)
        named <- List("null", "id")
        seed <- List(length, 0)
      yield before :+ (named -> seed)

  /** The versions after `history`, the newest first: a null version takes the place of the one before */
  private def model(history: List[Made]): Vector[Made] =
    history.foldLeft(Vector.empty[Made]): (versions, made) =>
      made +: (if made._1 == "null" then versions.filter(_._1 != "null") else versions)

  private def make(f: Fixture, key: String, history: List[Made]): Future[Unit] =
    each(history): (named, seed) =>
      f.turn(if named == "null" then Suspended else Enabled).flatMap: _ =>
        if seed == 0 then f.remove(key) else f.put(key, bytesOf(OneSegment, seed))
    .map(_ => ())

  for length <- 0 to 3 do
    tested(s"a DELETE over each history of $length versions puts a marker there, and frees a replaced null one"): f =>
      val cases = for history <- histories(length); state <- List(Enabled, Suspended) yield (history, state)
      each(cases.zipWithIndex):
        case ((history, state), i) =>
          val key = s"k$i"
          for
            _ <- make(f, key, history)
            before <- f.versionsOf(key)
            _ <- f.turn(state)
            answer <- f.remove(key)
            versions <- f.versionsOf(key)
            after <- f.shape(key, seeds)
          yield
            withClue(s"$history, $state: "):
              after shouldBe model(history :+ ((if state == Enabled then "id" else "null") -> 0))
              answer shouldBe DeleteResult(Some(shown(versions.head)), deleteMarker = true)
              versions.head.value.getMarker.owner shouldBe f.record.owner
              versions.tail.map(_.id) shouldBe
                before.filter(v => state == Enabled || !Versions.isNull(v.value)).map(_.id)

  for length <- 1 to 3 do
    tested(s"each version of each history of $length is removed for good, the newest left current, once"): f =>
      val cases =
        for
          history <- histories(length)
          i <- model(history).indices
        yield (history, i)
      each(cases.zipWithIndex):
        case ((history, removed), i) =>
          val key = s"k$i"
          val expected = model(history)
          for
            _ <- make(f, key, history)
            before <- f.versionsOf(key)
            id = shown(before(removed))
            answer <- f.remove(key, Some(id))
            again <- f.remove(key, Some(id))
            versions <- f.versionsOf(key)
            after <- f.shape(key, seeds)
          yield
            withClue(s"$history, without $removed: "):
              after shouldBe expected.patch(removed, Nil, 1)
              versions.map(_.id) shouldBe before.map(_.id).patch(removed, Nil, 1)
              answer shouldBe DeleteResult(Some(id), deleteMarker = expected(removed)._2 == 0)
              again shouldBe DeleteResult()

  tested("removing every version, the newest first, brings each back in turn, and leaves a key purged"): f =>
    for
      _ <- make(f, "k", List("null" -> 1, "id" -> 2, "id" -> 0, "id" -> 3))
      before <- f.versionsOf("k")
      shapes <- each(before)(v => f.remove("k", Some(shown(v))).flatMap(_ => shape(f)))
      _ <- f.drain()
      index <- f.index
      _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
      _ <- f.buckets.create(Bucket, Owner)
    yield
      shapes shouldBe Vector(Vector("id" -> 0, "id" -> 2, "null" -> 1), Vector("id" -> 2, "null" -> 1),
        Vector("null" -> 1), Vector.empty)
      index shouldBe empty

  for (form, size) <- Sizes do
    tested(s"the $form of a version removed is freed, current or archived, and that of a null version replaced"): f =>
      for
        _ <- f.put("k", bytesOf(size, 1))
        _ <- f.turn(Enabled)
        ids <- each(2 to 4)(seed => f.put("k", bytesOf(size, seed)).map(_.versionId))
        _ <- f.turn(Suspended)
        before <- f.versionsOf("k")
        _ <- f.remove("k")
        _ <- f.remove("k", ids(0))
        _ <- f.remove("k", Null)
        _ <- f.remove("k", ids(2))
        frees <- f.frees
        left <- shape(f)
      yield
        left shouldBe Vector("id" -> 3)
        frees should contain theSameElementsAs before.patch(1, Nil, 1).flatMap(v => dataOf(v.entry))

  tested("a root object that copies share loses one reference with each version removed, freed with the last"): f =>
    def count(version: Stored): Future[Long] =
      RootObjects.read(client, IndexEntries.rootObject(version.entry).get, client.settledReader).map(_.count)
    for
      _ <- f.turn(Enabled)
      first <- f.put("k", bytesOf(Large, 1)).map(_.versionId)
      _ <- f.copy("k", "copy")
      second <- f.copyOntoItself("k").map(_.versionId)
      root <- f.versionsOf("k").map(_.head)
      three <- count(root)
      _ <- f.remove("k", first)
      _ <- f.holdsItsVersionsData(Set.empty)
      two <- count(root)
      copied <- f.versionsOf("copy").map(_.map(shown))
      _ <- f.remove("copy", copied.headOption)
      _ <- f.holdsItsVersionsData(Set.empty)
      one <- count(root)
      _ <- f.remove("k", second)
      _ <- f.holdsItsVersionsData(dataOf(root.entry).toSet)
    yield
      (three, two, one) shouldBe (3, 2, 1)

  tested("in a bucket whose versioning was never set, null is the object, and another id nothing"): f =>
    for
      _ <- put(f, 1)
      inner <- f.versionsOf("k").map(_.head.id.render)
      none <- each(List(inner, NoVersion))(id => f.remove("k", Some(id)))
      kept <- shape(f)
      refused <- f.remove("k", Null, Some(DeleteCondition(size = Some(1)))).failed
      removed <- f.remove("k", Null)
      tombstones <- f.tombstones
      again <- f.remove("k", Null)
      absent <- f.remove("absent", Null)
    yield
      none.distinct shouldBe Vector(DeleteResult())
      kept shouldBe Vector("null" -> 1)
      refused shouldBe a[S3Error.PreconditionFailed]
      tombstones.keySet shouldBe Set("k")
      List(removed, again, absent).distinct shouldBe List(DeleteResult())

  tested("no null version is removed by the id it is stored under"): f =>
    for
      _ <- put(f, 1)
      _ <- f.turn(Enabled)
      current <- f.versionsOf("k").map(_.head.id.render)
      ofCurrent <- f.remove("k", Some(current))
      _ <- put(f, 2)
      ofArchived <- f.remove("k", Some(current))
      left <- shape(f)
    yield
      List(ofCurrent, ofArchived).distinct shouldBe List(DeleteResult())
      left shouldBe Vector("id" -> 2, "null" -> 1)

  // -- Conditions --

  for state <- List(Enabled, Suspended) do
    tested(s"a conditional DELETE when $state: no marker without an object, 412 over a marker or if it fails"): f =>
      for
        _ <- f.turn(Enabled)
        absent <- f.remove("k", condition = Any)
        info <- f.put("k", bytesOf(OneSegment, 1))
        _ <- f.remove("k", info.versionId)
        tombstone <- f.remove("k", condition = Any)
        _ <- put(f, 2)
        _ <- f.turn(state)
        failed <- f.remove("k", condition = Some(DeleteCondition(etag = Some(info.etag)))).failed
        kept <- shape(f)
        made <- f.remove("k", condition = Any)
        over <- each(List(DeleteCondition(etag = Some("*")), DeleteCondition(size = Some(OneSegment.toLong)))):
          condition => f.remove("k", condition = Some(condition)).failed.map(condition -> _)
        left <- shape(f)
        // Not judged on the marker it names
        unmarked <- f.remove("k", made.versionId, Some(DeleteCondition(size = Some(99))))
      yield
        (absent, tombstone) shouldBe (DeleteResult(), DeleteResult())
        failed shouldBe S3Error.PreconditionFailed("If-Match")
        kept shouldBe Vector("id" -> 2)
        made.deleteMarker shouldBe true
        for (condition, err) <- over do err shouldBe condition.overDeleteMarker
        left shouldBe Vector((if state == Enabled then "id" else "null") -> 0, "id" -> 2)
        unmarked shouldBe made

  tested("a condition is judged on the version named, not on the current one, and a missing one is success"): f =>
    for
      _ <- f.turn(Enabled)
      old <- f.put("k", bytesOf(OneSegment, 1))
      newer <- f.put("k", bytesOf(OneSegment, 2))
      ofNewer = Some(DeleteCondition(etag = Some(newer.etag)))
      ofOld = Some(DeleteCondition(etag = Some(old.etag)))
      failures <- each(List(old -> ofNewer, newer -> ofOld)): (info, condition) =>
        f.remove("k", info.versionId, condition).failed
      kept <- shape(f)
      removed <- f.remove("k", old.versionId, ofOld)
      missing <- f.remove("k", old.versionId, ofNewer)
      left <- shape(f)
    yield
      failures.foreach(_ shouldBe a[S3Error.PreconditionFailed])
      kept shouldBe Vector("id" -> 2, "id" -> 1)
      (removed, missing) shouldBe (DeleteResult(old.versionId), DeleteResult())
      left shouldBe Vector("id" -> 2)

  // -- Versioning set under a DELETE --

  /** The places at which another change may land in a DELETE: given it, how to have it made once */
  private val moments = List[(String, VersionSeams => (Int => Future[Any]) => Unit)](
    "before the key is read" -> (s => race => { s.beforeIndexRead = race; s.beforeView = race }),
    "before it is staged" -> (s => race => s.beforeIndexWrite = race),
    "once it is staged" -> (s => race => s.atPrepared = race))

  /** `change` the first time, then nothing */
  private def once(change: => Future[Any]): Int => Future[Any] =
    val done = new java.util.concurrent.atomic.AtomicBoolean
    _ => if done.compareAndSet(false, true) then change else Future.unit

  for (when, set) <- moments do
    tested(s"versioning turned on and the key written $when by a DELETE that read of none: all stays, under a marker"):
      f =>
        for
          _ <- put(f, 1)
          (seams, racing) = seamed(f)
          _ = set(seams)(once(f.turn(Enabled).flatMap(_ => put(f, 2))))
          answer <- racing.remove("k")
          versions <- f.versionsOf("k")
          left <- shape(f)
        yield
          left shouldBe Vector("id" -> 0, "id" -> 2, "null" -> 1)
          answer shouldBe DeleteResult(Some(shown(versions.head)), true)

    tested(s"versioning turned on $when by a DELETE that read of none: it counts as made before"): f =>
      for
        _ <- put(f, 1)
        (seams, racing) = seamed(f)
        _ = set(seams)(once(f.turn(Enabled)))
        answer <- racing.remove("k")
        left <- shape(f)
      yield
        left shouldBe empty
        answer shouldBe DeleteResult()

    tested(s"versioning turned on and the key written $when by a DELETE of null that read of none: null goes"): f =>
      for
        _ <- put(f, 1)
        (seams, racing) = seamed(f)
        _ = set(seams)(once(f.turn(Enabled).flatMap(_ => put(f, 2))))
        answer <- racing.remove("k", Null)
        left <- shape(f)
      yield
        left shouldBe Vector("id" -> 2)
        answer shouldBe DeleteResult(Null)

  /** `f`, whose first request goes by its record, read before versioning was set */
  private def stale(f: Fixture): (VersionSeams, Fixture) =
    val buckets = new StaleRegistry(f.gateway.service, f.record)
    val seams = new VersionSeams(f.gateway, buckets)
    (seams, f.copy(buckets = buckets).through(seams))

  for
    (what, place) <- List("the current version" -> 0, "an archived version" -> 1, "the archived null version" -> 2)
    (when, set) <- ("never", (_: VersionSeams) => (_: Int => Future[Any]) => ()) :: moments
  do
    tested(s"the removal of $what by a record from before versioning was set, a PUT landing $when"): f =>
      for
        _ <- make(f, "k", History)
        ids <- f.versionsOf("k").map(_.map(shown))
        (seams, racing) = stale(f)
        landed = new java.util.concurrent.atomic.AtomicBoolean
        _ = set(seams)(once { landed.set(true); put(f, 4) })
        answer <- racing.remove("k", Some(ids(place)))
        left <- shape(f)
      yield
        answer shouldBe DeleteResult(Some(ids(place)))
        left shouldBe
          (if landed.get then Vector("id" -> 4) else Vector.empty) ++ model(History).patch(place, Nil, 1)

  tested("what a DELETE does not find by a record from before versioning was set is not there"): f =>
    for
      _ <- make(f, "k", List("id" -> 1, "id" -> 2))
      answers <- each(List("k" -> NoVersion, "k" -> "null", "none" -> NoVersion, "none" -> "null")): (key, id) =>
        stale(f)._2.remove(key, Some(id))
      left <- shape(f)
    yield
      answers.distinct shouldBe Vector(DeleteResult())
      left shouldBe Vector("id" -> 2, "id" -> 1)

  tested("a damaged current value: a DELETE of an archived version by a record from before versioning was set"): f =>
    for
      before <- damagedCurrent(f, nullArchived = false)
      // The older one, which the walk for a damaged value does not keep
      answer <- stale(f)._2.remove("k", Some(shown(before(2))))
      missing <- stale(f)._2.remove("k", Some(NoVersion)).failed
      _ <- stale(f)._2.remove("k", Null)
      left <- shape(f)
    yield
      answer shouldBe DeleteResult(Some(shown(before(2))))
      missing shouldBe an[IllegalStateException]
      left shouldBe Vector("id" -> 2)

  tested("a damaged current value: a DELETE of the only archived version by a record from before versioning was set"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 2)(seed => f.put("k", bytesOf(10, seed)))
      before <- f.versionsOf("k")
      _ <- f.overwrite("k", Garbage)
      answer <- stale(f)._2.remove("k", Some(shown(before(1))))
      current <- f.inIndex("k")
      _ <- f.remove("k", Null)
      left <- shape(f)
    yield
      answer shouldBe DeleteResult(Some(shown(before(1))))
      current shouldBe Garbage
      left shouldBe empty

  tested("a record that says for good that versions were never kept fails a DELETE over a version, and keeps it"): f =>
    def rewrite(to: Boolean): Future[Unit] =
      import io.github.aspen_ddp.amoebas3.codec.Versioning.{VERSIONING_ENABLED, VERSIONING_NEVER}
      f.buckets.getRevised(Bucket, new AccessCheck(Authorize.Always)).flatMap: (record, revision) =>
        client.transact: tx =>
          given Transaction = tx
          f.buckets.prepareRewrite(Bucket, record.withVersioning(if to then VERSIONING_ENABLED else VERSIONING_NEVER),
            revision)
    for
      _ <- f.turn(Enabled)
      id <- put(f, 1)
      _ <- put(f, 2)
      _ <- rewrite(false)
      plain <- f.remove("k").failed
      byId <- f.remove("k", id).failed
      left <- shape(f)
    yield
      plain shouldBe an[IllegalStateException]
      byId shouldBe an[IllegalStateException]
      left shouldBe Vector("id" -> 2, "id" -> 1)

  // -- Races --

  /** What the DELETE or the removal of a race names: nothing, or one of the versions there, by its place. `first`: the
    * `other` change removes that version, so that the request finds nothing to do
    */
  private final case class Race(what: String, history: List[Made], removed: Option[Int], state: BucketVersioning,
                                other: (Fixture, Vector[String]) => Future[Any], after: Vector[Made],
                                first: Boolean = false)

  private val History = List("null" -> 1, "id" -> 2, "id" -> 3)

  private val races = List(
    Race("the current version against a PUT", History, Some(0), Enabled, (f, _) => put(f, 4),
      Vector("id" -> 4, "id" -> 2, "null" -> 1)),
    Race("the current version against a PUT when Suspended", History, Some(0), Suspended, (f, _) => put(f, 4),
      Vector("null" -> 4, "id" -> 2)),
    Race("the current version against the removal of the one to come back", History, Some(0), Enabled,
      (f, ids) => f.remove("k", Some(ids(1))), Vector("null" -> 1)),
    Race("the current version against the removal of the archived null version", History, Some(0), Enabled,
      (f, ids) => f.remove("k", Some(ids(2))), Vector("id" -> 2)),
    Race("the current version against a second removal of it", History, Some(0), Enabled,
      (f, ids) => f.remove("k", Some(ids(0))), Vector("id" -> 2, "null" -> 1), first = true),
    Race("the current version against the removal of the null version, which would come back",
      List("null" -> 1, "id" -> 2), Some(0), Enabled, (f, _) => f.remove("k", Null), Vector.empty),
    Race("the current version against a DELETE", History, Some(0), Enabled, (f, _) => f.remove("k"),
      Vector("id" -> 0, "id" -> 2, "null" -> 1)),
    Race("the only version against a PUT", List("id" -> 1), Some(0), Enabled, (f, _) => put(f, 4), Vector("id" -> 4)),
    Race("an archived version against the removal of the current one, which brings it back", History, Some(1), Enabled,
      (f, ids) => f.remove("k", Some(ids(0))), Vector("null" -> 1)),
    Race("an archived version against a PUT", History, Some(1), Enabled, (f, _) => put(f, 4),
      Vector("id" -> 4, "id" -> 3, "null" -> 1)),
    Race("an archived version against a second removal of it", History, Some(1), Enabled,
      (f, ids) => f.remove("k", Some(ids(1))), Vector("id" -> 3, "null" -> 1), first = true),
    // `null` names the new one by the time that the request is made again
    Race("the archived null version against a PUT when Suspended", History, Some(2), Suspended, (f, _) => put(f, 4),
      Vector("id" -> 3, "id" -> 2)),
    Race("the archived null version against a PUT", History, Some(2), Enabled, (f, _) => put(f, 4),
      Vector("id" -> 4, "id" -> 3, "id" -> 2)),
    Race("the archived null version against a second removal of it", History, Some(2), Enabled,
      (f, ids) => f.remove("k", Some(ids(2))), Vector("id" -> 3, "id" -> 2), first = true),
    Race("a marker over nothing against a PUT", Nil, None, Enabled, (f, _) => put(f, 4),
      Vector("id" -> 0, "id" -> 4)),
    Race("a marker over nothing against another", Nil, None, Enabled, (f, _) => f.remove("k"),
      Vector("id" -> 0, "id" -> 0)),
    Race("a marker over a version against a PUT", History, None, Enabled, (f, _) => put(f, 4),
      Vector("id" -> 0, "id" -> 4, "id" -> 3, "id" -> 2, "null" -> 1)),
    Race("a marker over a version against the removal of it", History, None, Enabled,
      (f, ids) => f.remove("k", Some(ids(0))), Vector("id" -> 0, "id" -> 2, "null" -> 1)),
    Race("a marker over a version against the removal of an archived one", History, None, Enabled,
      (f, ids) => f.remove("k", Some(ids(1))), Vector("id" -> 0, "id" -> 3, "null" -> 1)),
    Race("a marker over the only version against the removal of it", List("id" -> 1), None, Enabled,
      (f, ids) => f.remove("k", Some(ids(0))), Vector("id" -> 0)),
    Race("a null marker against a PUT that replaces the null version", History, None, Suspended, (f, _) => put(f, 4),
      Vector("null" -> 0, "id" -> 3, "id" -> 2)),
    Race("a null marker against the removal of the null version", History, None, Suspended,
      (f, ids) => f.remove("k", Some(ids(2))), Vector("null" -> 0, "id" -> 3, "id" -> 2)),
    Race("a null marker against another", History, None, Suspended, (f, _) => f.remove("k"),
      Vector("null" -> 0, "id" -> 3, "id" -> 2)))

  for race <- races do
    // Between the reads of the two trees: the removal of the current version walks the archived ones for the next
    val between: List[(String, VersionSeams => (Int => Future[Any]) => Unit)] = race.removed match
      case Some(0) => List("between the trees" -> (s => race => s.beforeWalk = race))
      case Some(_) => List("between the trees" -> (s => race => s.betweenTrees = race))
      case None => Nil
    // The removal of an archived version with an id does not write the index, but only the versions tree
    val staging = moments.map:
      case (when @ "before it is staged", _) if race.removed.contains(1) =>
        (when, (s: VersionSeams) => (landing: Int => Future[Any]) => s.beforeArchiveWrite = landing)
      case moment => moment
    val all = staging ::: between
    for (when, set) <- all do
      tested(s"${race.what}, which lands $when"): f =>
        for
          _ <- make(f, "k", race.history)
          ids <- f.versionsOf("k").map(_.map(shown))
          _ <- f.turn(race.state)
          (seams, racing) = seamed(f)
          landed = new java.util.concurrent.atomic.AtomicBoolean
          _ = set(seams)(once { landed.set(true); race.other(f, ids) })
          answer <- racing.remove("k", race.removed.map(ids(_)))
          versions <- f.versionsOf("k")
          left <- shape(f)
        yield
          landed.get shouldBe true
          left shouldBe race.after
          if race.removed.isEmpty then answer shouldBe DeleteResult(Some(shown(versions.head)), true)
          else answer shouldBe (if race.first then DeleteResult() else DeleteResult(Some(ids(race.removed.get))))

  for (when, set) <- moments do
    tested(s"a conditional DELETE is judged on what it puts the marker over, written $when"): f =>
      for
        _ <- f.turn(Enabled)
        info <- f.put("k", bytesOf(OneSegment, 1))
        (seams, racing) = seamed(f)
        _ = set(seams)(once(put(f, 2)))
        err <- racing.remove("k", condition = Some(DeleteCondition(etag = Some(info.etag)))).failed
        left <- shape(f)
      yield
        err shouldBe a[S3Error.PreconditionFailed]
        left shouldBe Vector("id" -> 2, "id" -> 1)

    tested(s"a DELETE of a bucket marked for deletion $when puts no marker there"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- put(f, 1)
        (seams, racing) = seamed(f)
        _ = set(seams)(once(f.markDeleting()))
        err <- racing.remove("k").failed
        absent <- racing.remove("absent").failed
        left <- f.versions
        _ <- f.markLive()
      yield
        err shouldBe a[S3Error.OperationAborted]
        absent shouldBe a[S3Error.OperationAborted]
        left.view.mapValues(_.size).toMap shouldBe Map("k" -> 1)

  tested("PUTs, DELETEs and removals of one key at once: what was not removed is there"): f =>
    for
      _ <- f.turn(Enabled)
      old <- each(1 to 4)(put(f, _))
      puts = Future.traverse((5 to 8).toList)(put(f, _))
      deletes = Future.traverse((1 to 3).toList)(_ => f.remove("k").map(_.versionId))
      removals = Future.traverse(old.toList)(f.remove("k", _))
      made <- puts
      markers <- deletes
      _ <- removals
      versions <- f.versionsOf("k")
    yield
      versions.map(v => Option(shown(v))) should contain theSameElementsAs (made ++ markers)

  // -- Unknown outcomes of a marker --

  for state <- List(Enabled, Suspended) do
    val name = if state == Enabled then "id" else "null"

    tested(s"a DELETE of unknown outcome that committed answers its marker, $state"): f =>
      for
        _ <- make(f, "k", History)
        _ <- f.turn(state)
        (seams, racing) = seamed(f)
        _ = net.reportCommitAsUnknown(writes("k"))
        answer <- racing.remove("k")
        versions <- f.versionsOf("k")
        left <- shape(f)
      yield
        net.pendingUnknownCommits shouldBe 0
        seams.deletes.get shouldBe 1
        left shouldBe model(History :+ (name -> 0))
        answer shouldBe DeleteResult(Some(shown(versions.head)), true)

    tested(s"a DELETE of unknown outcome that did not commit is made again, once, $state"): f =>
      for
        _ <- make(f, "k", History)
        _ <- f.turn(state)
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once(Future.failed(unknown()))
        answer <- racing.remove("k")
        versions <- f.versionsOf("k")
        left <- shape(f)
      yield
        seams.deletes.get shouldBe 2
        left shouldBe model(History :+ (name -> 0))
        answer shouldBe DeleteResult(Some(shown(versions.head)), true)

  for condition <- List(None, Any) do
    val what = if condition.isDefined then "a conditional DELETE" else "a DELETE"

    tested(s"$what of unknown outcome whose marker was archived since answers it, and makes no other"): f =>
      for
        _ <- make(f, "k", History)
        (seams, racing) = seamed(f)
        _ = net.reportCommitAsUnknown(writes("k"))
        _ = seams.beforeView = n => if n == 2 then put(f, 4).flatMap(_ => put(f, 5)) else Future.unit
        answer <- racing.remove("k", condition = condition)
        versions <- f.versionsOf("k")
        left <- shape(f)
      yield
        seams.deletes.get shouldBe 1
        left shouldBe Vector("id" -> 5, "id" -> 4, "id" -> 0, "id" -> 3, "id" -> 2, "null" -> 1)
        answer shouldBe DeleteResult(Some(shown(versions(2))), true)

    tested(s"$what of unknown outcome that did not commit, over a version written since"): f =>
      for
        _ <- make(f, "k", History)
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once(Future.failed(unknown()))
        _ = seams.beforeView = n => if n == 2 then put(f, 4) else Future.unit
        outcome <- racing.remove("k", condition = condition).transform(scala.util.Success(_))
        left <- shape(f)
      yield
        val kept = Vector("id" -> 4, "id" -> 3, "id" -> 2, "null" -> 1)
        if condition.isEmpty then
          outcome.get.deleteMarker shouldBe true
          left shouldBe ("id" -> 0) +: kept
        else
          outcome.failed.get shouldBe a[S3Error.InternalError]
          left shouldBe kept

    for committed <- List(false, true) do
      tested(s"$what when Suspended of unknown outcome that ${if committed then "committed" else "did not commit"} " +
          "does not destroy a null version written since"): f =>
        for
          _ <- make(f, "k", History)
          _ <- f.turn(Suspended)
          (seams, racing) = seamed(f)
          _ =
            if committed then net.reportCommitAsUnknown(writes("k"))
            else seams.atPrepared = once(Future.failed(unknown()))
          _ = seams.beforeView = n => if n == 2 then put(f, 4) else Future.unit
          err <- racing.remove("k", condition = condition).failed
          left <- shape(f)
        yield
          err shouldBe a[S3Error.InternalError]
          left shouldBe Vector("null" -> 4, "id" -> 3, "id" -> 2)

    tested(s"$what of unknown outcome whose key has no version any more"): f =>
      for
        _ <- make(f, "k", List("id" -> 1))
        (seams, racing) = seamed(f)
        _ = net.reportCommitAsUnknown(writes("k"))
        _ = seams.beforeView = n => if n == 2 then f.removeAll() else Future.unit
        answer <- racing.remove("k", condition = condition)
        left <- shape(f)
      yield
        // Without a condition a marker is made as over any key without a version
        left.size shouldBe (if condition.isEmpty then 1 else 0)
        answer.deleteMarker shouldBe condition.isEmpty

  tested("a DELETE of unknown outcome that commits only once its retry is staged makes one marker"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.put("other", bytesOf(OneSegment, 1))
      (seams, racing) = seamed(f)
      _ = seams.atPrepared = n =>
        if n == 1 then Future.failed(unknown())
        else if n == 2 then f.arrive(seams.inserted.last)
        else Future.unit
      answer <- racing.remove("k")
      versions <- f.versionsOf("k")
    yield
      seams.deletes.get shouldBe 2
      versions.map(_.value.value.isMarker) shouldBe Vector(true)
      answer shouldBe DeleteResult(Some(shown(versions.head)), true)

  tested("a DELETE of unknown outcome in a bucket without versions, which are kept since, puts a marker"): f =>
    for
      _ <- put(f, 1)
      (seams, racing) = seamed(f)
      _ = seams.atPrepared = once(f.turn(Enabled).flatMap(_ => Future.failed(unknown())))
      answer <- racing.remove("k")
      left <- shape(f)
    yield
      answer.deleteMarker shouldBe true
      left shouldBe Vector("id" -> 0, "null" -> 1)

  tested("a DELETE of unknown outcome in a bucket without versions, over a version written since: it cannot tell"): f =>
    for
      _ <- put(f, 1)
      (seams, racing) = seamed(f)
      _ = seams.atPrepared = once:
        f.turn(Enabled).flatMap(_ => put(f, 2)).flatMap(_ => Future.failed(unknown()))
      err <- racing.remove("k").failed
      left <- shape(f)
    yield
      err shouldBe a[S3Error.InternalError]
      left shouldBe Vector("id" -> 2, "null" -> 1)

  for condition <- List(None, Any) do
    tested("a DELETE of unknown outcome in a bucket without versions, that finds another's marker since, with " +
        s"${if condition.isDefined then "a" else "no"} condition"): f =>
      for
        _ <- put(f, 1)
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once:
          f.turn(Enabled).flatMap(_ => f.remove("k")).flatMap(_ => Future.failed(unknown()))
        outcome <- racing.remove("k", condition = condition).transform(scala.util.Success(_))
        left <- shape(f)
      yield
        if condition.isEmpty then outcome.get shouldBe DeleteResult()
        else outcome.failed.get shouldBe a[S3Error.InternalError]
        left shouldBe Vector("id" -> 0, "null" -> 1)

  // -- Unknown outcomes of a removal --

  for (what, place) <- List("an archived version" -> 1, "null" -> 0) do
    tested(s"the removal of $what, of unknown outcome, found damaged since, is not said to have succeeded"): f =>
      for
        _ <- make(f, "k", if place == 0 then List("id" -> 1, "null" -> 2) else List("id" -> 1, "id" -> 2, "id" -> 3))
        before <- f.versionsOf("k")
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once(Future.failed(unknown()))
        _ = seams.beforeIndexRead = n =>
          if n != 2 then Future.unit
          else if place == 0 then f.overwrite("k", Garbage)
          else f.overwriteArchived("k", before(place).id, Garbage)
        err <- racing.remove("k", Some(shown(before(place)))).failed
        // As it was, to have its data accounted for
        _ <- if place == 0 then f.overwrite("k", before(0).value.toByteArray)
          else f.overwriteArchived("k", before(place).id, before(place).value.toByteArray)
        left <- shape(f)
      yield
        err shouldBe a[S3Error.InternalError]
        seams.deletes.get shouldBe 1
        left should have size before.size

  for (what, place) <- List("the current version" -> 0, "an archived version" -> 1, "the archived null version" -> 2) do
    for committed <- List(false, true); condition <- List(None, Any) do
      tested(s"the removal of $what, of unknown outcome, ${if committed then "committed" else "not committed"}, with " +
          s"${if condition.isDefined then "a" else "no"} condition"): f =>
        for
          _ <- make(f, "k", History)
          before <- f.versionsOf("k")
          (seams, racing) = seamed(f)
          _ = seams.atPrepared = once(Future.failed(unknown()))
          _ = if committed then
            seams.atPrepared = _ => Future.unit
            net.reportCommitAsUnknown(removes("k", before(place).id))
          answer <- racing.remove("k", Some(shown(before(place))), condition)
          left <- shape(f)
        yield
          net.pendingUnknownCommits shouldBe 0
          seams.deletes.get shouldBe (if committed then 1 else 2)
          answer shouldBe DeleteResult(Some(shown(before(place))))
          left shouldBe model(History).patch(place, Nil, 1)

  for condition <- List(None, Any); committed <- List(false, true) do
    tested("the removal of null, of unknown outcome, " + (if committed then "committed" else "not committed") +
        s", leaves a null version written since, with ${if condition.isDefined then "a" else "no"} condition"): f =>
      for
        _ <- make(f, "k", List("id" -> 1, "null" -> 2))
        before <- f.versionsOf("k")
        (seams, racing) = seamed(f)
        _ =
          if committed then net.reportCommitAsUnknown(writes("k"))
          else seams.atPrepared = once(Future.failed(unknown()))
        _ = seams.beforeIndexRead = n => if n == 2 then put(f, 3) else Future.unit
        outcome <- racing.remove("k", Null, condition).transform(scala.util.Success(_))
        left <- shape(f)
      yield
        left shouldBe Vector("null" -> 3, "id" -> 1)
        if condition.isEmpty then outcome.get shouldBe DeleteResult(Null)
        else outcome.failed.get shouldBe a[S3Error.InternalError]

  // -- A bucket recreated --

  for (what, id) <- List("a DELETE" -> None, "a removal" -> Some(0)) do
    tested(s"$what of unknown outcome whose bucket is recreated is over, and leaves the new one alone"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(10, 1))
        ids <- f.versionsOf("k").map(_.map(shown))
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once:
          for
            _ <- f.removeAll()
            _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
            _ <- f.buckets.create(Bucket, Owner)
            _ <- f.turn(Enabled)
            _ <- f.put("k", bytesOf(10, 2))
            _ <- Future.failed(unknown())
          yield ()
        answer <- racing.remove("k", id.map(ids(_)))
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        left <- Fixture(f.gateway, f.buckets, record).shape("k", seeds)
      yield
        answer shouldBe DeleteResult()
        left shouldBe Vector("id" -> 2)

  // -- Damage --

  /** `k` with 1 and 2 archived, the null version among them if `nullArchived`, and what replaced 3 damaged */
  private def damagedCurrent(f: Fixture, nullArchived: Boolean): Future[Vector[Stored]] =
    for
      _ <- if nullArchived then Future.unit else f.turn(Enabled)
      _ <- f.put("k", bytesOf(10, 1))
      _ <- f.turn(Enabled)
      _ <- each(2 to 3)(seed => f.put("k", bytesOf(10, seed)))
      before <- f.versionsOf("k")
      _ <- f.overwrite("k", Garbage)
    yield before

  for nullArchived <- List(false, true) do
    val oldest = (if nullArchived then "null" else "id") -> 1

    tested("null names a damaged current value, and then the null version archived under it, " +
        (if nullArchived then "which is there" else "which is not")): f =>
      for
        _ <- damagedCurrent(f, nullArchived)
        first <- f.remove("k", Null)
        one <- shape(f)
        second <- f.remove("k", Null)
        two <- shape(f)
      yield
        first shouldBe DeleteResult(Null)
        one shouldBe Vector("id" -> 2, oldest)
        second shouldBe (if nullArchived then DeleteResult(Null) else DeleteResult())
        two shouldBe (if nullArchived then Vector("id" -> 2) else one)

    for state <- List(Enabled, Suspended) do
      tested(s"a DELETE over a damaged value, $state, puts a marker in its place, a null version archived: " +
          nullArchived): f =>
        for
          _ <- damagedCurrent(f, nullArchived)
          _ <- f.turn(state)
          _ <- f.remove("k")
          left <- shape(f)
        yield
          val marker = (if state == Enabled then "id" else "null") -> 0
          left shouldBe (if nullArchived && state == Suspended then Vector(marker, "id" -> 2)
            else Vector(marker, "id" -> 2, oldest))

  tested("under a damaged current value a version is removed by its id, but none that is not there is said to be gone"):
    f =>
      for
        before <- damagedCurrent(f, nullArchived = false)
        removed <- f.remove("k", Some(shown(before(1))))
        // It may be the damaged value: nobody can tell
        again <- f.remove("k", Some(shown(before(1)))).failed
        current <- f.remove("k", Some(shown(before(0)))).failed
        _ <- f.remove("k", Null)
        gone <- f.remove("k", Some(shown(before(0))))
        left <- shape(f)
      yield
        removed shouldBe DeleteResult(Some(shown(before(1))))
        again shouldBe an[IllegalStateException]
        current shouldBe an[IllegalStateException]
        gone shouldBe DeleteResult()
        left shouldBe Vector("id" -> 1)

  tested("a damaged archived version is removed by the id it is stored under, and one that came back too"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 4)(seed => f.put("k", bytesOf(10, seed)))
      before <- f.versionsOf("k")
      _ <- each(before.slice(1, 3))(v => f.overwriteArchived("k", v.id, Garbage))
      archived <- f.remove("k", Some(shown(before(2))))
      _ <- f.remove("k", Some(shown(before(0))))
      back <- shape(f)
      byNull <- f.remove("k", Null)
      unknown <- f.remove("k", Some(NoVersion))
      byId <- f.remove("k", Some(shown(before(1))))
      left <- shape(f)
    yield
      archived shouldBe DeleteResult(Some(shown(before(2))))
      back shouldBe Vector("id" -> -1, "id" -> 1)
      // It is known which version it is, so that others are known not to be there
      byNull shouldBe DeleteResult()
      unknown shouldBe DeleteResult()
      byId shouldBe DeleteResult(Some(shown(before(1))))
      left shouldBe Vector("id" -> 1)

  tested("the removal of a damaged value, of unknown outcome, does not go on to a damaged one that came back"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 3)(seed => f.put("k", bytesOf(10, seed)))
      before <- f.versionsOf("k")
      _ <- f.overwriteArchived("k", before(1).id, Garbage)
      _ <- f.overwrite("k", Garbage)
      (seams, racing) = seamed(f)
      _ = net.reportCommitAsUnknown(writes("k"))
      removed <- racing.remove("k", Null)
      left <- f.versionsOf("k")
    yield
      removed shouldBe DeleteResult(Null)
      left.map(_.id) shouldBe before.tail.map(_.id)

  /** `make` with inline content, as the data of what is damaged is leaked */
  private def makeSmall(f: Fixture, history: Made*): Future[Unit] =
    each(history): (named, seed) =>
      f.turn(if named == "null" then Suspended else Enabled).flatMap(_ => f.put("k", bytesOf(10, seed)))
    .map(_ => ())

  tested("the removal of a damaged value, of unknown outcome, does not go on to a damaged null version"): f =>
    for
      _ <- makeSmall(f, "id" -> 1, "null" -> 2, "id" -> 3)
      before <- f.versionsOf("k")
      _ <- f.overwriteArchived("k", before(1).id, Garbage)
      _ <- f.remove("k", Some(shown(before(0))))
      _ <- makeSmall(f, "id" -> 4)
      _ <- f.overwrite("k", Garbage)
      (seams, racing) = seamed(f)
      _ = net.reportCommitAsUnknown(writes("k"))
      removed <- racing.remove("k", Null)
      left <- shape(f)
    yield
      removed shouldBe DeleteResult(Null)
      left shouldBe Vector("null" -> -1, "id" -> 1)

  tested("a DELETE of unknown outcome, over a damaged version that came back since, archives it"): f =>
    for
      _ <- makeSmall(f, "id" -> 1, "id" -> 2, "id" -> 3)
      before <- f.versionsOf("k")
      _ <- f.overwriteArchived("k", before(1).id, Garbage)
      (seams, racing) = seamed(f)
      _ = seams.atPrepared = once(Future.failed(unknown()))
      _ = seams.beforeView = n => if n == 2 then f.remove("k", Some(shown(before(0)))) else Future.unit
      answer <- racing.remove("k")
      left <- shape(f)
    yield
      answer.deleteMarker shouldBe true
      left shouldBe Vector("id" -> 0, "id" -> -1, "id" -> 1)

  tested("a DELETE of unknown outcome when Suspended, the key changed since, does not destroy a damaged null version"):
    f =>
      for
        _ <- makeSmall(f, "null" -> 1, "id" -> 2)
        before <- f.versionsOf("k")
        _ <- f.overwriteArchived("k", before(1).id, Garbage)
        _ <- f.turn(Suspended)
        (seams, racing) = seamed(f)
        _ = seams.atPrepared = once(Future.failed(unknown()))
        _ = seams.beforeView = n =>
          if n == 2 then makeSmall(f, "id" -> 4).flatMap(_ => f.turn(Suspended)) else Future.unit
        err <- racing.remove("k").failed
        now <- f.inIndex("k")
        archived <- f.inArchive("k", before(1).id)
        _ <- f.remove("k", Null)
      yield
        err shouldBe a[S3Error.InternalError]
        Versions.nullVersion(IndexEntries.parse(now)) shouldBe Some(before(1).id)
        archived shouldBe Garbage

  test("what a version found damaged may be, for a removal whose outcome is unknown"):
    val id = VersionId(5, 6)
    def held(bytes: Array[Byte], n: Long): Held =
      Held.read("k", bytes, ObjectRevision(TransactionId(new UUID(0, n))))
    def removal(id: VersionId, held: Held) = VersionStore.Removal(id, held, KeyView(None, None, Map.empty, None))
    def inIndex(n: Long) = removal(Versions.idOf(held(Garbage, n).value), held(Garbage, n))
    val sound = removal(id, held(Versions.withVersion(Versions.marker(Owner, new UUID(1, 1), 5),
      ObjectVersion(5, 6)).toByteArray, 1))
    val archived = removal(id, held(Garbage, 2))
    val back = removal(id, held(IndexEntries.unreadable(ObjectVersion(5, 6), ByteString.copyFrom(Garbage)).toByteArray,
      3))
    val other = removal(VersionId(4, 6), held(Garbage, 4))
    // The same version, wherever it is by now
    back.isOf(archived) shouldBe true
    archived.isOf(back) shouldBe true
    inIndex(5).isOf(inIndex(5)) shouldBe true
    // It may be
    for (now, was) <- List(back -> sound, archived -> sound, inIndex(5) -> sound, inIndex(5) -> inIndex(6),
        inIndex(5) -> back) do
      now.isOf(was) shouldBe false
      now.mayBe(was) shouldBe true
    // It is another
    for (now, was) <- List(other -> sound, other -> archived, back -> inIndex(5), sound -> inIndex(5)) do
      now.isOf(was) shouldBe false
      now.mayBe(was) shouldBe false
    Future.successful(succeed)

  // -- Costs --

  atest("when Enabled, a DELETE writes a leaf of each tree and queues nothing"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- createQueueNodes(f.gateway)
        _ <- f.turn(Enabled)
        ids <- each(1 to 4)(put(f, _))
        requests = List[(String, () => Future[DeleteResult])](
          "marker over nothing" -> (() => f.remove("new")),
          "marker" -> (() => f.remove("k")),
          "archived" -> (() => f.remove("k", ids(0))),
          "missing" -> (() => f.remove("k", ids(0))))
        costs <- each(requests)((what, request) => buckets.costOf(audit)(request()).map(what -> _._1))
        marker <- f.versionsOf("k").map(_.head)
        (current, _) <- buckets.costOf(audit)(f.remove("k", Some(shown(marker))))
      yield
        costs shouldBe Vector(
          "marker over nothing" -> Cost(records = 2, states = 1, index = 1, versions = 0, uploads = 0, List(2)),
          "marker" -> Cost(2, 1, 1, 0, 0, List(3)),
          "archived" -> Cost(1, 0, 1, 1, 0, List(2)),
          "missing" -> Cost(1, 0, 2, 1, 0, Nil))
        current shouldBe Cost(1, 0, 1, 1, 0, List(2))

  atest("in a bucket whose versioning was never set, a DELETE reads and writes what it did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- createQueueNodes(f.gateway)
        _ <- each(Sizes)((form, size) => f.put(form, bytesOf(size, 1)))
        _ <- each(Sizes)((form, size) => f.put(s"$form, conditional", bytesOf(size, 1)))
        plain = Sizes.map((form, _) => (form, None))
        conditional = Sizes.map((form, _) => (s"$form, conditional", Any))
        requests = plain ::: conditional ::: List(("none", None), ("none", Any), ("inline", None))
        costs <- each(requests): (key, condition) =>
          buckets.costOf(audit)(f.remove(key, condition = condition)).map((cost, answer) => (key, cost, answer))
      yield
        def cost(transactions: Int*) = Cost(records = 1, states = 0, index = 1, versions = 0, uploads = 0,
          transactions.toList)
        // Counted before there were versions
        costs.map((key, cost, _) => key -> cost) shouldBe Vector(
          "inline" -> cost(2), "segment" -> cost(2), "root object" -> cost(2),
          "inline, conditional" -> cost(2), "segment, conditional" -> cost(2), "root object, conditional" -> cost(2),
          "none" -> cost(), "none" -> cost(), "inline" -> cost())
        costs.map(_._3).distinct shouldBe Vector(DeleteResult())
