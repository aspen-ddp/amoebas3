package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.Buckets
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, Versioning}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, LifecycleLimits, OtherProcess}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}

import com.google.protobuf.ByteString

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** Lifecycle runs of buckets that keep versions, or come to. An object is told by its size, a delete marker is 0. As in
  * `LifecycleTaskSuite` all that a test writes is 3 days old, unless it sets the clock
  */
class VersionedLifecycleTaskSuite extends LifecycleFixtures:
  private val All = expire("all", "")

  private def keys(n: Int): Vector[String] = Vector.tabulate(n)(i => f"k$i%03d")

  /** `f` of each of `values`, one after the other */
  private def each[A](values: Seq[A])(f: A => Future[Any]): Future[Unit] =
    values.foldLeft(Future.unit)((done, value) => done.flatMap(_ => f(value)).map(_ => ()))

  /** `change` at the call numbered `n`, from 1, of what this is given */
  private def atCall(n: Int)(change: => Future[Any]): () => Future[Unit] =
    val calls = new AtomicInteger
    () => if calls.incrementAndGet() == n then change.map(_ => ()) else Future.unit

  private def tag(f: LifecycleFixture, key: String, value: String, place: Int = 0): Future[Unit] =
    f.versions.flatMap: all =>
      val id = Versions.shownId(all(key)(place)._2)
      f.store.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, ObjectTags.stored(Seq("go" -> value)),
        Some(id))).map(_ => ())

  /** `rule`, of versions tagged `go`: `yes` alone */
  private def tagged(rule: LifecycleRule): LifecycleRule =
    rule.copy(filter = LifecycleFilter(tags = Vector("go" -> "yes")))

  // Ages

  atest("a version's age counts from when it stopped being current, a marker's from its own time"):
    ending: _ =>
      val now = System.currentTimeMillis()
      def ago(days: Int): Long = now - days.days.toMillis
      def writtenAt(value: IndexValue, millis: Long): IndexValue =
        IndexValue().withEntry(value.getEntry.copy(lastModifiedMillis = millis))
      for
        f <- lifecycleSetup(noncurrent("old", "v/"), expire("markers", "m/"))()
        _ = f.gateway.lifecycleClock = () => now
        _ <- f.turn(Enabled)
        _ <- each(List("v/archived now", "v/archived long ago", "v/of a clock ahead"))(f.putSizes(_, 1, 2))
        _ <- f.alterArchived("v/archived now", 1)(v => writtenAt(v, ago(30)).toByteArray)
        _ <- f.alterArchived("v/archived long ago", 1)(v => Versions.archived(v, ago(3)).toByteArray)
        // Written by a gateway a month ahead, and archived by one whose clock is right
        _ <- f.alterArchived("v/of a clock ahead", 1): v =>
          writtenAt(Versions.archived(v, ago(3)), ago(-30)).toByteArray
        _ <- each(List("m/new", "m/old"))(f.delete)
        _ <- f.alterCurrent("m/old"): v =>
          IndexValue().withMarker(v.getMarker.copy(createdMillis = ago(3))).toByteArray
        // The current version, and the marker over it, are of its age and not of the version under it
        _ <- f.put("m/object", 1)
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe Map("v/archived now" -> List(2, 1), "v/archived long ago" -> List(2),
          "v/of a clock ahead" -> List(2), "m/new" -> List(0), "m/object" -> List(1))

  // Interruptions

  /** Two of each key's old versions stay, `logs/` gets markers, and lone markers go */
  private val Mixed = List(noncurrent("old", "", newer = Some(2)), expire("logs", "logs/"), loneMarkers("lone", "x"))

  private def fillMixed(f: LifecycleFixture): Future[Unit] =
    for
      _ <- f.put("a", 1)
      _ <- f.turn(Enabled)
      _ <- f.putSizes("a", 2 to 6*)
      _ <- each(List("b", "logs/1", "logs/2"))(f.putSizes(_, 1 to 5*))
      _ <- f.delete("b")
      _ <- each(List("x1", "x2", "x3"))(f.delete)
    yield ()

  private val MixedLeft = Map("a" -> List(6, 5, 4), "b" -> List(0, 5, 4), "logs/1" -> List(0, 5, 4, 3),
    "logs/2" -> List(0, 5, 4, 3))

  for page <- List(1, 3, 4, 1000) do
    atest(s"a run stopped at each of its pages of $page, and resumed, leaves what one run does"):
      ending: _ =>
        for
          f <- lifecycleSetup(Mixed*)()
          _ <- fillMixed(f)
          stops <- stoppedAgainAndAgain(f, page)((gateway, stop) =>
            val pages = new AtomicInteger
            gateway.beforeLifecyclePage = _ =>
              if pages.incrementAndGet() == 2 then stop()
              Future.unit)
          left <- f.shapes
        yield
          stops should be >= (if page == 1000 then 1 else 5)
          left shouldBe MixedLeft

    atest(s"and one stopped as each of its batches commits, its position not saved, in pages of $page"):
      ending: _ =>
        for
          f <- lifecycleSetup(Mixed*)()
          _ <- fillMixed(f)
          stops <- stoppedAgainAndAgain(f, page)((gateway, stop) =>
            gateway.beforeLifecycleCommit = _ =>
              stop()
              Future.unit)
          left <- f.shapes
        yield
          stops should be >= 2
          left shouldBe MixedLeft

  /** Claims a run and starts its gateway anew each time it stopped, until the run is over, `arm` having set when the
    * next one stops. Answers how often one did
    */
  private def stoppedAgainAndAgain(f: LifecycleFixture, page: Int)
                                  (arm: (Gateway, () => Unit) => Unit): Future[Int] =
    def prepare(gateway: Gateway): Gateway =
      gateway.lifecycleLimits = LifecycleLimits(page = page)
      arm(gateway, () => gateway.stop())
      gateway

    def goOn(gateway: Gateway, stops: Int): Future[Int] =
      for
        _ <- eventually("the run ended or stopped", 60.seconds):
          f.run.map(_.exists(_.state.isDone) || gateway.isStopped)
        _ <- eventuallySo("nothing of it runs")(gateway.lifecycleRunning == 0)
        run <- f.run
        all <-
          if run.exists(_.state.isDone) then
            Future.successful(stops)
          else if stops > 60 then
            Future.failed(new AssertionError("the run makes no progress"))
          else
            for
              _ <- waitForTransactionsToComplete()
              again <- startGateway(f.gateway.id)
              _ = prepare(again).executor.resumeTasks()
              more <- goOn(again, stops + 1)
            yield more
      yield all

    prepare(f.gateway)
    f.claim().flatMap(_ => goOn(f.gateway, 0))

  atest("250 old versions of a key go in batches of up to 100, but for the newest that a rule keeps"):
    ending: _ =>
      for
        f <- lifecycleSetup(noncurrent("old", "", newer = Some(3)))()
        _ <- f.turn(Enabled)
        _ <- f.putSizes("a", 1 to 251*)
        _ <- f.putSizes("b", 1 to 5*)
        batches = new ConcurrentLinkedQueue[Seq[String]]
        _ = f.gateway.beforeLifecycleCommit = some =>
          batches.add(some)
          Future.unit
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe Map("a" -> List(251, 250, 249, 248), "b" -> List(5, 4, 3, 2))
        batches.asScala.toList shouldBe List(Seq("a"), Seq("a"), Seq("a", "b"))

  // Races. Each change is made to `a` alone; `b` tells what the run does undisturbed

  /** When the change is made: before a page is read; once it is judged, before its keys are read again; and once their
    * transaction is staged
    */
  private val moments = List[(String, (Gateway, => Future[Any]) => Unit)](
    ("before the page is read", (g, change) =>
      val at = atCall(1)(change)
      g.beforeLifecyclePage = _ => at()),
    ("once the page is judged", (g, change) =>
      // The first reads of the bucket are the round's, the next those before the batch
      val at = atCall(2)(change)
      g.betweenLifecycleReads = n => if n == 2 then at() else Future.unit),
    ("once the batch is staged", (g, change) =>
      val at = atCall(1)(change)
      g.beforeLifecycleCommit = _ => at()))

  /** A test for each moment: `change` of `a` under a run by `rule`, of a bucket made by `fill` and then set to `state`.
    * `early` is what is left of `a` if the change comes before the page is read, `late` after that
    */
  private def raced(what: String, rule: LifecycleRule, state: BucketVersioning = Enabled)
                   (fill: (LifecycleFixture, String) => Future[Any])(change: LifecycleFixture => Future[Any])
                   (early: List[Int], late: List[Int], undisturbed: List[Int]): Unit =
    for (moment, arm) <- moments do
      atest(s"$state, $what $moment"):
        ending: _ =>
          for
            f <- lifecycleSetup(rule)()
            _ <- f.turn(Enabled)
            _ <- each(List("a", "b"))(fill(f, _))
            _ <- if state == Suspended then f.turn(Suspended) else Future.unit
            made = new AtomicInteger
            _ = arm(f.gateway, { made.incrementAndGet(); change(f) })
            _ <- f.runOnce()
            left <- f.shapes
          yield
            made.get shouldBe 1
            left.getOrElse("a", Nil) shouldBe (if moment.startsWith("before") then early else late)
            left.getOrElse("b", Nil) shouldBe undisturbed

  private val Old = noncurrent("old", "")

  private def three(f: LifecycleFixture, key: String): Future[Any] = f.putSizes(key, 1, 2, 3)

  for state <- List(Enabled, Suspended) do
    raced("an expired version becomes current", Old, state)(three)(_.removeVersion("a", 0))(
      early = List(2), late = List(2, 1), undisturbed = List(3))

    raced("an expired version becomes current, and is archived again", Old, state)(three)(f =>
      f.removeVersion("a", 0).flatMap(_ => f.put("a", 4)))(
      early = List(4), late = List(4, 2, 1), undisturbed = List(3))

    raced("a PUT over a key with expired versions", Old, state)(three)(_.put("a", 4))(
      early = List(4), late = List(4, 3), undisturbed = List(3))

    raced("a DELETE by id of an expired version", Old, state)(three)(_.removeVersion("a", 1))(
      early = List(3), late = List(3), undisturbed = List(3))

    raced("new tags of an expired version, by which it stays,", tagged(Old), state)((f, key) =>
      three(f, key).flatMap(_ => tag(f, key, "yes", 1)))(tag(_, "a", "no", 1))(
      early = List(3, 2, 1), late = List(3, 2, 1), undisturbed = List(3, 1))

    /** Objects of the sizes 1 and 2 that expire, one over the other */
    def two(f: LifecycleFixture, key: String): Future[Any] =
      each(List(1, 2))(size => f.put(key, size).flatMap(_ => tag(f, key, "yes")))

    val expiry = tagged(All)

    raced("a PUT over an expired object", expiry, state)(two)(_.put("a", 3))(
      early = List(3, 2, 1), late = List(3, 2, 1), undisturbed = List(0, 2, 1))

    raced("new tags of an expired object, by which it stays,", expiry, state)(two)(tag(_, "a", "no"))(
      early = List(2, 1), late = List(2, 1), undisturbed = List(0, 2, 1))

    raced("a DELETE of an expired object, whose marker is the only one,", expiry, state)(two)(_.delete("a"))(
      early = List(0, 2, 1), late = List(0, 2, 1), undisturbed = List(0, 2, 1))

    raced("a DELETE of an expired object, whose marker has expired too,", All, state)((f, key) =>
      f.putSizes(key, 1, 2))(_.delete("a"))(
      early = List(0, 2, 1), late = List(0, 2, 1), undisturbed = List(0, 2, 1))

    raced("a DELETE by id of an expired object, over another,", expiry, state)(two)(_.removeVersion("a", 0))(
      early = List(0, 1), late = List(0, 1), undisturbed = List(0, 2, 1))

    raced("a DELETE by id of every version of an expired object", expiry, state)(two)(f =>
      f.removeVersion("a", 1).flatMap(_ => f.removeVersion("a", 0)))(
      early = Nil, late = Nil, undisturbed = List(0, 2, 1))

    val lone = loneMarkers("lone", "")

    raced("a PUT over a lone marker", lone, state)((f, key) => f.delete(key))(_.put("a", 1))(
      early = List(1, 0), late = List(1, 0), undisturbed = Nil)

    raced("a DELETE over a lone marker", lone, state)((f, key) => f.delete(key))(_.delete("a"))(
      early = List(0, 0), late = List(0, 0), undisturbed = Nil)

    raced("a DELETE by id of a lone marker", lone, state)((f, key) => f.delete(key))(_.removeVersion("a", 0))(
      early = Nil, late = Nil, undisturbed = Nil)

  // The batch holds `b` too, so nothing of it goes either
  raced("new rules, by which the old versions stay,", Old)(three)(_.setRules(expire("other", "other/")))(
    early = List(3, 2, 1), late = List(3, 2, 1), undisturbed = List(3, 2, 1))

  raced("new rules, by which the objects stay,", All)(three)(_.setRules(expire("other", "other/")))(
    early = List(3, 2, 1), late = List(3, 2, 1), undisturbed = List(3, 2, 1))

  raced("new rules, by which the lone markers stay,", loneMarkers("lone", ""))((f, key) => f.delete(key))(
    _.setRules(expire("other", "other/")))(
    early = List(0), late = List(0), undisturbed = List(0))

  // Versioning set under a run

  /** What a run of a bucket of 5 objects that never had versioning does when `change` is made, by when */
  private val turns = List[(String, (Gateway, => Future[Any]) => Unit, Int)](
    ("between the reads of the record and of the settings", (g, change) =>
      val at = atCall(1)(change)
      g.betweenLifecycleReads = n => if n == 1 then at() else Future.unit, 0),
    ("after the settings were read, before the record is read again", (g, change) =>
      val at = atCall(1)(change)
      g.betweenLifecycleReads = n => if n == 2 then at() else Future.unit, 0),
    ("after both, before a page is read", (g, change) =>
      val at = atCall(1)(change)
      g.beforeLifecyclePage = _ => at(), 0),
    ("once a page is judged, between the reads before its batch", (g, change) =>
      val at = atCall(2)(change)
      g.betweenLifecycleReads = n => if n == 1 then at() else Future.unit, 0),
    ("after the reads before a batch", (g, change) =>
      val at = atCall(2)(change)
      g.betweenLifecycleReads = n => if n == 2 then at() else Future.unit, 0),
    ("once the first batch is staged", (g, change) =>
      val at = atCall(1)(change)
      g.beforeLifecycleCommit = _ => at(), 0),
    // Two were deleted before
    ("between two batches", (g, change) =>
      val at = atCall(2)(change)
      g.beforeLifecyclePage = _ => at(), 2),
    ("once the second batch is staged", (g, change) =>
      val at = atCall(2)(change)
      g.beforeLifecycleCommit = _ => at(), 2))

  for state <- List(Enabled, Suspended); (when, arm, before) <- turns do
    atest(s"versioning set to $state $when: no object goes without a marker over it"):
      ending: _ =>
        for
          f <- lifecycleSetup(All)()
          _ <- f.putAll(keys(5))
          made = new AtomicInteger
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
          _ = arm(f.gateway, { made.incrementAndGet(); f.turn(state) })
          _ <- f.runOnce()
          left <- f.shapes
        yield
          made.get shouldBe 1
          // The null version of an object from before is replaced by a null marker when Suspended, as by a DELETE
          left shouldBe keys(5).drop(before).map(_ -> (if state == Enabled then List(0, 10) else List(0))).toMap

  atest("versioning suspended or turned on under a batch: it is judged, and planned, by the new state"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        _ <- f.put("a", 1)
        _ <- f.turn(Suspended)
        at = atCall(1)(f.turn(Enabled))
        _ = f.gateway.beforeLifecycleCommit = _ => at()
        _ <- f.runOnce()
        left <- f.shapes
      yield
        // By the state it was staged in, the null version would be gone
        left shouldBe Map("a" -> List(0, 1))

  // A bucket that never had versioning

  atest("a bucket that never had versioning: the versions tree is not read, nor the index for markers alone"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(noncurrent("old", ""), loneMarkers("markers", ""), abortUploads("uploads", ""))()
          _ <- f.putAll(keys(3) :+ "z")
          // No request puts a version there. Without one the tree has no node to be read
          tree <- f.archive
          _ <- overwrite(tree, VersionId.treeKey("other", VersionId(1, 1)), Array[Byte](1))
          nodes <- f.archiveNodes.map(_.values.flatten.toSet)
          pages = new AtomicInteger
          _ = f.gateway.beforeLifecyclePage = _ =>
            pages.incrementAndGet()
            Future.unit
          (_, first) <- net.countReads(f.runOnce())
          objects <- f.objects
          _ <- f.setRules(noncurrent("old", ""), loneMarkers("markers", ""), All)
          (_, second) <- net.countReads(f.runOnce())
          none <- f.objects
          (_, control) <- net.countReads(tree.get(VersionId.treeKey("other", VersionId(1, 2))))
        yield
          nodes should have size 1
          (first.keySet ++ second.keySet).intersect(nodes) shouldBe empty
          control.keySet.intersect(nodes) shouldBe nodes
          objects shouldBe keys(3) :+ "z"
          none shouldBe empty
          // The uploads, and then the index
          pages.get shouldBe 2
          summaries(logged(f.gateway)) shouldBe List(List(0, 0, 0, 0, 0), List(4, 4, 0, 0, 0))

  // Markers over versions

  atest("100 markers over versions that stay cost one read of the leaf that holds those, and no batch"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(loneMarkers("markers", ""))()
          _ <- f.turn(Enabled)
          _ <- each(keys(100))(key => f.put(key, 1).flatMap(_ => f.delete(key)))
          nodes <- f.archiveNodes
          batches = new AtomicInteger
          _ = f.gateway.beforeLifecycleCommit = _ =>
            batches.incrementAndGet()
            Future.unit
          (_, reads) <- net.countReads(f.runOnce())
          left <- f.shapes
        yield
          nodes.keySet shouldBe Set(0)
          nodes(0) should have size 1
          nodes(0).toList.map(reads.getOrElse(_, 0)) shouldBe List(1)
          // All of the run, its claim and end, and the bucket's record and settings included: none is for one marker
          reads.values.sum should be < 60
          batches.get shouldBe 0
          left shouldBe keys(100).map(_ -> List(0, 1)).toMap
          summaries(logged(f.gateway)) shouldBe List(List(100, 0, 0, 0, 0))

  /** Once the page was looked at, before the keys of its batch are read */
  private def onceLooked(g: Gateway)(change: => Future[Any]): Unit =
    val at = atCall(2)(change)
    g.betweenLifecycleReads = n => if n == 2 then at() else Future.unit

  atest("the last version under a marker removed after the look: the marker goes in the next run"):
    ending: _ =>
      for
        f <- lifecycleSetup(loneMarkers("markers", ""))()
        _ <- f.turn(Enabled)
        _ <- f.put("a", 1)
        _ <- each(List("a", "b"))(f.delete)
        _ = onceLooked(f.gateway)(f.removeVersion("a", 1))
        _ <- f.runOnce()
        left <- f.shapes
        _ <- f.nextDay()
        _ <- f.runOnce()
        none <- f.shapes
      yield
        left shouldBe Map("a" -> List(0))
        none shouldBe empty

  atest("a version under a marker that the look did not show keeps it"):
    ending: _ =>
      for
        f <- lifecycleSetup(loneMarkers("markers", ""))()
        _ <- f.turn(Enabled)
        _ <- f.put("source", 7)
        _ <- each(List("a", "b"))(f.delete)
        _ = onceLooked(f.gateway)(f.forgeArchived("a", "source"))
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe Map("a" -> List(0, 7), "source" -> List(7))

  atest("the summary tells objects, markers put, lone markers and old versions apart"):
    ending: _ =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(noncurrent("old", "old/"), expire("all", "all/"), loneMarkers("markers", "m"))()
          _ <- f.turn(Enabled)
          _ <- f.putSizes("old/1", 1, 2, 3, 4)
          _ <- f.putSizes("old/2", 1, 2)
          _ <- f.putAll(List("all/1", "all/2"))
          _ <- each(List("m1", "m2", "m3"))(f.delete)
          _ <- f.runOnce()
        yield
          versionSummaries(logged(f.gateway)) shouldBe List(List(0, 2, 3, 4))

  // Damage

  private def changeRecord(f: LifecycleFixture)(change: BucketRecord => BucketRecord): Future[Unit] =
    f.record.flatMap: record =>
      overwrite(f.gateway.service.tree(ServiceTree.Buckets, settled = false), Buckets.registryKey(Bucket),
        change(record).toByteArray)

  atest("a record that says for good that versioning was never set ends the run, and no version goes"):
    ending: _ =>
      for
        f <- lifecycleSetup(Old, All, abortUploads("uploads", ""))()
        _ <- f.turn(Enabled)
        _ <- each(keys(3))(f.putSizes(_, 1, 2))
        _ <- f.delete("marked")
        _ <- changeRecord(f)(_.withVersioning(Versioning.VERSIONING_NEVER))
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe (keys(3).map(_ -> List(2, 1)).toMap + ("marked" -> List(0)))

  atest("damaged versions stay, count as newer, and keep a marker over them"):
    ending: _ =>
      val garbage = (_: IndexValue) => Array[Byte](-1, -1)
      for
        f <- lifecycleSetup(noncurrent("old", "v/", newer = Some(2)), expire("all", "c/"), noncurrent("under", "m/"),
          loneMarkers("markers", "m/"))()
        _ <- f.turn(Enabled)
        _ <- f.putSizes("v/1", 1 to 5*)
        _ <- f.alterArchived("v/1", 1)(garbage)
        _ <- f.putSizes("c/1", 1, 2)
        _ <- f.alterCurrent("c/1")(garbage)
        _ <- each(List("m/1", "m/2"))(key => f.put(key, 1).flatMap(_ => f.delete(key)))
        _ <- f.alterArchived("m/1", 1)(garbage)
        // Read as an archived version before it became current again
        _ <- f.putSizes("c/2", 1, 2)
        _ <- f.alterArchived("c/2", 1)(garbage)
        _ <- f.removeVersion("c/2", 0)
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe Map("v/1" -> List(5, 0, 3), "c/1" -> List(0, 1), "m/1" -> List(0, 0), "c/2" -> List(0))

  for (what, damaged) <- List("damaged" -> Array[Byte](1, 2, 3), "lost" -> Array.emptyByteArray) do
    atest(s"a versions root that is $what leaves every marker, logged once, and once repaired brings back"):
      ending: _ =>
        logging(scribe.Level.Error): logged =>
          for
            f <- lifecycleSetup(loneMarkers("markers", ""))()
            _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 1)
            _ <- f.turn(Enabled)
            _ <- each(List("a", "b"))(key => f.put(key, 1).flatMap(_ => f.delete(key)))
            _ <- f.delete("lone")
            sound <- f.record.map(_.versionsRoot)
            _ <- changeRecord(f)(_.withVersionsRoot(ByteString.copyFrom(damaged)))
            _ <- f.runOnce()
            errors = logged(f.gateway)
            _ <- changeRecord(f)(_.withVersionsRoot(sound))
            left <- f.shapes
            _ <- f.nextDay()
            _ <- f.runOnce()
            later <- f.shapes
          yield
            errors should have size 1
            errors.head should include("versions tree is damaged")
            left shouldBe Map("a" -> List(0, 1), "b" -> List(0, 1), "lone" -> List(0))
            later shouldBe Map("a" -> List(0, 1), "b" -> List(0, 1))

  for
    state <- List(Enabled, Suspended)
    (what, damaged) <- List("damaged" -> Array[Byte](1, 2, 3), "lost" -> Array.emptyByteArray)
  do
    atest(s"a versions root that is $what, when $state: a run ends, and expires only what needs no versions tree"):
      ending: _ =>
        logging(scribe.Level.Error): logged =>
          for
            f <- lifecycleSetup(expire("all", ""), noncurrent("old", ""), abortUploads("uploads", ""))()
            _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 2)
            _ <- f.put("null", 7)
            _ <- f.turn(Enabled)
            _ <- each(List("a", "b", "c"))(f.putSizes(_, 1, 2, 3))
            _ <- f.begin("upload")
            _ <- f.turn(state)
            sound <- f.record.map(_.versionsRoot)
            _ <- changeRecord(f)(_.withVersionsRoot(ByteString.copyFrom(damaged)))
            _ <- f.runOnce()
            errors = logged(f.gateway)
            uploads <- f.record.flatMap(f.buckets.uploadsTree(Bucket, _).foldLeft(0)((n, some) => n + some.count:
              (key, vs) => !UploadKeys.isPartKey(key) && UploadRecords.parse(vs.value.bytes).value.isLive))
            _ <- changeRecord(f)(_.withVersionsRoot(sound))
            left <- f.shapes
            _ <- f.nextDay()
            _ <- f.runOnce()
            later <- f.shapes
          yield
            errors should have size 1
            errors.head should include("versions tree is damaged")
            uploads shouldBe 0
            val kept = List("a", "b", "c").map(_ -> List(3, 2, 1)).toMap
            left shouldBe kept + ("null" -> List(if state == Enabled then 7 else 0))
            later("a").head shouldBe 0
            later("a") should not contain 1

  // Two processes

  atest("two processes running one task over versions: each goes once, each object gets one marker"):
    ending: audit =>
      logging(scribe.Level.Info): logged =>
        for
          f <- lifecycleSetup(Mixed*)()
          _ <- f.turn(Enabled)
          sizes = 5000 to 5005
          _ <- each(List("a", "logs/1", "logs/2", "logs/3"))(f.putSizes(_, sizes*))
          _ <- each(List("x1", "x2", "x3"))(f.delete)
          segments = (all: Map[String, Vector[(Any, IndexValue)]]) =>
            all.values.flatten.flatMap(_._2.value.entry).flatMap(IndexEntries.segment).toSet
          before <- f.versions.map(segments(_))
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = 4)
          both = Promise[Unit]()
          begun = new AtomicInteger
          _ = f.gateway.beforeLifecyclePage = _ =>
            if begun.incrementAndGet() == 2 then both.success(())
            both.future
          _ <- f.claim()
          _ <- eventuallySo("the first one is under way")(begun.get == 1)
          other <- OtherProcess.of(f.gateway, f.gateway.config)
          _ = other.executor.resumeTasks()
          _ <- f.done()
          _ <- eventuallySo("both have ended")(summaries(logged(f.gateway)).size == 2)
          _ <- f.idle()
          left <- f.shapes
          kept <- f.versions.map(segments(_))
          _ = f.now = System.currentTimeMillis() + 1.day.toMillis
          _ <- f.drain()
          gone = (before -- kept).toList
          freedNow <- freed(gone)
          keptFreed <- freed(kept.toList)
        yield
          left shouldBe (List("logs/1", "logs/2", "logs/3").map(_ -> List(0, 5005, 5004, 5003)).toMap +
            ("a" -> List(5005, 5004, 5003)))
          gone should have size 12
          freedNow shouldBe List.fill(12)(true)
          keptFreed.toSet shouldBe Set(false)
          gone.map(freesOf(audit, _)) shouldBe List.fill(12)(1)

  atest("batches of unknown outcome that committed are taken for what they are"):
    ending: _ =>
      for
        f <- lifecycleSetup(Mixed*)()
        _ <- fillMixed(f)
        _ <- waitForTransactionsToComplete()
        _ = f.gateway.beforeLifecycleCommit = _ =>
          net.reportCommitAsUnknown(_ => true)
          Future.unit
        _ <- f.runOnce()
        left <- f.shapes
      yield
        net.pendingUnknownCommits shouldBe 0
        left shouldBe MixedLeft
