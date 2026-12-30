package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import com.google.protobuf.ByteString

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success, Try}

/** Requests of every kind that changes versions, made at random and all at once at a few keys, through two stores of
  * one gateway, with outcomes that are not known: whatever happens, no version is lost that nobody asked to delete,
  * none is left whose removal was answered, and no read says that one is gone that is there.
  *
  * The seed is printed. It gives the same random choices again, though not the same race:
  * `AMOEBAS3_RACE_SEED=<seed> sbt 'testOnly *VersionRaceSuite'`
  */
class VersionRaceSuite extends VersionFixtures:
  override def testTimeout: FiniteDuration = 60.seconds

  import VersionRaceSuite.*

  private val Keys = Vector("a", "a\u0000b", "b")

  for (what, switching) <- List("Enabled all the while" -> false, "switched between Enabled and Suspended" -> true) do
    atest(s"versions raced for at random, versioning $what: none is lost, and none comes back"):
      val seed = sys.env.get(SeedVariable).map(_.toLong).getOrElse(Random.nextLong())
      println(s"VersionRaceSuite, versioning $what: $SeedVariable=$seed")
      withSeed(seed):
        audited(_ => race(seed, switching))

  /** `test`, whose failure names the seed */
  private def withSeed[A](seed: Long)(test: => Future[A]): Future[A] =
    Future.delegate(test).transform:
      case Failure(err) => Failure(new RuntimeException(s"$SeedVariable=$seed: ${err.getMessage}", err))
      case done => done

  private def race(seed: Long, switching: Boolean) =
    val log = new Log
    val coins = new Random(seed)
    def coin(oneIn: Int): Boolean = coins.synchronized(coins.nextInt(oneIn)) == 0
    @volatile var racing = true
    val committed, unsent = new AtomicInteger
    for
      base <- setup()
      // Written before versioning was set
      _ <- each(Keys)(base.put(_, bytesOf(10, 0)))
      // With small nodes the trees split under the race. A bucket that has them refuses to have its versioning set
      _ <- if switching then base.turn(Enabled) else base.turnSmall(Enabled)
      stores = Vector.fill(2)(new VersionSeams(base.gateway, base.buckets))
      _ = stores.foreach: store =>
        // An outcome that is unknown, of a transaction that was never sent
        store.atPrepared = _ =>
          if racing && coin(UnsentOneIn) then
            unsent.incrementAndGet()
            Future.failed(unknown())
          else
            Future.unit
      // The same of one that committed
      _ = net.reportCommitAsUnknown(
        txd =>
          val chosen = racing && isOfKeys(txd) && coin(CommittedOneIn)
          if chosen then committed.incrementAndGet()
          chosen,
        count = Int.MaxValue)
      _ <- Future.traverse((0 until Workers).toVector): n =>
        new Worker(new Random(seed * 31 + n), base.through(stores(n % stores.size)), log, n, switching).run(Operations)
      _ = racing = false
      f = base.through(stores.head)
      _ <- waitForTransactionsToComplete()
      written = stores.flatMap(_.staged).flatMap(write => dataOf(write.entry)).toSet
      // Fails if a key's versions are not as they must be, one does not read whole, or data that none names is left
      _ <- f.holdsItsVersionsData(written)
      stored <- f.versions
      lost <- lostOf(f, log)
      listed <- f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket, maxKeys = 1000))
    yield
      log.wrong.asScala.toList shouldBe empty
      lost shouldBe empty
      val ids = stored.toVector.flatMap((key, versions) => versions.map(v => key -> Versions.shownId(v.value))).toSet
      withClue("removed, and there: "):
        ids.intersect(log.removed.keySet.toSet) shouldBe empty
      listed.truncated shouldBe false
      listed.versions.map:
        case ListedVersion.Object(info, _) => info.key -> info.versionId.get
        case ListedVersion.Marker(key, id, _, _, _) => key -> id
      .sorted shouldBe ids.toVector.sorted
      // Or the test tested nothing
      withClue(s"of ${Workers * Operations} requests, ${log.failed.get} failed: "):
        log.failed.get should be < Workers * Operations / 3
      println(s"VersionRaceSuite, seed $seed: ${log.made.size} versions made, ${log.removed.size} removed, " +
        s"${log.failed.get} requests failed, unknown outcomes: $committed committed, $unsent not sent")
      log.made should not be empty
      log.removed should not be empty
      committed.get should be > 0
      unsent.get should be > 0

  /** The versions made that nobody asked to remove and that cannot be read as they were written */
  private def lostOf(f: Fixture, log: Log): Future[Vector[String]] =
    each(log.made.toVector.filterNot((version, _) => log.asked.contains(version))): (version, content) =>
      val (key, id) = version
      f.bytes(key, Some(id)).transform: read =>
        Success((read, content) match
          case (Success(bytes), Some(written)) if bytes == written => None
          case (Failure(_: S3Error.DeleteMarkerRead), None) => None
          case (Success(_), _) => Some(s"$key $id has another content")
          case (Failure(err), _) => Some(s"$key $id: $err"))
    .map(_.flatten)

  private val indexKeys = Keys.map(IndexEntries.indexKey).toSet
  private val treeKeys = Keys.map(key => ByteString.copyFrom(VersionId.keyStart(key)))

  /** Whether a transaction writes or requires one of `Keys` in the index, or a version of one in the versions tree */
  private def isOfKeys(txd: TransactionDescription): Boolean =
    txd.requirements.collect { case update: KeyValueUpdate => update.requirements }.flatten.exists: requirement =>
      val key = requirement match
        case KeyValueUpdate.KeyRevision(k, _) => Some(k)
        case KeyValueUpdate.DoesNotExist(k) => Some(k)
        case _ => None
      key.exists(k => indexKeys(k) || treeKeys.exists(ByteString.copyFrom(k.bytes).startsWith))

  /** Makes requests at random, one after another, and notes in `log` what they were answered */
  private final class Worker(random: Random, f: Fixture, log: Log, number: Int, switching: Boolean):
    private def pick[A](values: Seq[A]): A = values(random.nextInt(values.size))

    def run(left: Int): Future[Unit] =
      if left == 0 then Future.unit else request(number * 1000 + left).flatMap(_ => run(left - 1))

    private def request(seed: Int): Future[Unit] =
      val key = pick(Keys)
      val known = log.made.keys.toVector.sorted
      def version: Option[(String, String)] = Option.when(known.nonEmpty)(pick(known))
      val request = random.nextInt(if switching then 21 else 20) match
        case n if n < 6 =>
          val bytes = bytesOf(pick(Sizes)._2, seed)
          f.put(key, bytes).map(info => log.wrote(key, info.versionId, Some(bytes.toSeq)))
        case n if n < 9 => f.remove(key).map(log.marked(key, _))
        case n if n < 12 =>
          version.fold(Future.unit): (of, id) =>
            log.asks(of, id)
            f.remove(of, Some(id)).map(_ => log.wasRemoved(of, id))
        case 12 => f.remove(key, Some(VersionIds.Null)).map(_ => ())
        case 13 | 14 => deleteMany(key, Vector.fill(3)(version).flatten.distinct)
        case 15 | 16 =>
          version.fold(Future.unit): (from, id) =>
            f.copyVersion(from, Some(id), key).map(info => log.wrote(key, info.versionId, log.made(from -> id)))
        case 17 => version.fold(Future.unit)((of, id) => f.tagged(of, Some(id), "tag" -> s"$seed").map(_ => ()))
        case 18 | 19 => version.fold(Future.unit)(read)
        // More often back to Enabled, in which versions are made
        case _ => f.turn(pick(List(Enabled, Enabled, Suspended)))
      request.recover:
        case _: (S3Error.InternalError | S3Error.ServiceUnavailable) => log.failed.incrementAndGet()
        // It was deleted meanwhile, or is a delete marker
        case _: (S3Error.NoSuchVersion | S3Error.DeleteMarkerRead | S3Error.NoSuchKey) => ()
        case err => log.wrong.add(s"a request failed with $err")
      .map(_ => ())

    /** Reads a version, which must be there unless somebody asked to remove it by the time that this is over */
    private def read(version: (String, String)): Future[Unit] =
      f.bytes(version._1, Some(version._2)).transform: outcome =>
        val sound = outcome match
          case Success(bytes) => log.made(version).contains(bytes)
          case Failure(_: S3Error.DeleteMarkerRead) => log.made(version).isEmpty
          case Failure(_: S3Error.NoSuchVersion) => log.asked.contains(version)
          case Failure(_) => true
        if !sound then log.wrong.add(s"a read of $version, not removed, answered ${outcome.map(_.size)}")
        outcome.map(_ => ())

    /** Deletes `versions`, `key` without a version, and all in one request */
    private def deleteMany(key: String, versions: Vector[(String, String)]): Future[Unit] =
      versions.foreach(log.asks)
      val asked = random.shuffle(ObjectIdentifier(key) +: versions.map((of, id) => ObjectIdentifier(of, Some(id))))
      f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, asked)).map: answers =>
        answers.foreach:
          case (ObjectIdentifier(of, Some(id), _), Right(_)) => log.wasRemoved(of, id)
          case (ObjectIdentifier(of, None, _), Right(result)) => log.marked(of, result)
          case (_, Left(_: (S3Error.InternalError | S3Error.ServiceUnavailable))) => ()
          case (id, Left(err)) => log.wrong.add(s"a delete of $id failed with $err")

private object VersionRaceSuite:
  val SeedVariable = "AMOEBAS3_RACE_SEED"
  val Workers = 8
  val Operations = 60
  /** Of how many transactions that commit one is reported as unknown, and of how many attempts one is never sent */
  val CommittedOneIn = 12
  val UnsentOneIn = 20

  /** What the requests of a race were answered. A version is a key and the id; one without an id, or `null`, which
    * another may replace, is not noted
    */
  final class Log:
    /** The versions known to be made: the content, or None of a delete marker */
    val made = TrieMap.empty[(String, String), Option[Seq[Byte]]]
    /** Those that a request was to remove, noted before it was sent, and those it was answered to have removed */
    val asked, removed = TrieMap.empty[(String, String), Unit]
    /** What must never happen */
    val wrong = new ConcurrentLinkedQueue[String]
    val failed = new AtomicInteger

    def wrote(key: String, id: Option[String], content: Option[Seq[Byte]]): Unit =
      id.filter(_ != VersionIds.Null).foreach(some => made(key -> some) = content)

    def marked(key: String, result: DeleteResult): Unit =
      if result.deleteMarker then wrote(key, result.versionId, None)

    def asks(key: String, id: String): Unit = asked(key -> id) = ()

    def wasRemoved(key: String, id: String): Unit = removed(key -> id) = ()
