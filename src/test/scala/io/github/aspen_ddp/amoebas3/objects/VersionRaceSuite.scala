package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import com.google.protobuf.ByteString

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success, Try}

/** Requests of every kind that changes versions, made at random and all at once at a few keys, through two stores of
  * one gateway, with outcomes that are not known: whatever happens, no version is lost that nobody asked to delete,
  * none is left whose removal was answered, and no read says that one is gone that is there. In a bucket with Object
  * Lock none is gone against a lock that was acknowledged and in force, and none has a weaker one.
  *
  * The seed is printed. It gives the same random choices again, though not the same race:
  * `AMOEBAS3_RACE_SEED=<seed> sbt 'testOnly *VersionRaceSuite'`
  */
class VersionRaceSuite extends VersionFixtures:
  override def testTimeout: FiniteDuration = 60.seconds

  import VersionRaceSuite.*

  private val Keys = Vector("a", "a\u0000b", "b")

  for kind <- Kind.values do
    val what = kind.what
    atest(s"versions raced for at random, versioning $what: none is lost, and none comes back"):
      val seed = sys.env.get(SeedVariable).map(_.toLong).getOrElse(Random.nextLong())
      println(s"VersionRaceSuite, versioning $what: $SeedVariable=$seed")
      withSeed(seed):
        audited(_ => race(seed, kind))

  /** `test`, whose failure names the seed */
  private def withSeed[A](seed: Long)(test: => Future[A]): Future[A] =
    Future.delegate(test).transform:
      case Failure(err) => Failure(new RuntimeException(s"$SeedVariable=$seed: ${err.getMessage}", err))
      case done => done

  private def race(seed: Long, kind: Kind) =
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
      _ <- if kind == Kind.Switched then base.turn(Enabled) else base.turnSmall(Enabled)
      _ <- if kind == Kind.Locked then base.turnLocksOn() else Future.unit
      stores = Vector.fill(2)(new VersionSeams(base.gateway, base.buckets))
      _ = stores.foreach: store =>
        // An outcome that is unknown, of a transaction that was never sent
        store.atPrepared = _ =>
          if racing && coin(UnsentOneIn) then
            unsent.incrementAndGet()
            Future.failed(unknown())
          else
            Future.unit
        // Some requests are slow between their reads and their writes, in which a lock may be put on what they delete
        def slow(): Future[Unit] =
          if racing && kind == Kind.Locked && coin(SlowOneIn) then client.after(SlowFor) else Future.unit
        store.beforeIndexWrite = _ => slow()
        store.beforeArchiveWrite = _ => slow()
      // The same of one that committed
      _ = net.reportCommitAsUnknown(
        txd =>
          val chosen = racing && isOfKeys(txd) && coin(CommittedOneIn)
          if chosen then committed.incrementAndGet()
          chosen,
        count = Int.MaxValue)
      _ <- Future.traverse((0 until Workers).toVector): n =>
        new Worker(new Random(seed * 31 + n), base.through(stores(n % stores.size)), log, n, kind).run(Operations)
      _ = racing = false
      f = base.through(stores.head)
      _ <- waitForTransactionsToComplete()
      written = stores.flatMap(_.staged).flatMap(write => dataOf(write.entry)).toSet
      // Fails if a key's versions are not as they must be, one does not read whole, or data that none names is left
      _ <- f.holdsItsVersionsData(written)
      stored <- f.versions
      now = System.currentTimeMillis()
      lost <- lostOf(f, log)
      listed <- f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket, maxKeys = 1000))
    yield
      log.wrong.asScala.toList shouldBe empty
      lost shouldBe empty
      val locks = stored.toVector.flatMap((key, versions) =>
        versions.map(v => (key, Versions.shownId(v.value)) -> v.value.value.entry.fold(ObjectLock.None)(EntryLocks.of)))
      withClue("locks broken: "):
        log.locks.broken(locks.toMap, log.removed.toMap, now) shouldBe empty
      withClue("locks nobody asked for: "):
        locks.collect { case (version, lock) if lock != ObjectLock.None && !log.locks.wasAsked(version) => version }
          .filter(log.made.contains) shouldBe empty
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
      if kind == Kind.Locked then
        val inForce = log.locks.inForce(now)
        println(s"VersionRaceSuite, seed $seed: ${log.locks.size} locks acknowledged, $inForce of them in force at " +
          s"the end and not lifted or bypassed, ${log.locks.refused.get} requests refused by a lock")
        inForce should be > 0
        log.locks.refused.get should be > 0
      succeed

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
  private final class Worker(random: Random, f: Fixture, log: Log, number: Int, kind: Kind):
    private def pick[A](values: Seq[A]): A = values(random.nextInt(values.size))

    def run(left: Int): Future[Unit] =
      if left == 0 then Future.unit else request(number * 1000 + left).flatMap(_ => run(left - 1))

    private def request(seed: Int): Future[Unit] =
      val key = pick(Keys)
      val known = log.made.keys.toVector.sorted
      def version: Option[(String, String)] = Option.when(known.nonEmpty)(pick(known))
      /** One to delete or lock. With locks often one of the newest, so that some are locked and deleted at once */
      def target: Option[(String, String)] =
        val newest = kind == Kind.Locked && known.nonEmpty && random.nextBoolean()
        if newest then Some(pick(known.sortBy(_._2).take(4))) else version
      val request = random.nextInt(kind.requests) match
        case n if n < 6 =>
          val bytes = bytesOf(pick(Sizes)._2, seed)
          f.put(key, bytes).map(info => log.wrote(key, info.versionId, Some(bytes.toSeq)))
        case n if n < 9 => f.remove(key).map(log.marked(key, _))
        case n if n < 12 => target.fold(Future.unit)(remove(_, bypasses()))
        case 12 => f.remove(key, Some(VersionIds.Null)).map(_ => ())
        case 13 | 14 => deleteMany(key, Vector.fill(3)(target).flatten.distinct)
        case 15 | 16 =>
          version.fold(Future.unit): (from, id) =>
            f.copyVersion(from, Some(id), key).map(info => log.wrote(key, info.versionId, log.made(from -> id)))
        case 17 => version.fold(Future.unit)((of, id) => f.tagged(of, Some(id), "tag" -> s"$seed").map(_ => ()))
        case 18 | 19 => version.fold(Future.unit)(read)
        case n if kind == Kind.Locked => lockRequest(n - 20, key, seed, target)
        // More often back to Enabled, in which versions are made
        case _ => f.turn(pick(List(Enabled, Enabled, Suspended)))
      answered(request)

    /** `request` once it is over, its failure noted if none is due */
    private def answered(request: Future[Unit]): Future[Unit] =
      request.recover:
        case _: (S3Error.InternalError | S3Error.ServiceUnavailable) => log.failed.incrementAndGet()
        // It was deleted meanwhile, or is a delete marker
        case _: (S3Error.NoSuchVersion | S3Error.DeleteMarkerRead | S3Error.NoSuchKey) => ()
        // `LockLog.end` notes one that no lock explains
        case _: S3Error.AccessDenied if kind == Kind.Locked => ()
        case err => log.wrong.add(s"a request failed with $err")
      .map(_ => ())

    /** Whether a request bypasses governance */
    private def bypasses(): Boolean = kind == Kind.Locked && random.nextInt(3) == 0

    /** One until some days from now, or one that ends while the race is on */
    private def retention(): ObjectRetention =
      val lasting: FiniteDuration =
        if random.nextInt(3) == 0 then (50 + random.nextInt(1500)).millis else (1 + random.nextInt(100)).days
      val until = Instant.ofEpochMilli(System.currentTimeMillis() + lasting.toMillis)
      ObjectRetention(pick(RetentionMode.values.toSeq), until)

    /** Deletes `version` for good */
    private def remove(version: (String, String), bypass: Boolean): Future[Unit] =
      val (key, id) = version
      log.asks(key, id)
      log.locks.request(version, Option.when(bypass)(Weakening.Bypass)):
        f.remove(key, Some(id), bypass = _ => bypass).map(_ => log.wasRemoved(key, id))

    private def retain(version: (String, String)): Future[Unit] =
      val asked = retention()
      val bypass = bypasses()
      log.locks.request(version, Option.when(bypass)(Weakening.Bypass), ObjectLock(Some(asked))):
        f.store.putRetention(PutObjectRetentionRequest(Authorize.Always, Bucket, version._1, asked, _ => bypass,
          Some(version._2)))
      .map(_ => ())
      .recover:
        // It passed before it was judged
        case _: S3Error.InvalidArgument if !asked.until.isAfter(Instant.now()) => ()

    private def hold(version: (String, String), status: LegalHold): Future[Unit] =
      val weakens = Option.when(status == LegalHold.Off)(Weakening.Lift)
      log.locks.request(version, weakens, ObjectLock(hold = Some(status))):
        f.store.putLegalHold(PutObjectLegalHoldRequest(Authorize.Always, Bucket, version._1, status, Some(version._2)))
      .map(_ => ())

    /** The request `n`, from 0 to 15: a PUT or a copy that asks for a lock, a change of the lock of `target`, or one
      * that locks it and its delete, at once
      */
    private def lockRequest(n: Int, key: String, seed: Int, target: => Option[(String, String)]): Future[Unit] =
      n match
        case 0 | 1 =>
          val lock = pick(List(ObjectLock(Some(retention())), ObjectLock(hold = Some(LegalHold.On))))
          val bytes = bytesOf(pick(Sizes)._2, seed)
          f.put(key, bytes, lock).map: info =>
            log.locks.madeWith(key, info.versionId, lock)
            log.wrote(key, info.versionId, Some(bytes.toSeq))
        case 2 =>
          target.fold(Future.unit): (from, id) =>
            val lock = ObjectLock(Some(retention()))
            f.copyVersion(from, Some(id), key, lock = lock).map: info =>
              log.locks.madeWith(key, info.versionId, lock)
              log.wrote(key, info.versionId, log.made(from -> id))
        case 3 | 4 | 5 => target.fold(Future.unit)(retain)
        case 6 | 7 => target.fold(Future.unit)(hold(_, pick(LegalHold.values.toSeq)))
        case _ =>
          target.fold(Future.unit): version =>
            val locking = if random.nextBoolean() then retain(version) else hold(version, LegalHold.On)
            Future.sequence(List(answered(locking), answered(remove(version, bypass = false)))).map(_ => ())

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
      val bypass = bypasses()
      val attempts = versions.map(version =>
        version -> log.locks.begin(version, Option.when(bypass)(Weakening.Bypass), ObjectLock.None)).toMap
      f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, asked, _ => bypass)).map: answers =>
        for case (ObjectIdentifier(of, Some(id), _), answer) <- answers do
          log.locks.end(attempts(of -> id), answer.toTry)
        answers.foreach:
          case (ObjectIdentifier(of, Some(id), _), Right(_)) => log.wasRemoved(of, id)
          case (ObjectIdentifier(of, None, _), Right(result)) => log.marked(of, result)
          case (_, Left(_: (S3Error.InternalError | S3Error.ServiceUnavailable))) => ()
          case (ObjectIdentifier(_, Some(_), _), Left(_: S3Error.AccessDenied)) if kind == Kind.Locked => ()
          case (id, Left(err)) => log.wrong.add(s"a delete of $id failed with $err")

private object VersionRaceSuite:
  val SeedVariable = "AMOEBAS3_RACE_SEED"
  val Workers = 8
  val Operations = 60
  /** Of how many transactions that commit one is reported as unknown, and of how many attempts one is never sent */
  val CommittedOneIn = 12
  val UnsentOneIn = 20
  /** Of how many writes of a tree one is slow in a race for locks, and for how long */
  val SlowOneIn = 2
  val SlowFor: FiniteDuration = 20.millis

  /** What of versioning is raced for, and the kinds of requests: `Worker.request` */
  enum Kind(val what: String, val requests: Int):
    case Enabled extends Kind("Enabled all the while", 20)
    case Switched extends Kind("switched between Enabled and Suspended", 21)
    case Locked extends Kind("Enabled, with Object Lock", 36)

  /** What the requests of a race were answered. A version is a key and the id; one without an id, or `null`, which
    * another may replace, is not noted
    */
  final class Log:
    /** The versions known to be made: the content, or None of a delete marker */
    val made = TrieMap.empty[(String, String), Option[Seq[Byte]]]
    /** Those that a request was to remove, noted before it was sent */
    val asked = TrieMap.empty[(String, String), Unit]
    /** Those it was answered to have removed, and the time of the first answer */
    val removed = TrieMap.empty[(String, String), Long]
    /** What must never happen */
    val wrong = new ConcurrentLinkedQueue[String]
    val locks = new LockLog(wrong)
    val failed = new AtomicInteger

    def wrote(key: String, id: Option[String], content: Option[Seq[Byte]]): Unit =
      id.filter(_ != VersionIds.Null).foreach(some => made(key -> some) = content)

    def marked(key: String, result: DeleteResult): Unit =
      if result.deleteMarker then wrote(key, result.versionId, None)

    def asks(key: String, id: String): Unit = asked(key -> id) = ()

    def wasRemoved(key: String, id: String): Unit = removed.putIfAbsent(key -> id, System.currentTimeMillis())

  /** How a request may weaken a lock, or end what it protects */
  enum Weakening:
    /** It bypasses governance */
    case Bypass
    /** It lifts the hold */
    case Lift

  /** A request about `version`, sent at `sent`, that is to set `sets` of its lock. `ended` is when it was answered to
    * be done, 0 if it was refused, and the end of time while it may or may not have happened
    */
  final class Attempt(val version: (String, String), val weakens: Option[Weakening], val sets: ObjectLock,
                      val sent: Long):
    @volatile var ended: Long = Long.MaxValue

  /** What the requests that a lock may refuse, and those that change one, were answered. Their order is counted, as the
    * clock may stand still between two
    */
  final class LockLog(wrong: ConcurrentLinkedQueue[String]):
    private val order = new AtomicLong
    private val asked = TrieMap.empty[(String, String), Unit]
    private val acknowledged, weakening = new ConcurrentLinkedQueue[Attempt]
    val refused = new AtomicInteger

    /** Notes a request before it is sent */
    def begin(version: (String, String), weakens: Option[Weakening], sets: ObjectLock): Attempt =
      if sets != ObjectLock.None then asked(version) = ()
      val attempt = new Attempt(version, weakens, sets, order.incrementAndGet())
      if weakens.isDefined then weakening.add(attempt)
      attempt

    /** Notes what it was answered */
    def end(attempt: Attempt, answer: Try[Any]): Unit = answer match
      case Success(_) =>
        attempt.ended = order.incrementAndGet()
        if attempt.sets != ObjectLock.None then acknowledged.add(attempt)
      case Failure(_: (S3Error.InternalError | S3Error.ServiceUnavailable)) => ()
      case Failure(err) =>
        attempt.ended = 0
        if err.isInstanceOf[S3Error.AccessDenied] then
          refused.incrementAndGet()
          if !wasAsked(attempt.version) then wrong.add(s"${attempt.version} was never locked, and refused a request")

    def request[A](version: (String, String), weakens: Option[Weakening], sets: ObjectLock = ObjectLock.None)
                  (send: => Future[A])(using ExecutionContext): Future[A] =
      val attempt = begin(version, weakens, sets)
      send.andThen(end(attempt, _))

    /** Notes a version made with `lock`, before others can know of it */
    def madeWith(key: String, id: Option[String], lock: ObjectLock): Unit =
      end(begin(key -> id.get, None, lock), Success(()))

    /** Whether a request was to give `version` any lock */
    def wasAsked(version: (String, String)): Boolean = asked.contains(version)

    def size: Int = acknowledged.size

    /** Whether the retention or hold that `lock` set may since have been weakened: by another request that was done, or
      * may have been, after it was sent
      */
    private def mayBeWeakened(lock: Attempt, how: Weakening): Boolean =
      weakening.asScala.exists: other =>
        (other ne lock) && other.version == lock.version && other.weakens.contains(how) && other.ended >= lock.sent

    /** The retentions acknowledged that nothing but time may have ended */
    private def retentions: List[(Attempt, ObjectRetention)] =
      for
        lock <- acknowledged.asScala.toList
        retention <- lock.sets.retention
        if retention.mode == RetentionMode.Compliance || !mayBeWeakened(lock, Weakening.Bypass)
      yield (lock, retention)

    /** The holds acknowledged that nobody may have lifted */
    private def holds: List[Attempt] =
      acknowledged.asScala.toList.filter: lock =>
        lock.sets.hold.contains(LegalHold.On) && !mayBeWeakened(lock, Weakening.Lift)

    /** How many locks must be there at `now` */
    def inForce(now: Long): Int = retentions.count(_._2.until.toEpochMilli > now) + holds.size

    /** The locks that were not kept, by those of the versions stored, read before `now`, and by the times at which
      * versions were known to be removed
      */
    def broken(stored: Map[(String, String), ObjectLock], removed: Map[(String, String), Long], now: Long)
        : List[String] =
      val ended = retentions.collect:
        case (lock, retention) if removed.get(lock.version).exists(_ < retention.until.toEpochMilli) =>
          s"${lock.version} was removed before the end of $retention"
      val weaker = retentions.collect:
        case (lock, retention) if retention.until.toEpochMilli > now && !stored.get(lock.version).exists(
            _.retention.exists(r => r.mode == retention.mode && !r.until.isBefore(retention.until))) =>
          s"${lock.version} has ${stored.get(lock.version)}, not $retention"
      val lifted = holds.collect:
        case lock if !stored.get(lock.version).exists(_.hold.contains(LegalHold.On)) =>
          s"${lock.version} has ${stored.get(lock.version)}, not its hold"
      ended ++ weaker ++ lifted
