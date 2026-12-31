package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
import io.github.aspen_ddp.aspen.common.transaction.TransactionDescription

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.Future
import scala.concurrent.duration.{Deadline, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random}

/** Writers that move objects at random among a few keys of two buckets, one of which keeps versions, each recording its
  * moves in an object of its own by the same transaction, against HTTP's puts and deletes of the same keys, while
  * stores lag behind and some outcomes are not known: whatever happens, there is a record of just the moves that were
  * made.
  *
  * The seed is printed. It gives the same random choices again, though not the same race:
  * `AMOEBAS3_RACE_SEED=<seed> sbt 'testOnly *TransactLoadSuite'`
  */
class TransactLoadSuite extends TransactFixtures with LaggingStores:
  import TransactLoadSuite.*

  override def testTimeout: FiniteDuration = 3.minutes

  // LaggingStores needs the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private val Places = for bucket <- Vector(Bucket, OtherBucket); key <- Vector("a", "b", "c") yield (bucket, key)
  /** The keys of the bucket without versions at which no object is lost unseen: nothing is deleted there but by moves,
    * and every write says what it replaces, by its condition (`replacedAt`)
    */
  private val Counted = Places.filter((bucket, key) => bucket == OtherBucket && key != "c")
  private val Deletable = Places.filterNot(Counted.contains)

  atest("objects moved and recorded by one transaction, at random: every record matches what a reader finds"):
    val seed = sys.env.get(SeedVariable).map(_.toLong).getOrElse(Random.nextLong())
    println(s"TransactLoadSuite: $SeedVariable=$seed")
    Future.delegate(audited(_ => load(seed))).transform:
      case Failure(err) => Failure(new RuntimeException(s"$SeedVariable=$seed: ${err.getMessage}", err))
      case done => done

  private def load(seed: Long) =
    val log = new Log
    val coins = new Random(seed)
    for
      s <- setupTransact()
      _ <- s.f.turn(Enabled)
      _ <- each(Places)((bucket, key) => put(s, log, coins, bucket, key))
      allocator <- s.gateway.service.indexAllocator
      books <- each(0 until Writers): _ =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: an object that nothing else names")
          allocator.allocateDataObject(DataBuffer(Array.emptyByteArray))
      _ <- waitForTransactionsToComplete()
      until = Load.fromNow
      own = books.map(_.id).toSet
      _ = net.reportCommitAsUnknown(
        (txd: TransactionDescription) =>
          !until.isOverdue() && txd.allReferencedObjectsSet.exists(p => own(p.id)) && coins.nextInt(UnknownOneIn) == 0,
        count = Int.MaxValue)
      movers = books.zipWithIndex.map: (book, n) =>
        looped(until, new Random(seed * 31 + n))(move(s, log, _, n, book))
      putters = Vector.tabulate(Putters): n =>
        looped(until, new Random(seed * 37 + n)): random =>
          val (bucket, key) = Places(random.nextInt(Places.size))
          put(s, log, random, bucket, key)
      deleter = looped(until, new Random(seed * 41)): random =>
        val (bucket, key) = Deletable(random.nextInt(Deletable.size))
        answered(log)(s.f.store.delete(DeleteObjectRequest(Authorize.Always, bucket, key)).map(_ => ()))
          .flatMap(_ => client.after(random.nextInt(20).millis))
      lags = looped(until, new Random(seed * 43))(lag)
      _ <- Future.sequence(movers ++ putters :+ deleter :+ lags)
      _ <- waitForTransactionsToComplete()
      records <- each(books)(recordsOf).map(_.flatten)
      _ <- check(s, log, records)
      leaked <- s.leaked()
    yield
      println(s"TransactLoadSuite, seed $seed: ${records.size} moves recorded, ${log.retries} blocks run again, " +
        s"${log.missing} moves of nothing, ${log.conflicts} given up, ${log.unknown.size} of unknown outcome, " +
        s"${log.puts.size} puts, ${log.failed} requests failed, ${log.refused} writes refused by their condition")
      log.wrong.asScala.toList shouldBe empty
      leaked shouldBe empty
      // Or the test tested nothing
      records.size should be > 50
      log.retries.get should be > 0
      log.unknown should not be empty

  /** `step` again and again until `until` */
  private def looped(until: Deadline, random: Random)(step: Random => Future[Unit]): Future[Unit] =
    if until.isOverdue() then Future.unit else step(random).flatMap(_ => looped(until, random)(step))

  /** For a while one store of each pool does not learn what became of the transactions that others then see */
  private def lag(random: Random): Future[Unit] =
    val store = random.nextInt(3)
    for
      release <- acknowledgedOnly(client.after((5 + random.nextInt(40)).millis), _.poolIndex == store)
      _ = release()
      _ <- client.after((5 + random.nextInt(40)).millis)
    yield ()

  /** `request` of HTTP's, its failure noted if it says more than to try again */
  private def answered(log: Log)(request: Future[Unit]): Future[Unit] = request.recover:
    case _: (S3Error.InternalError | S3Error.ServiceUnavailable) => log.failed.incrementAndGet()
    case err => log.wrong.add(s"a request failed with $err")
  .map(_ => ())

  /** The ETag of the object at `place`, which a write there is to replace, None for none, and the condition by which it
    * replaces nothing else. Of a place that is not `Counted`, neither
    */
  private def replacedAt(s: Setup, place: (String, String)): Future[(Option[String], Option[WritePrecondition])] =
    if !Counted.contains(place) then
      Future.successful((None, None))
    else
      s.head(place._1, place._2).map(info => Some(info.etag)).recover { case _: S3Error.NoSuchKey => None }.map: etag =>
        (etag, Some(etag.fold(WritePrecondition.IfNoneMatch)(WritePrecondition.IfMatch(_))))

  /** An HTTP put of a content that no other put has */
  private def put(s: Setup, log: Log, random: Random, bucket: String, key: String): Future[Unit] =
    val bytes = bytesOf(Sizes(random.nextInt(Sizes.size))._2, log.numbers.incrementAndGet())
    val etag = BodyDigests.of(bytes).md5Hex
    replacedAt(s, (bucket, key)).flatMap: (replaced, condition) =>
      val made = new Made(bucket, key, bytes.toSeq, replaced)
      log.puts(etag) = made
      answered(log):
        s.store.put(PutObjectRequest(Authorize.Always, bucket, key, bytes.length, ByteStream(bytes),
            Future.successful(BodyDigests.of(bytes)), Owner, precondition = condition))
          .map(_ => made.isAnswered = true)
          .recover:
            case _: (S3Error.PreconditionFailed | S3Error.NoSuchKey) if condition.isDefined =>
              log.refused.incrementAndGet()

  /** One move of whatever is at a random key, recorded in `book` */
  private def move(s: Setup, log: Log, random: Random, writer: Int, book: DataObjectPointer): Future[Unit] =
    val from = Places(random.nextInt(Places.size))
    val to = Places.filterNot(_ == from)(random.nextInt(Places.size - 1))
    val id = s"$writer-${log.numbers.incrementAndGet()}"
    val runs = new AtomicInteger
    s.owner.transact: tx =>
      given Transaction = tx
      if runs.incrementAndGet() > 1 then
        log.retries.incrementAndGet()
      for
        held <- client.settledReader.read(book)
        (replaced, condition) <- replacedAt(s, to)
        moved <- s.owner.prepare(Move(from, to, condition))
      yield moved match
        case Vector(ChangeResult.Moved(info, source)) =>
          val record = Record(id, from, to, info.etag, info.versionId, source.versionId, replaced)
          tx.overwrite(book, held.revision, DataBuffer(held.data.getByteArray ++ record.line.getBytes(UTF_8)))
        case other => fail(s"$other")
    .map(_ => log.done.add(id))
    .recover:
      case refusal: ChangeRefused if refusal.error.isInstanceOf[S3Error.NoSuchKey] =>
        log.missing.incrementAndGet()
        log.undone.add(id)
      case refusal: ChangeRefused if refusal.error.isInstanceOf[S3Error.PreconditionFailed] && Counted.contains(to) =>
        log.refused.incrementAndGet()
        log.undone.add(id)
      case _: (TransactionAborted | S3Conflict) =>
        log.conflicts.incrementAndGet()
        log.undone.add(id)
      case _: TransactionOutcomeUnknown => log.unknown.add(id)
      case err => log.wrong.add(s"a move failed with $err")
    .map(_ => ())

  private def recordsOf(book: DataObjectPointer): Future[Vector[Record]] =
    client.settledReader.read(book).map: held =>
      new String(held.data.getByteArray, UTF_8).linesIterator.map(Record.parse).toVector

  private def allVersions(s: Setup, bucket: String): Future[Vector[ListedVersion]] =
    def after(key: Option[String], id: Option[String]): Future[Vector[ListedVersion]] =
      s.owner.listVersions(bucket, afterKey = key, afterVersionId = id).flatMap: page =>
        if page.truncated then after(page.nextAfterKey, page.nextAfterVersionId).map(page.versions ++ _)
        else Future.successful(page.versions)
    after(None, None)

  /** Fails unless `records` are of just the moves that were made, by what is there now:
    *  - each block is recorded once if it was answered as done, never if it failed, and else once at most
    *  - the moves of one content lead from where it was put to one place, and only there can it be a current object
    *  - where versions are kept, a move left the version and the delete marker recorded, and there is no version but
    *    those of puts and of recorded moves
    *  - at the keys `Counted`, each arrival of a content was moved away, or replaced by a write that says so, or is
    *    there now (`checkCounted`)
    *  - every object reads as it was put
    *
    * A loss at the last key of the bucket without versions is not seen: writes there have no condition and deletes no
    * record, so an object that is gone may have been replaced or deleted
    */
  private def check(s: Setup, log: Log, records: Vector[Record]): Future[Any] =
    val ids = records.map(_.id)
    ids.distinct shouldBe ids
    withClue("done, and not recorded: ")(log.done.asScala.toSet -- ids shouldBe empty)
    withClue("not done, and recorded: ")(log.undone.asScala.toSet.intersect(ids.toSet) shouldBe empty)
    val movesOf = records.groupBy(_.etag)
    withClue("moved, and never put: ")(movesOf.keySet -- log.puts.keySet shouldBe empty)
    val ends = log.puts.toMap.map: (etag, made) =>
      val moves = movesOf.getOrElse(etag, Vector.empty)
      val left = Places.map: place =>
        place -> (moves.count(_.to == place) - moves.count(_.from == place) + (if made.place == place then 1 else 0))
      withClue(s"the moves of $etag, put at ${made.place}, ${moves.mkString(", ")}: "):
        left.map(_._2).sorted shouldBe Vector.fill(Places.size - 1)(0) :+ 1
      etag -> left.collectFirst { case (place, 1) => place }.get
    for
      kept <- allVersions(s, Bucket)
      current <- each(List(Bucket, OtherBucket))(bucket => s.owner.list(bucket).map(_.objects.map(bucket -> _)))
      objects = kept.collect { case ListedVersion.Object(info, _) => Bucket -> info } ++ current.flatten
      wrong <- each(objects): (bucket, info) =>
        for
          data <- s.owner.get(bucket, info.key, info.versionId)
          bytes <- ByteStream.readAll(data.body, 1L << 24)
        yield
          Option.when(!log.puts.get(info.etag).exists(_.bytes == bytes.toSeq))(s"$bucket/${info.key} ${info.versionId}")
    yield
      withClue("not as it was put: ")(wrong.flatten shouldBe empty)
      for (bucket, info) <- current.flatten do
        withClue(s"$bucket/${info.key} has ${info.etag}: ")(ends(info.etag) shouldBe (bucket, info.key))
      checkCounted(log, records, current.flatten.map((bucket, info) => (bucket, info.key) -> info.etag).toMap)
      val versions = kept.collect { case ListedVersion.Object(info, _) => (info.key, info.versionId.get, info.etag) }
      val markers = kept.collect { case m: ListedVersion.Marker => (m.key, m.versionId) }.toSet
      val arrived = records.collect { case r if r.to._1 == Bucket => (r.to._2, r.version.get, r.etag) }
      withClue("recorded, and not there: ")(arrived.toSet -- versions shouldBe empty)
      withClue("moved away without a marker: "):
        records.collect { case r if r.from._1 == Bucket => (r.from._2, r.marker.get) }.toSet -- markers shouldBe empty
      records.filter(_.from._1 == OtherBucket).flatMap(_.marker) shouldBe empty
      val others = versions.filterNot(arrived.toSet).map((key, _, etag) => (etag, (Bucket, key)))
      withClue("there twice: ")(others.distinct shouldBe others)
      withClue("there, and neither put nor recorded: "):
        others.filterNot((etag, place) => log.puts(etag).place == place) shouldBe empty
      withClue("put, and not there: "):
        val put = log.puts.filter((_, made) => made.isAnswered && made.bucket == Bucket)
        put.map((etag, made) => (etag, made.place)).toSet -- others shouldBe empty

  /** Fails unless at each key of `Counted` every content went as often as it came, or once less if it is the current
    * one, by `current`. No times are compared, as an attempt takes its time before others that commit first. A put
    * without an answer came if anybody saw it there
    */
  private def checkCounted(log: Log, records: Vector[Record], current: Map[(String, String), String]): Unit =
    val puts = log.puts.toVector
    for place <- Counted do
      val here = puts.filter((_, made) => made.place == place)
      val (arrivals, departures) = (records.filter(_.to == place), records.filter(_.from == place).map(_.etag))
      val seen = (here.flatMap(_._2.replaced) ++ arrivals.flatMap(_.replaced) ++ departures ++ current.get(place)).toSet
      val landed = here.filter((etag, made) => made.isAnswered || seen(etag))
      def counts(etags: Vector[String]): Map[String, Int] = etags.groupMapReduce(identity)(_ => 1)(_ + _)
      val came = counts(landed.map(_._1) ++ arrivals.map(_.etag))
      val replaced = landed.flatMap(_._2.replaced) ++ arrivals.flatMap(_.replaced)
      val went = counts(replaced ++ departures ++ current.get(place))
      withClue(s"came to $place and neither went nor is there, or the reverse: "):
        (came.toSet -- went.toSet, went.toSet -- came.toSet) shouldBe (Set.empty, Set.empty)
      // Or the count tells nothing
      came.values.sum should be > 10

object TransactLoadSuite:
  /** The environment variable that sets the seed */
  private val SeedVariable = "AMOEBAS3_RACE_SEED"
  private val Load = 10.seconds
  private val Writers = 8
  private val Putters = 2
  /** One in so many of the moves that commit is told that its outcome is unknown */
  private val UnknownOneIn = 20

  /** What an HTTP put stores, and where, and what it replaces there if it says so */
  private final class Made(val bucket: String, val key: String, val bytes: Seq[Byte], val replaced: Option[String]):
    @volatile var isAnswered = false
    def place: (String, String) = (bucket, key)

  /** What a writer keeps of its move `id`: the content moved, by its ETag, its version at `to`, the delete marker at
    * `from`, and the ETag of what it replaced, if it says so
    */
  private final case class Record(id: String, from: (String, String), to: (String, String), etag: String,
                                  version: Option[String], marker: Option[String], replaced: Option[String]):
    def line: String =
      List(id, from._1, from._2, to._1, to._2, etag, version.getOrElse("-"), marker.getOrElse("-"),
          replaced.getOrElse("-"))
        .mkString("", " ", "\n")

  private object Record:
    def parse(line: String): Record = line.split(' ') match
      case Array(id, bucket, key, toBucket, toKey, etag, version, marker, replaced) =>
        def known(id: String) = Option.when(id != "-")(id)
        Record(id, bucket -> key, toBucket -> toKey, etag, known(version), known(marker), known(replaced))

  private final class Log:
    val numbers, retries, missing, conflicts, failed, refused = new AtomicInteger
    /** By ETag, noted before the request is made */
    val puts = TrieMap.empty[String, Made]
    /** The ids of the moves that were answered as made, as not made, and as neither */
    val done, undone, unknown = new ConcurrentLinkedQueue[String]
    val wrong = new ConcurrentLinkedQueue[String]
