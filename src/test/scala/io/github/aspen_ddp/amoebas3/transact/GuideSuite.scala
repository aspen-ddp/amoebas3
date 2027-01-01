package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteCondition, ObjectInfo, ObjectLock, ObjectRetention, ObjectTags,
  RetentionMode, WritePrecondition}
import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.eventlog.EventLogEntry
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.util.Success

/** The examples of `docs/native-transactions.md`, compiled, and run as one application would. The two are kept in step
  * by hand: a change of an example here belongs there too, and the other way round. Those with amoebasqlite are not
  * here, as amoebas3 does not depend on it: the first one stands here with an object in place of the database
  */
class GuideSuite extends AmoebaS3Suite:
  import GuideSuite.{Config, Examples}

  private val processes = new ConcurrentLinkedQueue[GatewayProcess]

  override def subFixtureTeardown(): Unit =
    Iterator.continually(processes.poll()).takeWhile(_ != null).foreach(_.gateway.stop())

  private def bytes(text: String): Array[Byte] = text.getBytes("UTF-8")

  atest("the examples of the guide do what it says"):
    for
      service <- newService("my-service")
      key <- new AccessKeys(service).create(Owner)
      process <- GuideSuite.start(client)
      _ = processes.add(process)
      _ <- Future.traverse(List("contracts", "drafts", "archive"))(process.buckets.create(_, Owner))
      guide = new Examples(client, process, Config(key.accessKeyId))
      s3 = guide.s3
      allocator <- service.indexAllocator
      counter <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an object that nothing else names")
        allocator.allocateDataObject(DataBuffer(Array[Byte](0)))
      _ <- waitForTransactionsToComplete()
      count = () => client.settledReader.read(counter).map(_.data.getByteArray.head.toInt)

      results <- s3.run(Put("drafts", "42.pdf", bytes("draft")), Put("contracts", "42/terms.pdf", bytes("terms")))
      event = EventLogEntry(HLCTimestamp.now, UUID.randomUUID(), bytes("signed"))
      etag = results(1) match
        case ChangeResult.Written(info) => info.etag
        case other => fail(s"not written: $other")
      signed <- guide.first(bytes("signed"), etag, event, counter)
      shown = guide.show(signed)
      once <- count()
      stored <- guide.bytesOf("contracts", "42/signed.pdf")
      moved <- guide.bytesOf("archive", "42.pdf")
      gone <- s3.head("drafts", "42.pdf").failed

      // The terms were changed since
      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft 2")), Put("contracts", "42/terms.pdf", bytes("new terms")))
      refused <- guide.first(bytes("signed again"), etag, event, counter).failed
      still <- count()

      _ <- guide.sign(bytes("signed again"), counter)
      twice <- count()
      _ <- guide.replace(bytes("signed at last"))
      old <- guide.bytesOf("archive", "42/signed-old.pdf")
      last <- guide.bytesOf("contracts", "42/signed.pdf")

      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft 3")))
      _ <- guide.move()
      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft 4")))
      draft <- guide.archive()
      archived <- guide.bytesOf("archive", s"42-${draft.etag}.pdf")
      conflict <- guide.orConflict(Future.failed(KeyNotAtRevision(Key("k"), signed.revision))).failed
      page <- s3.list("archive")
    yield
      shown should endWith (" null")
      (once, still, twice) shouldBe (1, 1, 2)
      List(stored, moved, old, last, archived).map(new String(_, "UTF-8")) shouldBe
        List("signed", "draft", "signed again", "signed at last", "draft 4")
      gone shouldBe a [S3Error.NoSuchKey]
      refused match
        case refusal: ChangeRefused => (refusal.index, refusal.error.code) shouldBe (2, "PreconditionFailed")
        case other => fail(s"not refused: $other", other)
      S3Conflict.matches(conflict) shouldBe true
      page.objects.map(_.key) should contain theSameElementsAs
        List("42.pdf", "42/signed-old.pdf", s"42-${draft.etag}.pdf")

  atest("the guide's record under an id makes the changes once, whatever became of the first attempt"):
    for
      service <- newService("my-service")
      key <- new AccessKeys(service).create(Owner)
      process <- GuideSuite.start(client)
      _ = processes.add(process)
      _ <- Future.traverse(List("contracts", "drafts", "archive"))(process.buckets.create(_, Owner))
      guide = new Examples(client, process, Config(key.accessKeyId))
      s3 = guide.s3
      allocator <- service.indexAllocator
      records <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an object that nothing else names")
        allocator.allocateKeyValueObject(Map.empty)
      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft")))
      _ <- waitForTransactionsToComplete()

      // The first attempt commits, but is not known to have
      id = Key(UUID.randomUUID())
      _ = net.reportCommitAsUnknown(GuideSuite.inserts(id))
      unknown <- guide.signOnce(records, id, bytes("signed")).failed
      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft 2")))
      again <- guide.signOnce(records, id, bytes("signed twice"))
      signed <- guide.bytesOf("contracts", "42/signed.pdf")
      draft <- guide.bytesOf("drafts", "42.pdf")

      // The first attempt is still to commit as the second does. It has other S3 changes, so only the record stops it:
      // with a record of its own it commits
      late = (own: Key, other: Key) =>
        val tx = client.newTransaction()
        tx.update(records, None, None, List(KeyValueUpdate.DoesNotExist(own)), List(Insert(own, Array[Byte]())))
        for
          _ <- s3.prepare(Put("contracts", "late.pdf", bytes("late")))(using tx)
          stored <- guide.signOnce(records, other, bytes("signed again"))
          _ <- waitForTransactionsToComplete()
          outcome <- tx.commit().transform(Success(_))
        yield (stored, outcome)
      same = Key(UUID.randomUUID())
      (second, aborted) <- late(same, same)
      none <- s3.head("contracts", "late.pdf").failed
      _ <- s3.run(Put("drafts", "42.pdf", bytes("draft 3")))
      (third, committed) <- late(Key(UUID.randomUUID()), Key(UUID.randomUUID()))
      _ <- s3.head("contracts", "late.pdf")
    yield
      unknown shouldBe a [TransactionOutcomeUnknown]
      net.pendingUnknownCommits shouldBe 0
      (again, second, third) shouldBe (false, true, true)
      List(signed, draft).map(new String(_, "UTF-8")) shouldBe List("signed", "draft 2")
      aborted.failed.get shouldBe a [TransactionAborted]
      committed.isSuccess shouldBe true
      none shouldBe a [S3Error.NoSuchKey]

object GuideSuite:
  /** Whether a transaction requires that `id` is absent, as the one that inserts it does */
  private def inserts(id: Key)(txd: TransactionDescription): Boolean =
    txd.requirements.exists:
      case update: KeyValueUpdate => update.requirements.contains(KeyValueUpdate.DoesNotExist(id))
      case _ => false

  final case class Config(accessKeyId: String)

  /** "Starting the process", but for its `exit`: the default one would halt the tests' JVM */
  def start(client: AspenClient): Future[GatewayProcess] =
    val options = GatewayOptions(serviceName = "my-service", gatewayName = "contracts-1")
    GatewayProcess.start(client, options, exit = message => scribe.error(message))

  /** Compiled only: the default `exit`, and the options that the guide names */
  def startWithAll(client: AspenClient): Future[GatewayProcess] =
    val options = GatewayOptions(serviceName = "my-service", gatewayName = "contracts-1",
      listener = Some(ListenerOptions(port = 9000)), gateway = _.copy(stampInterval = 10.seconds))
    GatewayProcess.start(client, options)

  /** What a transaction of the first example answers, with its revision, for a test */
  final case class Signed(results: Vector[ChangeResult],
                          revision: ObjectRevision)

  final class Examples(client: AspenClient, process: GatewayProcess, config: Config)(using ExecutionContext):
    val s3: S3Session = process.as(config.accessKeyId)

    private def incremented(data: DataBuffer): DataBuffer = DataBuffer(Array((data.getByteArray.head + 1).toByte))

    /** The guide's first example, an object in place of the database's row */
    def first(pdf: Array[Byte], etag: String, event: EventLogEntry, counter: DataObjectPointer): Future[Signed] =
      val signedTags = ObjectTags.of(Seq("state" -> "signed")).fold(throw _, identity)
      s3.transact: tx =>
        given Transaction = tx
        for
          results <- s3.prepare(
            Put("contracts", "42/signed.pdf", pdf, tags = signedTags),
            Move("drafts" -> "42.pdf", "archive" -> "42.pdf"),
            Require("contracts", "42/terms.pdf", Requirement.Matches(etag)))
          _ <- client.prepareSystemEventLogEntry(event)
          state <- client.read(counter)
        yield
          tx.overwrite(counter, state.revision, incremented(state.data))
          Signed(results, tx.revision)

    def show(signed: Signed): String =
      val results = signed.results
      results.head match
        case ChangeResult.Written(info) => s"${info.etag} ${info.versionId.getOrElse("null")}"
        case other => throw new IllegalStateException(s"A put is answered as $other")

    def sign(pdf: Array[Byte], counter: DataObjectPointer): Future[ChangeResult] =
      s3.transact: tx =>
        given Transaction = tx
        for
          state   <- client.read(counter)                  // read inside the block, so that a rerun reads it again
          results <- s3.prepare(
            Put("contracts", "42/signed.pdf", pdf),
            Move("drafts" -> "42.pdf", "archive" -> "42.pdf"))
        yield
          tx.overwrite(counter, state.revision, incremented(state.data))
          results.head

    def replace(pdf: Array[Byte]): Future[Vector[ChangeResult]] =
      s3.run(
        Copy("contracts" -> "42/signed.pdf", "archive" -> "42/signed-old.pdf"),
        Put("contracts", "42/signed.pdf", pdf))

    /** Compiled only */
    def onlyIf(pdf: Array[Byte], etag: String, until: Instant): List[Change] = List(
      Put("contracts", "42/signed.pdf", pdf, condition = Some(WritePrecondition.IfNoneMatch)),   // if none is there
      Put("contracts", "42/signed.pdf", pdf, condition = Some(WritePrecondition.IfMatch(etag))), // over this one alone
      Delete("drafts", "42.pdf", condition = Some(DeleteCondition(etag = Some(etag)))),
      Put("contracts", "42/signed.pdf", pdf,
        lock = ObjectLock(retention = Some(ObjectRetention(RetentionMode.Governance, until)))))

    /** Whether this call stored them: false if an earlier call with the same `id` did */
    def signOnce(records: KeyValueObjectPointer, id: Key, pdf: Array[Byte]): Future[Boolean] =
      s3.transact: tx =>
        given Transaction = tx
        client.read(records).flatMap: found =>
          if found.contents.contains(id) then
            Future.successful(false)                       // stored by an earlier call: this one changes nothing
          else
            tx.update(records, None, None, List(KeyValueUpdate.DoesNotExist(id)), List(Insert(id, Array[Byte]())))
            s3.prepare(
              Put("contracts", "42/signed.pdf", pdf),
              Move("drafts" -> "42.pdf", "archive" -> "42.pdf")).map(_ => true)

    def move(): Future[Vector[ChangeResult]] =
      s3.run(Move("drafts" -> "42.pdf", "archive" -> "42.pdf"))

    def orConflict[T](mine: Future[T]): Future[T] = mine.recoverWith:
      case err: KeyNotAtRevision => Future.failed(S3Conflict(err))

    def bytesOf(bucket: String, key: String): Future[Array[Byte]] =
      s3.get(bucket, key).flatMap(data => ByteStream.readAll(data.body, limit = 8 << 20))

    def archive(): Future[ObjectInfo] =
      s3.transact: tx =>
        given Transaction = tx
        for
          draft <- s3.head("drafts", "42.pdf")
          _     <- s3.prepare(
            Move("drafts" -> "42.pdf", "archive" -> s"42-${draft.etag}.pdf"),
            Require("drafts", "42.pdf", Requirement.Matches(draft.etag)))
        yield
          draft
