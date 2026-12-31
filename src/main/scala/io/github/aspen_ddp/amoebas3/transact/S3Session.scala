package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.asyncs3.auth.{AccountId, CredentialProvider}
import io.github.aspen_ddp.asyncs3.s3.{Authorization, JudgedRead, ListOperations, RangeRequest, RequestRules, S3Action,
  S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, ByteRange, GetObjectRequest, HeadObjectRequest,
  ListedVersion, ListObjectsRequest, ListObjectsResult, ListObjectVersionsRequest, ListObjectVersionsResult, ObjectAcl,
  ObjectData, ObjectInfo}
import io.github.aspen_ddp.aspen.client.Transaction

import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}

/** What an application does to S3 objects as the account of one access key (`GatewayProcess.as`): changes in a
  * transaction of its own (`prepare`), or in one that is made here (`transact`, `run`), and reads. `combined` stages
  * the changes, `reruns` runs the transactions, and `backend` serves the reads. An application may have any number of
  * sessions, and use one from any thread. The futures run on the client's context
  */
final class S3Session private[amoebas3] (credentials: CredentialProvider, accessKeyId: String, combined: Combined,
                                         backend: AspenBackend, reruns: Reruns)
                                        (using ExecutionContext):

  /** Judges `changes`, all on the objects as they were before the transaction, and stages them in it, to commit with
    * whatever else the application stages, or not at all. Answers one result for each, in order, which hold once the
    * transaction committed.
    *
    * There are 1 to 100 changes, a key is written by one of them at most, and a transaction has one `prepare`. The
    * caller must wait for the future before it commits: a commit begun earlier may store a part of the changes, which
    * can only be logged. It must begin within a minute, or the transaction is aborted (`CommitTooLate`). What changed
    * by then of all that was judged aborts the commit, but for the rights of the account. A transaction whose changes
    * write nothing needs a pin of the application's.
    *
    * The sources of all copies and moves that are of one segment are read into memory at once, up to 100 of them, and
    * held until the transaction ended.
    *
    * Any failure has aborted the transaction: `ChangeRefused` for a change that a rule refuses, `S3Conflict` if
    * something changed meanwhile, so that the block may run again, InvalidAccessKeyId for a key that is unknown or
    * disabled, InvalidRequest if there are no changes, IllegalStateException for a second `prepare`, and anything else
    * as it came
    */
  def prepare(changes: Change*)(using Transaction): Future[Vector[ChangeResult]] =
    prepared(changes).map(_._1)

  /** Runs `body` in a new transaction, commits that, and then answers what `body` did. If the commit aborts, or `body`
    * fails with an S3Conflict, or a failure that one caused, `body` is run again, in another transaction, for up to
    * 10 s: so it may run several times, and must change nothing but through its transaction. It then fails with the
    * last conflict, TransactionAborted or S3Conflict.
    *
    * The commit is made here: `body` should not begin it. If it does and then fails, it is not run again, whatever the
    * failure, as its transaction may have committed.
    *
    * Any other failure ends it at once, a conflict of the application's own reads too, unless `body` fails with an
    * S3Conflict of it. After TransactionOutcomeUnknown the transaction may have committed, all of it, or not, or
    * may still commit. A record that only it writes proves that it did, but the lack of one proves nothing: a call that
    * makes the changes again must write the same record, and require that it is absent, so that one of the two commits
    * at most (`docs/native-transactions.md` has an example). The transaction needs a pin (UnpinnedTransaction), which
    * S3 changes that write something are
    */
  def transact[T](body: Transaction => Future[T]): Future[T] = reruns.transact(body)

  /** `transact` of `changes` alone, as `prepare` makes them. They need not write anything. After
    * TransactionOutcomeUnknown nothing tells whether they were made: where making them twice matters, use `transact`
    * with a record of the application's
    */
  def run(changes: Change*): Future[Vector[ChangeResult]] =
    // Before the first run, which begins later: a caller's array or buffer may change by then, and between two runs
    val asked = changes.toVector
    reruns.transact: tx =>
      given Transaction = tx
      prepared(asked).map: (results, steps) =>
        steps.alone()
        results

  /** `prepare`, with what it was answered for the steps of `changes` */
  private def prepared(changes: Seq[Change])(using Transaction): Future[(Vector[ChangeResult], Combined.Prepared)] =
    // A caller's array or buffer may change later
    val asked = changes.toVector

    def refusal(index: Int, error: S3Error): Throwable =
      asked.lift(index).fold(error)(new ChangeRefused(index, _, error))

    def steps(): Future[Vector[Step]] =
      account().map: account =>
        Step.of(asked, account, Instant.now()) match
          case Left((index, error)) => throw refusal(index, error)
          case Right(steps) => steps

    combined.prepare(() => steps(), refusal).map(prepared => (resultsOf(asked, prepared.results), prepared))

  /** The account of the access key, as it is by now: InvalidAccessKeyId if it is unknown or disabled */
  private def account(): Future[AccountId] =
    credentials.lookup(accessKeyId).map(_.getOrElse(throw S3Error.InvalidAccessKeyId(accessKeyId)).account)

  /** The results of `changes`, by those of their steps, in order: a `Move` has two */
  private def resultsOf(changes: Vector[Change], results: Vector[Combined.StepResult]): Vector[ChangeResult] =
    val left = results.iterator.map(resultOf)
    changes.map:
      case _: Move =>
        (left.next(), left.next()) match
          case (ChangeResult.Written(info), ChangeResult.Deleted(source)) => ChangeResult.Moved(info, source)
          case other => throw new IllegalStateException(s"A move is answered as $other")
      case _ => left.next()

  private def resultOf(result: Combined.StepResult): ChangeResult = result match
    case Combined.StepResult.Written(info) => ChangeResult.Written(info)
    case Combined.StepResult.Deleted(result) => ChangeResult.Deleted(result)
    case Combined.StepResult.Found(info) => ChangeResult.Found(info)

  // The reads are requests of their own, outside of any transaction, and fail with the S3Error that HTTP answers

  /** The object `key`, or the version of it that `versionId` names, as a GetObject answers it: its bytes, or those of
    * `range`, which is cut short at the end of the object, and of its info what the account may see. The body must be
    * read to its end or cancelled
    */
  def get(bucket: String, key: String, versionId: Option[String] = None, range: Option[ByteRange] = None)
      : Future[ObjectData] =
    judged(key, versionId): read =>
      def select(info: ObjectInfo): Either[S3Error, Option[ByteRange]] =
        for
          _ <- read.found(info)
          served <- range match
            case None => Right(None)
            case Some(ByteRange(first, last)) =>
              RangeRequest.FromTo(first, Some(last)).resolve(info.size, s"bytes=$first-$last").map(Some(_))
        yield
          served
      read.hiding(backend.getObject(GetObjectRequest(read.authorize, bucket, key, select, versionId))).map: data =>
        if !read.isJudged then
          data.body.cancel()
        data.copy(info = read.shown(data.info))

  /** The info of the object `key`, or of the version of it that `versionId` names, as far as the account may see it */
  def head(bucket: String, key: String, versionId: Option[String] = None): Future[ObjectInfo] =
    judged(key, versionId): read =>
      read.hiding(backend.headObject(HeadObjectRequest(read.authorize, bucket, key, versionId))).map: info =>
        read.found(info).left.foreach(refused => throw refused)
        read.shown(info)

  /** What `ask` answers, given the read of `key` by the account */
  private def judged[T](key: String, versionId: Option[String])(ask: JudgedRead => Future[T]): Future[T] =
    account().flatMap: account =>
      RequestRules.checkKey(key).left.foreach(refused => throw refused)
      ask(new JudgedRead(account, key, Nil, versionId = versionId))

  /** A page of the objects of `bucket` whose keys begin with `prefix`, after the key or common prefix `after`, in key
    * order, with those that have `delimiter` after the prefix grouped. It has up to `maxKeys` items, and never more
    * than 1000. The next page begins after `nextAfter`
    */
  def list(bucket: String, prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
           maxKeys: Int = 1000): Future[ListObjectsResult] =
    listing(S3Action.ListBucket, bucket, prefix, maxKeys): (authorize, most) =>
      backend.listObjects(ListObjectsRequest(authorize, bucket, prefix, delimiter.filter(_.nonEmpty),
        after.filter(_.nonEmpty), most))
    .map: (page, access) =>
      page.copy(objects = page.objects.map(Authorization.shownListed(access, _)))

  /** `list` of the versions of the objects of `bucket`, delete markers among them, the newest first of each key, after
    * the version `afterVersionId` of `afterKey`, or after all of that key
    */
  def listVersions(bucket: String, prefix: String = "", delimiter: Option[String] = None,
                   afterKey: Option[String] = None, afterVersionId: Option[String] = None,
                   maxKeys: Int = 1000): Future[ListObjectVersionsResult] =
    val (key, id) = (afterKey.filter(_.nonEmpty), afterVersionId.filter(_.nonEmpty))
    listing(S3Action.ListBucketVersions, bucket, prefix, maxKeys): (authorize, most) =>
      if key.isEmpty && id.isDefined then
        throw S3Error.InvalidArgument("A version to list after needs its key")
      backend.listObjectVersions(ListObjectVersionsRequest(authorize, bucket, prefix, delimiter.filter(_.nonEmpty), key,
        id, most))
    .map: (page, access) =>
      page.copy(versions = page.versions.map:
        case listed: ListedVersion.Object => listed.copy(info = Authorization.shownListed(access, listed.info))
        case marker: ListedVersion.Marker =>
          marker.copy(owner = Authorization.shownOwner(access, marker.owner, ObjectAcl())))

  /** The page that `ask` answers, given the account's check for `action` and the most items, with the bucket's access
    * by which the check passed. The prefix counts as one that was sent, also an empty one
    */
  private def listing[T](action: S3Action, bucket: String, prefix: String, maxKeys: Int)
                        (ask: (Authorize, Int) => Future[T]): Future[(T, BucketAccess)] =
    account().flatMap: account =>
      if maxKeys < 0 then
        throw S3Error.InvalidArgument(s"The number of items of a page is negative: $maxKeys")
      val check = Authorization.authorize(account, action, bucket, None, prefix = Some(prefix))
      @volatile var seen: Option[BucketAccess] = None
      val authorize: Authorize = access =>
        seen = Some(access)
        check(access)
      ask(authorize, math.min(maxKeys, ListOperations.MaxKeys)).map(page => (page, seen.get))
