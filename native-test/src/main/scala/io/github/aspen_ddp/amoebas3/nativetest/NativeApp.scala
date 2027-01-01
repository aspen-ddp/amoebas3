package io.github.aspen_ddp.amoebas3.nativetest

import io.github.aspen_ddp.amoebas3.StaticTypeRegistry
import io.github.aspen_ddp.amoebas3.transact.{Change, ChangeRefused, ChangeResult, Delete, GatewayOptions,
  GatewayProcess, Move, Put, Require, Requirement, S3Conflict, S3Session}
import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, CommandSupport}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{DeleteCondition, ObjectInfo, WritePrecondition}
import io.github.aspen_ddp.amoebasqlite.{AmoebaSqlite, CommitFailed, CommitOutcomeUnknown, Database, DatabaseConflict,
  DatabaseNameInUse, NoSuchDatabase, NoSuchStore, RequirementFailed, SqliteOptions, SqliteStore, StoreConfig,
  StoreNameInUse, WriterTimeout}

import java.security.MessageDigest
import java.sql.Connection
import java.util.HexFormat
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Random, Success, Using}

/** A contract as its row has it, which is what its object must be: `key` in `bucket`, with this ETag and size */
final case class Contract(id: Int, bucket: String, key: String, etag: String, size: Long):
  /** What changes of it, as it is printed */
  def state: String = s"$bucket $etag $size"

  override def toString: String = s"$bucket/$key (ETag $etag, size $size)"

/** The application that `scripts/native.sh` runs on real hosts and kills: contracts, each a row of an amoebasqlite
  * database and an S3 object, which one transaction changes together.
  *
  * `run` changes them until it is killed, and prints
  *  - `ready` once its gateway's background work runs. It does not wait for that before it begins its work
  *  - `begun N KEY STATE` once the block of its transaction N has read its row, STATE being what it read, or `none`,
  *    and `trying N KEY STATE` as the block ends and the commit begins, STATE being that of the row it is to leave; both
  *    again if the block runs again. The database's writers take turns, so these lines are in the order of the blocks
  *  - then `committed N KIND`, `failed N WHY` (nothing was stored), `unknown N WHY`, or `broken N WHY` for what must
  *    not happen
  *
  * `check`, run while no `run` is, compares all rows with all objects both ways, printing a line `row KEY STATE` for
  * each row and `wrong: WHY` for each thing that does not match, and exits 1 if there was one. It is started as the
  * same gateway, as only a gateway can read S3 objects
  */
object NativeApp:
  private val Drafts = "drafts"
  private val Archive = "archive"
  private val Contracts = 200
  private val Workers = 8
  private val Sizes = Vector(1 << 10, 64 << 10, 5 << 20)
  private val StoreName = "native-test"
  private val DatabaseName = "contracts"

  def main(args: Array[String]): Unit =
    val mode = args.headOption.getOrElse("")
    val options = args.drop(1).grouped(2).collect { case Array(name, value) => name -> value }.toMap
    val required = List("--config", "--service", "--gateway", "--key")
    if !Set("run", "check").contains(mode) || !required.forall(options.contains) then
      Console.err.println("usage: run|check --config F --service S --gateway G --key ID [--pool P] " +
        "[--data-grace-period D] [--take-over-after D]")
      sys.exit(2)

    CommandSupport.configureLogging()
    val session = ClientSession.open(os.Path(options("--config"), os.pwd), None)
    val (client, network, _) = ClientSession.createAspenClient(session, None, StaticTypeRegistry.factories)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    def duration(name: String): Option[FiniteDuration] =
      options.get(name).map(text => Duration(text).asInstanceOf[FiniteDuration])
    val gateway = GatewayOptions(options("--service"), options("--gateway"), gateway = config =>
      config.copy(
        dataGracePeriod = duration("--data-grace-period").getOrElse(config.dataGracePeriod),
        takeOverAfter = duration("--take-over-after").getOrElse(config.takeOverAfter)))

    val started =
      for
        process <- GatewayProcess.start(client, gateway)
        store <- openStore(client, options.getOrElse("--pool", "validation-pool-1"))
        db <- openDatabase(store)
      yield
        (process, process.as(options("--key")), db)
    val (process, s3, db) = Await.result(started, 2.minutes)

    if mode == "run" then
      process.settled.foreach(_ => println("ready"))
      for worker <- 0 until Workers do
        // It ends only by a bug of this application
        work(s3, db, worker).onComplete(ended => GatewayProcess.halt(s"Worker $worker ended: $ended"))
      Thread.currentThread.join()
    else
      val wrong = Await.result(check(s3, db), 10.minutes)
      System.out.flush()
      Runtime.getRuntime.halt(if wrong.isEmpty then 0 else 1)

  private def openStore(client: AspenClient, pool: String)(using ExecutionContext): Future[SqliteStore] =
    val options = SqliteOptions(isConflict = S3Conflict.matches)
    AmoebaSqlite.open(client, StoreName, options).recoverWith:
      case _: NoSuchStore =>
        CommandSupport.allocatorId(client, pool)
          .flatMap(id => AmoebaSqlite.create(client, StoreName, StoreConfig(metadata = id, pages = id), options))
          // By a process killed meanwhile, whose transaction committed all the same
          .recoverWith { case _: StoreNameInUse => AmoebaSqlite.open(client, StoreName, options) }

  private def openDatabase(store: SqliteStore)(using ExecutionContext): Future[Database] =
    for
      db <- store.openDatabase(DatabaseName).recoverWith:
        case _: NoSuchDatabase =>
          store.createDatabase(DatabaseName)
            .recoverWith { case _: DatabaseNameInUse => store.openDatabase(DatabaseName) }
      // This commits also if the table exists. After it no transaction of a killed process can commit any more, as all
      // write the head of the database: scripts/native.sh relies on that
      _ <- db.transact: (conn, _) =>
        Future(execute(conn, "create table if not exists contracts(id integer primary key, bucket text not null, " +
          "key text not null, etag text not null, size integer not null)"))(using db.sqlContext)
    yield
      db

  // ---- run

  private val transactions = AtomicLong()

  /** Changes contracts, one after the other, for ever. The contracts are divided among the workers, so that the lines
    * printed of one contract are in the order of its commits. All write the same database, whose writers take turns
    */
  private def work(s3: S3Session, db: Database, worker: Int)(using ExecutionContext): Future[Nothing] =
    val id = worker + Workers * Random.nextInt(Contracts / Workers)
    step(s3, db, transactions.incrementAndGet(), id).flatMap(_ => work(s3, db, worker))

  /** One transaction: puts the contract `id`, moves it to the other bucket or deletes it, and its row with it. The
    * conditions are those that the row gives: that one is refused means that row and object do not match.
    *
    * After an unknown outcome nothing is done again. The next transaction judges the row anew, and if it commits, the
    * one before cannot any more, as both write the head of the database
    */
  private def step(s3: S3Session, db: Database, n: Long, id: Int)(using clientContext: ExecutionContext): Future[Unit] =
    @volatile var judged: Option[Contract] = None
    @volatile var kind = ""

    db.transact: (conn, tx) =>
      given Transaction = tx
      given ExecutionContext = db.sqlContext
      val key = f"contract-$id%03d"
      val row = rowOf(conn, id)
      println(s"begun $n $key ${stateOf(row)}")
      judged = row

      def put(bucket: String, condition: WritePrecondition): (String, List[Change]) =
        val bytes = Random.nextBytes(Sizes(Random.nextInt(Sizes.size)))
        ("put", List(Put(bucket, key, bytes, condition = Some(condition))))

      val (chosen, changes) = row match
        case None => put(Drafts, WritePrecondition.IfNoneMatch)
        case Some(at) =>
          Random.nextInt(5) match
            case 0 | 1 => put(at.bucket, WritePrecondition.IfMatch(at.etag))
            case 2 | 3 =>
              val other = if at.bucket == Drafts then Archive else Drafts
              ("move", List(
                Require(at.bucket, key, Requirement.Matches(at.etag)),
                Move(at.bucket -> key, other -> key, condition = Some(WritePrecondition.IfNoneMatch))))
            case _ => ("delete", List(Delete(at.bucket, key, condition = Some(DeleteCondition(Some(at.etag))))))
      kind = chosen

      s3.prepare(changes*).map: results =>
        def contract(bucket: String, info: ObjectInfo) = Contract(id, bucket, key, info.etag, info.size)
        val left = (changes.last, results.last) match
          case (put: Put, ChangeResult.Written(info)) => Some(contract(put.bucket, info))
          case (move: Move, ChangeResult.Moved(info, _)) => Some(contract(move.to._1, info))
          case (_: Delete, _: ChangeResult.Deleted) => None
          case other => throw IllegalStateException(s"Answered: $other")
        store(conn, id, left)
        println(s"trying $n $key ${stateOf(left)}")
    .transformWith:
      case Success(_) => Future.successful(println(s"committed $n $kind"))
      case Failure(refused: ChangeRefused) =>
        // A transaction of unknown outcome, of this process or the one killed before it, may have committed after the
        // block read the row: then the row has changed too
        db.read(conn => Future(rowOf(conn, id))(using db.sqlContext)).map: now =>
          println(s"${if now == judged then "broken" else "failed"} $n $refused; the row was $judged, and is $now")
      case Failure(err) => Future.successful(println(s"${verdict(err)} $n $err"))

  private def stateOf(row: Option[Contract]): String = row.fold("none")(_.state)

  private def verdict(err: Throwable): String = err match
    case _: DatabaseConflict | _: RequirementFailed | _: WriterTimeout => "failed"
    case failed: CommitFailed if failed.getCause.isInstanceOf[ConflictingRequirements] => "failed"
    case _: CommitOutcomeUnknown => "unknown"
    case _ => "broken"

  // ---- check

  /** What does not match, each printed as it is found */
  private def check(s3: S3Session, db: Database)(using ExecutionContext): Future[Seq[String]] =
    for
      // Once this has committed, no transaction of a killed process can any more, so what is read then is final
      _ <- db.transact((conn, _) => Future(execute(conn, "create table if not exists checks(at integer)",
        s"insert into checks values (${System.currentTimeMillis})"))(using db.sqlContext))
      rows <- db.read(conn => Future(allRows(conn))(using db.sqlContext))
      drafts <- objectsOf(s3, Drafts)
      archived <- objectsOf(s3, Archive)
      objects = drafts ++ archived
      byPlace = rows.map(row => (row.bucket, row.key) -> row).toMap
      withoutRow = objects.keys.toVector.sorted.filterNot(byPlace.contains)
        .map((bucket, key) => s"the object $bucket/$key has no row")
      mismatched <- eachOf(rows)(row => problemOf(s3, row, objects.get((row.bucket, row.key))))
    yield
      val wrong = withoutRow ++ mismatched.flatten
      rows.foreach(row => println(s"row ${row.key} ${row.state}"))
      wrong.foreach(what => println(s"wrong: $what"))
      println(s"checked ${rows.size} rows and ${objects.size} objects: ${wrong.size} wrong")
      wrong

  /** All objects of `bucket`, by bucket and key, in pages that are smaller than what it holds */
  private def objectsOf(s3: S3Session, bucket: String, after: Option[String] = None)
                       (using ExecutionContext): Future[Map[(String, String), ObjectInfo]] =
    s3.list(bucket, after = after, maxKeys = 30).flatMap: page =>
      val found = page.objects.map(info => (bucket, info.key) -> info).toMap
      if page.truncated then
        objectsOf(s3, bucket, page.nextAfter).map(found ++ _)
      else
        Future.successful(found)

  private def eachOf[T, R](all: Seq[T])(what: T => Future[R])(using ExecutionContext): Future[Seq[R]] =
    all.grouped(Workers).foldLeft(Future.successful(Vector.empty[R])): (before, group) =>
      before.flatMap(done => Future.traverse(group)(what).map(done ++ _))

  private def problemOf(s3: S3Session, row: Contract, listed: Option[ObjectInfo])
                       (using ExecutionContext): Future[Option[String]] =
    listed match
      case None => Future.successful(Some(s"the row $row has no object"))
      case Some(info) if info.etag != row.etag || info.size != row.size =>
        Future.successful(Some(s"the row $row has an object of ETag ${info.etag} and size ${info.size}"))
      case Some(_) =>
        s3.get(row.bucket, row.key).flatMap(data => ByteStream.readAll(data.body, limit = 8 << 20)).map: bytes =>
          val md5 = HexFormat.of.formatHex(MessageDigest.getInstance("MD5").digest(bytes))
          Option.when(md5 != row.etag || bytes.length != row.size):
            s"the row $row has an object whose ${bytes.length} bytes have the MD5 $md5"
        .recover(err => Some(s"the object of the row $row cannot be read: $err"))

  // ---- SQL

  private def execute(conn: Connection, statements: String*): Unit =
    Using.resource(conn.createStatement()): statement =>
      statements.foreach(statement.executeUpdate)

  private def allRows(conn: Connection, where: String = ""): Vector[Contract] =
    Using.resource(conn.createStatement()): statement =>
      val found = statement.executeQuery(s"select id, bucket, key, etag, size from contracts $where order by id")
      Iterator.continually(found).takeWhile(_.next()).map: row =>
        Contract(row.getInt(1), row.getString(2), row.getString(3), row.getString(4), row.getLong(5))
      .toVector

  private def rowOf(conn: Connection, id: Int): Option[Contract] = allRows(conn, s"where id = $id").headOption

  /** Leaves `contract` as the row `id`, or no row */
  private def store(conn: Connection, id: Int, contract: Option[Contract]): Unit =
    contract match
      case None => execute(conn, s"delete from contracts where id = $id")
      case Some(c) =>
        Using.resource(conn.prepareStatement("insert into contracts values (?, ?, ?, ?, ?) on conflict(id) do update " +
            "set bucket = excluded.bucket, etag = excluded.etag, size = excluded.size")): insert =>
          insert.setInt(1, c.id)
          insert.setString(2, c.bucket)
          insert.setString(3, c.key)
          insert.setString(4, c.etag)
          insert.setLong(5, c.size)
          insert.executeUpdate()
