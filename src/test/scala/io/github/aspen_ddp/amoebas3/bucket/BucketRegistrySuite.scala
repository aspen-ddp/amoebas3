package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures}
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.tree.RootField
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketInfo, CannedAcl, ObjectLockConfiguration, ObjectOwnership,
  PublicAccessBlock, PublicRules}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.{Failure, Random, Success}

class BucketRegistrySuite extends AmoebaS3Suite, CleanupFixtures:

  private def registry(): Future[(Service, BucketRegistry)] =
    newService().map(service => (service, new BucketRegistry(service)))

  private def objectKey(s: String): Key = Key(s.getBytes(UTF_8))

  private val tombstone = Value(IndexValue().withTombstone(IndexValue.Tombstone(deletedMillis = 1)).toByteArray)

  /** Sets the bucket's state, under the state key's revision as read: a test stand-in for DeleteBucket's mark */
  private def setState(buckets: BucketRegistry, record: BucketRecord, state: BucketState): Future[Unit] =
    for
      (_, revision) <- buckets.readState(record)
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record, state, revision)
        Future.unit
    yield ()

  private val deleting =
    BucketState().withDeleting(BucketState.Deleting(requestId = ByteString.copyFrom(Array[Byte](1))))

  /** Whether a transaction writes or requires the record of the bucket `name` */
  private def names(name: String, txd: TransactionDescription): Boolean =
    val key = Buckets.registryKey(name)
    txd.requirements.collect { case update: KeyValueUpdate => update.requirements }.flatten.exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == key
      case KeyValueUpdate.DoesNotExist(k) => k == key
      case _ => false

  /** A content write guarded on the bucket: the guard, then an insert of `key` into its index tree */
  private def prepareGuardedWrite(buckets: BucketRegistry, name: String, key: String)
                                 (using tx: Transaction): Future[Unit] =
    for
      record <- buckets.prepareGuardLive(name, new AccessCheck(Authorize.Always))
      _ <- buckets.indexTree(name, record, settled = false)
        .prepareUpdates(List(TKVLInsert(objectKey(key), tombstone)), Nil)
    yield ()

  atest("concurrent first creates on a fresh service, its registry empty, all succeed"):
    // Started a millisecond apart, so some read the registry empty just before another's first node commits
    val names = (0 until 32).map(i => f"bucket-$i%02d").toList
    for
      (_, buckets) <- registry()
      created <- Future.traverse(names.zipWithIndex): (name, i) =>
        client.after(i.millis).flatMap(_ => buckets.create(name, Owner))
      listed <- buckets.list(Owner)
    yield
      created.map(_.name) shouldBe names
      listed.map(_.name) shouldBe names

  atest("create then get returns the record with owner and creation time"):
    for
      (service, buckets) <- registry()
      before = System.currentTimeMillis()
      info <- buckets.create("bucket-a", Owner)
      after = System.currentTimeMillis()
      record <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(record.get)
      index <- buckets.indexTree("bucket-a", record.get).get(objectKey("k"))
    yield
      val rec = record.get
      rec.owner shouldBe AccountIds.encode(Owner)
      rec.createdMillis should (be >= before and be <= after)
      rec.creationId.size shouldBe 16
      rec.indexAllocator.toByteArray shouldBe service.indexAllocatorId.toArray
      rec.dataAllocator.toByteArray shouldBe service.dataAllocatorId.toArray
      info shouldBe BucketInfo("bucket-a", Owner, Instant.ofEpochMilli(rec.createdMillis))
      state.state.isLive shouldBe true
      index shouldBe None

  atest("a new bucket has a settings object holding every setting, empty"):
    audited: _ =>
      for
        (_, buckets) <- registry()
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        settings <- client.read(Buckets.settingsObject(record))
      yield
        settings.contents.keySet shouldBe BucketSettings.initialContent.keySet
        settings.contents.values.map(_.value.bytes.length).toSet shouldBe Set(0)

  atest("a new bucket is blocked, without a policy"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
    yield
      val access = Buckets.access("bucket-a", record)
      access.block shouldBe Some(PublicAccessBlock.All)
      access.publicRules shouldBe PublicRules.None

  atest("a new bucket has the ownership asked for, enforced without one, and a private ACL"):
    val wanted = ObjectOwnership.values.toList
    for
      (_, buckets) <- registry()
      _ <- buckets.create("default", Owner)
      default <- buckets.getUnchecked("default").map(_.get)
      records <- Future.traverse(wanted): ownership =>
        val name = ownership.name.toLowerCase
        buckets.create(name, Owner, ownership).flatMap(_ => buckets.getUnchecked(name)).map(_.get)
    yield
      default.ownership shouldBe codec.ObjectOwnership.BUCKET_OWNER_ENFORCED
      records.map(Buckets.access("a bucket", _)).map(access => (access.ownership, access.acl)) shouldBe
        wanted.map(ownership => (Some(ownership), CannedAcl.Private))

  atest("a create that found the name taken, and then free again, keeps the ownership and the lock asked for"):
    for
      (service, buckets) <- registry()
      gateway <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
      _ <- buckets.create("bucket-a", Stranger)
      reads = new AtomicInteger
      raced = new BucketRegistry(service):
        // The first read follows the attempt that found the name taken: the bucket is deleted before it
        override def getUnchecked(name: String): Future[Option[BucketRecord]] =
          if reads.incrementAndGet() == 1 then
            buckets.delete(name, gateway, Authorize.Always).flatMap(_ => super.getUnchecked(name))
          else
            super.getUnchecked(name)
      _ <- raced.create("bucket-a", Owner, ObjectOwnership.ObjectWriter, objectLock = true)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
    yield
      reads.get shouldBe 1
      record.owner shouldBe AccountIds.encode(Owner)
      record.ownership shouldBe codec.ObjectOwnership.OBJECT_WRITER
      BucketLocks.isOn(record) shouldBe true

  atest("a bucket created with Object Lock has it, without a default, and keeps versions, all in one transaction"):
    audited: audit =>
      for
        (_, buckets) <- registry()
        _ <- buckets.create("plain", Owner)
        _ <- buckets.create("locked", Owner, objectLock = true)
        plain <- buckets.getUnchecked("plain").map(_.get)
        locked <- buckets.getUnchecked("locked").map(_.get)
      yield
        BucketLocks.of(locked) shouldBe Some(ObjectLockConfiguration())
        BucketVersioning.shown(locked) shouldBe Some(storage.BucketVersioning.Enabled)
        BucketLocks.of(plain) shouldBe None
        BucketVersioning.shown(plain) shouldBe None
        audit.builtExceptMarks.count(built => names("locked", built.description)) shouldBe 1

  atest("a bucket created again by its owner stays as it is, whether it asks for Object Lock or not"):
    audited: _ =>
      for
        (_, buckets) <- registry()
        _ <- buckets.create("plain", Owner)
        _ <- buckets.create("locked", Owner, objectLock = true)
        names = List("plain", "locked")
        before <- Future.traverse(names)(buckets.getUnchecked)
        again <- Future.traverse(for name <- names; lock <- List(false, true) yield (name, lock)): (name, lock) =>
          buckets.create(name, Owner, objectLock = lock).failed
        after <- Future.traverse(names)(buckets.getUnchecked)
      yield
        again.foreach(_ shouldBe a[S3Error.BucketAlreadyOwnedByYou])
        after shouldBe before

  atest("a bucket whose settings pointer is damaged is not a damaged bucket"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      damaged = record.withSettingsObject(ByteString.copyFrom(Array[Byte](1, 2, 3)))
    yield
      Buckets.isDamagedRecord(Value(damaged.toByteArray), client) shouldBe false

  atest("create of a taken name: same owner BucketAlreadyOwnedByYou, other owner BucketAlreadyExists"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      same <- recoverToExceptionIf[S3Error.BucketAlreadyOwnedByYou](buckets.create("bucket-a", Owner))
      other <- recoverToExceptionIf[S3Error.BucketAlreadyExists](buckets.create("bucket-a", Stranger))
      record <- buckets.getUnchecked("bucket-a")
    yield
      same.bucket shouldBe "bucket-a"
      other.bucket shouldBe "bucket-a"
      record.map(_.owner) shouldBe Some(AccountIds.encode(Owner))

  atest("two concurrent creates of one name: exactly one succeeds"):
    for
      (service, buckets) <- registry()
      // A second gateway's view of the same service
      second <- Service.load(client, service.name).map(new BucketRegistry(_))
      results <- Future.sequence(List(
        buckets.create("bucket-a", Owner).transform(Success(_)),
        second.create("bucket-a", Stranger).transform(Success(_))))
      record <- buckets.getUnchecked("bucket-a")
    yield
      val winners = results.collect { case Success(info) => info }
      val losers = results.collect { case Failure(err) => err }
      winners.size shouldBe 1
      losers.size shouldBe 1
      losers.head shouldBe a [S3Error.BucketAlreadyExists]
      record.map(_.owner) shouldBe Some(AccountIds.encode(winners.head.owner))

  atest("list returns the owner's buckets in name order"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("charlie", Owner)
      _ <- buckets.create("alpha", Owner)
      _ <- buckets.create("bravo-other", Stranger)
      _ <- buckets.create("bravo", Owner)
      a <- buckets.list(Owner)
      b <- buckets.list(Stranger)
      none <- buckets.list(AccountId.hashOf("third"))
    yield
      a.map(_.name) shouldBe Vector("alpha", "bravo", "charlie")
      a.map(_.owner).distinct shouldBe Vector(Owner)
      b.map(_.name) shouldBe Vector("bravo-other")
      none shouldBe empty

  atest("list returns all of 300 buckets in order"):
    val names = (0 until 300).map(i => f"bucket-$i%03d").toVector
    val shuffled = new Random(42).shuffle(names)
    for
      (service, buckets) <- registry()
      _ <- shuffled.foldLeft(Future.unit)((prev, name) => prev.flatMap(_ => buckets.create(name, Owner).map(_ => ())))
      listed <- buckets.list(Owner)
      root <- service.tree(ServiceTree.Buckets).rootManager.getRoot()
    yield
      withClue("the registry holds more than one node: ")(root.tier should be >= 1)
      listed.map(_.name) shouldBe names

  atest("get of an unknown name is None"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      found <- buckets.getUnchecked("bucket-b")
    yield
      found shouldBe None

  atest("an index tree reading with a deadline per read outlives the read deadline; a settled one does not"):
    for
      service <- newService()
      buckets = new BucketRegistry(withReadDeadline(service, 300.millis))
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      perRead = buckets.indexTree("bucket-a", record, deadlinePerRead = true)
      shared = buckets.indexTree("bucket-a", record)
      _ <- client.after(400.millis)
      found <- perRead.get(objectKey("absent"))
      expired <- shared.get(objectKey("absent")).failed
    yield
      found shouldBe None
      expired shouldBe a[io.github.aspen_ddp.aspen.client.ReadTimeout]

  atest("prepareGuardLive: a test write guarded on a live bucket commits"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      _ <- client.transact: tx =>
        given Transaction = tx
        prepareGuardedWrite(buckets, "bucket-a", "object")
      record <- buckets.getUnchecked("bucket-a")
      found <- buckets.indexTree("bucket-a", record.get).get(objectKey("object"))
    yield
      found.map(_.value.bytes.toVector) shouldBe Some(tombstone.bytes.toVector)

  atest("prepareGuardLive: a guarded write whose bucket starts deleting before commit aborts"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      tx = client.newTransaction()
      _ <- prepareGuardedWrite(buckets, "bucket-a", "object")(using tx)
      _ <- setState(buckets, record.get, deleting)
      err <- tx.commit().failed
      found <- buckets.indexTree("bucket-a", record.get).get(objectKey("object"))
    yield
      err shouldBe a [TransactionAborted]
      found shouldBe None

  atest("prepareGuardLive on a deleting bucket fails OperationAborted"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      _ <- setState(buckets, record.get, deleting)
      tx = client.newTransaction()
      err <- buckets.prepareGuardLive("bucket-a", new AccessCheck(Authorize.Always))(using tx).failed
    yield
      err shouldBe a [S3Error.OperationAborted]

  atest("prepareGuardLive on an unknown bucket fails NoSuchBucket"):
    for
      (_, buckets) <- registry()
      tx = client.newTransaction()
      err <- buckets.prepareGuardLive("bucket-a", new AccessCheck(Authorize.Always))(using tx).failed
    yield
      err shouldBe S3Error.NoSuchBucket("bucket-a")

  atest("create is pinned"):
    audited: audit =>
      for
        (_, buckets) <- registry()
        _ <- buckets.create("bucket-a", Owner)
        _ <- buckets.create("bucket-b", Owner)
        _ <- client.transact: tx =>
          given Transaction = tx
          prepareGuardedWrite(buckets, "bucket-a", "object")
      yield
        audit.built should not be empty

  atest("a create reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (_, buckets) <- registry()
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      created <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      listed <- buckets.list(Owner)
    yield
      net.pendingUnknownCommits shouldBe 0
      created shouldBe Buckets.info("bucket-a", record.get)
      listed shouldBe Vector(created)

  atest("a create that committed, reported Unknown, does not bring back the bucket deleted since"):
    for
      (service, buckets) <- registry()
      gateway <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
      _ <- waitForTransactionsToComplete()
      reads = new AtomicInteger
      retried = new BucketRegistry(service):
        // The first read follows the attempt's Unknown: the bucket is deleted before it
        override def getUnchecked(name: String): Future[Option[BucketRecord]] =
          if reads.incrementAndGet() == 1 then
            buckets.delete(name, gateway, Authorize.Always).flatMap(_ => super.getUnchecked(name))
          else
            super.getUnchecked(name)
      _ = net.reportCommitAsUnknown(_ => true)
      err <- retried.create("bucket-a", Owner).failed
      record <- buckets.getUnchecked("bucket-a")
      again <- buckets.create("bucket-a", Owner)
    yield
      net.pendingUnknownCommits shouldBe 0
      reads.get shouldBe 1
      err shouldBe a [S3Error.ServiceUnavailable]
      record shouldBe None
      again.name shouldBe "bucket-a"

  /** The registry's value for the bucket `name` written over, or written new */
  private def writeRecord(service: Service, name: String, bytes: Array[Byte]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: writes a fixed value under a key nothing else writes")
      service.tree(ServiceTree.Buckets, settled = false)
        .prepareUpdates(List(TKVLInsert(Buckets.registryKey(name), Value(bytes))), Nil)
    .map(_ => ())

  atest("list leaves out a record that does not parse, and lists the rest"):
    for
      (service, buckets) <- registry()
      alpha <- buckets.create("alpha", Owner)
      zulu <- buckets.create("zulu", Owner)
      _ <- writeRecord(service, "broken", Array[Byte](-1))
      listed <- buckets.list(Owner)
    yield
      listed shouldBe Vector(alpha, zulu)

  atest("a bucket with a malformed owner is nobody's: left out of listings, its name still taken"):
    audited: _ =>
      for
        (service, buckets) <- registry()
        sound <- buckets.create("sound", Owner)
        names = Seq(0, 31, 32, 33).map(size => size -> s"owner-of-$size-bytes")
        _ <- names.foldLeft(Future.unit): (prev, named) =>
          val (size, name) = named
          for
            _ <- prev
            _ <- buckets.create(name, Owner)
            record <- buckets.getUnchecked(name).map(_.get)
            // Of 32 bytes: `AccountIds.Unknown` itself
            _ <- writeRecord(service, name, record.withOwner(ByteString.copyFrom(new Array[Byte](size))).toByteArray)
          yield ()
        listed <- buckets.list(Owner)
        ofNobody <- buckets.list(AccountIds.Unknown)
        taken <- Future.traverse(names)((_, name) => buckets.create(name, Owner).failed)
        // No account has the id, so it is refused before the name is looked at
        byNobody <- Future.traverse(names)((_, name) => buckets.create(name, AccountIds.Unknown).failed)
      yield
        listed shouldBe Vector(sound)
        ofNobody shouldBe empty
        taken shouldBe names.map((_, name) => S3Error.BucketAlreadyExists(name))
        byNobody shouldBe names.map(_ => S3Error.AccessDenied())

  private val recordDamage: List[(String, BucketRecord => Array[Byte])] = List(
    "does not parse" -> (_ => Array[Byte](-1)),
    "is empty" -> (_ => Array.emptyByteArray),
    "has a malformed creation id" -> (_.withCreationId(ByteString.copyFrom(Array[Byte](1))).toByteArray),
    "has a malformed index root" -> (_.withIndexRoot(ByteString.copyFrom(Array[Byte](1))).toByteArray),
    "has a creation id with a byte too many" ->
      (r => r.withCreationId(r.creationId.concat(ByteString.copyFrom(Array[Byte](1)))).toByteArray),
    "has no index root" -> (_.withIndexRoot(ByteString.EMPTY).toByteArray),
    "names no owner" -> (_.withOwner(ByteString.EMPTY).toByteArray),
    "has a malformed owner" -> (_.withOwner(ByteString.copyFrom(new Array[Byte](31))).toByteArray),
    "names the owner a malformed one reads as" -> (_.withOwner(AccountIds.encode(AccountIds.Unknown)).toByteArray))

  for (what, damage) <- recordDamage do
    atest(s"removeDamaged removes a bucket whose record $what, and its name can be created again"):
      for
        (service, buckets) <- registry()
        other <- buckets.create("other", Owner)
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        _ <- writeRecord(service, "bucket-a", damage(record))
        _ <- buckets.removeDamaged("bucket-a")
        gone <- buckets.getUnchecked("bucket-a")
        again <- buckets.create("bucket-a", Stranger)
        listed <- buckets.list(Owner)
      yield
        gone shouldBe None
        again.name shouldBe "bucket-a"
        listed shouldBe Vector(other)

  atest("a bucket whose creation id has a byte too many is not deleted as empty, and nothing of it is queued"):
    for
      (service, buckets) <- registry()
      gateway <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      damaged = record.withCreationId(record.creationId.concat(ByteString.copyFrom(Array[Byte](1))))
      _ <- writeRecord(service, "bucket-a", damaged.toByteArray)
      outcome <- buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
      still <- buckets.getUnchecked("bucket-a")
      queue <- queued(gateway)
    yield
      gateway.stop()
      outcome.isFailure shouldBe true
      still shouldBe Some(damaged)
      queue shouldBe empty

  private val usableDamage: List[(String, BucketRecord => BucketRecord)] = List(
    "has no uploads root" -> (_.withUploadsRoot(ByteString.EMPTY)),
    "has a malformed uploads root" -> (_.withUploadsRoot(ByteString.copyFrom(Array[Byte](1)))),
    "has no state object" -> (_.withStateObject(ByteString.EMPTY)),
    "has a malformed state object" -> (_.withStateObject(ByteString.copyFrom(Array[Byte](1)))))

  for (what, damage) <- usableDamage do
    atest(s"a bucket whose record $what is refused by removeDamaged: it can be read, emptied, deleted and freed"):
      val live = Value(IndexValue().withEntry(IndexValue.ObjectEntry(size = 1,
        data = IndexValue.ObjectEntry.Data.Inline(ByteString.copyFrom(Array[Byte](7))))).toByteArray)
      def write(tree: TieredKeyValueList, value: Value): Future[Unit] =
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: writes a fixed value under a key nothing else writes")
          tree.prepareUpdates(List(TKVLInsert(objectKey("object"), value)), Nil)
        .map(_ => ())
      for
        (service, buckets) <- registry()
        gateway <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        _ <- write(buckets.indexTree("bucket-a", record, settled = false), live)
        written <- buckets.getUnchecked("bucket-a").map(_.get)
        _ <- writeRecord(service, "bucket-a", damage(written).toByteArray)
        refused <- buckets.removeDamaged("bucket-a").failed
        damaged <- buckets.getUnchecked("bucket-a").map(_.get)
        held <- buckets.indexTree("bucket-a", damaged).get(objectKey("object"))
        notEmpty <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
        _ <- write(buckets.indexTree("bucket-a", damaged, settled = false), tombstone)
        indexNode = Root(client, written.indexRoot.toByteArray).orootObject.get
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        gone <- buckets.getUnchecked("bucket-a")
        _ <- waitForTransactionsToComplete()
        later = System.currentTimeMillis() + 1.day.toMillis
        _ <- CleanupDrainer.create(gateway, buckets, () => later).drainOnce()
        queue <- queued(gateway)
        freed <- provenDeleted(client, indexNode)
      yield
        gateway.stop()
        refused shouldBe BucketNotDamaged("bucket-a")
        held.map(_.value.bytes.toList) shouldBe Some(live.bytes.toList)
        notEmpty shouldBe S3Error.BucketNotEmpty("bucket-a")
        gone shouldBe None
        queue shouldBe empty
        freed shouldBe true

  atest("removeDamaged refuses a bucket whose record is intact, and a name without one"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      intact <- buckets.removeDamaged("bucket-a").failed
      missing <- buckets.removeDamaged("bucket-b").failed
      still <- buckets.getUnchecked("bucket-a")
    yield
      intact shouldBe BucketNotDamaged("bucket-a")
      missing shouldBe NoBucketRecord("bucket-b")
      still shouldBe record

  atest("removeDamaged reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (service, buckets) <- registry()
      _ <- writeRecord(service, "bucket-a", Array[Byte](-1))
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      _ <- buckets.removeDamaged("bucket-a")
      gone <- buckets.getUnchecked("bucket-a")
    yield
      net.pendingUnknownCommits shouldBe 0
      gone shouldBe None

  atest("whyGone: no record or another creation NoSuchBucket, deleting OperationAborted, live None"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      id = Buckets.creationId(record)
      live <- buckets.whyGone("bucket-a", id)
      other <- buckets.whyGone("bucket-a", UUID.randomUUID())
      none <- buckets.whyGone("bucket-b", id)
      _ <- setState(buckets, record, deleting)
      marked <- buckets.whyGone("bucket-a", id)
    yield
      live shouldBe None
      other shouldBe Some(S3Error.NoSuchBucket("bucket-a"))
      none shouldBe Some(S3Error.NoSuchBucket("bucket-b"))
      marked.get shouldBe a [S3Error.OperationAborted]

  private def guardedWrite(buckets: BucketRegistry, name: String, key: String): Future[Unit] =
    client.transact: tx =>
      tx.replaySafe("test: an insert of a key that is never deleted")
      prepareGuardedWrite(buckets, name, key)(using tx)

  atest("write-path index trees of one bucket share a tier cache"):
    for
      (_, buckets) <- registry()
      _ <- buckets.create("bucket-a", Owner)
      _ <- buckets.create("bucket-b", Owner)
      a <- buckets.getUnchecked("bucket-a").map(_.get)
      b <- buckets.getUnchecked("bucket-b").map(_.get)
    yield
      val index = buckets.writeTierCache("bucket-a", a, RootField.BucketIndex)
      buckets.writeTierCache("bucket-a", a, RootField.BucketIndex) should be theSameInstanceAs index
      buckets.writeTierCache("bucket-a", a, RootField.BucketUploads) should not be theSameInstanceAs (index)
      buckets.writeTierCache("bucket-b", b, RootField.BucketIndex) should not be theSameInstanceAs (index)

  // The index's nodes come from the service's allocator and are too large to reach tier 1 here, so this checks the
  // cache's identity per incarnation and that the new bucket's writes stay in its own tree
  atest("a recreated bucket of the same name gets a new tier cache and writes into its new tree"):
    for
      (_, buckets) <- registry()
      gateway <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ <- buckets.create("bucket-a", Owner)
      old <- buckets.getUnchecked("bucket-a").map(_.get)
      _ <- guardedWrite(buckets, "bucket-a", "one")
      _ <- guardedWrite(buckets, "bucket-a", "two")
      oldCache = buckets.writeTierCache("bucket-a", old, RootField.BucketIndex)
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      _ <- buckets.create("bucket-a", Owner)
      fresh <- buckets.getUnchecked("bucket-a").map(_.get)
      _ <- guardedWrite(buckets, "bucket-a", "three")
      one <- buckets.indexTree("bucket-a", fresh).get(objectKey("one"))
      three <- buckets.indexTree("bucket-a", fresh).get(objectKey("three"))
      listed <- buckets.indexTree("bucket-a", fresh).foldLeft(List.empty[String]): (acc, node) =>
        acc ++ node.keys.map(k => new String(k.bytes, UTF_8))
    yield
      buckets.writeTierCache("bucket-a", fresh, RootField.BucketIndex) should not be theSameInstanceAs (oldCache)
      one shouldBe None
      three should not be None
      listed shouldBe List("three")

/** Buckets of a service whose index pool takes only small objects */
class SmallPoolRegistrySuite extends AmoebaS3Suite:
  override def testPoolMaxSliceSize: Option[Int] = Some(16 * 1024)

  atest("Object Lock is InvalidRequest where versions have no room, and makes no bucket"):
    audited: _ =>
      for
        service <- newService()
        buckets = new BucketRegistry(service)
        refused <- buckets.create("locked", Owner, objectLock = true).failed
        none <- buckets.getUnchecked("locked")
        // One's own bucket is still one's own
        _ <- buckets.create("plain", Owner)
        again <- buckets.create("plain", Owner, objectLock = true).failed
      yield
        refused shouldBe an[S3Error.InvalidRequest]
        none shouldBe None
        again shouldBe a[S3Error.BucketAlreadyOwnedByYou]
