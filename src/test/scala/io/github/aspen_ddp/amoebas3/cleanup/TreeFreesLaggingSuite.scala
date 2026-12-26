package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** What the free of a recorded tree sees of a change its stores have not applied yet */
class TreeFreesLaggingSuite extends AmoebaS3Suite with LaggingStores:

  private val Bucket = "bucket-a"

  // LaggingStores's changes need the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private def key(s: String): Key = Key(s.getBytes(UTF_8))

  atest("freeRecordedTree never hands over an entry whose removal was acknowledged"):
    audited: _ =>
      val seen = new ConcurrentLinkedQueue[Key]()
      def onEntry(k: Key, vs: ValueState): Future[Unit] =
        seen.add(k)
        Future.unit
      for
        service <- newService()
        buckets = new BucketRegistry(service)
        _ <- buckets.create(Bucket, Owner)
        record <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: inserts of new keys")
          buckets.indexTree(Bucket, record, settled = false).prepareUpdates(
            List("a", "b", "c").map(k => TKVLInsert(key(k), Value(Array[Byte](1)))), Nil)
        _ <- waitForTransactionsToComplete()
        current <- buckets.getUnchecked(Bucket).map(_.get)
        held <- buckets.indexTree(Bucket, current).get(key("b"))
        release <- acknowledgedOnly:
          client.transact: tx =>
            given Transaction = tx
            buckets.indexTree(Bucket, current, settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(key("b") -> held.get.revision))
        freeing = TreeFrees.freeRecordedTree(client, current.indexRoot.toByteArray, 10.seconds, onEntry)
        _ <- client.after(200.millis)
        _ = release()
        _ <- freeing
      yield
        seen.asScala.toSet shouldBe Set(key("a"), key("c"))
