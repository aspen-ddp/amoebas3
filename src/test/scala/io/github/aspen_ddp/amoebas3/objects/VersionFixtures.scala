package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.Built
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** What the suites of versioned buckets share, over `DeleteFixtures` */
trait VersionFixtures extends DeleteFixtures:

  /** What a request read and wrote: settled reads of the bucket's record, of its state and of its trees, and the number
    * of objects that each of its transactions names, fewest first
    */
  case class Cost(records: Int, states: Int, index: Int, versions: Int, uploads: Int, transactions: List[Int])

  /** The transactions of requests: not those with which Aspen marks missed updates and lists new objects, which come at
    * any time
    */
  private def ofRequests(audit: PinAudit): List[Built] =
    audit.builtExceptMarks.filterNot(_.description.notes.exists(_.contains("cannot add the entry once the object is")))

  /** A registry counting the settled reads of the bucket's record, and the settled trees opened, one for each read of a
    * key or walk
    */
  class CountingRegistry(service: Service) extends BucketRegistry(service):
    private val records, states, index, versions, uploads = new AtomicInteger

    override private[amoebas3] def recordRead(name: String): Unit = records.incrementAndGet()

    override def readState(record: BucketRecord): Future[(BucketState, ObjectRevision)] =
      states.incrementAndGet()
      super.readState(record)

    override def indexTree(name: String, record: BucketRecord, settled: Boolean,
                           deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then index.incrementAndGet()
      super.indexTree(name, record, settled, deadlinePerRead)

    override def versionsTree(name: String, record: BucketRecord, settled: Boolean,
                              deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then versions.incrementAndGet()
      super.versionsTree(name, record, settled, deadlinePerRead)

    override def uploadsTree(name: String, record: BucketRecord, settled: Boolean,
                             deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then uploads.incrementAndGet()
      super.uploadsTree(name, record, settled, deadlinePerRead)

    /** What `request`, the only one running, costs, and its answer */
    def costOf[A](audit: PinAudit)(request: => Future[A]): Future[(Cost, A)] =
      for
        _ <- waitForTransactionsToComplete()
        counters = List(records, states, index, versions, uploads)
        before = counters.map(_.get)
        built = ofRequests(audit).size
        answer <- request
      yield
        val read = counters.zip(before).map(_.get - _)
        val objects = ofRequests(audit).drop(built).map(_.description.allReferencedObjectsSet.size)
        (Cost(read(0), read(1), read(2), read(3), read(4), objects.sorted), answer)
