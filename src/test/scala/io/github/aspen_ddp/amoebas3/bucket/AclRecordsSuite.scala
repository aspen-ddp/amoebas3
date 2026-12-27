package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, ObjectOwnership}

import io.github.aspen_ddp.aspen.LogCapture

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

class AclRecordsSuite extends AnyFunSuite, Matchers:

  private def stored(record: BucketRecord): BucketRecord = BucketRecord.parseFrom(record.toByteArray)

  private def storedAcl(acl: codec.CannedAcl): CannedAcl =
    AclRecords.decode(stored(BucketRecord(acl = acl)).acl, "the test's ACL")

  private def storedOwnership(ownership: codec.ObjectOwnership): Option[ObjectOwnership] =
    AclRecords.decode(stored(BucketRecord(ownership = ownership)).ownership, "the test's ownership")

  test("every ACL and ownership comes back"):
    CannedAcl.values.foreach(acl => storedAcl(AclRecords.encode(acl)) shouldBe acl)
    (None :: ObjectOwnership.values.toList.map(Some(_))).foreach: ownership =>
      storedOwnership(AclRecords.encode(ownership)) shouldBe ownership

  // A round trip does not see two values swapped in both directions
  test("each value has its number"):
    CannedAcl.values.toList.map(acl => acl -> AclRecords.encode(acl).value) shouldBe
      List(CannedAcl.Private -> 0, CannedAcl.PublicRead -> 1, CannedAcl.AuthenticatedRead -> 2)
    ObjectOwnership.values.toList.map(ownership => ownership -> AclRecords.encode(Some(ownership)).value) shouldBe
      List(ObjectOwnership.BucketOwnerEnforced -> 1, ObjectOwnership.BucketOwnerPreferred -> 2,
        ObjectOwnership.ObjectWriter -> 3)
    AclRecords.encode(None).value shouldBe 4

  test("a record without them has a private ACL, and an ownership that turns ACLs off"):
    val empty = BucketRecord.parseFrom(Array.emptyByteArray)
    AclRecords.decode(empty.acl, "the test's ACL") shouldBe CannedAcl.Private
    AclRecords.decode(empty.ownership, "the test's ownership") shouldBe Some(ObjectOwnership.BucketOwnerEnforced)

  test("a number not known is private, or enforced"):
    for number <- List(-1, 3, 4, 1000) do
      storedAcl(codec.CannedAcl.fromValue(number)) shouldBe CannedAcl.Private
    for number <- List(-1, 5, 1000) do
      storedOwnership(codec.ObjectOwnership.fromValue(number)) shouldBe Some(ObjectOwnership.BucketOwnerEnforced)

  test("a number not known is logged with the bucket's name, and a known one is not"):
    val lines = new ConcurrentLinkedQueue[String]()
    val errors = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.during("io.github.aspen_ddp.amoebas3.bucket.AclRecords", errors):
      AclRecords.decode(codec.CannedAcl.ACL_PUBLIC_READ, "bucket logged-here")
      AclRecords.decode(codec.ObjectOwnership.OBJECT_WRITER, "bucket logged-here")
      AclRecords.decode(codec.CannedAcl.fromValue(9), "bucket logged-here")
      AclRecords.decode(codec.ObjectOwnership.fromValue(9), "bucket logged-here")
    // Other suites may log at the same time
    lines.asScala.filter(_.contains("bucket logged-here")).toList.map(_.contains("ACL")) shouldBe List(true, false)
