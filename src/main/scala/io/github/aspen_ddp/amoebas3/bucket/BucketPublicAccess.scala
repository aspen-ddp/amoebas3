package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, BucketPolicy, CannedAcl, ObjectOwnership, PublicAccessBlock,
  PublicRules}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Arrays
import scala.concurrent.{ExecutionContext, Future}

/** The policy's text of `bucket` is missing or empty, though its record holds the policy's rules */
private[amoebas3] case class PolicyTextLost(bucket: String)
  extends Exception(s"The text of the policy of bucket $bucket is lost. The policy is still in force")

/** Reads and changes a bucket's policy, its public access block, its ACL and its Object Ownership. What the policy
  * gives everyone, and the other three, are in the bucket's record, on which every request is judged
  * (`Buckets.access`), so a change decides every request that starts after it. The policy's text is a setting
  * (`BucketSetting.Policy`), written by the transaction that writes its rules, so the two never differ.
  *
  * A text that is damaged or lost fails `policy` alone: the rules stay in force, and `setPolicy` writes over it. A lost
  * settings object fails `setPolicy` too, but not `setBlock`, which can still end the public access. So can it, a
  * removal of the policy, a private ACL and the ownership that turns ACLs off, in a bucket whose state is damaged or
  * lost, which takes no new policy, no public ACL and no other ownership
  */
class BucketPublicAccess(service: Service, buckets: BucketRegistry, settings: BucketSettings):

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** The text of the policy of `bucket`, `None` if its record holds no rules, whatever the text says: nothing is in
    * force then. Two settled reads, as `BucketSettings.read`, which it fails as. Fails, logged, if the text is not
    * UTF-8, or is empty or missing while the record holds rules. The policy may have been removed between the two
    * reads, so the record is then read again, and only one that did not change shows damage
    */
  def policy(bucket: String, check: AccessCheck): Future[Option[String]] =
    buckets.getRevised(bucket, check).flatMap: (record, revision) =>
      settings.readObject(bucket, record, BucketSetting.Policy).flatMap: held =>
        val bytes = held.contents.get(BucketSetting.Policy.key).fold(Array.emptyByteArray)(_.value.bytes)
        if PublicAccessRecords.decode(record.publicRules).isEmpty then
          Future.successful(None)
        else if bytes.nonEmpty then
          Future.successful(Some(decodeText(bucket, bytes)))
        else
          buckets.getRevised(bucket, check).flatMap: (_, now) =>
            if now == revision then
              val lost = PolicyTextLost(bucket)
              scribe.error(lost.getMessage)
              Future.failed(lost)
            else
              policy(bucket, check)

  /** The policy's text in `bytes`, whose damage is logged */
  private def decodeText(bucket: String, bytes: Array[Byte]): String =
    try UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString
    catch case err: CharacterCodingException =>
      scribe.error(s"The setting ${BucketSetting.Policy} of bucket $bucket is damaged: $err")
      throw err

  /** Gives `bucket` the policy `policy` in place of the one it has, or none. A policy that is already so, rules and
    * text, is not written again, but a put of it is refused by the block as any other. Fails as `BucketRegistry.get`,
    * OperationAborted while the bucket is being deleted, for a put AccessDenied if the bucket's block refuses policies,
    * and InvalidRequest if the bucket's record has no room for its rules, or the settings object none for its text.
    *
    * One transaction guards the bucket live, or for a removal not being deleted, and rewrites the record and the text's
    * key, each at the revision a settled read found it at: its pins. The record is rewritten even if only the text
    * changes, so its revision tells of every change. The block is judged at every attempt, on the very record the
    * transaction requires, which `check` does not do: it does not judge again a bucket it passed. Only a put that finds
    * its policy there after an attempt of its own whose outcome is unknown succeeds whatever the block says: it may
    * have been set since. The rest is as `retrying` says
    */
  def setPolicy(bucket: String, check: AccessCheck, policy: Option[BucketPolicy]): Future[Unit] =
    val rules = policy.fold(PublicRules.None)(_.rules)
    val text = policy.fold(Array.emptyByteArray)(_.text.getBytes(UTF_8))

    retrying("bucket.policy", bucket, check): (record, revision, retry) =>
      settings.readObject(bucket, record, BucketSetting.Policy).flatMap: held =>
        val heldText = held.contents.get(BucketSetting.Policy.key).map(_.value.bytes)
        val asWanted =
          PublicAccessRecords.decode(record.publicRules) == rules && heldText.exists(Arrays.equals(_, text))
        val judged =
          if policy.isDefined then
            Authorization.takesPolicy(Buckets.access(bucket, record))
          else
            Right(())
        if asWanted && retry.mayHaveCommitted then
          Future.unit
        else if judged.isLeft then
          Future.fromTry(judged.toTry)
        else if asWanted then
          Future.unit
        else if retry.isOvertaken(revision) then
          Future.failed(S3Error.ServiceUnavailable())
        else
          val changed = record.copy(publicRules = PublicAccessRecords.encode(rules))
          for
            _ <- checkRoom(record, changed)
            _ <- settings.checkRoom(held, BucketSetting.Policy, text)
            _ = retry.requiring(revision)
            _ <- client.transact: tx =>
              given Transaction = tx
              for
                _ <-
                  if policy.isDefined then
                    buckets.prepareGuardSame(bucket, record)
                  else
                    prepareGuardUndeleted(record)
                _ <- buckets.prepareRewrite(bucket, changed, revision)
                _ = settings.prepareSet(held, BucketSetting.Policy, text)
                _ <- prepared()
              yield ()
          yield ()

  /** The public access block of `bucket`, `None` if it has none. One settled read. Fails as `BucketRegistry.get` */
  def block(bucket: String, check: AccessCheck): Future[Option[PublicAccessBlock]] =
    buckets.get(bucket, check).map(_.publicAccessBlock.map(PublicAccessRecords.decode))

  /** Gives `bucket` the public access block `block` in place of the one it has, or none. As `setPolicy`, but the
    * settings object is neither read nor written, and the record always has room: the few bytes a block takes must not
    * keep an owner from closing a bucket whose policy fills it
    */
  def setBlock(bucket: String, check: AccessCheck, block: Option[PublicAccessBlock]): Future[Unit] =
    changing("bucket.block", bucket, check, closes = true, _ => Right(())):
      _.copy(publicAccessBlock = block.map(PublicAccessRecords.encode))

  /** Gives `bucket` the ACL `acl` in place of the one it has. As `setBlock`, but only `Private` is taken by a bucket
    * whose state is damaged or lost, and the ACL is judged against the bucket's ownership and block as `setPolicy`
    * judges a policy: fails AccessControlListNotSupported or AccessDenied if they refuse it
    */
  def setAcl(bucket: String, check: AccessCheck, acl: CannedAcl): Future[Unit] =
    changing("bucket.acl", bucket, check, closes = acl == CannedAcl.Private, Authorization.takesAcl(_, acl)):
      _.copy(acl = AclRecords.encode(acl))

  /** The Object Ownership of `bucket`, `None` if it was removed. One settled read. Fails as `BucketRegistry.get` */
  def ownership(bucket: String, check: AccessCheck): Future[Option[ObjectOwnership]] =
    buckets.get(bucket, check).map(record => AclRecords.decode(record.ownership, s"bucket $bucket"))

  /** Gives `bucket` the Object Ownership `ownership` in place of the one it has, or none, which turns ACLs on. As
    * `setAcl`, `BucketOwnerEnforced` being the one taken whatever the state: fails InvalidBucketAclWithObjectOwnership
    * if it would turn ACLs off under an ACL that is not private
    */
  def setOwnership(bucket: String, check: AccessCheck, ownership: Option[ObjectOwnership]): Future[Unit] =
    changing("bucket.ownership", bucket, check, closes = ownership.contains(ObjectOwnership.BucketOwnerEnforced),
        access => ownership.fold(Right(()))(Authorization.takesOwnership(access, _))):
      _.copy(ownership = AclRecords.encode(ownership))

  /** Makes `change` of the record of `bucket` alone, if `judge` takes it. It is judged at every attempt, on the very
    * record the transaction requires, but for one that finds the change made after an attempt of its own whose outcome
    * is unknown. The access is made only if `judge` uses it, as making it logs what is damaged. A change already made
    * is not written again. One that `closes` the bucket guards its state as `prepareGuardUndeleted`, any other guards
    * it live. The rest is as `retrying` says
    */
  private def changing(site: String, bucket: String, check: AccessCheck, closes: Boolean,
                       judge: (=> BucketAccess) => Either[S3Error, Unit])
                      (change: BucketRecord => BucketRecord): Future[Unit] =
    retrying(site, bucket, check): (record, revision, retry) =>
      // Of the values as stored, so that a private ACL is written over one that is not known, which reads as private
      val changed = change(record)
      if changed == record && retry.mayHaveCommitted then
        Future.unit
      // Before it is judged: a refusal would say that nothing was done
      else if retry.isOvertaken(revision) then
        Future.failed(S3Error.ServiceUnavailable())
      else
        judge(Buckets.access(bucket, record)) match
          case Left(refusal) => Future.failed(refusal)
          case Right(()) if changed == record => Future.unit
          case Right(()) =>
            retry.requiring(revision)
            client.transact: tx =>
              given Transaction = tx
              for
                _ <-
                  if closes then
                    prepareGuardUndeleted(record)
                  else
                    buckets.prepareGuardSame(bucket, record)
                _ <- buckets.prepareRewrite(bucket, changed, revision)
                _ <- prepared()
              yield ()

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[bucket] def prepared(): Future[Unit] = Future.unit

  /** Holds the state of the bucket `record` describes as it is found until the transaction commits, so that a deletion
    * marking the bucket meanwhile aborts one of the two. Fails OperationAborted while the bucket is being deleted. A
    * damaged or lost state is no obstacle: reads go on without looking at it, so an owner must be able to end the
    * public access. Not a pin, nor does it tell the bucket from one recreated under the name: the transaction must
    * rewrite the record at its revision
    */
  private def prepareGuardUndeleted(record: BucketRecord)(using Transaction): Future[Unit] =
    buckets.readStateAt(record).map: (state, at) =>
      if state.state.isDeleting && !Buckets.isDamaged(state) then
        throw S3Error.OperationAborted()
      else
        Buckets.prepareGuardStateAt(record, at)

  /** Makes `attempt` on the record of `bucket`, which `check` passed, and its revision, until it succeeds. It collides
    * with other changes of the record (grants, splits of the roots of the bucket's trees), and is then made again on
    * what they wrote, but never with content writes. It is made again too when a stale read of the registry, on the way
    * to the write, does not find the record at the revision read. A bucket recreated under the name is another one, and
    * is not changed: NoSuchBucket.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: what is wanted
    * is success, and a record changed since is ServiceUnavailable, as is a refusal
    */
  private def retrying(site: String, bucket: String, check: AccessCheck)
                      (attempt: (BucketRecord, ObjectRevision, RevisionRetry) => Future[Unit]): Future[Unit] =
    val retry = new RevisionRetry
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(
          RetryCounters.counting(site)(Accounts.retried(retry.onFailure))):
        buckets.getRevised(bucket, check).flatMap: (record, revision) =>
          if incarnation.exists(_ != record.creationId) then
            Future.failed(S3Error.NoSuchBucket(bucket))
          else
            incarnation = Some(record.creationId)
            attempt(record, revision, retry)

  /** Fails InvalidRequest if `changed`, which replaces `record`, is larger and the registry has no room for it */
  private def checkRoom(record: BucketRecord, changed: BucketRecord): Future[Unit] =
    if changed.serializedSize <= record.serializedSize then
      Future.unit
    else
      buckets.fitsRecord(changed).map: fits =>
        if !fits then
          throw S3Error.InvalidRequest("The policy has more rules, or longer ones, than there is room for beside the " +
            "bucket's grants")
