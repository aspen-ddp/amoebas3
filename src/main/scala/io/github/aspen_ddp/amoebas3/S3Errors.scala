package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.amoebas3.gateway.{GatewayNotStarted, GatewayRemoved}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.ReadTimeout

object S3Errors:
  /** The S3 error a failure of an operation is answered with. S3Errors stand; a settled read past its deadline, a
    * deletion task whose gateway is not started in this process (it stays enrolled), or a DeleteBucket sent to a
    * gateway that was removed, is ServiceUnavailable, which clients retry; a write into a bucket tree whose bucket
    * went away meanwhile is OperationAborted (the write paths answer it after re-reading the bucket's record,
    * `BucketRegistry.whyGone`: this is the fallback). The errors of service, account, access-key and gateway
    * administration never come from a request: one that does is an InternalError, as is anything else
    */
  def toS3Error(err: Throwable): S3Error = err match
    case e: S3Error => e
    case _: ReadTimeout => S3Error.ServiceUnavailable()
    case _: GatewayNotStarted => S3Error.ServiceUnavailable()
    case _: GatewayRemoved => S3Error.ServiceUnavailable()
    case _: HostEntryGone => S3Error.OperationAborted()
    // ServiceNameTaken, NoSuchService, NoSuchAccount, AccessKeyExists, NoSuchAccessKey and GatewayStateMismatch
    // among them
    case _ => S3Error.InternalError()
