package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}

import scala.concurrent.{ExecutionContext, Future}

/** Finds what a write of unknown outcome made at `key` of the bucket `name`, which `record` describes */
private[objects] final class WriteRecognition(reads: VersionReads, name: String, record: BucketRecord, key: String)
                                             (using ExecutionContext):

  /** The value that `isOurs`: `current`, what a settled read of the index found there, or else one archived by now
    * under one of `ids`, by settled reads. Read after the index, they find what was archived before that read
    */
  def find(ids: Set[VersionId], isOurs: IndexValue => Boolean, current: Option[Held]): Future[Option[Held]] =
    current.filter(held => isOurs(held.value)) match
      case found @ Some(_) => Future.successful(found)
      case None => reads.lookUp(name, record, key, ids).map(_.values.find(held => isOurs(held.value)))
