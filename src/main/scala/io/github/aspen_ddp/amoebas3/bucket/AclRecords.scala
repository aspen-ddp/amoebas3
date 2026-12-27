package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, ObjectOwnership}

/** ACLs and Object Ownership settings as records hold them. A stored value that is not known never reads as public: it
  * is a private ACL, or the ownership that turns ACLs off, and is logged as an error naming `what` it is. Nor does an
  * absent one, which is not logged
  */
private[amoebas3] object AclRecords:

  def encode(acl: CannedAcl): codec.CannedAcl = acl match
    case CannedAcl.Private => codec.CannedAcl.ACL_PRIVATE
    case CannedAcl.PublicRead => codec.CannedAcl.ACL_PUBLIC_READ
    case CannedAcl.AuthenticatedRead => codec.CannedAcl.ACL_AUTHENTICATED_READ

  def decode(acl: codec.CannedAcl, what: => String): CannedAcl = acl match
    case codec.CannedAcl.ACL_PRIVATE => CannedAcl.Private
    case codec.CannedAcl.ACL_PUBLIC_READ => CannedAcl.PublicRead
    case codec.CannedAcl.ACL_AUTHENTICATED_READ => CannedAcl.AuthenticatedRead
    case codec.CannedAcl.Unrecognized(value) =>
      scribe.error(s"The ACL of $what is damaged, and taken as private: $value is none")
      CannedAcl.Private

  /** `None`: the setting was removed */
  def encode(ownership: Option[ObjectOwnership]): codec.ObjectOwnership = ownership match
    case None => codec.ObjectOwnership.OWNERSHIP_REMOVED
    case Some(ObjectOwnership.BucketOwnerEnforced) => codec.ObjectOwnership.BUCKET_OWNER_ENFORCED
    case Some(ObjectOwnership.BucketOwnerPreferred) => codec.ObjectOwnership.BUCKET_OWNER_PREFERRED
    case Some(ObjectOwnership.ObjectWriter) => codec.ObjectOwnership.OBJECT_WRITER

  /** `None`: the setting was removed */
  def decode(ownership: codec.ObjectOwnership, what: => String): Option[ObjectOwnership] = ownership match
    case codec.ObjectOwnership.OWNERSHIP_REMOVED => None
    case codec.ObjectOwnership.OWNERSHIP_ABSENT | codec.ObjectOwnership.BUCKET_OWNER_ENFORCED =>
      Some(ObjectOwnership.BucketOwnerEnforced)
    case codec.ObjectOwnership.BUCKET_OWNER_PREFERRED => Some(ObjectOwnership.BucketOwnerPreferred)
    case codec.ObjectOwnership.OBJECT_WRITER => Some(ObjectOwnership.ObjectWriter)
    case codec.ObjectOwnership.Unrecognized(value) =>
      scribe.error(s"The Object Ownership of $what is damaged, and taken as BucketOwnerEnforced: $value is none")
      Some(ObjectOwnership.BucketOwnerEnforced)
