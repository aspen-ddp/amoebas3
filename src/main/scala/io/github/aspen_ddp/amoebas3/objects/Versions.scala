package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, ObjectVersion}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.VersionIds
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

import java.util.UUID

/** What the value of a version, an object or a delete marker, says of its place among the versions of its key: the
  * current one's in the index, or an archived one's in the versions tree. A value without a version, as every one
  * written while the bucket's versioning was never set, is the null version. A tombstone is no version: refused with
  * IllegalArgumentException
  */
object Versions:

  /** The version of `value`; one without is the null version, its ordinal its time and its random number 0 */
  private def versionOf(value: IndexValue): ObjectVersion = value.value match
    case IndexValue.Value.Entry(entry) => entry.version.getOrElse(unversioned(entry.lastModifiedMillis))
    case IndexValue.Value.Marker(marker) => marker.version.getOrElse(unversioned(marker.createdMillis))
    case _ => noVersion()

  private def unversioned(millis: Long): ObjectVersion = ObjectVersion(ordinal = millis, isNull = true)

  private def noVersion(): Nothing =
    throw new IllegalArgumentException("Neither an object nor a delete marker")

  /** Whether `value` says which version it is, as every one written since the bucket's versioning was set does */
  def hasVersion(value: IndexValue): Boolean = messageOf(value).isDefined

  /** What `value` says of its version. None if it was written while versioning was never set */
  def messageOf(value: IndexValue): Option[ObjectVersion] = value.value match
    case IndexValue.Value.Entry(entry) => entry.version
    case IndexValue.Value.Marker(marker) => marker.version
    case _ => noVersion()

  def idOf(value: IndexValue): VersionId =
    val version = versionOf(value)
    VersionId(version.ordinal, version.random)

  def isNull(value: IndexValue): Boolean = versionOf(value).isNull

  /** The version id as clients see it */
  def shownId(value: IndexValue): String =
    if isNull(value) then
      VersionIds.Null
    else
      idOf(value).render

  /** Where the archived null version is that the current version `value` names, if there is one */
  def nullVersion(value: IndexValue): Option[VersionId] =
    val named = versionOf(value).nullVersion
    Option.when(!named.isEmpty)(VersionId.of(named.toByteArray))

  /** The random number of the last promotion that the current version `value` knows of, 0 if there was none */
  def lastPromotion(value: IndexValue): Long = versionOf(value).lastPromotion

  /** When the archived version `value` stopped being current, in milliseconds since the epoch: 0 if it does not say */
  def noncurrentMillis(value: IndexValue): Long = versionOf(value).noncurrentMillis

  /** The id of the request that wrote `value` */
  def writeId(value: IndexValue): UUID = value.value match
    case IndexValue.Value.Entry(entry) => IndexEntries.writeId(entry)
    case IndexValue.Value.Marker(marker) => byte2uuid(marker.writeId.toByteArray)
    case _ => noVersion()

  /** A delete marker without a version yet. `owner` is the bucket's, whoever deletes */
  def marker(owner: AccountId, writeId: UUID, millis: Long): IndexValue =
    IndexValue().withMarker(IndexValue.DeleteMarker(owner = AccountIds.encode(owner), createdMillis = millis,
      writeId = ByteString.copyFrom(uuid2byte(writeId))))

  /** `value` as the version `version`. It keeps fields that are not known: they may be all that is left of its lock */
  def withVersion(value: IndexValue, version: ObjectVersion): IndexValue = value.value match
    case IndexValue.Value.Entry(entry) => value.withEntry(entry.withVersion(version))
    case IndexValue.Value.Marker(marker) => value.withMarker(marker.withVersion(version))
    case _ => noVersion()

  /** `value`, which has no version yet or another's, as the index holds it as its key's new version `id` */
  def current(value: IndexValue, id: VersionId, isNull: Boolean, nullVersion: Option[VersionId], lastPromotion: Long)
      : IndexValue =
    withVersion(value, ObjectVersion(ordinal = id.ordinal, random = id.random, isNull = isNull,
      nullVersion = encode(nullVersion), lastPromotion = lastPromotion))

  /** `value`, the current version, once its key has no archived null version any more */
  def withoutNullVersion(value: IndexValue): IndexValue =
    withVersion(value, versionOf(value).copy(nullVersion = ByteString.EMPTY))

  /** `value`, the current version, as the versions tree holds it: not current since `at` */
  def archived(value: IndexValue, at: Long): IndexValue =
    withVersion(value, versionOf(value).copy(nullVersion = ByteString.EMPTY, lastPromotion = 0, noncurrentMillis = at))

  /** `value`, an archived version, as the index holds it once it is current again. `nullVersion` is the archived null
    * version, if there is one besides it, and `promotion` a new random number
    */
  def promoted(value: IndexValue, nullVersion: Option[VersionId], promotion: Long): IndexValue =
    withVersion(value, versionOf(value).copy(nullVersion = encode(nullVersion), lastPromotion = promotion,
      noncurrentMillis = 0))

  /** `value`, a version, current or archived, as the index would hold it with the fields a current version may lack at
    * their full length: as large as it can get by becoming current again
    */
  def atFullLength(value: IndexValue): IndexValue =
    withVersion(value, versionOf(value).copy(nullVersion = encode(Some(VersionId(-1, -1))), lastPromotion = -1,
      noncurrentMillis = 0))

  private def encode(nullVersion: Option[VersionId]): ByteString =
    nullVersion.fold(ByteString.EMPTY)(id => ByteString.copyFrom(id.bytes))
