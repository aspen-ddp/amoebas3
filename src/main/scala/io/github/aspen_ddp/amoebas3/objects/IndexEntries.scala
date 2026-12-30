package io.github.aspen_ddp.amoebas3.objects

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.{AclRecords, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, Checksum as PbChecksum, CleanupEntry, IndexValue, Metadata,
  ObjectVersion, Tag}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, Completion, ObjectAcl, ObjectInfo, ObjectLock,
  ObjectMetadata, ObjectTags, UploadInfo}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import scalapb.UnknownFieldSet

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.{HexFormat, UUID}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try
import scala.util.control.NonFatal

/** The format of the values in a bucket's object index, and its conversions to what S3 reports. What they say of
  * versions is `Versions`'s
  */
object IndexEntries:
  /** Objects of 0 to this many bytes are stored in their index entry */
  val InlineLimit = 4096

  /** The largest segment a bucket's data objects are cut to, however large its allocator allows */
  val MaxSegmentSize: Int = 8 * 1024 * 1024

  /** How long a tombstone stays before it is purged: longer than the replay window of the transaction that wrote it */
  val TombstonePurgeDelay: FiniteDuration = 60.seconds

  /** A key's place in the index tree: its UTF-8 bytes */
  def indexKey(key: String): Key = Key(key.getBytes(UTF_8))

  def objectEntry(key: String, size: Long, digests: BodyDigests, owner: AccountId, metadata: ObjectMetadata,
                  acl: ObjectAcl, tags: ObjectTags, writeId: UUID, lastModifiedMillis: Long,
                  data: IndexValue.ObjectEntry.Data): IndexValue.ObjectEntry =
    val checksum = digests.checksum.map: (alg, digest) =>
      PbChecksum(alg.name, ByteString.copyFrom(digest), composite = false)
    IndexValue.ObjectEntry(
      size = size,
      md5 = ByteString.copyFrom(digests.md5),
      checksum = checksum,
      metadata = Some(toProto(metadata)),
      lastModifiedMillis = lastModifiedMillis,
      owner = AccountIds.encode(owner),
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      data = data,
      acl = AclRecords.encode(acl.canned),
      bucketOwnerFullControl = acl.bucketOwnerFullControl,
      tags = tagsToProto(tags))

  /** The entry of the object the completion `c` of `upload` makes: `md5` is the MD5 of the parts' MD5s (the digits of
    * `c.etag` before its `-`) and `data` its content (as `objectEntry`'s). Without a root object, which would name a
    * part table, the object has one part, whose checksum the entry holds
    */
  def multipartEntry(key: String, c: Completion, upload: UploadInfo, writeId: UUID, millis: Long,
                     data: IndexValue.ObjectEntry.Data): IndexValue.ObjectEntry =
    val md5 = HexFormat.of().parseHex(c.etag.takeWhile(_ != '-'))
    val partChecksum =
      if data.isRootObject then None
      else c.parts.headOption.flatMap(_.checksum)
    IndexValue.ObjectEntry(
      size = c.size,
      md5 = ByteString.copyFrom(md5),
      checksum = c.checksum.map(checksumToProto),
      metadata = Some(toProto(upload.metadata)),
      lastModifiedMillis = millis,
      owner = AccountIds.encode(upload.owner),
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      data = data,
      partsCount = c.parts.size,
      partChecksum = partChecksum.map(checksumToProto),
      acl = AclRecords.encode(upload.acl.canned),
      bucketOwnerFullControl = upload.acl.bucketOwnerFullControl,
      tags = tagsToProto(upload.tags))

  /** The entry of a copy of the object `source` describes, whose content is `data`: its size, ETag, checksums and parts
    * count are the source's, its metadata `metadata` and its tags `tags` or, with `None`, the source's, as stored. Its
    * ACL is `acl`, never the source's: a copy of a public object would otherwise be public unasked. Nor has it the
    * source's version, which is one of the source's key: it has none yet. Nor its lock, nor any field that is not
    * known, as one of them may be the lock's (`EntryLocks.mayHideOne`)
    */
  def copyEntry(source: IndexValue.ObjectEntry, owner: AccountId, metadata: Option[ObjectMetadata], acl: ObjectAcl,
                tags: Option[ObjectTags], writeId: UUID, millis: Long, data: IndexValue.ObjectEntry.Data)
      : IndexValue.ObjectEntry =
    EntryLocks.set(source, ObjectLock.None).copy(
      checksum = source.checksum.map(_.discardUnknownFields),
      partChecksum = source.partChecksum.map(_.discardUnknownFields),
      metadata = metadata.orElse(source.metadata.map(fromProto)).map(toProto),
      lastModifiedMillis = millis,
      owner = AccountIds.encode(owner),
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      data = data,
      acl = AclRecords.encode(acl.canned),
      bucketOwnerFullControl = acl.bucketOwnerFullControl,
      tags = tags.fold(source.tags.map(_.discardUnknownFields))(tagsToProto),
      version = None,
      unreadable = None,
      unknownFields = UnknownFieldSet.empty)

  /** The checksum of the one part of a multipart object without a root object, if the part has one */
  def partChecksum(entry: IndexValue.ObjectEntry): Option[Checksum] = entry.partChecksum.map(fromProto)

  /** What S3 reports of `entry`, stored under `key`. A malformed owner is shown as `AccountIds.Unknown`, and an ACL
    * that is not known as private; tags are taken as stored, whatever the rules for new ones, and a lock as
    * `EntryLocks.of` reads it
    */
  def info(key: String, entry: IndexValue.ObjectEntry): ObjectInfo =
    val hex = entry.md5.toByteArray.map(b => f"${b & 0xFF}%02x").mkString
    ObjectInfo(
      key = key,
      size = entry.size,
      etag = if entry.partsCount > 0 then s"$hex-${entry.partsCount}" else hex,
      partsCount = if entry.partsCount > 0 then Some(entry.partsCount) else None,
      lastModified = Instant.ofEpochMilli(entry.lastModifiedMillis),
      owner = AccountIds.decode(entry.owner, s"object $key's owner"),
      metadata = entry.metadata.fold(ObjectMetadata())(fromProto),
      checksum = entry.checksum.map(fromProto),
      acl = ObjectAcl(AclRecords.decode(entry.acl, s"object $key"), entry.bucketOwnerFullControl),
      tags = tagsFromProto(entry.tags),
      lock = EntryLocks.of(entry))

  /** `info` with the version id, as clients see it: None in a bucket whose versioning was never set. `record` is the
    * bucket's. An entry that says which version it is was written since versioning was set, though `record` was read
    * before
    */
  def info(key: String, entry: IndexValue.ObjectEntry, record: BucketRecord): ObjectInfo =
    val shown = Option.unless(entry.version.isEmpty && BucketVersioning.of(record).isVersioningNever):
      Versions.shownId(IndexValue().withEntry(entry))
    info(key, entry).copy(versionId = shown)

  def tombstone(deleteId: UUID, millis: Long): IndexValue =
    IndexValue(IndexValue.Value.Tombstone(
      IndexValue.Tombstone(millis, ByteString.copyFrom(uuid2byte(deleteId)))))

  /** The value stored in the index. Anything that does not parse, or sets no case, is `IllegalStateException`: a
    * damaged or newer value is never "absent". So is an unreadable version that is current again (`unreadable`)
    */
  def parse(bytes: Array[Byte]): IndexValue =
    val value =
      try IndexValue.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("An index value does not parse", e)
    if value.value.isEmpty then
      throw new IllegalStateException("An index value has no case set")
    // Though more be damaged since: every object has a data case
    if value.value.entry.exists(entry => entry.unreadable.isDefined && entry.data.isEmpty) then
      throw new IllegalStateException("The version that an index value is of was damaged before it became current")
    value

  /** The version `version`, of whose value nothing is known but its `bytes`, which do not parse. An archived version
    * has its id in its tree key, and must not lose it when it becomes current
    */
  def unreadable(version: ObjectVersion, bytes: ByteString): IndexValue =
    IndexValue().withEntry(IndexValue.ObjectEntry(version = Some(version), unreadable = Some(bytes)))

  /** What `unreadable` made `value` of, as the trees hold it. None for one with anything more or less, which then is
    * what else it says: an object, though `unreadable` be set in it, or damaged itself
    */
  def unreadableOf(value: IndexValue): Option[(ObjectVersion, ByteString)] =
    for
      entry <- value.value.entry
      version <- entry.version
      bytes <- entry.unreadable
      if value == unreadable(version, bytes) && version.unknownFields.serializedSize == 0
      if version.nullVersion.isEmpty || version.nullVersion.size == VersionId.Bytes
    yield
      (version, bytes)

  /** What a damaged index value counts as where a write replaces it, a delete removes it or a listing meets it: a
    * private empty object of no known time. Its ETag is one no content has, its write id one no request has
    */
  private val Damaged: IndexValue =
    val zeros = ByteString.copyFrom(new Array[Byte](16))
    IndexValue().withEntry(IndexValue.ObjectEntry(md5 = zeros, writeId = zeros,
      owner = AccountIds.encode(AccountIds.Unknown), data = IndexValue.ObjectEntry.Data.Inline(ByteString.EMPTY)))

  /** `parse` for what goes by all an entry says of the object at `key`: an object entry holding a part that cannot be
    * read (its data, write id, checksum or version) fails too, and so does such a delete marker
    */
  private[amoebas3] def parseSound(key: String, bytes: Array[Byte]): IndexValue =
    val value = parse(bytes)
    value.value.entry.foreach: entry =>
      info(key, entry)
      segment(entry)
      rootObject(entry)
      if entry.data.isEmpty then
        throw new IllegalStateException("An object entry has no data case set")
    if !value.value.isTombstone then
      try
        Versions.writeId(value)
        Versions.nullVersion(value)
      catch case NonFatal(err) =>
        throw new IllegalStateException("The write id or the null version of an index value is damaged", err)
    value

  /** `parse` for what must not be stopped by a damaged value: the writes and deletes that replace the one at `key`, and
    * listings, so that a client can always find it, delete it and so empty its bucket. A value `parseSound` refuses is
    * logged and counts as `Damaged`, with its version if that is known (`unreadable`). What it named is then not known,
    * so replacing it leaks its data. Reads of the object use `parse`
    */
  def parseOrDamaged(key: String, bytes: Array[Byte]): IndexValue =
    try parseSound(key, bytes)
    catch case NonFatal(err) =>
      scribe.error(s"The index entry of $key is damaged and counts as an empty object. Deleting or overwriting it " +
        s"leaks any data it named: $err")
      unreadableIn(bytes).fold(Damaged)((version, _) => Versions.withVersion(Damaged, version))

  /** What `unreadable` was given, if it made the value stored as `bytes` */
  def unreadableIn(bytes: Array[Byte]): Option[(ObjectVersion, ByteString)] =
    Try(IndexValue.parseFrom(bytes)).toOption.flatMap(unreadableOf)

  /** Whether `value` is what `parseOrDamaged` gives for a damaged value: nothing it says is then what was stored, but
    * for its version if it has one
    */
  def isDamaged(value: IndexValue): Boolean =
    value.value.entry.exists(entry => IndexValue().withEntry(entry.clearVersion) == Damaged)

  def writeId(entry: IndexValue.ObjectEntry): UUID = byte2uuid(entry.writeId.toByteArray)

  /** The segment holding the content, if it is not inline */
  def segment(entry: IndexValue.ObjectEntry): Option[DataObjectPointer] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Segment(bytes) => Some(DataObjectPointer(bytes.toByteArray))
      case _ => None

  /** The root object keeping the tree of segments that holds the content, if it is segmented */
  def rootObject(entry: IndexValue.ObjectEntry): Option[KeyValueObjectPointer] =
    entry.data match
      case IndexValue.ObjectEntry.Data.RootObject(bytes) => Some(KeyValueObjectPointer(bytes.toByteArray))
      case _ => None

  /** The cleanups that free `entry`'s data once nothing refers to it: FreeData for a segment, FreeObject for a root
    * object (whatever it names goes with it), none for inline content
    */
  def dataCleanup(entry: IndexValue.ObjectEntry): List[CleanupEntry] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Segment(bytes) =>
        List(CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(Seq(bytes)))))
      case IndexValue.ObjectEntry.Data.RootObject(bytes) =>
        List(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(bytes))))
      case _ => Nil

  private[amoebas3] def metadataToProto(m: ObjectMetadata): Metadata = toProto(m)

  private[amoebas3] def metadataFromProto(m: Metadata): ObjectMetadata = fromProto(m)

  private[amoebas3] def tagsToProto(tags: ObjectTags): Seq[Tag] =
    tags.entries.map((key, value) => Tag(key = key, value = value))

  private[amoebas3] def tagsFromProto(tags: Seq[Tag]): ObjectTags =
    ObjectTags.stored(tags.map(tag => tag.key -> tag.value))

  private def toProto(m: ObjectMetadata): Metadata =
    Metadata(
      contentType = m.contentType,
      contentEncoding = m.contentEncoding,
      contentDisposition = m.contentDisposition,
      contentLanguage = m.contentLanguage,
      cacheControl = m.cacheControl,
      expires = m.expires,
      user = m.user.map((n, v) => Metadata.UserMeta(n, v)))

  private def fromProto(m: Metadata): ObjectMetadata =
    ObjectMetadata(
      contentType = m.contentType,
      contentEncoding = m.contentEncoding,
      contentDisposition = m.contentDisposition,
      contentLanguage = m.contentLanguage,
      cacheControl = m.cacheControl,
      expires = m.expires,
      user = m.user.map(u => u.name -> u.value).toVector)

  private[amoebas3] def checksumFromProto(c: PbChecksum): Checksum = fromProto(c)

  /** `c` as stored: its digest as bytes, `composite` for a checksum of parts' checksums */
  private[amoebas3] def checksumToProto(c: Checksum): PbChecksum =
    val digest = c.algorithm.parse(c.base64).getOrElse:
      throw new IllegalArgumentException(s"Not a base64 digest: ${c.base64}")
    PbChecksum(c.algorithm.name, ByteString.copyFrom(digest), c.checksumType == ChecksumType.Composite)

  private def fromProto(c: PbChecksum): Checksum =
    val alg = ChecksumAlgorithm.values.find(_.name == c.algorithm).getOrElse:
      throw new IllegalStateException(s"An index entry has the unknown checksum algorithm ${c.algorithm}")
    Checksum(alg, alg.encode(c.digest.toByteArray),
      if c.composite then ChecksumType.Composite else ChecksumType.FullObject)
