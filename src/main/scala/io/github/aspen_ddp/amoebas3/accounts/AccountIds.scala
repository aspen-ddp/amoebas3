package io.github.aspen_ddp.amoebas3.accounts

import com.google.protobuf.ByteString
import io.github.aspen_ddp.asyncs3.auth.AccountId

/** Account ids as records hold them: their 32 bytes */
object AccountIds:
  private val Length = 32

  /** What a damaged account id reads as: 32 zero bytes. It is nobody's id, and must never give rights: no caller may
    * authenticate as it, and code that compares an owner with a caller must refuse it even if the two are equal
    */
  val Unknown: AccountId = AccountId(new Array[Byte](Length))

  def encode(id: AccountId): ByteString = ByteString.copyFrom(id.bytes)

  /** Whether `bytes` are the id of an account: 32 bytes, and not `Unknown`'s */
  def isKnown(bytes: ByteString): Boolean = bytes.size == Length && bytes != encode(Unknown)

  /** The id in `bytes`. Anything but 32 bytes is `Unknown`, and logged as an error naming `what` they are */
  def decode(bytes: ByteString, what: => String): AccountId =
    if bytes.size == Length then
      AccountId(bytes.toByteArray)
    else
      scribe.error(s"The account id of $what is damaged: it has ${bytes.size} bytes, not $Length")
      Unknown
