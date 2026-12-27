package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

/** The settings of a bucket, each under its key of the bucket's settings object (`Buckets.settingsObject`).
  * CreateBucket writes every setting's key, and an empty value means not set: a change can then require just that key's
  * revision, which pins it and leaves the other settings alone, where the insert of a missing key would need the
  * object's
  */
private[amoebas3] enum BucketSetting(val key: Key):
  /** The value is a CorsSettings */
  case Cors extends BucketSetting(Key(1))

  /** The value is the text of the bucket's policy, in UTF-8. What it gives everyone is in the bucket's record */
  case Policy extends BucketSetting(Key(2))

private[amoebas3] object BucketSetting:
  /** What a new bucket's settings object holds: every setting, not set */
  val initialContent: Map[Key, Value] = values.map(_.key -> Value(Array.emptyByteArray)).toMap
