package io.github.aspen_ddp.amoebas3.repack

/** The rewriting of multipart objects whose parts left partly filled segments into full ones */
private[amoebas3] object Repacks:

  /** Whether an object of parts of `partSizes` bytes, each cut into segments of its own of at most `segmentSize`, is
    * worth rewriting into full segments: whether that saves at least one of the slots its segments take, and at least
    * `minSavings` percent of them. Never at 100, as an object that takes a slot always needs one
    */
  def qualifies(partSizes: Seq[Long], segmentSize: Int, minSavings: Int): Boolean =
    def slots(bytes: Long): Long = (bytes + segmentSize - 1) / segmentSize
    val used = partSizes.map(slots).sum
    val needed = slots(partSizes.sum)
    used > needed && (used - needed) * 100 >= minSavings * used
