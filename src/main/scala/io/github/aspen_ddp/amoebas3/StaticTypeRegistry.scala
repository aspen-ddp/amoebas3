package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.bucket.BucketDeletionTask
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleTask
import io.github.aspen_ddp.amoebas3.tree.EntryRootManager
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory

/** Every type amoebas3 persists under a type UUID, which Aspen hosts and amoebas3's clients must both be able to
  * decode: hosts run the finalization actions of amoebas3's trees, which rebuild their root managers by type. Gateways
  * run the durable tasks; hosts load their types with the rest and never run them
  */
object StaticTypeRegistry:
  val factories: List[RegisteredTypeFactory] = List(EntryRootManager, BucketDeletionTask, LifecycleTask)
