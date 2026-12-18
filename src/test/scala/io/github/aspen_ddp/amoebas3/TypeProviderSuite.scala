package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.bucket.BucketDeletionTask
import io.github.aspen_ddp.amoebas3.tree.EntryRootManager
import io.github.aspen_ddp.aspen.client.AspenTypeProvider
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.{ServiceLoader, UUID}
import scala.jdk.CollectionConverters.*

/** Hosts started with `aspen host --load-jars` find amoebas3's types through ServiceLoader */
class TypeProviderSuite extends AnyFunSuite with Matchers:

  test("ServiceLoader finds AmoebaS3TypeProvider and it lists EntryRootManager with its fixed UUID"):
    val providers = ServiceLoader.load(classOf[AspenTypeProvider]).asScala.toList
    val ours = providers.collect { case p: AmoebaS3TypeProvider => p }
    ours should have size 1
    val factories = ours.head.factories
    factories should contain (EntryRootManager)
    EntryRootManager.typeUUID shouldBe UUID.fromString("f4c3164c-0e9a-418a-835c-3139992c14e9")
    factories.map(_.typeUUID).distinct should have size factories.size

  test("StaticTypeRegistry lists BucketDeletionTask with its fixed UUID"):
    StaticTypeRegistry.factories should contain (BucketDeletionTask)
    BucketDeletionTask.typeUUID shouldBe UUID.fromString("bda18159-2b84-4901-9934-c2d3fea930f3")
