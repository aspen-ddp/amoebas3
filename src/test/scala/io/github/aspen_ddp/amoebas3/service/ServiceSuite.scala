package io.github.aspen_ddp.amoebas3.service

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.aspen.common.objects.{Delete, Key, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList

import java.util.UUID
import scala.concurrent.Future

class ServiceSuite extends AmoebaS3Suite:

  private def entries(tree: TieredKeyValueList): Future[Int] =
    tree.foldLeft(0)((n, contents) => n + contents.size)

  atest("create then load by name finds the same root and trees"):
    for
      created <- newService()
      loaded <- Service.load(client, "s3-test")
      counts <- Future.sequence(ServiceTree.values.toList.map(t => entries(loaded.tree(t))))
      pool <- client.getStoragePool(radicle.poolId)
    yield
      loaded.id shouldBe created.id
      loaded.name shouldBe "s3-test"
      loaded.root shouldBe created.root
      loaded.indexAllocatorId shouldBe created.indexAllocatorId
      loaded.dataAllocatorId shouldBe created.dataAllocatorId
      loaded.indexAllocatorId.uuid shouldBe pool.poolId.uuid
      // The accounts `newService` makes, two entries each
      counts shouldBe List(0, 0, 0, 4)

  atest("a second create of the name fails ServiceNameTaken"):
    for
      _ <- newService()
      err <- recoverToExceptionIf[ServiceNameTaken](newService())
    yield
      err.name shouldBe "s3-test"

  atest("load of an unknown name fails NoSuchService"):
    for
      _ <- newService()
      err <- recoverToExceptionIf[NoSuchService](Service.load(client, "elsewhere"))
    yield
      err.name shouldBe "elsewhere"

  atest("load of a service made before one of its trees was added fails with a message that says so"):
    audited: _ =>
      for
        created <- newService()
        root <- client.read(created.root)
        key = ServiceTree.Accounts.key
        _ <- client.transact: tx =>
          tx.update(created.root, None, None, List(KeyValueUpdate.KeyRevision(key, root.contents(key).revision)),
            List(Delete(key)))
          Future.unit
        err <- Service.load(client, "s3-test").failed
      yield
        err shouldBe ServiceOutdated("s3-test")
        err.getMessage should (include("s3-test") and include("service-create"))

  atest("create is pinned"):
    audited: audit =>
      newService().map(_ => audit.built should not be empty)

  atest("a retry recognises only the name registered to its own id"):
    for
      created <- newService()
      own <- Service.recognisedCreate(client, "s3-test", created.id)
      other <- Service.recognisedCreate(client, "s3-test", UUID.randomUUID())
      unknown <- Service.recognisedCreate(client, "elsewhere", created.id)
    yield
      (own, other, unknown) shouldBe (true, false, false)

  atest("a tree written through the write path reads back settled from a loaded service"):
    for
      created <- newService()
      _ <- audited: _ =>
        client.transact: tx =>
          created.tree(ServiceTree.Buckets, settled = false).set(Key("b1"), Value(Array[Byte](1)))(using tx)
      loaded <- Service.load(client, "s3-test")
      found <- loaded.tree(ServiceTree.Buckets).get(Key("b1"))
      others <- entries(loaded.tree(ServiceTree.AccessKeys))
    yield
      found.map(_.value.bytes.toList) shouldBe Some(List[Byte](1))
      others shouldBe 0
