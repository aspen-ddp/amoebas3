package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.asyncs3.netty.NettyServer
import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import io.github.aspen_ddp.asyncs3.testkit.BucketConformance
import io.github.aspen_ddp.aspen.IntegrationTestSuite
import org.scalatest.funsuite.AsyncFunSuite

/** Every library this project builds on resolves and runs: testkit and core by running the bucket conformance tests
  * against the in-memory backend, netty and Aspen's fixtures by name. A stale or missing publishLocal fails here
  */
class DependenciesSuite extends AsyncFunSuite with BucketConformance:
  protected val backend = InMemoryBackend()

  test("netty adapter, Aspen fixtures and this project's own classes are on the test classpath"):
    assert(classOf[NettyServer] != null)
    assert(classOf[IntegrationTestSuite] != null)
    assert(classOf[service.Service] != null)
