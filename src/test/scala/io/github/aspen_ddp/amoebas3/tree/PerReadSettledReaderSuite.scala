package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.aspen.client.ReadTimeout

import scala.concurrent.duration.*

class PerReadSettledReaderSuite extends AmoebaS3Suite:

  atest("each read gets its own deadline, where a settled reader's deadline is shared by all its reads"):
    for
      service <- newService()
      shared = client.settledReaderBy(300.millis.fromNow)
      perRead = new PerReadSettledReader(client, 300.millis)
      _ <- client.after(400.millis)
      read <- perRead.read(service.root)
      expired <- shared.read(service.root).failed
    yield
      read.pointer shouldBe service.root
      expired shouldBe a[ReadTimeout]
