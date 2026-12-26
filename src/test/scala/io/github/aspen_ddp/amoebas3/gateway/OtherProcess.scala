package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.github.benmanes.caffeine.cache.Ticker

import scala.concurrent.{ExecutionContext, Future}

/** For suites outside `gateway`: a gateway as a second process would start it */
object OtherProcess:
  /** The gateway of `running` as another process starting it with `config` would have it: over the same state object,
    * with a task executor of its own on the same executor object, unknown to `Gateway.lookup` and to this process's
    * claims (`Gateway.start` would refuse a second start in one process). Its `stop` also releases the claim of
    * `running`'s id in this process: safe as a test ends, or for a test that starts the id no more
    */
  def of(running: Gateway, config: GatewayConfig): Future[Gateway] =
    val client = running.service.client
    given ExecutionContext = client.clientContext
    for
      state <- client.read(running.stateObject)
      executorObject = KeyValueObjectPointer(state.contents(Gateway.ExecutorKey).value.bytes)
      executor <- SimpleTaskExecutor(client, running.executor.taskStateAllocator, executorObject, resume = false)
    yield
      new Gateway(running.service, config, running.stateObject, running.waitingList, executor, Ticker.systemTicker())
