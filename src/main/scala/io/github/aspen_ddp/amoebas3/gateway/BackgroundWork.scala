package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.CleanupDrainer
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.amoebas3.repack.Repacker

/** The one start of a gateway's background work, for a gateway this process serves and for one it looks after */
object BackgroundWork:
  /** Starts the background work of `gateway`, started with `resume` false: resumes the tasks its executor object
    * listed when the executor was opened, and from then on looks every `takeOverAfter` for tasks enrolled there that
    * this process does not run, as a process that was slow may enroll a bucket deletion after that open (every task
    * type amoebas3 enrolls allows two processes to run one task); then starts its cleanup drainer, whose loop runs the
    * in-flight sweep, and its repacker. All of it stops with the gateway, also if that is stopped while this runs; but
    * do not call this for a gateway already stopped.
    * Another process running the gateway could be harmed by this: call it only once this process has held the
    * gateway's stamp for the settle period (`Liveness`), and once only
    */
  def start(gateway: Gateway, buckets: BucketRegistry): Unit =
    gateway.executor.resumeTasks()
    gateway.executor.takeOverTasksEvery(gateway.config.takeOverAfter)
    CleanupDrainer.start(gateway, buckets)
    Repacker.start(gateway, new ObjectStore(gateway, buckets))
    // A stop that ran before the look for tasks was scheduled left it running
    gateway.onStop(() => gateway.executor.shutdown())
