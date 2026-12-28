package io.github.aspen_ddp.amoebas3.gateway

import java.util.UUID
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** A gateway's configuration.
  *
  * @param serviceName the service the gateway serves
  * @param gatewayId the gateway's identity. Two processes must never run with the same one: they would share one
  *                  cleanup queue and task executor. Gateway.start refuses a second start within a process and a
  *                  racing first registration, but cannot tell when another process runs a registered gateway
  * @param readDeadline how long each settled read of metadata waits before failing ReadTimeout
  * @param credentialCacheTtl how long a looked-up access key is cached, which bounds how long a disabled or removed
  *                           key keeps working on this gateway
  * @param dataGracePeriod how long a replaced or deleted object's data segment is kept before it is freed, so a GET
  *                        that already read the entry can still read the segment. It must be the same on every
  *                        gateway of a service: a bucket's FreeBucket uses the deleting gateway's value, while the
  *                        objects' own frees used their gateways' values. A completed multipart object that is to be
  *                        rewritten into full segments is so two of these periods after its Complete
  * @param deleteBucketWait how long a DeleteBucket request waits for the bucket's deletion before answering
  *                         ServiceUnavailable (a retry rejoins the deletion)
  * @param deletedBucketMemory how long a gateway remembers a bucket it deleted, to answer success to the retry of a
  *                            DeleteBucket it answered ServiceUnavailable
  * @param cleanupParallelism how many cleanup queue entries the gateway's drainer handles at once, over all queues
  * @param cleanupBatch how many due entries the drainer takes from each read of each cleanup queue
  * @param cleanupPollInterval how long the drainer waits, at most, between passes over the cleanup queues, and the
  *                            repacker between looks at the waiting list
  * @param inFlightSweepInterval how often the gateway's in-flight entries are swept for abandoned writes
  * @param gatewayName the gateway's name, registered (`GatewayNames`) on its first start, which resolved it to
  *                    `gatewayId`. A later start does not touch the name. None for a gateway known by id only
  * @param stampInterval how often the gateway writes its liveness stamp
  * @param repackMinSavings the least share of a completed multipart object's slots, in whole percent (0 to 100), that
  *                         a rewrite into full segments must save for the object to be rewritten (`Repacks.qualifies`).
  *                         100 turns rewriting off
  * @param repackParallelism how many objects the gateway rewrites at once
  * @param takeOverAfter how long another gateway's liveness stamp must stand still before this gateway looks after it
  *                      (`Caretaker`), at least: three of the intervals the stamp records, if that is longer. Also how
  *                      long the gateway's background work leaves a task that this process does not run before running
  *                      it: it looks every this long for such tasks, and runs one found by two looks in a row
  *                      (`BackgroundWork`)
  * @param lifecycleParallelism how many lifecycle runs, each of one bucket, the gateway has under way at most when it
  *                             begins another; 0: it begins none. Runs resumed after a restart count
  * @param lifecycleDay how long a day of a lifecycle rule lasts: shorter than one day only for tests. The same on
  *                     every gateway of a service
  */
final case class GatewayConfig(serviceName: String,
                               gatewayId: UUID,
                               readDeadline: FiniteDuration = 10.seconds,
                               credentialCacheTtl: FiniteDuration = 10.seconds,
                               dataGracePeriod: FiniteDuration = 15.minutes,
                               deleteBucketWait: FiniteDuration = 30.seconds,
                               deletedBucketMemory: FiniteDuration = 5.minutes,
                               cleanupParallelism: Int = 16,
                               cleanupBatch: Int = 64,
                               cleanupPollInterval: FiniteDuration = 5.seconds,
                               inFlightSweepInterval: FiniteDuration = 1.minute,
                               gatewayName: Option[String] = None,
                               stampInterval: FiniteDuration = 5.seconds,
                               repackMinSavings: Int = 10,
                               repackParallelism: Int = 2,
                               takeOverAfter: FiniteDuration = 1.minute,
                               lifecycleParallelism: Int = 2,
                               lifecycleDay: FiniteDuration = 1.day)

/** The limits of lifecycle runs (`LifecycleTask`) and of their claims (`LifecycleScheduler`), which only tests change.
  *
  * @param page how many entries of a bucket a run passes over between two saves of its position
  * @param saveEvery how long after a save the position is saved again, though the page is not done
  * @param maxLag a run pauses while the gateway's cleanup is further behind than this (`Gateway.cleanupLag`)
  * @param giveUpAfter how long a run whose reads keep failing goes on trying; and how long one that cannot write that
  *                    it is over counts as one of the gateway's
  * @param claimWithin how long the scheduler waits for a claim before it goes on to the next bucket
  */
final case class LifecycleLimits(page: Int = 1000,
                                 saveEvery: FiniteDuration = 30.seconds,
                                 maxLag: FiniteDuration = 1.minute,
                                 giveUpAfter: FiniteDuration = 10.minutes,
                                 claimWithin: FiniteDuration = 1.minute)
