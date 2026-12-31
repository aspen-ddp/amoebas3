package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry}
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.gateway.{BackgroundWork, Gateway, GatewayConfig, GatewayRunning, OtherProcess}
import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.Authorize
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction

import java.net.{BindException, InetAddress, ServerSocket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.util.Try

/** `GatewayProcess.start` on the in-memory system, as `ServeSuite` runs `serve`: a second process of a gateway is one
  * of `OtherProcess`
  */
class GatewayProcessSuite extends AmoebaS3Suite with CleanupFixtures:
  private val ServiceName = "s3-test"
  private val Name = "gw-a"
  private val Host = "127.0.0.1"
  private val Region = "us-east-1"
  private val AmzDate = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  /** What a test started, closed and stopped as it ends */
  private val processes = new ConcurrentLinkedQueue[GatewayProcess]()
  private val gateways = new ConcurrentLinkedQueue[Gateway]()
  private val sockets = new ConcurrentLinkedQueue[AutoCloseable]()

  override def subFixtureTeardown(): Unit =
    Iterator.continually(processes.poll()).takeWhile(_ != null).foreach: p =>
      p.server.foreach(s => Try(s.close()))
      gateways.add(p.gateway)
    Iterator.continually(gateways.poll()).takeWhile(_ != null).foreach(_.stop())
    Iterator.continually(sockets.poll()).takeWhile(_ != null).foreach(_.close())

  /** An `exit` that records when it was first called, with what, and how many times */
  private class Exits extends (String => Unit):
    val first = Promise[String]()
    val calls = new AtomicInteger(0)
    def apply(message: String): Unit =
      calls.incrementAndGet()
      first.trySuccess(message)

  private def options(listener: Option[ListenerOptions] = None,
                      cleanupPoll: FiniteDuration = 5.seconds): GatewayOptions =
    GatewayOptions(ServiceName, Name, listener = listener,
      gateway = _.copy(stampInterval = 300.millis, cleanupPollInterval = cleanupPoll))

  private def tracked(started: Future[GatewayProcess]): Future[GatewayProcess] =
    started.map: p =>
      processes.add(p)
      p

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def attempt(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"$what: not within $limit"))
        else client.after(50.millis).flatMap(_ => attempt())
    attempt()

  /** Sends a signed `PUT path` with `body` */
  private def put(port: Int, path: String, credentials: Credentials,
                  body: Array[Byte] = Array.emptyByteArray): Future[HttpResponse[String]] =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val host = s"$Host:$port"
    val payload = SigV4.sha256Hex(body)
    val headers = Headers("host" -> host, "x-amz-content-sha256" -> payload, "x-amz-date" -> amzDate)
    val signed = Seq("host", "x-amz-content-sha256", "x-amz-date")
    val canonical = SigV4.canonicalRequest("PUT", SigV4.canonicalUri(path).get, SigV4.canonicalQuery("").get,
      headers, signed, payload)
    val scope = SigV4.scope(date, Region, "s3")
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3"),
      SigV4.stringToSign(amzDate, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$signature"
    val request = HttpRequest.newBuilder(URI.create(s"http://$host$path"))
      .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
      .header("x-amz-content-sha256", payload)
      .header("x-amz-date", amzDate)
      .header("Authorization", authorization)
      .build()
    val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
    sockets.add(http)
    http.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  atest("without a listener a process settles and drains its queue"):
    for
      _ <- newService()
      process <- tracked(GatewayProcess.start(client, options(cleanupPoll = 200.millis), Exits()))
      _ = process.server shouldBe None
      _ = process.port shouldBe None
      _ <- process.settled
      // The trees of a bucket just made, which hold nothing, as its deletion would queue them
      buckets = process.buckets
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.get("bucket-a", new AccessCheck(Authorize.Always))
      entry = CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(
        indexRoot = record.indexRoot, uploadsRoot = record.uploadsRoot, stateObject = record.stateObject,
        settingsObject = record.settingsObject, versionsRoot = record.versionsRoot)))
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a queue entry under a fresh random key")
        process.gateway.prepareQueue(entry, System.currentTimeMillis())
      _ <- eventually("the FreeBucket entry is gone", 30.seconds)(queued(process.gateway).map(_.isEmpty))
    yield
      succeed

  atest("with a listener it serves S3"):
    for
      service <- newService()
      credentials <- new AccessKeys(service).create(Owner)
      process <- tracked(GatewayProcess.start(client,
        options(listener = Some(ListenerOptions(host = Host, port = 0))), Exits()))
      port = process.port.get
      made <- put(port, "/bucket-a", credentials)
      written <- put(port, "/bucket-a/k", credentials, "hello".getBytes)
    yield
      port should not be 0
      made.statusCode shouldBe 200
      written.statusCode shouldBe 200

  atest("a lifecycle day that is not one day is warned of"):
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
    val o = options()
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.transact.GatewayProcess", handler):
      for
        _ <- newService()
        process <- tracked(GatewayProcess.start(client,
          o.copy(gateway = o.gateway.andThen(_.copy(lifecycleDay = 2.seconds))), Exits()))
      yield
        lines.asScala.count(l => l.contains(process.gateway.id.toString) && l.contains("2 seconds")) shouldBe 1

  atest("a second process of the same name exits"):
    val firstExits = Exits()
    val exits = Exits()
    for
      _ <- newService()
      first <- tracked(GatewayProcess.start(client, options(), firstExits))
      _ <- first.liveness
      second <- tracked(GatewayProcess.start(client, options(), exits,
        config => OtherProcess.of(first.gateway, config), BackgroundWork.start, _ => ()))
      err <- second.liveness.failed
      message <- exits.first.future
    yield
      err shouldBe a[GatewayRunning]
      message should include(Name)
      exits.calls.get shouldBe 1
      firstExits.calls.get shouldBe 0
      second.settled.isCompleted shouldBe false

  atest("a port in use fails the start and stops the gateway"):
    val exits = Exits()
    val stopped = Promise[Unit]()
    val taken = new ServerSocket(0, 50, InetAddress.getByName(Host))
    sockets.add(taken)
    val startGateway = (config: GatewayConfig) =>
      Gateway.start(client, config, resume = false).map: g =>
        gateways.add(g)
        g.onStop(() => stopped.trySuccess(()))
        g
    for
      _ <- newService()
      err <- GatewayProcess.start(client,
        options(listener = Some(ListenerOptions(host = Host, port = taken.getLocalPort))), exits, startGateway,
        BackgroundWork.start, _ => fail("listening, though the port is taken")).failed
    yield
      err shouldBe a[BindException]
      stopped.isCompleted shouldBe true
      exits.calls.get shouldBe 0
