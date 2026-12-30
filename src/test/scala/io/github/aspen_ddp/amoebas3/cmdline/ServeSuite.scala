package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNames, GatewayRemoved, GatewayRunning,
  InFlightEntries, Liveness, OtherProcess, StampFixtures}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.service.NoSuchService
import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CompleteUploadRequest, CompletedPart, CreateUploadRequest,
  GetObjectRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction

import java.io.{ByteArrayOutputStream, PrintStream}
import java.net.{BindException, InetAddress, InetSocketAddress, ServerSocket, Socket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.{Base64, UUID}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{ExecutionContext, Future, Promise, blocking}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.util.{Random, Try}

/** `Serve.start` on the in-memory system. A second process serving the same gateway is a gateway of
  * `OtherProcess`; an `exit` records its calls. Timings: lower bounds as the rules give them, upper bounds with a
  * margin for a loaded machine
  */
class ServeSuite extends AmoebaS3Suite with CleanupFixtures:
  private val ServiceName = "s3-test"
  private val Name = "gw-a"
  private val Host = "127.0.0.1"
  private val Region = "us-east-1"
  private val Bucket = "bucket-a"
  /** Above the inline limit, so an object of several is staged across transactions */
  private val Segment = 4096 + 1
  private val NodeSize = 256
  private val AmzDate = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  /** What a test started, closed and stopped as it ends */
  private val servers = new ConcurrentLinkedQueue[Serving]()
  private val gateways = new ConcurrentLinkedQueue[Gateway]()
  private val sockets = new ConcurrentLinkedQueue[AutoCloseable]()

  override def subFixtureTeardown(): Unit =
    // A test may have closed a server already (a killed process), which a second close fails
    Iterator.continually(servers.poll()).takeWhile(_ != null).foreach: s =>
      Try(s.server.close())
      gateways.add(s.gateway)
    Iterator.continually(gateways.poll()).takeWhile(_ != null).foreach(_.stop())
    Iterator.continually(sockets.poll()).takeWhile(_ != null).foreach(_.close())

  /** An `exit` that records when it was first called, with what, and how many times */
  private class Exits extends (String => Unit):
    val first = Promise[(Long, String)]()
    val calls = new AtomicInteger(0)
    def apply(message: String): Unit =
      calls.incrementAndGet()
      first.trySuccess((System.nanoTime(), message))

  /** The out stream of a start, and what was printed to it */
  private class Out:
    private val bytes = new ByteArrayOutputStream()
    val stream = new PrintStream(bytes, true, UTF_8)
    def text: String = bytes.toString(UTF_8)

  /** `cleanupPoll`: how often a running drainer passes over the queue */
  private def options(interval: FiniteDuration, force: Boolean = false, port: Int = 0,
                      serviceName: String = ServiceName, cleanupPoll: FiniteDuration = 5.seconds): ServeOptions =
    ServeOptions(serviceName, Name, host = Host, port = port, force = force,
      gateway = _.copy(stampInterval = interval, cleanupPollInterval = cleanupPoll))

  /** `Serve.start`, the gateway started by `startGateway` if given (a second process's), else by `Gateway.start` */
  private def serve(o: ServeOptions,
                    exit: String => Unit = Exits(),
                    out: Out = Out(),
                    startGateway: Option[GatewayConfig => Future[Gateway]] = None): Future[Serving] =
    val started = startGateway match
      case Some(f) =>
        Serve.start(client, o, out.stream, exit, (c: GatewayConfig) => f(c).map(g => {gateways.add(g); g}))
      case None => Serve.start(client, o, out.stream, exit)
    started.map: s =>
      servers.add(s)
      s

  /** A second process's start of the gateway `running` serves */
  private def secondProcess(running: Gateway): Option[GatewayConfig => Future[Gateway]] =
    Some(config => OtherProcess.of(running, config))

  private def millisBetween(from: Long, to: Long): Long = (to - from) / 1000000

  private def sleep(millis: Long): Future[Unit] = client.after(math.max(millis, 0).millis)

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def attempt(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"$what: not within $limit"))
        else sleep(50).flatMap(_ => attempt())
    attempt()

  /** Whether something listens on `port` of the test host */
  private def listening(port: Int): Boolean =
    val s = new Socket()
    try Try(s.connect(new InetSocketAddress(Host, port), 1000)).isSuccess
    finally s.close()

  private def freePort(): Int =
    val s = new ServerSocket(0, 50, InetAddress.getByName(Host))
    try s.getLocalPort
    finally s.close()

  private def bytesOf(n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(1).nextBytes(b)
    b

  /** Sends `method path?query` signed as an SDK signs it, with `body` and `more` headers, unsigned */
  private def send(port: Int, method: String, path: String, credentials: Credentials,
                   body: Array[Byte] = Array.emptyByteArray, query: String = "",
                   more: Map[String, String] = Map.empty): Future[HttpResponse[String]] =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val host = s"$Host:$port"
    val payload = SigV4.sha256Hex(body)
    val headers = Headers("host" -> host, "x-amz-content-sha256" -> payload, "x-amz-date" -> amzDate)
    val signed = Seq("host", "x-amz-content-sha256", "x-amz-date")
    val canonical = SigV4.canonicalRequest(method, SigV4.canonicalUri(path).get, SigV4.canonicalQuery(query).get,
      headers, signed, payload)
    val scope = SigV4.scope(date, Region, "s3")
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3"),
      SigV4.stringToSign(amzDate, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$signature"
    val target = if query.isEmpty then path else s"$path?$query"
    val builder = HttpRequest.newBuilder(URI.create(s"http://$host$target"))
    more.foreach(builder.header(_, _))
    val request = builder
      .method(method,
        if body.isEmpty then HttpRequest.BodyPublishers.noBody() else HttpRequest.BodyPublishers.ofByteArray(body))
      .header("x-amz-content-sha256", payload)
      .header("x-amz-date", amzDate)
      .header("Authorization", authorization)
      .build()
    val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
    sockets.add(http)
    http.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  /** A presigned `GET path` for the host `host`, as an SDK makes one: the path and query to request */
  private def presign(host: String, path: String, credentials: Credentials): String =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val scope = SigV4.scope(date, Region, "s3")
    val parameters = Seq("X-Amz-Algorithm" -> SigV4.Algorithm,
      "X-Amz-Credential" -> s"${credentials.accessKeyId}/$scope", "X-Amz-Date" -> amzDate, "X-Amz-Expires" -> "60",
      "X-Amz-SignedHeaders" -> "host")
    val query = SigV4.canonicalQuery(parameters.map((n, v) =>
      s"$n=${SigV4.uriEncode(v.getBytes(UTF_8), encodeSlash = true)}").mkString("&")).get
    val canonical = SigV4.canonicalRequest("GET", SigV4.canonicalUri(path).get, query, Headers("host" -> host),
      Seq("host"), SigV4.UnsignedPayload)
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3"),
      SigV4.stringToSign(amzDate, scope, canonical))
    s"$path?$query&X-Amz-Signature=$signature"

  /** `GET target` with the given `Host`, which the JDK's client does not let a test set: the status and the body. The
    * socket is read off the test's execution context, which the server answers on
    */
  private def getAs(port: Int, host: String, target: String): Future[(Int, String)] =
    def get(): (Int, String) =
      val socket = new Socket(Host, port)
      try
        socket.setSoTimeout(10000)
        socket.getOutputStream.write(
          s"GET $target HTTP/1.1\r\nHost: $host\r\nConnection: close\r\n\r\n".getBytes(UTF_8))
        val response = new String(socket.getInputStream.readAllBytes(), UTF_8)
        (response.split(" ", 3)(1).toInt, response.substring(response.indexOf("\r\n\r\n") + 4))
      finally socket.close()
    Future(blocking(get()))(using ExecutionContext.global)

  /** A body serving two segments, then waiting for `gate`; `reading` completes once it waits */
  private class PausingStream(bytes: Array[Byte]) extends ByteStream:
    val reading = Promise[Unit]()
    val gate = Promise[Unit]()
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicLong(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= 2 then
        inner.read()
      else
        reading.trySuccess(())
        gate.future.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  private def putRequest(key: String, bytes: Array[Byte], body: ByteStream): PutObjectRequest =
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body,
      Future.successful(BodyDigests(bytes.length, md5, None)), Owner)

  /** How many entries of the in-flight tree of `gateway` are live (a running write's, not a tombstone) */
  private def liveEntries(gateway: Gateway): Future[Int] =
    gateway.inFlight().foldLeft(0): (n, contents) =>
      n + contents.values.count(vs => !InFlightEntries.parse(vs.value.bytes).value.isTombstone)

  atest("serve answers requests before its background work starts"):
    for
      service <- newService()
      credentials <- new AccessKeys(service).create(Owner)
      serving <- serve(options(1.second))
      port = serving.server.port
      made <- send(port, "PUT", s"/$Bucket", credentials)
      put <- send(port, "PUT", s"/$Bucket/k", credentials, "hello".getBytes(UTF_8))
      got <- send(port, "GET", s"/$Bucket/k", credentials)
      early = serving.settled.isCompleted
      _ <- serving.settled
    yield
      made.statusCode shouldBe 200
      put.statusCode shouldBe 200
      got.statusCode shouldBe 200
      got.body shouldBe "hello"
      early shouldBe false

  atest("a presigned URL by the bucket's hostname"):
    for
      service <- newService()
      credentials <- new AccessKeys(service).create(Owner)
      serving <- serve(options(1.second).copy(baseDomains = Seq("s3.test")))
      port = serving.server.port
      made <- send(port, "PUT", s"/$Bucket", credentials)
      put <- send(port, "PUT", s"/$Bucket/k", credentials, "hello".getBytes(UTF_8))
      host = s"$Bucket.s3.test:$port"
      url = presign(host, "/k", credentials)
      got <- getAs(port, host, url)
      tampered <- getAs(port, host, url.init + (if url.last == '0' then "1" else "0"))
    yield
      made.statusCode shouldBe 200
      put.statusCode shouldBe 200
      got shouldBe ((200, "hello"))
      tampered._1 shouldBe 403

  atest("the drainer and tasks start only after the settle period"):
    for
      _ <- newService()
      // A running drainer would pass within the wait below
      serving <- serve(options(1.second, cleanupPoll = 100.millis))
      g = serving.gateway
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a purge of no entry, due at once")
        g.prepareQueue(InFlightEntries.purge(g.id, UUID.randomUUID()), System.currentTimeMillis())
      _ <- sleep(500)
      before <- queued(g)
      early = serving.settled.isCompleted
      _ <- serving.settled
      _ <- eventually("the queue drained", 10.seconds)(queued(g).map(_.isEmpty))
    yield
      early shouldBe false
      before.size shouldBe 1

  atest("a bucket deletion enrolled by a slow process after this one loaded the gateway is finished"):
    val enrolled = Promise[Unit]()
    val stalled = Promise[Unit]()
    val scans = new AtomicInteger(0)
    val o = options(300.millis)
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      serving <- serve(o.copy(gateway = o.gateway.andThen(_.copy(takeOverAfter = 500.millis))))
      g = serving.gateway
      _ <- serving.settled
      // A task of this gateway's id finds this gateway, so the seam is its: the first scan is the slow process's
      _ = g.beforeScanPage = _ =>
        if scans.incrementAndGet() == 1 then
          enrolled.trySuccess(())
          stalled.future
        else
          Future.unit
      slow <- OtherProcess.of(g, g.config)
      // Never completes: the slow process does not get past its task's first step
      _ = buckets.delete(Bucket, slow, Authorize.Always)
      _ <- enrolled.future
      _ = slow.stop()
      _ <- eventually("the bucket removed", 20.seconds)(buckets.getUnchecked(Bucket).map(_.isEmpty))
    yield
      scans.get shouldBe 2

  atest("a served gateway rewrites an object uploaded in 5 MiB parts, once it has settled"):
    val part = bytesOf(5 << 20)
    val bytes = part ++ part ++ part.take(1000)
    val grace = 1.second
    val o = options(2.seconds, cleanupPoll = 100.millis)
    for
      service <- newService()
      serving <- serve(o.copy(gateway = o.gateway.andThen(_.copy(dataGracePeriod = grace))))
      g = serving.gateway
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      backend = new AspenBackend(g, buckets)
      created <- backend.createMultipartUpload(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
      sent <- bytes.grouped(part.length).toVector.zipWithIndex.foldLeft(Future.successful(Vector.empty[CompletedPart])):
        case (done, (b, i)) =>
          for
            acc <- done
            digests = BodyDigests(b.length, MessageDigest.getInstance("MD5").digest(b), None)
            p <- backend.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", created.uploadId, i + 1, b.length,
              ByteStream(b), Future.successful(digests)))
          yield acc :+ CompletedPart(p.partNumber, p.etag)
      _ <- backend.completeMultipartUpload(CompleteUploadRequest(Authorize.Always, Bucket, "k", created.uploadId, sent))
      waiting = () => g.waiting().foldLeft(0)((n, contents) => n + contents.size)
      _ <- sleep(2 * grace.toMillis + 500)
      due <- waiting()
      early = serving.settled.isCompleted
      _ <- serving.settled
      _ <- eventually("the object rewritten", 20.seconds)(waiting().map(_ == 0))
      record <- buckets.getUnchecked(Bucket).map(_.get)
      held <- buckets.indexTree(Bucket, record).get(IndexEntries.indexKey("k"))
      root = IndexEntries.rootObject(IndexEntries.parse(held.get.value.bytes).getEntry).get
      info <- RootObjects.read(client, root, client.settledReader)
      read <- backend.getObject(GetObjectRequest(Authorize.Always, Bucket, "k"))
        .flatMap(d => ByteStream.readAll(d.body, 16 << 20))
    yield
      // Waiting, though due, until the gateway settled
      early shouldBe false
      due shouldBe 1
      info.live shouldBe TreeSlot.Second
      info.uniform shouldBe true
      java.util.Arrays.equals(read, bytes) shouldBe true

  atest("a served gateway expires objects by its lifecycle day, and warns that this is not one day"):
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
    val rules = ("<LifecycleConfiguration><Rule><ID>r</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix>" +
      "</Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>").getBytes(UTF_8)
    val md5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(rules))
    val o = options(1.second)
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.cmdline.Serve", handler):
      for
        service <- newService()
        credentials <- new AccessKeys(service).create(Owner)
        serving <- serve(o.copy(gateway = o.gateway.andThen(_.copy(lifecycleDay = 2.seconds))))
        port = serving.server.port
        created <- send(port, "PUT", s"/$Bucket", credentials)
        put <- send(port, "PUT", s"/$Bucket", credentials, rules, "lifecycle", Map("Content-MD5" -> md5))
        // Else the 404 below would say nothing
        expiring <- send(port, "PUT", s"/$Bucket/tmp/k", credentials, "hello".getBytes(UTF_8))
        staying <- send(port, "PUT", s"/$Bucket/k", credentials, "hello".getBytes(UTF_8))
        _ <- eventually("the object expired", 30.seconds):
          send(port, "GET", s"/$Bucket/tmp/k", credentials).map(_.statusCode == 404)
        kept <- send(port, "GET", s"/$Bucket/k", credentials)
      yield
        List(created, put, expiring, staying).map(_.statusCode) shouldBe List.fill(4)(200)
        kept.body shouldBe "hello"
        lines.asScala.count(l => l.contains(serving.gateway.id.toString) && l.contains("2 seconds")) shouldBe 1

  atest("a write of the first process survives a forced start of the second"):
    val aExits = Exits()
    val bExits = Exits()
    val bytes = bytesOf(5 * Segment)
    val body = PausingStream(bytes)
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      a <- serve(options(300.millis), aExits)
      _ <- a.settled
      writing = new SmallTreeStore(a.gateway, buckets, Segment, NodeSize).put(putRequest("k", bytes, body))
      _ <- body.reading.future
      // B's drainer passes soon after its own start
      b <- serve(options(1.second, force = true, cleanupPoll = 100.millis), bExits,
        startGateway = secondProcess(a.gateway))
      _ <- b.liveness
      stampedAt = System.nanoTime()
      (exitedAt, _) <- aExits.first.future
      held <- liveEntries(a.gateway)
      _ = body.gate.success(())
      _ <- writing
      bSettledEarly = b.settled.isCompleted
      _ <- b.settled
      // B's drainer and sweep run now: the object stays whole
      _ <- sleep(500)
      read <- new ObjectStore(b.gateway, buckets).get(GetObjectRequest(Authorize.Always, Bucket, "k"))
        .flatMap(d => ByteStream.readAll(d.body, 16 << 20))
    yield
      millisBetween(stampedAt, exitedAt) should be <= 1000L
      held shouldBe 1
      bSettledEarly shouldBe false
      read.sameElements(bytes) shouldBe true
      aExits.calls.get shouldBe 1
      bExits.calls.get shouldBe 0

  // A's interval is one that a pause of the JVM does not outlast: A exits once no stamp committed for two, and B would
  // then find the stamp still, and take it
  atest("a non-forced start of a running gateway is refused and exits"):
    val aExits = Exits()
    val bExits = Exits()
    for
      service <- newService()
      a <- serve(options(1.second), aExits)
      _ <- a.liveness
      b <- serve(options(300.millis), bExits, startGateway = secondProcess(a.gateway))
      err <- b.liveness.failed
      (_, message) <- bExits.first.future
      before <- Liveness.read(service, a.gateway.stateObject)
      _ <- sleep(2300)
      after <- Liveness.read(service, a.gateway.stateObject)
    yield
      err shouldBe GatewayRunning(a.gateway.id)
      message should include("--force")
      message should include(Name)
      bExits.calls.get shouldBe 1
      b.settled.isCompleted shouldBe false
      aExits.calls.get shouldBe 0
      // B never stamped, so the stamp still moving is A's
      after.map(_._2) should not be before.map(_._2)

  atest("a start of a gateway removed since it was loaded exits once"):
    val exits = Exits()
    for
      _ <- newService()
      removed = (config: GatewayConfig) =>
        for
          g <- Gateway.start(client, config, resume = false)
          _ <- StampFixtures.removeId(g)
        yield
          g
      serving <- serve(options(300.millis), exits, startGateway = Some(removed))
      err <- serving.liveness.failed
      (_, message) <- exits.first.future
      _ <- sleep(300)
    yield
      err shouldBe GatewayRemoved(serving.gateway.id)
      message should include("removed")
      message should include(Name)
      exits.calls.get shouldBe 1
      serving.settled.isCompleted shouldBe false

  atest("a restart over a still stamp serves at once"):
    val exits = Exits()
    for
      service <- newService()
      credentials <- new AccessKeys(service).create(Owner)
      a <- serve(options(1.second))
      _ <- a.liveness
      // Killed: its stamp stops moving
      _ = a.server.close()
      _ = a.gateway.stop()
      t0 = System.nanoTime()
      b <- serve(options(1.second), exits)
      made <- send(b.server.port, "PUT", s"/$Bucket", credentials)
      servedBeforeStamp = !b.liveness.isCompleted
      _ <- b.liveness
      stampedAt = System.nanoTime()
      settledEarly = b.settled.isCompleted
      _ <- b.settled
    yield
      made.statusCode shouldBe 200
      servedBeforeStamp shouldBe true
      // The watch: two intervals
      millisBetween(t0, stampedAt) should be >= 2000L
      settledEarly shouldBe false
      exits.calls.get shouldBe 0
      b.gateway.id shouldBe a.gateway.id

  atest("a gateway restarted under caretaking serves, without --force, and gets its work back"):
    val exits = Exits()
    val caretakerExits = Exits()
    def withTakeOver(o: ServeOptions): ServeOptions =
      o.copy(gateway = o.gateway.andThen(_.copy(takeOverAfter = 1.second)))
    // The interval is long, so that a stall of a loaded machine does not make a process lose its stamp
    val o = withTakeOver(options(2.seconds, cleanupPoll = 100.millis))
    for
      service <- newService()
      credentials <- new AccessKeys(service).create(Owner)
      a <- serve(options(1.second))
      _ <- a.liveness
      // Killed
      _ = a.server.close()
      _ = a.gateway.stop()
      b <- serve(o.copy(gatewayName = "gw-b"), caretakerExits)
      caretaker <- b.caretaker
      _ <- eventually("the dead gateway is looked after", 30.seconds):
        Liveness.read(service, a.gateway.stateObject)
          .map(_.flatMap((stamp, _) => Liveness.caretakerOf(stamp)).contains(b.gateway.id))
      kept = caretaker.caretaken.keySet
      restarted <- serve(o, exits, startGateway = secondProcess(a.gateway))
      made <- send(restarted.server.port, "PUT", s"/$Bucket", credentials)
      _ <- restarted.liveness
      _ <- eventually("the caretaker gave it up", 30.seconds)(Future.successful(caretaker.caretaken.isEmpty))
      _ <- restarted.settled
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a purge of no entry, due at once")
        restarted.gateway.prepareQueue(InFlightEntries.purge(a.gateway.id, UUID.randomUUID()),
          System.currentTimeMillis())
      _ <- eventually("its queue drained", 30.seconds)(queued(restarted.gateway).map(_.isEmpty))
    yield
      kept shouldBe Set(a.gateway.id)
      made.statusCode shouldBe 200
      // Not taken over again meanwhile
      caretaker.caretaken shouldBe empty
      exits.calls.get shouldBe 0
      caretakerExits.calls.get shouldBe 0

  atest("a missing service fails before binding"):
    val exits = Exits()
    val out = Out()
    val port = freePort()
    for
      err <- serve(options(300.millis, port = port, serviceName = "no-such-service"), exits, out).failed
    yield
      err shouldBe NoSuchService("no-such-service")
      out.text shouldBe ""
      listening(port) shouldBe false
      exits.calls.get shouldBe 0

  atest("a port in use fails before stamping"):
    val aExits = Exits()
    val bExits = Exits()
    val out = Out()
    val taken = new ServerSocket(0, 50, InetAddress.getByName(Host))
    sockets.add(taken)
    val bStopped = Promise[Unit]()
    for
      _ <- newService()
      running <- serve(options(300.millis), aExits)
      _ <- running.liveness
      second = (config: GatewayConfig) =>
        OtherProcess.of(running.gateway, config).map: g =>
          g.onStop(() => bStopped.trySuccess(()))
          g
      err <- serve(options(300.millis, force = true, port = taken.getLocalPort), bExits, out, Some(second)).failed
      // A forced stamp would have made A exit within its interval
      _ <- sleep(700)
    yield
      err shouldBe a[BindException]
      out.text shouldBe ""
      bStopped.isCompleted shouldBe true
      bExits.calls.get shouldBe 0
      aExits.calls.get shouldBe 0

  atest("background work that fails to start exits"):
    val exits = Exits()
    val failing = (_: Gateway, _: BucketRegistry) => throw new IllegalStateException("test: no background work")
    for
      _ <- newService()
      serving <- Serve.start(client, options(200.millis), Out().stream, exits,
        config => Gateway.start(client, config, resume = false), failing).map: s =>
          servers.add(s)
          s
      err <- serving.settled.failed
      (_, message) <- exits.first.future
    yield
      err.getMessage shouldBe "test: no background work"
      message should include("background work")
      message should include("test: no background work")
      exits.calls.get shouldBe 1

  atest("the listening line names the bound port"):
    val out = Out()
    for
      _ <- newService()
      serving <- serve(options(300.millis), out = out)
    yield
      serving.server.port should not be 0
      out.text shouldBe s"listening on $Host:${serving.server.port}${System.lineSeparator}"

  atest("a start that loses the name's first registration resolves the name again"):
    val calls = new AtomicInteger(0)
    val winner = Promise[UUID]()
    // The first start finds the name registered meanwhile by another process's first start
    val racing: GatewayConfig => Future[Gateway] = config =>
      if calls.incrementAndGet() == 1 then
        val other = config.copy(gatewayId = UUID.randomUUID())
        Gateway.start(client, other, resume = false).flatMap: g =>
          g.stop()
          winner.success(g.id)
          Gateway.start(client, config, resume = false)
      else
        Gateway.start(client, config, resume = false)
    for
      service <- newService()
      serving <- serve(options(300.millis), startGateway = Some(racing))
      id <- winner.future
      registered <- GatewayNames.lookup(service, Name)
    yield
      calls.get shouldBe 2
      serving.gateway.id shouldBe id
      registered shouldBe Some(id)
