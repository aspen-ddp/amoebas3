package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.netty.NettyServer
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import io.github.aspen_ddp.asyncs3.storage.HeadBucketRequest
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.FutureConverters.*

/** AspenBackend behind the library's S3Handler and Netty server, authenticating against the service's access keys,
  * driven by SigV4-signed requests from an HTTP client
  */
class AspenBackendHttpSuite extends AmoebaS3Suite with LaggingStores:
  private val Region = "us-east-1"
  private val AmzDate = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  // LaggingStores's undecided changes need the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private var server: Option[NettyServer] = None
  private var gateway: Option[Gateway] = None
  private var http: Option[HttpClient] = None

  // Each close returns once its threads are done
  override def subFixtureTeardown(): Unit =
    server.foreach(_.close())
    server = None
    gateway.foreach(_.stop())
    gateway = None
    http.foreach(_.close())
    http = None

  /** `s` with the read deadline `deadline` */
  private def withDeadline(s: Service, deadline: FiniteDuration): Service =
    new Service(client, s.id, s.name, s.root, s.indexAllocatorId, s.dataAllocatorId, deadline)

  /** `s` with a read deadline of 1 ns: every settled read through it starts past its deadline, and fails ReadTimeout
    * at once
    */
  private def late(s: Service): Service = withDeadline(s, 1.nanosecond)

  /** A service, a gateway of it, an access key, and a server whose backend is `backendOf(gateway)` and whose
    * credential provider reads the keys through `keysThrough(service)`
    */
  private def serve(backendOf: Gateway => AspenBackend,
                    keysThrough: Service => Service = identity): Future[(Int, Credentials, Gateway)] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      credentials <- new AccessKeys(service).create()
    yield
      gateway = Some(started)
      val provider = new AspenCredentialProvider(new AccessKeys(keysThrough(service)))
      val handler = new S3Handler(S3Config(region = Region), provider, backendOf(started))(
        using executionContext)
      val listening = NettyServer.start(handler)(using executionContext)
      server = Some(listening)
      (listening.port, credentials, started)

  /** Sends `method path` signed as an SDK signs it, with an empty body */
  private def send(port: Int, method: String, path: String, credentials: Credentials): Future[HttpResponse[String]] =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val host = s"127.0.0.1:$port"
    val payload = SigV4.EmptySha256
    val headers = Headers("host" -> host, "x-amz-content-sha256" -> payload, "x-amz-date" -> amzDate)
    val signed = Seq("host", "x-amz-content-sha256", "x-amz-date")
    val canonical = SigV4.canonicalRequest(method, SigV4.canonicalUri(path).get, "", headers, signed, payload)
    val scope = SigV4.scope(date, Region, "s3")
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3"),
      SigV4.stringToSign(amzDate, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$signature"
    val request = HttpRequest.newBuilder(URI.create(s"http://$host$path"))
      .method(method, HttpRequest.BodyPublishers.noBody())
      .header("x-amz-content-sha256", payload)
      .header("x-amz-date", amzDate)
      .header("Authorization", authorization)
      .build()
    val sender = http.getOrElse:
      val created = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      http = Some(created)
      created
    sender.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  atest("a SigV4-signed CreateBucket through the Netty server succeeds with a key from AccessKeys"):
    audited: _ =>
      for
        (port, credentials, started) <- serve(new AspenBackend(_))
        created <- send(port, "PUT", "/http-bucket", credentials)
        listed <- send(port, "GET", "/", credentials)
        head <- new AspenBackend(started).headBucket(HeadBucketRequest("http-bucket"))
      yield
        withClue(created.body())(created.statusCode() shouldBe 200)
        listed.statusCode() shouldBe 200
        listed.body() should include("<Name>http-bucket</Name>")
        head.owner shouldBe credentials.accessKeyId

  atest("an unknown access key is refused InvalidAccessKeyId"):
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        refused <- send(port, "PUT", "/http-bucket", credentials.copy(accessKeyId = "AKIAUNKNOWNKEY000000"))
        listed <- send(port, "GET", "/", credentials)
      yield
        refused.statusCode() shouldBe 403
        refused.body() should include("<Code>InvalidAccessKeyId</Code>")
        listed.body() should not include "http-bucket"

  // Every settled read of this backend's metadata starts past its deadline
  atest("a settled read past its deadline answers 503"):
    def expired(gateway: Gateway): AspenBackend = new AspenBackend(gateway, new BucketRegistry(late(gateway.service)))
    audited: _ =>
      for
        (port, credentials, _) <- serve(expired)
        listed <- send(port, "GET", "/", credentials)
        head <- send(port, "HEAD", "/http-bucket", credentials)
      yield
        listed.statusCode() shouldBe 503
        listed.body() should include("<Code>ServiceUnavailable</Code>")
        head.statusCode() shouldBe 503

  // A create whose outcome no store has decided holds the registry node's locks: a settled read of the bucket waits
  // for them until its deadline passes
  atest("a settled read that waits out its deadline answers 503"):
    def slow(gateway: Gateway): AspenBackend =
      new AspenBackend(gateway, new BucketRegistry(withDeadline(gateway.service, 300.millis)))
    for
      (port, credentials, started) <- serve(slow)
      release <- undecided(new BucketRegistry(started.service).create("held", "other").map(_ => ()))
      sent = System.nanoTime()
      head <- send(port, "HEAD", "/held", credentials)
      waitedMillis = (System.nanoTime() - sent) / 1_000_000
      _ = release()
      _ <- waitForTransactionsToComplete()
      // Released, the create is decided and the same read finds the bucket
      later <- send(port, "HEAD", "/held", credentials)
    yield
      head.statusCode() shouldBe 503
      waitedMillis should be >= 300L
      later.statusCode() shouldBe 200

  atest("an object operation answers 501 NotImplemented"):
    for
      (port, credentials, _) <- serve(new AspenBackend(_))
      _ <- send(port, "PUT", "/http-bucket", credentials)
      put <- send(port, "PUT", "/http-bucket/object", credentials)
      get <- send(port, "GET", "/http-bucket/object", credentials)
    yield
      withClue(put.body())(put.statusCode() shouldBe 501)
      put.body() should include("<Code>NotImplemented</Code>")
      get.statusCode() shouldBe 501

  atest("DeleteBucket of a bucket holding an object answers 409 BucketNotEmpty; of an empty one 204"):
    val entry = Value(IndexValue().withEntry(IndexValue.ObjectEntry()).toByteArray)
    for
      (port, credentials, started) <- serve(new AspenBackend(_))
      _ <- send(port, "PUT", "/full", credentials)
      _ <- send(port, "PUT", "/empty", credentials)
      buckets = new BucketRegistry(started.service)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an insert of a key that is never deleted")
        for
          record <- buckets.prepareGuardLive("full")
          _ <- buckets.indexTree("full", record, settled = false)
            .prepareUpdates(List(TKVLInsert(Key("object".getBytes), entry)), Nil)
        yield ()
      refused <- send(port, "DELETE", "/full", credentials)
      deleted <- send(port, "DELETE", "/empty", credentials)
      listed <- send(port, "GET", "/", credentials)
    yield
      refused.statusCode() shouldBe 409
      refused.body() should include("<Code>BucketNotEmpty</Code>")
      deleted.statusCode() shouldBe 204
      listed.body() should include("<Name>full</Name>")
      listed.body() should not include "<Name>empty</Name>"

  // Authentication runs before the backend: its key lookup, on a cache miss a settled read, past its deadline
  atest("an access-key lookup past its deadline answers 503"):
    for
      (port, credentials, _) <- serve(new AspenBackend(_), keysThrough = late)
      listed <- send(port, "GET", "/", credentials)
    yield
      listed.statusCode() shouldBe 503
      listed.body() should include("<Code>ServiceUnavailable</Code>")
