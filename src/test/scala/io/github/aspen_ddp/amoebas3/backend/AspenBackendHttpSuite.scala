package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore}
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.netty.NettyServer
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CorsConfiguration, CorsRule, HeadBucketRequest,
  PutBucketCorsRequest}
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import com.google.protobuf.ByteString

import java.net.{URI, URLEncoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.security.MessageDigest
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.{Base64, UUID}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.jdk.OptionConverters.*

/** AspenBackend behind the library's S3Handler and Netty server, authenticating against the service's access keys,
  * driven by SigV4-signed requests from an HTTP client
  */
class AspenBackendHttpSuite extends AmoebaS3Suite with LaggingStores:
  private val Region = "us-east-1"
  private val AmzDate = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  // LaggingStores's undecided changes need the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private var servers: List[NettyServer] = Nil
  private var gateways: List[Gateway] = Nil
  private var http: Option[HttpClient] = None

  // Each close returns once its threads are done
  override def subFixtureTeardown(): Unit =
    servers.foreach(_.close())
    servers = Nil
    gateways.foreach(_.stop())
    gateways = Nil
    http.foreach(_.close())
    http = None

  /** `s` with a read deadline of 1 ns: every settled read through it starts past its deadline, and fails ReadTimeout
    * at once
    */
  private def late(s: Service): Service = withReadDeadline(s, 1.nanosecond)

  /** A service, a gateway of it, an access key, and a server whose backend is `backendOf(gateway)` and whose
    * credential provider reads the keys through `keysThrough(service)`
    */
  private def serve(backendOf: Gateway => AspenBackend,
                    keysThrough: Service => Service = identity): Future[(Int, Credentials, Gateway)] =
    for
      service <- newService()
      (port, started) <- listen(service, backendOf, keysThrough)
      credentials <- new AccessKeys(service).create(Owner)
    yield
      (port, credentials, started)

  /** A gateway of `service`, and the port of its server, both as `serve`'s */
  private def listen(service: Service, backendOf: Gateway => AspenBackend,
                     keysThrough: Service => Service = identity): Future[(Int, Gateway)] =
    for started <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
    yield
      gateways = started :: gateways
      val provider = new AspenCredentialProvider(new AccessKeys(keysThrough(service)))
      val handler = new S3Handler(S3Config(region = Region), provider, backendOf(started))(
        using executionContext)
      val listening = NettyServer.start(handler)(using executionContext)
      servers = listening :: servers
      (listening.port, started)

  /** Sends `method path` signed as an SDK signs it, with `body` (empty by default) */
  /** `query` is the raw query string, already URL-encoded, without its `?` */
  private def send(port: Int, method: String, path: String, credentials: Credentials,
                   body: Array[Byte] = Array.emptyByteArray, query: String = ""): Future[HttpResponse[String]] =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val host = s"127.0.0.1:$port"
    val payload = MessageDigest.getInstance("SHA-256").digest(body).map(b => f"${b & 0xFF}%02x").mkString
    val headers = Headers("host" -> host, "x-amz-content-sha256" -> payload, "x-amz-date" -> amzDate)
    val signed = Seq("host", "x-amz-content-sha256", "x-amz-date")
    val canonical = SigV4.canonicalRequest(method, SigV4.canonicalUri(path).get, SigV4.canonicalQuery(query).get,
      headers, signed, payload)
    val scope = SigV4.scope(date, Region, "s3")
    val signature = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3"),
      SigV4.stringToSign(amzDate, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$signature"
    val request = HttpRequest.newBuilder(URI.create(s"http://$host$path${if query.isEmpty then "" else "?" + query}"))
      .method(method,
        if body.isEmpty then HttpRequest.BodyPublishers.noBody() else HttpRequest.BodyPublishers.ofByteArray(body))
      .header("x-amz-content-sha256", payload)
      .header("x-amz-date", amzDate)
      .header("Authorization", authorization)
      .build()
    val sender = http.getOrElse:
      val created = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      http = Some(created)
      created
    sender.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  private val Chunk = 64 * 1024

  /** `method path` signed as an SDK signs it, `extra` headers signed with it. With `chunked`, the body is `Some` bytes
    * sent as aws-chunked with every chunk signed (STREAMING-AWS4-HMAC-SHA256-PAYLOAD), else the plain signed body.
    * `query` is the raw query string, already URL-encoded, without its `?`
    */
  private def sendBytes(port: Int, method: String, path: String, credentials: Credentials,
                        body: Option[Array[Byte]] = None, chunked: Boolean = false,
                        extra: Seq[(String, String)] = Nil, query: String = ""): Future[HttpResponse[Array[Byte]]] =
    val amzDate = AmzDate.format(Instant.now())
    val date = amzDate.take(8)
    val host = s"127.0.0.1:$port"
    val payload =
      if chunked then "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
      else SigV4.sha256Hex(body.getOrElse(Array.emptyByteArray))
    val chunkedHeaders =
      if chunked then
        Seq("content-encoding" -> "aws-chunked", "x-amz-decoded-content-length" -> body.get.length.toString)
      else
        Nil
    val all = Seq("host" -> host, "x-amz-content-sha256" -> payload, "x-amz-date" -> amzDate) ++ chunkedHeaders ++ extra
    val headers = Headers(all*)
    val signed = all.map(_._1).sorted
    val canonical = SigV4.canonicalRequest(method, SigV4.canonicalUri(path).get, SigV4.canonicalQuery(query).get,
      headers, signed, payload)
    val scope = SigV4.scope(date, Region, "s3")
    val signingKey = SigV4.signingKey(credentials.secretAccessKey, date, Region, "s3")
    val seed = SigV4.signature(signingKey, SigV4.stringToSign(amzDate, scope, canonical))
    val authorization = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$seed"
    val sent =
      if chunked then
        val out = new java.io.ByteArrayOutputStream()
        var previous = seed
        def chunk(bytes: Array[Byte]): Unit =
          previous = SigV4.signature(signingKey,
            SigV4.chunkStringToSign(amzDate, scope, previous, SigV4.sha256Hex(bytes)))
          out.write(s"${bytes.length.toHexString};chunk-signature=$previous\r\n".getBytes(UTF_8))
          if bytes.nonEmpty then
            out.write(bytes)
            out.write("\r\n".getBytes(UTF_8))
        body.get.grouped(Chunk).foreach(chunk)
        chunk(Array.emptyByteArray)
        out.write("\r\n".getBytes(UTF_8))
        Some(out.toByteArray)
      else
        body
    val target = s"http://$host$path${if query.isEmpty then "" else "?" + query}"
    val builder = HttpRequest.newBuilder(URI.create(target))
      .method(method, sent.filter(_.nonEmpty).fold(HttpRequest.BodyPublishers.noBody())(
        HttpRequest.BodyPublishers.ofByteArray))
      .header("Authorization", authorization)
    all.filterNot(_._1 == "host").foreach((name, value) => builder.header(name, value))
    val sender = http.getOrElse:
      val created = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      http = Some(created)
      created
    sender.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofByteArray()).asScala

  atest("a SigV4-signed CreateBucket through the Netty server succeeds with a key from AccessKeys"):
    audited: _ =>
      for
        (port, credentials, started) <- serve(new AspenBackend(_))
        created <- send(port, "PUT", "/http-bucket", credentials)
        listed <- send(port, "GET", "/", credentials)
        head <- new AspenBackend(started).headBucket(HeadBucketRequest(Authorize.Always, "http-bucket"))
      yield
        withClue(created.body())(created.statusCode() shouldBe 200)
        listed.statusCode() shouldBe 200
        listed.body() should include("<Name>http-bucket</Name>")
        head.owner shouldBe Owner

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
      new AspenBackend(gateway, new BucketRegistry(withReadDeadline(gateway.service, 300.millis)))
    for
      (port, credentials, started) <- serve(slow)
      release <- undecided(new BucketRegistry(started.service).create("held", Owner).map(_ => ()))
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

  atest("CopyObject and UploadPartCopy over SigV4: the copy, a part of it, a source gone, and no such upload"):
    audited: _ =>
      val source = Seq("x-amz-copy-source" -> "/http-bucket/source")
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/http-bucket", credentials)
        _ <- send(port, "PUT", "/http-bucket/source", credentials, "content".getBytes(UTF_8))
        copy <- sendBytes(port, "PUT", "/http-bucket/copy", credentials, extra = source)
        _ <- send(port, "DELETE", "/http-bucket/source", credentials)
        read <- sendBytes(port, "GET", "/http-bucket/copy", credentials)
        gone <- sendBytes(port, "PUT", "/http-bucket/other", credentials, extra = source)
        created <- send(port, "POST", "/http-bucket/parts", credentials, query = "uploads")
        id = "<UploadId>(.*)</UploadId>".r.findFirstMatchIn(created.body()).map(_.group(1))
          .getOrElse(fail(created.body()))
        part <- sendBytes(port, "PUT", "/http-bucket/parts", credentials, query = s"partNumber=1&uploadId=$id",
          extra = Seq("x-amz-copy-source" -> "/http-bucket/copy", "x-amz-copy-source-range" -> "bytes=0-2"))
        noUpload <- sendBytes(port, "PUT", "/http-bucket/parts", credentials, query = "partNumber=1&uploadId=u",
          extra = source)
      yield
        val body = new String(copy.body(), UTF_8)
        withClue(body)(copy.statusCode() shouldBe 200)
        body should include("<CopyObjectResult")
        new String(read.body(), UTF_8) shouldBe "content"
        gone.statusCode() shouldBe 404
        new String(gone.body(), UTF_8) should include("<Code>NoSuchKey</Code>")
        val copied = new String(part.body(), UTF_8)
        withClue(copied)(part.statusCode() shouldBe 200)
        copied should include("<CopyPartResult")
        copied should include(MessageDigest.getInstance("MD5").digest("con".getBytes(UTF_8))
          .map(b => f"${b & 0xFF}%02x").mkString)
        noUpload.statusCode() shouldBe 404
        new String(noUpload.body(), UTF_8) should include("<Code>NoSuchUpload</Code>")

  atest("ListObjectsV2 and V1 with a delimiter over SigV4"):
    audited: _ =>
      val token = "<NextContinuationToken>(.*)</NextContinuationToken>".r
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/listed", credentials)
        _ <- Seq("a", "d/1", "d/2", "z").foldLeft(Future.unit): (prev, key) =>
          prev.flatMap(_ => send(port, "PUT", s"/listed/$key", credentials, key.getBytes(UTF_8)).map(_ => ()))
        first <- send(port, "GET", "/listed", credentials, query = "list-type=2&delimiter=%2F&max-keys=2")
        next = token.findFirstMatchIn(first.body()).map(_.group(1)).getOrElse(fail(first.body()))
        second <- send(port, "GET", "/listed", credentials,
          query = s"list-type=2&delimiter=%2F&continuation-token=${URLEncoder.encode(next, UTF_8)}")
        v1 <- send(port, "GET", "/listed", credentials, query = "delimiter=%2F&marker=d%2F")
      yield
        withClue(first.body()):
          first.statusCode() shouldBe 200
          first.body() should include("<Key>a</Key>")
          first.body() should include("<Prefix>d/</Prefix>")
          first.body() should include("<IsTruncated>true</IsTruncated>")
          first.body() should not include "<Key>z</Key>"
        withClue(second.body()):
          second.statusCode() shouldBe 200
          second.body() should include("<Key>z</Key>")
          second.body() should not include "<Key>a</Key>"
          second.body() should include("<IsTruncated>false</IsTruncated>")
        withClue(v1.body()):
          v1.statusCode() shouldBe 200
          v1.body() should include("<Key>z</Key>")
          v1.body() should not include "<Key>a</Key>"
          v1.body() should not include "<Prefix>d/</Prefix>"

  atest("PUT, GET and DELETE of an object over SigV4"):
    audited: _ =>
      val content = "hello, small object"
      val md5 = MessageDigest.getInstance("MD5").digest(content.getBytes(UTF_8)).map(b => f"${b & 0xFF}%02x").mkString
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/objects", credentials)
        put <- send(port, "PUT", "/objects/some/key", credentials, content.getBytes(UTF_8))
        got <- send(port, "GET", "/objects/some/key", credentials)
        deleted <- send(port, "DELETE", "/objects/some/key", credentials)
        gone <- send(port, "GET", "/objects/some/key", credentials)
      yield
        withClue(put.body())(put.statusCode() shouldBe 200)
        put.headers().firstValue("ETag").orElse("") shouldBe s"\"$md5\""
        got.statusCode() shouldBe 200
        got.body() shouldBe content
        deleted.statusCode() shouldBe 204
        gone.statusCode() shouldBe 404
        gone.body() should include("<Code>NoSuchKey</Code>")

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
          record <- buckets.prepareGuardLive("full", new AccessCheck(Authorize.Always))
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

  // Real 8 MiB segments: the object is 2 segments + 1 byte, sent in 64 KiB signed chunks
  atest("a PUT of 2 segments + 1 byte with an aws-chunked signed body, and ranged GETs across its boundaries"):
    audited: _ =>
      val segment = 8 * 1024 * 1024
      val bytes = new Array[Byte](2 * segment + 1)
      new scala.util.Random(11).nextBytes(bytes)
      val md5 = MessageDigest.getInstance("MD5").digest(bytes).map(b => f"${b & 0xFF}%02x").mkString
      def ranged(port: Int, credentials: Credentials, from: Int, to: Int) =
        sendBytes(port, "GET", "/large/key", credentials, extra = Seq("range" -> s"bytes=$from-$to"))
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/large", credentials)
        put <- sendBytes(port, "PUT", "/large/key", credentials, Some(bytes), chunked = true)
        head <- sendBytes(port, "HEAD", "/large/key", credentials)
        first <- ranged(port, credentials, segment - 8, segment + 7)
        second <- ranged(port, credentials, 2 * segment - 8, 2 * segment)
        sixteen <- ranged(port, credentials, 8388600, 8388615)
        whole <- sendBytes(port, "GET", "/large/key", credentials)
      yield
        withClue(new String(put.body(), UTF_8))(put.statusCode() shouldBe 200)
        put.headers().firstValue("ETag").orElse("") shouldBe s"\"$md5\""
        head.headers().firstValue("Content-Length").orElse("") shouldBe bytes.length.toString
        first.statusCode() shouldBe 206
        first.body().toSeq shouldBe bytes.slice(segment - 8, segment + 8).toSeq
        second.statusCode() shouldBe 206
        second.body().toSeq shouldBe bytes.slice(2 * segment - 8, 2 * segment + 1).toSeq
        sixteen.statusCode() shouldBe 206
        sixteen.body().toSeq shouldBe bytes.slice(8388600, 8388616).toSeq
        whole.statusCode() shouldBe 200
        whole.body().toSeq shouldBe bytes.toSeq

  // Real 8 MiB segments: each part is its own segment, so a range across a part boundary crosses segments
  atest("a multipart upload of two 5 MiB aws-chunked parts and a 1 MiB part, then a ranged GET across a part " +
    "boundary and GET partNumber=2"):
    audited: _ =>
      val mib = 1024 * 1024
      val random = new scala.util.Random(13)
      val parts = Seq(5 * mib, 5 * mib, mib).map: size =>
        val bytes = new Array[Byte](size)
        random.nextBytes(bytes)
        bytes
      val whole = parts.reduce(_ ++ _)
      def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)
      def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString
      val multipartHex = s"${hex(md5(parts.map(md5).reduce(_ ++ _)))}-3"
      val multipartEtag = s"\"$multipartHex\""
      val uploadIdIn = "<UploadId>(.*)</UploadId>".r
      def text(response: HttpResponse[Array[Byte]]): String = new String(response.body(), UTF_8)
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/multi", credentials)
        created <- sendBytes(port, "POST", "/multi/key", credentials, query = "uploads")
        uploadId = uploadIdIn.findFirstMatchIn(text(created)).map(_.group(1)).getOrElse(fail(text(created)))
        uploaded <- parts.zipWithIndex.foldLeft(Future.successful(Vector.empty[HttpResponse[Array[Byte]]])):
          case (prev, (bytes, i)) =>
            prev.flatMap: done =>
              sendBytes(port, "PUT", "/multi/key", credentials, Some(bytes), chunked = true,
                query = s"partNumber=${i + 1}&uploadId=$uploadId").map(done :+ _)
        etags = uploaded.map(_.headers().firstValue("ETag").orElse(""))
        completion = etags.zipWithIndex.map((etag, i) =>
          s"<Part><PartNumber>${i + 1}</PartNumber><ETag>$etag</ETag></Part>").mkString(
          "<CompleteMultipartUpload>", "", "</CompleteMultipartUpload>")
        completed <- sendBytes(port, "POST", "/multi/key", credentials, Some(completion.getBytes(UTF_8)),
          query = s"uploadId=$uploadId")
        head <- sendBytes(port, "HEAD", "/multi/key", credentials)
        across <- sendBytes(port, "GET", "/multi/key", credentials,
          extra = Seq("range" -> s"bytes=${5 * mib - 8}-${5 * mib + 7}"))
        second <- sendBytes(port, "GET", "/multi/key", credentials, query = "partNumber=2")
        got <- sendBytes(port, "GET", "/multi/key", credentials)
      yield
        withClue(text(created))(created.statusCode() shouldBe 200)
        uploaded.foreach(response => withClue(text(response))(response.statusCode() shouldBe 200))
        etags shouldBe parts.map(bytes => s"\"${hex(md5(bytes))}\"")
        withClue(text(completed)):
          completed.statusCode() shouldBe 200
          text(completed) should include(multipartHex)
        head.headers().firstValue("ETag").orElse("") shouldBe multipartEtag
        head.headers().firstValue("Content-Length").orElse("") shouldBe whole.length.toString
        across.statusCode() shouldBe 206
        across.body().toSeq shouldBe whole.slice(5 * mib - 8, 5 * mib + 8).toSeq
        withClue(text(second))(second.statusCode() shouldBe 206)
        second.headers().firstValue("x-amz-mp-parts-count").orElse("") shouldBe "3"
        second.headers().firstValue("Content-Range").orElse("") shouldBe
          s"bytes ${5 * mib}-${10 * mib - 1}/${whole.length}"
        second.body().toSeq shouldBe parts(1).toSeq
        got.statusCode() shouldBe 200
        got.body().toSeq shouldBe whole.toSeq

  // CORS

  private val Page = "https://page.example"
  private val AllowOrigin = "Access-Control-Allow-Origin"

  private def rules(origins: String*): Array[Byte] =
    val listed = origins.map(origin => s"<AllowedOrigin>$origin</AllowedOrigin>").mkString
    s"<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod>$listed</CORSRule></CORSConfiguration>"
      .getBytes(UTF_8)

  /** A browser's question whether a page of `Page` may GET `path` */
  private def preflight(port: Int, path: String): Future[HttpResponse[String]] =
    val request = HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
      .header("Origin", Page)
      .header("Access-Control-Request-Method", "GET")
      .build()
    // A test sends a signed request first, which makes the client
    http.get.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  private def allowedOrigin(response: HttpResponse[?]): Option[String] =
    val value = response.headers().firstValue(AllowOrigin)
    Option.when(value.isPresent)(value.get)

  /** The settled reads that a backend's requests make of bucket records, of settings objects, of object indexes and
    * of root objects
    */
  private class Reads:
    val records = new AtomicInteger
    val settings = new AtomicInteger
    val indexes = new AtomicInteger
    val roots = new AtomicInteger

    def backend(gateway: Gateway): AspenBackend =
      val buckets = new BucketRegistry(gateway.service):
        override private[amoebas3] def recordRead(name: String): Unit = records.incrementAndGet()
        override def indexTree(name: String, record: BucketRecord, settled: Boolean,
                               deadlinePerRead: Boolean): TieredKeyValueList =
          if settled then indexes.incrementAndGet()
          super.indexTree(name, record, settled, deadlinePerRead)
      val counted = new BucketSettings(gateway.service, buckets):
        override private[amoebas3] def settingsRead(bucket: String): Unit = settings.incrementAndGet()
      val objects = new ObjectStore(gateway, buckets):
        override private[amoebas3] def rootOf(entry: IndexValue.ObjectEntry) =
          if IndexEntries.rootObject(entry).isDefined then roots.incrementAndGet()
          super.rootOf(entry)
      new AspenBackend(gateway, buckets, objects, counted)

    /** What `f` answers, and the reads it made of records and of settings */
    def of[T](f: => Future[T]): Future[(T, (Int, Int))] =
      records.set(0)
      settings.set(0)
      f.map(_ -> (records.get, settings.get))

    /** What `f` answers, and all the settled reads it made */
    def allOf[T](f: => Future[T]): Future[(T, Int)] =
      indexes.set(0)
      roots.set(0)
      of(f).map:
        case (answer, (ofRecords, ofSettings)) => (answer, ofRecords + ofSettings + indexes.get + roots.get)

  /** `/shared/key`, in a bucket whose rules allow `Page`, and the reads made by a GET of it with the headers `extra` */
  private def readsOfGet(extra: (String, String)*): Future[(HttpResponse[Array[Byte]], (Int, Int))] =
    val reads = new Reads
    for
      (port, credentials, _) <- serve(reads.backend)
      _ <- send(port, "PUT", "/shared", credentials)
      put <- send(port, "PUT", "/shared", credentials, rules(Page), query = "cors")
      _ = withClue(put.body())(put.statusCode() shouldBe 200)
      _ <- send(port, "PUT", "/shared/key", credentials, "content".getBytes(UTF_8))
      (got, counts) <- reads.of(sendBytes(port, "GET", "/shared/key", credentials, extra = extra))
    yield
      new String(got.body(), UTF_8) shouldBe "content"
      (got, counts)

  atest("a request without an Origin reads no more than before"):
    audited: _ =>
      for (got, counts) <- readsOfGet()
      yield
        counts shouldBe (1, 0)
        allowedOrigin(got) shouldBe None

  atest("one with an Origin reads two more"):
    audited: _ =>
      for (got, counts) <- readsOfGet("origin" -> Page)
      yield
        counts shouldBe (2, 1)
        allowedOrigin(got) shouldBe Some(Page)

  atest("a change counts at once"):
    audited: _ =>
      def rounds(port: Int, credentials: Credentials, left: Int, seen: Vector[(Int, Int, Int, Int)])
          : Future[Vector[(Int, Int, Int, Int)]] =
        if left == 0 then
          Future.successful(seen)
        else
          for
            put <- send(port, "PUT", "/shared", credentials, rules(Page), query = "cors")
            allowed <- preflight(port, "/shared/key")
            deleted <- send(port, "DELETE", "/shared", credentials, query = "cors")
            refused <- preflight(port, "/shared/key")
            all <- rounds(port, credentials, left - 1,
              seen :+ (put.statusCode(), allowed.statusCode(), deleted.statusCode(), refused.statusCode()))
          yield all
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- send(port, "PUT", "/shared", credentials)
        seen <- rounds(port, credentials, 20, Vector.empty)
      yield
        seen shouldBe Vector.fill(20)((200, 200, 204, 403))

  // A change whose outcome no store has decided holds the setting's lock: the lookup of the rules waits for it until
  // its deadline passes, which costs the request its CORS headers and nothing else
  atest("a lookup of rules that waits out its deadline leaves out the headers, and fails a preflight"):
    def slow(gateway: Gateway): AspenBackend =
      new AspenBackend(gateway, new BucketRegistry(withReadDeadline(gateway.service, 300.millis)),
        new ObjectStore(gateway, new BucketRegistry(gateway.service)),
        new BucketSettings(withReadDeadline(gateway.service, 300.millis), new BucketRegistry(gateway.service)))
    val configuration = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector(Page))))
    for
      (port, credentials, started) <- serve(slow)
      _ <- send(port, "PUT", "/shared", credentials)
      _ <- send(port, "PUT", "/shared/key", credentials, "content".getBytes(UTF_8))
      _ <- waitForTransactionsToComplete()
      release <- undecided(new AspenBackend(started)
        .putBucketCors(PutBucketCorsRequest(Authorize.Always, "shared", configuration)))
      got <- sendBytes(port, "GET", "/shared/key", credentials, extra = Seq("origin" -> Page))
      asked <- preflight(port, "/shared/key")
      _ = release()
      _ <- waitForTransactionsToComplete()
      later <- sendBytes(port, "GET", "/shared/key", credentials, extra = Seq("origin" -> Page))
    yield
      got.statusCode() shouldBe 200
      new String(got.body(), UTF_8) shouldBe "content"
      allowedOrigin(got) shouldBe None
      asked.statusCode() shouldBe 503
      allowedOrigin(later) shouldBe Some(Page)

  // Public access

  private val PublicPolicy: Array[Byte] =
    """{"Statement": [{"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject",
      |  "Resource": "arn:aws:s3:::public/open/*"}]}""".stripMargin.getBytes(UTF_8)

  /** Sends `method path` without a signature */
  private def unsigned(port: Int, method: String, path: String,
                       body: Array[Byte] = Array.emptyByteArray): Future[HttpResponse[String]] =
    val request = HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .method(method,
        if body.isEmpty then HttpRequest.BodyPublishers.noBody() else HttpRequest.BodyPublishers.ofByteArray(body))
      .build()
    // A test sends a signed request first, which makes the client
    http.get.sendAsync(request, HttpResponse.BodyHandlers.ofString()).asScala

  private def putPolicy(port: Int, credentials: Credentials): Future[HttpResponse[String]] =
    send(port, "PUT", "/public", credentials, PublicPolicy, query = "policy")

  /** The bucket `public`, not blocked, holding `open/key` and `closed/key` */
  private def createPublic(port: Int, credentials: Credentials): Future[Unit] =
    for
      _ <- send(port, "PUT", "/public", credentials)
      lifted <- send(port, "DELETE", "/public", credentials, query = "publicAccessBlock")
      _ <- send(port, "PUT", "/public/open/key", credentials, "content".getBytes(UTF_8))
      _ <- send(port, "PUT", "/public/closed/key", credentials, "content".getBytes(UTF_8))
    yield
      withClue(lifted.body())(lifted.statusCode() shouldBe 204)
      ()

  atest("an unsigned GET reads no more than a signed one"):
    val reads = new Reads
    audited: _ =>
      for
        (port, credentials, _) <- serve(reads.backend)
        _ <- createPublic(port, credentials)
        put <- putPolicy(port, credentials)
        (signed, bySigned) <- reads.of(send(port, "GET", "/public/open/key", credentials))
        (got, byGot) <- reads.of(unsigned(port, "GET", "/public/open/key"))
        (refused, byRefused) <- reads.of(unsigned(port, "GET", "/public/closed/key"))
        (written, byWritten) <- reads.of(unsigned(port, "PUT", "/public/open/key", "other".getBytes(UTF_8)))
        text <- send(port, "GET", "/public", credentials, query = "policy")
      yield
        withClue(put.body())(put.statusCode() shouldBe 204)
        signed.statusCode() shouldBe 200
        bySigned shouldBe (1, 0)
        (got.statusCode(), got.body()) shouldBe (200, "content")
        byGot shouldBe (1, 0)
        refused.statusCode() shouldBe 403
        byRefused shouldBe (1, 0)
        written.statusCode() shouldBe 403
        byWritten shouldBe (0, 0)
        text.body() shouldBe new String(PublicPolicy, UTF_8)

  atest("a change counts at once on another gateway"):
    audited: _ =>
      def rounds(port: Int, other: Int, credentials: Credentials, left: Int, seen: Vector[(Int, Int, Int, Int)])
          : Future[Vector[(Int, Int, Int, Int)]] =
        if left == 0 then
          Future.successful(seen)
        else
          for
            put <- putPolicy(port, credentials)
            allowed <- unsigned(other, "GET", "/public/open/key")
            deleted <- send(port, "DELETE", "/public", credentials, query = "policy")
            refused <- unsigned(other, "GET", "/public/open/key")
            all <- rounds(port, other, credentials, left - 1,
              seen :+ (put.statusCode(), allowed.statusCode(), deleted.statusCode(), refused.statusCode()))
          yield all
      for
        (port, credentials, started) <- serve(new AspenBackend(_))
        (other, _) <- listen(started.service, new AspenBackend(_))
        _ <- createPublic(port, credentials)
        seen <- rounds(port, other, credentials, 20, Vector.empty)
      yield
        seen shouldBe Vector.fill(20)((204, 200, 204, 403))

  // Tags

  atest("HEAD and GET of a tagged object make as many settled reads as of an untagged one, and show the count"):
    val reads = new Reads
    def count(response: HttpResponse[?]): Option[String] =
      Option(response.headers().firstValue("x-amz-tagging-count").orElse(null))
    audited: _ =>
      for
        (port, credentials, _) <- serve(reads.backend)
        _ <- expect(200, port, credentials, "PUT", "/tagged")
        _ <- expect(200, port, credentials, "PUT", "/tagged/plain", body = "content")
        _ <- expect(200, port, credentials, "PUT", "/tagged/key", body = "content",
          extra = Seq("x-amz-tagging" -> "b=2&a=1"))
        (plainHead, byPlainHead) <- reads.allOf(send(port, "HEAD", "/tagged/plain", credentials))
        (plainGet, byPlainGet) <- reads.allOf(send(port, "GET", "/tagged/plain", credentials))
        (head, byHead) <- reads.allOf(send(port, "HEAD", "/tagged/key", credentials))
        (get, byGet) <- reads.allOf(send(port, "GET", "/tagged/key", credentials))
        (tags, byTags) <- reads.allOf(send(port, "GET", "/tagged/key", credentials, query = "tagging"))
      yield
        List(plainHead, plainGet, head, get, tags).map(_.statusCode()) shouldBe List.fill(5)(200)
        List(plainHead, plainGet, head, get).map(count) shouldBe List(None, None, Some("2"), Some("2"))
        tags.body() should include("<Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value>2</Value></Tag>")
        List(byPlainHead, byPlainGet, byHead, byGet, byTags) shouldBe List.fill(5)(2)

  atest("an object whose headers are too large together is InvalidRequest, and is not stored"):
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- expect(200, port, credentials, "PUT", "/room")
        refused <- sendBytes(port, "PUT", "/room/key", credentials, Some(new Array[Byte](4096)),
          extra = Seq("content-disposition" -> "d" * 13000))
        absent <- send(port, "HEAD", "/room/key", credentials)
      yield
        val body = new String(refused.body(), UTF_8)
        withClue(body)(refused.statusCode() shouldBe 400)
        body should include("<Code>InvalidRequest</Code>")
        body should include("key, headers, metadata, tags and small content are too large together")
        absent.statusCode() shouldBe 404

  // Attributes

  atest("GetObjectAttributes reads as a HEAD does, and with ObjectParts the root object too"):
    val reads = new Reads
    val uploadIdIn = "<UploadId>(.*)</UploadId>".r
    audited: _ =>
      def attributes(port: Int, credentials: Credentials, wanted: String) =
        reads.allOf(sendBytes(port, "GET", "/attributes/key", credentials, query = "attributes",
          extra = Seq("x-amz-object-attributes" -> wanted)))
      for
        (port, credentials, _) <- serve(reads.backend)
        _ <- expect(200, port, credentials, "PUT", "/attributes")
        created <- send(port, "POST", "/attributes/key", credentials, query = "uploads")
        uploadId = uploadIdIn.findFirstMatchIn(created.body()).map(_.group(1)).getOrElse(fail(created.body()))
        parts <- Seq(5 << 20, 100).zipWithIndex.foldLeft(Future.successful(Vector.empty[String])):
          case (done, (size, i)) =>
            for
              etags <- done
              sent <- send(port, "PUT", "/attributes/key", credentials, new Array[Byte](size),
                query = s"partNumber=${i + 1}&uploadId=$uploadId")
            yield etags :+ s"<Part><PartNumber>${i + 1}</PartNumber><ETag>${sent.headers().firstValue("ETag")
              .orElse("")}</ETag></Part>"
        completed <- send(port, "POST", "/attributes/key", credentials,
          parts.mkString("<CompleteMultipartUpload>", "", "</CompleteMultipartUpload>").getBytes(UTF_8),
          query = s"uploadId=$uploadId")
        (head, byHead) <- reads.allOf(send(port, "HEAD", "/attributes/key", credentials))
        (without, byWithout) <- attributes(port, credentials, "ETag,ObjectSize,Checksum,StorageClass")
        (withParts, byWithParts) <- attributes(port, credentials, "ObjectSize,ObjectParts")
      yield
        withClue(completed.body())(completed.statusCode() shouldBe 200)
        List(head.statusCode(), without.statusCode(), withParts.statusCode()) shouldBe List(200, 200, 200)
        new String(withParts.body(), UTF_8) should (include("<PartsCount>2</PartsCount>") and
          include("<PartNumber>2</PartNumber>") and include("<Size>100</Size>"))
        List(byHead, byWithout, byWithParts) shouldBe List(2, 2, 3)

  // Objects read by their ACL

  /** Sends `method path` with `body`, and fails unless the answer is `status` */
  private def expect(status: Int, port: Int, credentials: Credentials, method: String, path: String,
                     query: String = "", body: String = "", extra: Seq[(String, String)] = Nil): Future[String] =
    sendBytes(port, method, path, credentials, Option.when(body.nonEmpty)(body.getBytes(UTF_8)), extra = extra,
      query = query).map: answer =>
        val text = new String(answer.body(), UTF_8)
        withClue(s"$method $path?$query: $text ")(answer.statusCode() shouldBe status)
        text

  private val PublicRead = Seq("x-amz-acl" -> "public-read")

  private def setOwnership(port: Int, credentials: Credentials, ownership: String): Future[Any] =
    expect(200, port, credentials, "PUT", "/public", "ownershipControls", "<OwnershipControls><Rule>" +
      s"<ObjectOwnership>$ownership</ObjectOwnership></Rule></OwnershipControls>")

  private def ignorePublicAcls(port: Int, credentials: Credentials): Future[Any] =
    expect(200, port, credentials, "PUT", "/public", "publicAccessBlock", "<PublicAccessBlockConfiguration>" +
      "<IgnorePublicAcls>true</IgnorePublicAcls></PublicAccessBlockConfiguration>")

  atest("a private object costs an unsigned GET the entry's read only while its ACL could allow it"):
    val reads = new Reads
    audited: _ =>
      for
        (port, credentials, _) <- serve(reads.backend)
        _ <- createPublic(port, credentials)
        get = () => reads.allOf(unsigned(port, "GET", "/public/closed/key"))
        (off, byOff) <- get()
        _ <- setOwnership(port, credentials, "ObjectWriter")
        (on, byOn) <- get()
        (absent, byAbsent) <- reads.allOf(unsigned(port, "GET", "/public/closed/absent"))
        _ <- expect(200, port, credentials, "PUT", "/public/closed/key", "acl", extra = PublicRead)
        (public, byPublic) <- get()
        _ <- ignorePublicAcls(port, credentials)
        (ignored, byIgnored) <- get()
      yield
        (off.statusCode(), byOff) shouldBe (403, 1)
        (on.statusCode(), byOn) shouldBe (403, 2)
        (absent.statusCode(), byAbsent) shouldBe (403, 2)
        (public.statusCode(), public.body(), byPublic) shouldBe (200, "content", 2)
        (ignored.statusCode(), byIgnored) shouldBe (403, 1)

  atest("an upload begun public and completed once ACLs are off is public only when they are on again"):
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- createPublic(port, credentials)
        _ <- setOwnership(port, credentials, "ObjectWriter")
        begun <- expect(200, port, credentials, "POST", "/public/parts", "uploads", extra = PublicRead)
        id = "<UploadId>(.*)</UploadId>".r.findFirstMatchIn(begun).map(_.group(1)).getOrElse(fail(begun))
        _ <- expect(200, port, credentials, "PUT", "/public/parts", s"partNumber=1&uploadId=$id", "content")
        _ <- setOwnership(port, credentials, "BucketOwnerEnforced")
        etag = MessageDigest.getInstance("MD5").digest("content".getBytes(UTF_8)).map(b => f"${b & 0xFF}%02x").mkString
        _ <- expect(200, port, credentials, "POST", "/public/parts", s"uploadId=$id", "<CompleteMultipartUpload>" +
          s"<Part><PartNumber>1</PartNumber><ETag>$etag</ETag></Part></CompleteMultipartUpload>")
        off <- unsigned(port, "GET", "/public/parts")
        _ <- setOwnership(port, credentials, "ObjectWriter")
        on <- unsigned(port, "GET", "/public/parts")
      yield
        off.statusCode() shouldBe 403
        (on.statusCode(), on.body()) shouldBe (200, "content")

  // Versions

  private val EnableVersioning = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"

  private def elements(name: String, xml: String): Vector[String] =
    s"<$name>(.*?)</$name>".r.findAllMatchIn(xml).map(_.group(1)).toVector

  atest("versioning turned on, an object overwritten, read by id, listed, and its versions deleted by id"):
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        ask = (method: String, path: String, query: String, body: String) =>
          send(port, method, path, credentials, body.getBytes(UTF_8), query)
        idOf = (answer: HttpResponse[String]) => answer.headers().firstValue("x-amz-version-id").toScala
        _ <- expect(200, port, credentials, "PUT", "/versions")
        never <- expect(200, port, credentials, "GET", "/versions", "versioning")
        before <- ask("PUT", "/versions/key", "", "before")
        _ <- expect(200, port, credentials, "PUT", "/versions", "versioning", EnableVersioning)
        enabled <- expect(200, port, credentials, "GET", "/versions", "versioning")
        first <- ask("PUT", "/versions/key", "", "first").map(idOf(_).get)
        second <- ask("PUT", "/versions/key", "", "second").map(idOf(_).get)
        byNull <- expect(200, port, credentials, "GET", "/versions/key", "versionId=null")
        byId <- ask("GET", "/versions/key", s"versionId=$first", "")
        head <- ask("HEAD", "/versions/key", "", "")
        deleted <- ask("DELETE", "/versions/key", "", "")
        gone <- ask("GET", "/versions/key", "", "")
        listed <- expect(200, port, credentials, "GET", "/versions", "versions")
        marker = idOf(deleted).get
        byMarker <- ask("GET", "/versions/key", s"versionId=$marker", "")
        unmarked <- ask("DELETE", "/versions/key", s"versionId=$marker", "")
        back <- expect(200, port, credentials, "GET", "/versions/key")
        bucketHeld <- ask("DELETE", "/versions", "", "")
        _ <- expect(204, port, credentials, "DELETE", "/versions/key", s"versionId=$second")
        under <- expect(200, port, credentials, "GET", "/versions/key")
        names = Seq(first, "null").map(id => s"<Object><Key>key</Key><VersionId>$id</VersionId></Object>")
          .mkString("<Delete>", "", "</Delete>")
        md5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(names.getBytes(UTF_8)))
        both <- expect(200, port, credentials, "POST", "/versions", "delete", names, Seq("content-md5" -> md5))
        none <- expect(200, port, credentials, "GET", "/versions", "versions")
        missing <- ask("GET", "/versions/key", s"versionId=$first", "")
        _ <- expect(204, port, credentials, "DELETE", "/versions")
      yield
        never should not include "Status"
        idOf(before) shouldBe None
        elements("Status", enabled) shouldBe Vector("Enabled")
        byNull shouldBe "before"
        (byId.statusCode(), byId.body(), idOf(byId)) shouldBe (200, "first", Some(first))
        idOf(head) shouldBe Some(second)
        (deleted.statusCode(), deleted.headers().firstValue("x-amz-delete-marker").toScala) shouldBe (204, Some("true"))
        (gone.statusCode(), gone.headers().firstValue("x-amz-delete-marker").toScala) shouldBe (404, Some("true"))
        elements("VersionId", listed).toSet shouldBe Set(marker, second, first, "null")
        elements("IsLatest", listed).count(_ == "true") shouldBe 1
        byMarker.statusCode() shouldBe 405
        (unmarked.statusCode(), idOf(unmarked)) shouldBe (204, Some(marker))
        back shouldBe "second"
        bucketHeld.statusCode() shouldBe 409
        under shouldBe "first"
        both should not include "<Error>"
        elements("VersionId", none) shouldBe empty
        missing.statusCode() shouldBe 404
        missing.body() should include("NoSuchVersion")

  atest("an old version is read without a key by its own ACL alone, until that is made private or it is deleted"):
    audited: _ =>
      for
        (port, credentials, gateway) <- serve(new AspenBackend(_))
        stranger <- new AccessKeys(gateway.service).create(Stranger)
        _ <- createPublic(port, credentials)
        policy <- putPolicy(port, credentials)
        _ <- setOwnership(port, credentials, "ObjectWriter")
        _ <- expect(200, port, credentials, "PUT", "/public", "versioning", EnableVersioning)
        put = (key: String, body: String, extra: Seq[(String, String)]) =>
          sendBytes(port, "PUT", s"/public/$key", credentials, Some(body.getBytes(UTF_8)), extra = extra)
            .map(_.headers().firstValue("x-amz-version-id").toScala.get)
        shared <- put("closed/key", "shared", PublicRead)
        hidden <- put("closed/key", "hidden", Nil)
        // One that the policy lets everyone read while it is current
        opened <- put("open/key", "opened", Nil)
        _ <- put("open/key", "newer", Nil)
        marker <- send(port, "DELETE", "/public/closed/key", credentials)
          .map(_.headers().firstValue("x-amz-version-id").toScala.get)
        // By a caller without a signature, and by an account without a grant
        asked = (key: String, id: String) =>
          for
            anonymous <- unsigned(port, "GET", s"/public/$key?versionId=$id")
            head <- unsigned(port, "HEAD", s"/public/$key?versionId=$id")
            account <- send(port, "GET", s"/public/$key", stranger, query = s"versionId=$id")
          yield
            withClue(s"$key $id: "):
              head.statusCode() shouldBe anonymous.statusCode()
              account.statusCode() shouldBe anonymous.statusCode()
              if anonymous.statusCode() == 200 then account.body() shouldBe anonymous.body()
              for answer <- List(anonymous, head, account) if answer.statusCode() != 200 do
                answer.headers().map().keySet().asScala.filter(_.startsWith("x-amz-delete-marker")) shouldBe empty
            anonymous.statusCode() -> anonymous.body()
        byAcl <- asked("closed/key", shared)
        without <- asked("closed/key", hidden)
        aMarker <- asked("closed/key", marker)
        never <- asked("closed/key", "0" * 32)
        current <- unsigned(port, "GET", "/public/open/key")
        byPolicy <- asked("open/key", opened)
        _ <- expect(200, port, credentials, "PUT", "/public/closed/key", s"acl&versionId=$shared",
          extra = Seq("x-amz-acl" -> "private"))
        closed <- asked("closed/key", shared)
        owner <- expect(200, port, credentials, "GET", "/public/closed/key", s"versionId=$shared")
        _ <- expect(200, port, credentials, "PUT", "/public/closed/key", s"acl&versionId=$shared", extra = PublicRead)
        again <- asked("closed/key", shared)
        _ <- expect(204, port, credentials, "DELETE", "/public/closed/key", s"versionId=$shared")
        deleted <- asked("closed/key", shared)
      yield
        for (status, body) <- List(without, aMarker, never, byPolicy, closed, deleted) do
          status shouldBe 403
          body should include("<Code>AccessDenied</Code>")
        policy.statusCode() shouldBe 204
        byAcl shouldBe (200, "shared")
        again shouldBe byAcl
        current.body() shouldBe "newer"
        owner shouldBe "shared"

  atest("an old version that a damaged record does not lead to is a 500, not said to be gone"):
    audited: _ =>
      for
        (port, credentials, gateway) <- serve(new AspenBackend(_))
        _ <- expect(200, port, credentials, "PUT", "/versions")
        _ <- expect(200, port, credentials, "PUT", "/versions", "versioning", EnableVersioning)
        first <- send(port, "PUT", "/versions/key", credentials, "first".getBytes(UTF_8))
          .map(_.headers().firstValue("x-amz-version-id").toScala.get)
        _ <- expect(200, port, credentials, "PUT", "/versions/key", body = "second")
        _ <- changeRecord(gateway, "versions")(_.withVersionsRoot(ByteString.copyFrom(Array[Byte](1, 2, 3))))
        old <- expect(500, port, credentials, "GET", "/versions/key", s"versionId=$first")
        listed <- expect(500, port, credentials, "GET", "/versions", "versions")
        put <- expect(500, port, credentials, "PUT", "/versions/key", body = "third")
        current <- expect(200, port, credentials, "GET", "/versions/key")
      yield
        for body <- List(old, listed, put) do
          body should include("<Code>InternalError</Code>")
        current shouldBe "second"

  atest("a bucket created with Object Lock: a version locked by headers is kept, and goes by the owner's bypass"):
    val until = "2100-01-02T03:04:05.678Z"
    val locks = Seq("x-amz-object-lock-mode" -> "GOVERNANCE", "x-amz-object-lock-retain-until-date" -> until,
      "x-amz-object-lock-legal-hold" -> "OFF")
    val bypass = Seq("x-amz-bypass-governance-retention" -> "true")
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- expect(200, port, credentials, "PUT", "/locked", extra = Seq("x-amz-bucket-object-lock-enabled" -> "true"))
        configuration <- expect(200, port, credentials, "GET", "/locked", "object-lock")
        versioning <- expect(200, port, credentials, "GET", "/locked", "versioning")
        put <- sendBytes(port, "PUT", "/locked/key", credentials, Some("content".getBytes(UTF_8)), extra = locks)
        id = put.headers().firstValue("x-amz-version-id").toScala.get
        head <- sendBytes(port, "HEAD", "/locked/key", credentials)
        refused <- expect(403, port, credentials, "DELETE", "/locked/key", s"versionId=$id")
        content <- expect(200, port, credentials, "GET", "/locked/key", s"versionId=$id")
        _ <- expect(204, port, credentials, "DELETE", "/locked/key", s"versionId=$id", extra = bypass)
        gone <- expect(404, port, credentials, "GET", "/locked/key", s"versionId=$id")
        _ <- expect(204, port, credentials, "DELETE", "/locked")
      yield
        configuration should include("<ObjectLockEnabled>Enabled</ObjectLockEnabled>")
        configuration should not include "Rule"
        elements("Status", versioning) shouldBe Vector("Enabled")
        put.statusCode() shouldBe 200
        for (name, value) <- locks do head.headers().firstValue(name).toScala shouldBe Some(value)
        refused should include("<Code>AccessDenied</Code>")
        content shouldBe "content"
        gone should include("<Code>NoSuchVersion</Code>")

  atest("Object Lock over HTTP: turned on with a default in a bucket that keeps versions, and versioning then stays"):
    val body = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention>" +
      "<Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>"
    audited: _ =>
      for
        (port, credentials, _) <- serve(new AspenBackend(_))
        _ <- expect(200, port, credentials, "PUT", "/plain")
        none <- expect(404, port, credentials, "GET", "/plain", "object-lock")
        early <- expect(409, port, credentials, "PUT", "/plain", "object-lock", body)
        _ <- expect(200, port, credentials, "PUT", "/plain", "versioning", EnableVersioning)
        _ <- expect(200, port, credentials, "PUT", "/plain", "object-lock", body)
        shown <- expect(200, port, credentials, "GET", "/plain", "object-lock")
        late <- expect(409, port, credentials, "PUT", "/plain", "versioning",
          EnableVersioning.replace("Enabled", "Suspended"))
        _ <- expect(200, port, credentials, "PUT", "/plain/key", body = "content")
        head <- sendBytes(port, "HEAD", "/plain/key", credentials)
      yield
        none should include("<Code>ObjectLockConfigurationNotFoundError</Code>")
        List(early, late).foreach(_ should include("<Code>InvalidBucketState</Code>"))
        (elements("Mode", shown), elements("Days", shown)) shouldBe (Vector("COMPLIANCE"), Vector("1"))
        head.headers().firstValue("x-amz-object-lock-mode").toScala shouldBe Some("COMPLIANCE")

  /** Writes `change` of the record of `bucket` in its place */
  private def changeRecord(gateway: Gateway, bucket: String)(change: BucketRecord => BucketRecord): Future[Unit] =
    val registry = gateway.service.tree(ServiceTree.Buckets, settled = false)
    val key = Buckets.registryKey(bucket)
    for
      held <- registry.get(key).map(_.get)
      record = change(BucketRecord.parseFrom(held.value.bytes))
      _ <- client.transact: tx =>
        given Transaction = tx
        val insert = TKVLInsert(key, Value(record.toByteArray), requiredRevision = Some(held.revision))
        registry.prepareUpdates(List(insert), Nil)
    yield ()

  atest("a bucket of before there were versions: 400 to turn them on, and never set to who asks"):
    audited: _ =>
      for
        (port, credentials, gateway) <- serve(new AspenBackend(_))
        _ <- expect(200, port, credentials, "PUT", "/old-bucket")
        _ <- expect(200, port, credentials, "PUT", "/old-bucket/key", body = "content")
        _ <- changeRecord(gateway, "old-bucket")(_.withVersionsRoot(ByteString.EMPTY))
        refused <- expect(400, port, credentials, "PUT", "/old-bucket", "versioning", EnableVersioning)
        never <- expect(200, port, credentials, "GET", "/old-bucket", "versioning")
        listed <- expect(200, port, credentials, "GET", "/old-bucket", "versions")
        content <- expect(200, port, credentials, "GET", "/old-bucket/key")
      yield
        refused should (include("<Code>InvalidRequest</Code>") and include("created before"))
        never should not include "Status"
        elements("VersionId", listed) shouldBe Vector("null")
        content shouldBe "content"
