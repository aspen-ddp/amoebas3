package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.S3Errors
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.asyncs3.auth.{CredentialProvider, Credentials}

import com.github.benmanes.caffeine.cache.Ticker
import com.github.blemale.scaffeine.Scaffeine

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Authenticates against a service's access keys. Active keys are cached for `cacheTtl`, which bounds how long a
  * disabled or removed key keeps working on this gateway. Misses are not cached, so a new key works at once.
  * A key whose record names no sound account does not authenticate, as one that is not there, and is logged.
  * Authentication runs before the backend, so a failed lookup is mapped here as the backend maps its failures: a
  * settled read past its deadline answers ServiceUnavailable, which clients retry. `ticker` is the cache's clock
  */
class AspenCredentialProvider(keys: AccessKeys,
                              cacheTtl: FiniteDuration = 10.seconds,
                              ticker: Ticker = Ticker.systemTicker()) extends CredentialProvider:

  private val hits = Scaffeine().ticker(ticker).expireAfterWrite(cacheTtl).build[String, Credentials]()

  def lookup(accessKeyId: String): Future[Option[Credentials]] =
    hits.getIfPresent(accessKeyId) match
      case some @ Some(_) => Future.successful(some)
      case None =>
        given ExecutionContext = ExecutionContext.parasitic
        keys.get(accessKeyId).map: record =>
          val found = record.filterNot(_.disabled)
            .map(r => Credentials(accessKeyId, r.secret, AccessKeys.account(accessKeyId, r)))
            .filter: c =>
              val known = c.account != AccountIds.Unknown
              if !known then
                scribe.error(s"Access key $accessKeyId is refused: its record names no account")
              known
          found.foreach(c => hits.put(accessKeyId, c))
          found
        .transform(identity, S3Errors.toS3Error)
