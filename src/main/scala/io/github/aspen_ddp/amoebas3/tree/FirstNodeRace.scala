package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.aspen.client.tkvl.InitialNodeAlreadyExists

import scala.concurrent.Future

/** A write into a tree that may be empty: when it read the tree empty and another write's first node committed
  * before its own creation of one, the creation fails InitialNodeAlreadyExists, aborting the transaction. Like an
  * abort, it is a collision to try again, the tree no longer empty
  */
object FirstNodeRace:
  /** `onFailure`, with InitialNodeAlreadyExists tried again */
  def retried(onFailure: Throwable => Future[Unit]): Throwable => Future[Unit] =
    case _: InitialNodeAlreadyExists => Future.unit
    case err => onFailure(err)
