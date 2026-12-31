package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.cleanup.QueueEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.TreeSlot
import io.github.aspen_ddp.amoebas3.repack.{Repack, RepackFixtures}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}

import java.time.Instant
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** Copies of an object whose data is rewritten, or whose rewrite is cancelled, between `prepare` and the commit */
class CopyRepackSuite extends RepackFixtures:

  private lazy val Parts = Seq(5 * MiB, 1000)

  private def rewrite(f: RepackFixture): Future[Repack.Outcome] =
    f.gateway.waiting().foldLeft(List.empty[QueueEntry]): (acc, contents) =>
      acc ++ contents.toList.map((k, vs) => QueueEntry(k, vs.revision, Gateway.dueOf(k), vs.value.bytes))
    .flatMap(entries => new Repack(f.gateway, f.store).run(entries.head))

  /** A transaction of `changes`, with `meanwhile` run once all is staged */
  private def racing(f: RepackFixture, changes: Change*)(meanwhile: => Future[Any]): Future[Combined.Prepared] =
    val combined = new Combined(f.gateway, f.buckets, f.store):
      override protected def prepared(): Future[Unit] = meanwhile.map(_ => ())
    client.transact: tx =>
      given Transaction = tx
      combined.prepare(Step.of(changes, Owner, Instant.now()).toOption.get)

  private def drainAll(f: RepackFixture): Future[Unit] =
    f.now = System.currentTimeMillis() + 1.day.toMillis
    f.drain()

  atest("a root object's rewrite switched between prepare and commit: both read right, and nothing is left"):
    audited: _ =>
      for
        f <- setup(segment = 2 * MiB)
        _ <- f.upload("k", Parts*)
        root <- f.rootOf("k")
        _ <- racing(f, Copy(Bucket -> "k", Bucket -> "a"), Move(Bucket -> "k", Bucket -> "b"))(rewrite(f))
        info <- f.rootInfo("a")
        objects <- objectsOf(root)
        _ <- drainAll(f)
        count <- f.rootInfo("b").map(_.count)
        read <- Future.traverse(List("a", "b"))(f.bytes)
        _ <- Future.traverse(List("a", "b"))(f.delete)
        _ <- drainAll(f)
        gone <- freed(objects)
      yield
        // k, a, b and the free of the replaced tree
        (info.live, info.count) shouldBe (TreeSlot.Second, 4)
        count shouldBe 2
        read.foreach(bytes => java.util.Arrays.equals(bytes, content(Parts*)) shouldBe true)
        gone should contain only true

  atest("a source deleted, and with it the rewrite that waits, between prepare and commit aborts it"):
    audited: _ =>
      for
        f <- setup(segment = 2 * MiB)
        _ <- f.upload("k", Parts*)
        root <- f.rootOf("k")
        objects <- objectsOf(root)
        err <- racing(f, Copy(Bucket -> "k", Bucket -> "a"))(f.delete("k").flatMap(_ => drainAll(f))).failed
        gone <- freed(objects)
        waiting <- f.waitingEntries
      yield
        err shouldBe a [TransactionAborted]
        gone should contain only true
        waiting shouldBe empty
