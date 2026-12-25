package io.github.yusukensanta.parqueteer.core.util

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, CyclicBarrier, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.jdk.CollectionConverters.*

class EithersTest extends AnyFlatSpec with Matchers:

  "Eithers.traverse" should "collect results in order when all succeed" in {
    Eithers.traverse(List(1, 2, 3))(i => Right(i * 2)) shouldBe Right(Vector(2, 4, 6))
  }

  it should "return Right(empty) for empty input" in {
    Eithers.traverse(List.empty[Int])(i => Right(i)) shouldBe Right(Vector.empty)
  }

  it should "stop at the first Left without evaluating later elements" in {
    var seen   = List.empty[Int]
    val result = Eithers.traverse(List(1, 2, 3)) { i =>
      seen = seen :+ i
      if i == 2 then Left(s"bad $i") else Right(i)
    }
    result shouldBe Left("bad 2")
    seen shouldBe List(1, 2)
  }

  // The threads the calls ran on, in no particular order.
  private class Threads:
    private val seen     = ConcurrentHashMap.newKeySet[Thread]()
    def record(): Unit   = seen.add(Thread.currentThread()): Unit
    def all: Set[Thread] = seen.asScala.toSet

    def shouldAllTerminate(): Unit =
      all.foreach(_.join(WaitMillis))
      all.filter(_.isAlive) shouldBe empty

  // Only a hang reaches these limits; no assertion depends on their length.
  private val WaitMillis = 20_000L

  private def await(latch: CountDownLatch): Unit =
    if !latch.await(WaitMillis, TimeUnit.MILLISECONDS) then
      throw new IllegalStateException("latch was not released")

  "Eithers.traverseBounded" should "evaluate `parallelism` elements at once and never more" in {
    val parallelism = 3
    // Opens only when 3 calls are inside f together, so a sequential run fails.
    val barrier     = new CyclicBarrier(parallelism)
    val inFlight    = new AtomicInteger(0)
    val maxInFlight = new AtomicInteger(0)
    val threads     = new Threads
    val result      = Eithers.traverseBounded((1 to 12).toVector, parallelism, "test") { i =>
      threads.record()
      maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), math.max)
      barrier.await(WaitMillis, TimeUnit.MILLISECONDS)
      inFlight.decrementAndGet()
      Right(i)
    }
    result shouldBe Right((1 to 12).toVector)
    maxInFlight.get shouldBe parallelism
    threads.all should have size parallelism
    threads.shouldAllTerminate()
  }

  it should "keep input order when elements complete in reverse" in {
    val done   = Vector.fill(4)(new CountDownLatch(1))
    val result = Eithers.traverseBounded(Vector(0, 1, 2, 3), 4, "test") { i =>
      if i < 3 then await(done(i + 1))
      done(i).countDown()
      Right(i * 10)
    }
    result shouldBe Right(Vector(0, 10, 20, 30))
  }

  it should "return the first failure in input order, not the first to happen" in {
    val laterFailed = new CountDownLatch(1)
    val threads     = new Threads
    val result      = Eithers.traverseBounded(Vector(0, 1, 2), 3, "test") { i =>
      threads.record()
      i match
        case 0 => Right(i)
        case 1 =>
          await(laterFailed)
          Left("bad 1")
        case _ =>
          laterFailed.countDown()
          Left("bad 2")
    }
    result shouldBe Left("bad 1")
    threads.shouldAllTerminate()
  }

  it should "not start further elements once one has failed" in {
    val evaluated    = ConcurrentHashMap.newKeySet[Int]()
    val failing      = new CountDownLatch(1)
    val failedThread = new AtomicReference[Thread]()
    val result       = Eithers.traverseBounded((0 until 200).toVector, 2, "test") { i =>
      evaluated.add(i)
      i match
        case 0 =>
          // Hold the caller on element 0 until the worker that failed has gone
          // through the rest of the queue and is parked waiting for more work.
          await(failing)
          val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WaitMillis)
          while failedThread.get.getState != Thread.State.WAITING do
            if System.nanoTime() > deadline then throw new IllegalStateException("never idle")
            Thread.onSpinWait()
          Right(i)
        case 1 =>
          failedThread.set(Thread.currentThread())
          failing.countDown()
          Left("bad 1")
        case _ => Right(i)
    }
    result shouldBe Left("bad 1")
    evaluated.asScala.toSet shouldBe Set(0, 1)
  }

  it should "rethrow the exception of the first failing element and stop its threads" in {
    val laterFailed = new CountDownLatch(1)
    val threads     = new Threads
    val thrown      = intercept[IllegalArgumentException] {
      Eithers.traverseBounded(Vector(0, 1), 2, "test") { i =>
        threads.record()
        if i == 0 then
          await(laterFailed)
          throw new IllegalArgumentException("boom 0")
        else
          laterFailed.countDown()
          Left("bad 1")
      }
    }
    thrown.getMessage shouldBe "boom 0"
    threads.shouldAllTerminate()
  }

  it should "run on the caller's thread, stopping at the first Left, with a parallelism of 1" in {
    val seen   = scala.collection.mutable.ListBuffer.empty[(Int, Thread)]
    val result = Eithers.traverseBounded(Vector(1, 2, 3), 1, "test") { i =>
      seen += i -> Thread.currentThread()
      if i == 2 then Left("bad 2") else Right(i)
    }
    result shouldBe Left("bad 2")
    seen.toList shouldBe List(1, 2).map(_ -> Thread.currentThread())
  }
end EithersTest
