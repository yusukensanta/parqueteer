package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.CellValue
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.SpanSugar.*
import java.util.concurrent.atomic.AtomicInteger

class RowPipelineTest extends AnyFlatSpec with Matchers with TimeLimits:

  // Interrupts the test thread on timeout so a pipeline that hangs on
  // queue.take() fails the test instead of stalling the whole suite.
  given Signaler = ThreadSignaler

  private def row(id: Int): Map[String, CellValue] = Map("id" -> CellValue.I64(id.toLong))

  "RowPipeline.run" should "feed every row of every item to consume, in item order, sequentially" in {
    val consumed = scala.collection.mutable.ArrayBuffer.empty[Int]
    val order    = scala.collection.mutable.ArrayBuffer.empty[Int]
    val result   = RowPipeline.run(List(1, 2, 3), parallelism = 1) { (item, sink) =>
      order += item
      sink(row(item))
      Right(1L)
    }(r => consumed += r("id").asInstanceOf[CellValue.I64].l.toInt)
    result shouldBe Right(3L)
    consumed.toList shouldBe List(1, 2, 3)
    order.toList shouldBe List(1, 2, 3)
  }

  it should "never fetch more than `parallelism` items concurrently" in {
    val inFlight    = new AtomicInteger(0)
    val maxObserved = new AtomicInteger(0)
    val items       = (1 to 12).toList
    val result      = RowPipeline.run(items, parallelism = 3) { (item, sink) =>
      val current = inFlight.incrementAndGet()
      maxObserved.updateAndGet(prev => prev.max(current))
      Thread.sleep(10)
      sink(row(item))
      inFlight.decrementAndGet()
      Right(1L)
    }(_ => ())
    result shouldBe Right(12L)
    maxObserved.get should be <= 3
  }

  it should "keep consume order matching item order even when a later item finishes fetching first" in {
    val consumed = scala.collection.mutable.ArrayBuffer.empty[Int]
    val delayMs  = Map(1 -> 30L, 2 -> 0L, 3 -> 10L)
    RowPipeline.run(List(1, 2, 3), parallelism = 3) { (item, sink) =>
      if delayMs(item) > 0 then Thread.sleep(delayMs(item))
      sink(row(item))
      Right(1L)
    }(r => consumed.synchronized(consumed += r("id").asInstanceOf[CellValue.I64].l.toInt))
    consumed.toList shouldBe List(1, 2, 3)
  }

  it should "abort and return the error when one item fails, under concurrent fetch" in {
    val consumed = scala.collection.mutable.ArrayBuffer.empty[Int]
    val result   = RowPipeline.run(List(1, 2, 3), parallelism = 3) { (item, sink) =>
      if item == 2 then Left("boom")
      else
        sink(row(item)); Right(1L)
    }(r => consumed.synchronized(consumed += r("id").asInstanceOf[CellValue.I64].l.toInt))
    result shouldBe Left("boom")
  }

  it should "fall back to a plain sequential loop for a single item regardless of parallelism" in {
    var ran    = 0
    val result = RowPipeline.run(List("only"), parallelism = 8) { (_, sink) =>
      ran += 1
      sink(row(1))
      Right(1L)
    }(_ => ())
    result shouldBe Right(1L)
    ran shouldBe 1
  }

  it should "stay correct when a small queue capacity forces producers to backpressure" in {
    val consumed = scala.collection.mutable.ArrayBuffer.empty[Int]
    val items    = (1 to 20).toList
    val result   = RowPipeline.run(items, parallelism = 4, queueCapacity = 2) { (item, sink) =>
      (1 to 50).foreach(_ => sink(row(item)))
      Right(50L)
    }(r => consumed.synchronized(consumed += r("id").asInstanceOf[CellValue.I64].l.toInt))
    result shouldBe Right(1000L)
    // 50 copies of each item's id, items strictly in order, nothing lost or reordered.
    consumed.toList shouldBe items.flatMap(i => List.fill(50)(i))
  }

  it should "rethrow an exception thrown by fetchOne instead of hanging, under concurrent fetch" in {
    val thrown = failAfter(10.seconds) {
      intercept[IllegalStateException] {
        RowPipeline.run(List(1, 2, 3), parallelism = 2) { (item, sink) =>
          if item == 2 then throw new IllegalStateException("fetch blew up")
          sink(row(item)); Right(1L)
        }(_ => ())
      }
    }
    thrown.getMessage shouldBe "fetch blew up"
  }

  it should "rethrow an exception thrown mid-item, after rows were already queued" in {
    val consumed = new AtomicInteger(0)
    val thrown   = failAfter(10.seconds) {
      intercept[RuntimeException] {
        RowPipeline.run(List(1, 2), parallelism = 2, queueCapacity = 2) { (item, sink) =>
          (1 to 10).foreach(_ => sink(row(item)))
          if item == 1 then throw new RuntimeException("mid-stream failure")
          Right(10L)
        }(_ => consumed.incrementAndGet(): Unit)
      }
    }
    thrown.getMessage shouldBe "mid-stream failure"
    // Item 1's rows that made it onto the queue are consumed before the throw.
    consumed.get shouldBe 10
  }

  it should "propagate an exception thrown by consume without leaving producers blocked" in {
    val started  = new AtomicInteger(0)
    val finished = new AtomicInteger(0)
    val thrown   = failAfter(10.seconds) {
      intercept[IllegalArgumentException] {
        RowPipeline.run((1 to 4).toList, parallelism = 4, queueCapacity = 1) { (item, sink) =>
          started.incrementAndGet()
          try
            (1 to 100).foreach(_ => sink(row(item)))
            Right(100L)
          finally finished.incrementAndGet(): Unit
        }(_ => throw new IllegalArgumentException("consumer rejected row"))
      }
    }
    thrown.getMessage shouldBe "consumer rejected row"
    // Every worker that started must have been released (interrupted out of
    // its blocked put) rather than left parked on a queue no one reads.
    failAfter(5.seconds) {
      while finished.get < started.get do Thread.sleep(10)
    }
    started.get should be > 0
  }

  it should "not leak an InterruptedException from a worker blocked on its final put" in {
    // Item 1 fills its queue to capacity and then blocks putting DoneEvent
    // while the consumer is still waiting on item 0, which fails. The
    // consumer's shutdownNow() then interrupts that blocked put.
    val uncaught   = new java.util.concurrent.atomic.AtomicReference[Throwable](null)
    val prev       = Thread.getDefaultUncaughtExceptionHandler
    val item1Ready = new java.util.concurrent.CountDownLatch(1)
    Thread.setDefaultUncaughtExceptionHandler((_, t) => uncaught.set(t))
    try
      val result = failAfter(10.seconds) {
        RowPipeline.run(List(0, 1), parallelism = 2, queueCapacity = 1) { (item, sink) =>
          if item == 0 then
            item1Ready.await()
            Thread.sleep(50) // let item 1 reach its blocking put
            Left("item 0 failed")
          else
            sink(row(item))
            item1Ready.countDown()
            Right(1L)
        }(_ => ())
      }
      result shouldBe Left("item 0 failed")
      Thread.sleep(200)
      uncaught.get shouldBe null
    finally Thread.setDefaultUncaughtExceptionHandler(prev)
  }

  it should "not start an item until the consumer is within `parallelism` items of it" in {
    val parallelism  = 2
    val farItemBegan = new java.util.concurrent.CountDownLatch(1)
    var startedEarly = false
    var checked      = false
    val result       = failAfter(30.seconds) {
      RowPipeline.run((0 until 50000).toList, parallelism = parallelism) { (item, sink) =>
        if item >= parallelism then farItemBegan.countDown()
        sink(row(item))
        Right(1L)
      } { _ =>
        // The consumer stalls on item 0, so items 0 and 1 are the only ones
        // that may be buffered. The wait can only expire when that holds.
        if !checked then
          checked = true
          startedEarly = farItemBegan.await(2, java.util.concurrent.TimeUnit.SECONDS)
      }
    }
    result shouldBe Right(50000L)
    startedEarly shouldBe false
  }

  it should "stream 50,000 items in order while running at most `parallelism` ahead" in {
    val items       = (0 until 50000).toList
    val parallelism = 4
    val consumed    = new AtomicInteger(0)
    val maxAhead    = new AtomicInteger(0)
    var outOfOrder  = 0
    val result      = failAfter(60.seconds) {
      // One row and the terminal event both fit, so no producer ever blocks:
      // only the pipeline itself can keep them near the consumer.
      RowPipeline.run(items, parallelism = parallelism, queueCapacity = 2) { (item, sink) =>
        maxAhead.getAndUpdate(_.max(item - consumed.get)): Unit
        sink(row(item))
        Right(1L)
      } { r =>
        if r("id").asInstanceOf[CellValue.I64].l != consumed.getAndIncrement() then outOfOrder += 1
      }
    }
    result shouldBe Right(50000L)
    outOfOrder shouldBe 0
    maxAhead.get should be <= parallelism
  }

  it should "not start further items after one fails" in {
    val started = new AtomicInteger(0)
    val result  = failAfter(10.seconds) {
      RowPipeline.run((0 until 1000).toList, parallelism = 3) { (item, _) =>
        started.incrementAndGet()
        if item == 0 then Left("boom") else Right(0L)
      }(_ => ())
    }
    result shouldBe Left("boom")
    started.get should be <= 3
  }
end RowPipelineTest
