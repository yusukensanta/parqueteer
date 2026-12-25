package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.CellValue
import io.github.yusukensanta.parqueteer.core.util.DaemonThreadFactory
import java.util.concurrent.{ArrayBlockingQueue, Executors}
import scala.annotation.nowarn
import scala.collection.mutable

/**
 * Feeds `consume` every row of every item in `items`, strictly in item
 * order, while fetching up to `parallelism` items concurrently ahead of the
 * consumer. Each item's rows pass through a queue capped at
 * `queueCapacity`, so total in-flight memory is bounded by
 * `parallelism * queueCapacity` rows regardless of how many items there are
 * or how large any one of them is — a slow cloud fetch for item N+1
 * overlaps with the consumer still draining item N's rows instead of
 * waiting on it, and a producer that gets ahead of the consumer blocks on
 * a full queue rather than buffering unboundedly.
 *
 * The bound holds because only a window of `parallelism` items exists at a
 * time: the item being consumed and the ones right after it. An item gets its
 * queue and is handed to the pool only when it enters the window, and its
 * queue is dropped as soon as it has been drained. The window is no larger
 * than the pool, so a worker blocked on a full queue can never keep the item
 * the consumer is waiting for from getting a thread.
 *
 * Falls back to a plain sequential loop (no thread pool) when there's only
 * one item or parallelism is 1, so the common case pays no pool setup cost
 * and stays exactly as deterministic as a plain `foreach`.
 *
 * One item failing aborts the whole run (its error is returned, `consume`
 * stops being called) — merges and conversions produce a single output, so
 * a partial result from a missing file would be silently wrong data, not a
 * best-effort report. An exception thrown by `fetchOne` (or by the sink it
 * feeds) is rethrown on the caller's thread, as in the sequential path,
 * rather than leaving the consumer blocked on a queue no one will fill.
 */
object RowPipeline:

  sealed private trait Event[+E]
  private case class RowEvent(row: Map[String, CellValue]) extends Event[Nothing]
  private case class DoneEvent(count: Long)                extends Event[Nothing]
  private case class ErrorEvent[E](err: E)                 extends Event[E]
  private case class CrashEvent(cause: Throwable)          extends Event[Nothing]

  def run[A, E](
      items: List[A],
      parallelism: Int,
      queueCapacity: Int = 1024
  )(
      fetchOne: (A, Map[String, CellValue] => Unit) => Either[E, Long]
  )(consume: Map[String, CellValue] => Unit): Either[E, Long] =
    if items.size <= 1 || parallelism <= 1 then
      items.foldLeft[Either[E, Long]](Right(0L)) { (acc, item) =>
        acc.flatMap(total => fetchOne(item, consume).map(total + _))
      }
    else runPipelined(items, parallelism, queueCapacity)(fetchOne)(consume)

  // E235 warns on catching Throwable. The worker has to: whatever it throws must reach the
  // consumer as a CrashEvent, or the consumer waits forever.
  @nowarn("id=E235")
  private def runPipelined[A, E](
      items: List[A],
      parallelism: Int,
      queueCapacity: Int
  )(
      fetchOne: (A, Map[String, CellValue] => Unit) => Either[E, Long]
  )(consume: Map[String, CellValue] => Unit): Either[E, Long] =
    val window = parallelism.min(items.size)
    val pool   = Executors.newFixedThreadPool(
      window,
      new DaemonThreadFactory("parqueteer-file-fetch-ahead")
    )
    def start(item: A): ArrayBlockingQueue[Event[E]] =
      val queue = new ArrayBlockingQueue[Event[E]](queueCapacity)
      pool.execute { () =>
        // Every exit path must leave a terminal event on the queue: the
        // consumer blocks on take() until it sees one, so a throw that
        // skipped it would hang the run forever.
        try
          val terminal: Event[E] =
            try
              fetchOne(item, row => queue.put(RowEvent(row))) match
                case Right(n)  => DoneEvent(n)
                case Left(err) => ErrorEvent(err)
            catch
              case ie: InterruptedException => throw ie
              case t: Throwable             => CrashEvent(t)
          queue.put(terminal)
        catch
          // shutdownNow() interrupted us — while fetching, or while blocked
          // putting the terminal event on a full queue — because the
          // consumer already stopped; no one will read this queue again.
          case _: InterruptedException => Thread.currentThread().interrupt()
      }
      queue
    end start
    try
      val pending = items.iterator
      // Queues of the items in the window, in item order.
      val inFlight           = mutable.Queue.fill(window)(start(pending.next()))
      var total              = 0L
      var failure: Option[E] = None
      while inFlight.nonEmpty && failure.isEmpty do
        inFlight.head.take() match
          case RowEvent(row) => consume(row)
          case DoneEvent(n)  =>
            total += n
            inFlight.dequeue()
            if pending.hasNext then inFlight.enqueue(start(pending.next()))
          case ErrorEvent(err) => failure = Some(err)
          case CrashEvent(t)   => throw t
      failure.toLeft(total)
    finally pool.shutdownNow()
    end try
  end runPipelined
end RowPipeline
