package io.github.yusukensanta.parqueteer.core.util

import java.util.concurrent.{Callable, CancellationException, ExecutionException, Executors, Future}
import java.util.concurrent.atomic.AtomicInteger

/** Small Either combinators (the project doesn't depend on cats). */
object Eithers:

  /**
   * Applies `f` to each element in order, collecting the results, and
   * short-circuits on the first Left (later elements are not evaluated).
   */
  def traverse[A, E, B](as: IterableOnce[A])(f: A => Either[E, B]): Either[E, Vector[B]] =
    val builder = Vector.newBuilder[B]
    val it      = as.iterator
    var failure = Option.empty[E]
    while failure.isEmpty && it.hasNext do
      f(it.next()) match
        case Right(b) => builder += b
        case Left(e)  => failure = Some(e)
    failure.toLeft(builder.result())

  /**
   * [[traverse]] with up to `parallelism` elements evaluated at once on a
   * pool of daemon threads named after `threadPrefix`. The result is the one
   * `traverse` gives: values in input order, or the failure (a Left, or an
   * exception rethrown on the caller's thread) of the first failing element
   * in input order, whichever fails first in time. Elements after a known
   * failure are not started, but some may already have been evaluated. With
   * one element, or a parallelism of 1, it is `traverse` on the caller's
   * thread.
   */
  def traverseBounded[A, E, B](as: Vector[A], parallelism: Int, threadPrefix: String)(
      f: A => Either[E, B]
  ): Either[E, Vector[B]] =
    if as.size <= 1 || parallelism <= 1 then traverse(as)(f)
    else
      val pool = Executors.newFixedThreadPool(
        parallelism.min(as.size),
        new DaemonThreadFactory(threadPrefix)
      )
      // Lowest index known to have failed. An element before it must still be
      // evaluated: it may fail too, and would then be the one to report.
      val firstFailure                             = new AtomicInteger(Int.MaxValue)
      def evaluate(a: A, index: Int): Either[E, B] =
        // Never seen by the caller, which stops at the failure before this one.
        if index > firstFailure.get then throw new CancellationException
        var succeeded = false
        try
          val result = f(a)
          succeeded = result.isRight
          result
        finally if !succeeded then firstFailure.accumulateAndGet(index, math.min): Unit
      try
        val futures = as.zipWithIndex.map { (a, i) =>
          val task: Callable[Either[E, B]] = () => evaluate(a, i)
          pool.submit(task)
        }
        traverse(futures)(resultOf)
      // Interrupts the evaluations still running after a failure.
      finally pool.shutdownNow()
    end if
  end traverseBounded

  private def resultOf[R](future: Future[R]): R =
    try future.get()
    catch case e: ExecutionException => throw e.getCause
end Eithers
