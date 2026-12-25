package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.circe.Json
import io.github.yusukensanta.parqueteer.core.util.{CredentialRedactor, DaemonThreadFactory}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal
import java.util.concurrent.Executors

/** Renders one report per matched file for the multi-file metadata commands. */
private[cli] object MultiFileReport:

  /**
   * Runs `fetch` once per matched path and renders each result with `toJson`
   * or `toTable`, inside the same bounded parallelism. Table mode prints each
   * file's text as its own `==> path <==` block; JSON mode prints one array
   * whose elements are the files' JSON objects with `path` and `status` added
   * (a file that failed to read contributes a {path, status, error} element
   * instead).
   *
   * Per-file errors (a Left) always go to stderr with their path, with or
   * without `-q`, like the single-file commands. Under `-q` stdout stays empty.
   *
   * Exit code: see [[exitCodeOf]].
   */
  private[cli] def runMultiFileReport[A](
      paths: List[String],
      format: OutputFormat,
      globalOptions: GlobalOptions
  )(
      fetch: String => Either[ParqueteerError, A]
  )(toJson: A => Json, toTable: A => String): Int =
    val quiet = globalOptions.quiet

    def fetchAll[B](render: A => B): List[(String, Either[ParqueteerError, B])] =
      fetchBounded(paths, globalOptions.fileParallelism)(fetch(_).map(render))

    val codes =
      if format == OutputFormat.JSON then
        val results = fetchAll(toJson)
        if !quiet then println(Json.arr(results.map(jsonElement.tupled)*).spaces2)
        results.foreach { case (path, result) => result.left.foreach(printError(path, _)) }
        results.map(_._2.fold(_.exitCode, _ => 0))
      else
        val results = fetchAll(toTable)
        printBlocks(results, show = _ => !quiet)((_, text) => if !quiet then println(text))
        results.map(_._2.fold(_.exitCode, _ => 0))
    exitCodeOf(codes)

  end runMultiFileReport

  // deepMerge decides the key order of a successful element: the report's own
  // keys come before `path` and `status`.
  private def jsonElement(path: String, result: Either[ParqueteerError, Json]): Json =
    result match
      case Right(json) =>
        Json
          .obj("path" -> Json.fromString(path), "status" -> Json.fromString("ok"))
          .deepMerge(json)
      case Left(error) =>
        Json.obj(
          "path"   -> Json.fromString(path),
          "status" -> Json.fromString("error"),
          "error"  -> Json.fromString(CredentialRedactor.redact(error.userMessage))
        )

  /**
   * Prints a `==> path <==` header, separated by blank lines, for each result
   * that `show` accepts, followed by its body. `printBody` runs for every
   * Right, shown or not, because a body may hold errors to report. Errors go
   * to stderr in input order, right after their block's header when there is
   * one, so a terminal shows each under its file.
   */
  private[cli] def printBlocks[A](
      results: List[(String, Either[ParqueteerError, A])],
      show: Either[ParqueteerError, A] => Boolean
  )(printBody: (String, A) => Unit): Unit =
    val _ = results.foldLeft(false) { case (printedAny, (path, result)) =>
      val shown = show(result)
      if shown then
        if printedAny then println()
        println(s"==> $path <==")
      result match
        case Right(value) => printBody(path, value)
        case Left(error)  => printError(path, error)
      printedAny || shown
    }

  private[cli] def printError(path: String, error: ParqueteerError): Unit =
    System.err.println(CredentialRedactor.redact(s"Error: $path: ${error.userMessage}"))

  /**
   * The exit code of a multi-file report from each file's code: 0 when every
   * file passed; the failed files' code when they all share one (e.g. 3 when
   * every failure is a missing file, 4 for contract mismatches); otherwise 1,
   * since no single specific code describes mixed failures.
   */
  private[cli] def exitCodeOf(codes: List[Int]): Int =
    codes.filter(_ != 0).distinct match
      case Nil        => 0
      case List(code) => code
      case _          => 1

  /**
   * Fetches each path's render result with at most `parallelism` files
   * in flight at once — bounds concurrent cloud connections and in-memory
   * results for large globs instead of opening every file at once. Falls
   * back to a plain sequential map when there's nothing to gain (a single
   * path, or parallelism disabled), avoiding pool setup overhead. Output
   * order always matches `paths`, regardless of completion order, and one
   * path throwing (rather than returning Left) doesn't take the others
   * down with it.
   */
  private[cli] def fetchBounded[A](
      paths: List[String],
      parallelism: Int
  )(
      renderOne: String => Either[ParqueteerError, A]
  ): List[(String, Either[ParqueteerError, A])] =
    if paths.size <= 1 || parallelism <= 1 then paths.map(p => p -> renderOne(p))
    else
      val pool = Executors.newFixedThreadPool(
        parallelism.min(paths.size),
        new DaemonThreadFactory("parqueteer-file-fetch")
      )
      try
        given ExecutionContext = ExecutionContext.fromExecutor(pool)
        val futures            = paths.map { p =>
          Future(p -> renderOne(p)).recover { case NonFatal(e) =>
            p -> Left(ParqueteerError.IOError(e))
          }
        }
        Await.result(Future.sequence(futures), Duration.Inf)
      finally pool.shutdown()
end MultiFileReport
