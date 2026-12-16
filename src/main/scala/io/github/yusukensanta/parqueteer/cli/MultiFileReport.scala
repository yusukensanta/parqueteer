package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.circe.{parser, Json}
import io.github.yusukensanta.parqueteer.core.util.{CredentialRedactor, DaemonThreadFactory}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal
import java.util.concurrent.Executors

/** Renders one report per matched file for the multi-file metadata commands. */
private[cli] object MultiFileReport:

  /**
   * Runs `renderOne` once per matched path. `renderOne` returns the file's
   * rendered text and its exit code (0 when the file passed). Table mode
   * prints each file's text as its own `==> path <==` block; JSON mode
   * re-parses each file's already-rendered JSON text into one combined array
   * (a file that failed to read contributes an {path, status, error} element
   * instead).
   *
   * Per-file errors (a Left) always go to stderr with their path, with or
   * without `-q`, like the single-file commands. Under `-q` stdout carries
   * only the table blocks of files that failed their check (non-zero code),
   * as single-file `validate` prints its failures under `-q`.
   *
   * Exit code: see [[exitCodeOf]].
   */
  private[cli] def runMultiFileReport(
      paths: List[String],
      format: OutputFormat,
      globalOptions: GlobalOptions
  )(renderOne: String => Either[ParqueteerError, (String, Int)]): Int =
    val results = fetchBounded(paths, globalOptions.fileParallelism)(renderOne)

    if format == OutputFormat.JSON then
      if !globalOptions.quiet then
        val elements = results.map {
          case (path, Right((json, _))) =>
            val parsed =
              parser.parse(json).getOrElse(Json.fromString(json))
            Json
              .obj(
                "path"   -> Json.fromString(path),
                "status" -> Json.fromString("ok")
              )
              .deepMerge(parsed)
          case (path, Left(error)) =>
            Json.obj(
              "path"   -> Json.fromString(path),
              "status" -> Json.fromString("error"),
              "error"  -> Json.fromString(CredentialRedactor.redact(error.userMessage))
            )
        }
        println(Json.arr(elements*).spaces2)
      results.foreach {
        case (path, Left(error)) => printError(path, error)
        case _                   => ()
      }
    else
      // Errors go to stderr in input order, right after their block's
      // header when there is one, so a terminal shows each under its file.
      results.foldLeft(false) { case (printedAny, (path, result)) =>
        val show = result match
          case Right((_, code)) => !globalOptions.quiet || code != 0
          case Left(_)          => !globalOptions.quiet
        if show then
          if printedAny then println()
          println(s"==> $path <==")
        result match
          case Right((text, _)) => if show then println(text)
          case Left(error)      => printError(path, error)
        printedAny || show
      }
    end if
    exitCodeOf(results.map(_._2.fold(_.exitCode, _._2)))

  end runMultiFileReport

  private def printError(path: String, error: ParqueteerError): Unit =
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
  private[cli] def fetchBounded(
      paths: List[String],
      parallelism: Int
  )(
      renderOne: String => Either[ParqueteerError, (String, Int)]
  ): List[(String, Either[ParqueteerError, (String, Int)])] =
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
