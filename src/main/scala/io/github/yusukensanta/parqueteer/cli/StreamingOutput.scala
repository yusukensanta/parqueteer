package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.formatters.RowStreamWriter
import io.github.yusukensanta.parqueteer.core.services.{ParquetService, RowPipeline}
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import CommandSupport.*

/** Drives RowStreamWriters: deferred begin/end lifecycle and safe local text output files. */
private[cli] object StreamingOutput:

  // A cloud URI output goes through `service.writeTextOutput` (the parquet
  // writer's FileSystem, which refuses an existing object and deletes a
  // partial one). A local output: refuses to silently truncate a pre-existing
  // output file, then creates it and hands `doRead` a RowStreamWriter over
  // it. Deletes the just-created file if `doRead` — or the write itself —
  // fails. We already verified the file didn't pre-exist, so any file at
  // outputPath afterward was created by this run and is safe to remove on
  // failure. Shared by the single-file and multi-file parquet→text streaming
  // conversion paths, which differ only in how `doRead` drives the writer.
  private[cli] def withSafeTextOutput(
      service: ParquetService,
      outputPath: String,
      outFormat: OutputFormat
  )(
      doRead: RowStreamWriter => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    if StorageLocationParser.hasCloudScheme(outputPath) then
      service.writeTextOutput(outputPath)(streamText(_, outFormat)(doRead))
    else
      checkOutputWritable(outputPath).flatMap { _ =>
        val outFilePath = java.nio.file.Paths.get(outputPath)
        if java.nio.file.Files.exists(outFilePath) then
          Left(ParqueteerError.OutputExists(outputPath))
        else
          scala.util
            .Try {
              import java.nio.file.Files
              Option(outFilePath.getParent).foreach(Files.createDirectories(_))
              Files.createFile(outFilePath)
              (
                outFilePath,
                new java.io.PrintStream(
                  new java.io.BufferedOutputStream(Files.newOutputStream(outFilePath), 1 << 16)
                )
              )
            }
            .toEither
            .left
            .map(ParqueteerError.IOError.apply)
            .flatMap { case (outFile, ps) =>
              val writer = RowStreamWriter(outFormat, ps)
              var failed = true
              try
                val result     = doRead(writer)
                val writeError = ps.checkError()
                failed = result.isLeft || writeError
                if writeError && result.isRight then
                  Left(
                    ParqueteerError.IOError(
                      new java.io.IOException(
                        "Output stream write error (disk full or broken pipe)"
                      )
                    )
                  )
                else result
              finally
                ps.close()
                if failed then scala.util.Try(java.nio.file.Files.deleteIfExists(outFile))
            }
        end if
      }

  // Runs `doRead` over a RowStreamWriter on `out` and flushes it, leaving
  // `out` open: the caller closes (commits) it. PrintStream swallows write
  // errors, so they are surfaced through checkError.
  private def streamText(out: java.io.OutputStream, outFormat: OutputFormat)(
      doRead: RowStreamWriter => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    val ps     = new java.io.PrintStream(new java.io.BufferedOutputStream(out, 1 << 16))
    val result = doRead(RowStreamWriter(outFormat, ps))
    ps.flush()
    if ps.checkError() && result.isRight then
      Left(ParqueteerError.IOError(new java.io.IOException("Output stream write error")))
    else result

  private[cli] def runWithDeferredBegin(
      writer: RowStreamWriter,
      read: (Map[String, CellValue] => Unit) => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    runWithDeferredBeginMulti(writer, List(read))

  /**
   * Runs each `read` in `reads`, sharing one begin/end lifecycle across all
   * of them: `writer.begin()` fires at most once, on the first row of the
   * first read that produces one (or once at the end if every read
   * succeeds with zero rows); `writer.end()` fires only if `begin()` ever
   * fired. Aborts on the first read that returns `Left`. Generalizes the
   * single-read case (`runWithDeferredBegin`) to N reads — used by
   * multi-file streaming conversions where one output writer spans several
   * input files. `writer.begin()`/`writeRow` only ever run on the calling
   * thread, in `reads` order, even when `parallelism > 1` fetches several
   * reads concurrently ahead of the writer (see RowPipeline).
   */
  private[cli] def runWithDeferredBeginMulti(
      writer: RowStreamWriter,
      reads: List[(Map[String, CellValue] => Unit) => Either[ParqueteerError, Long]],
      parallelism: Int = 1
  ): Either[ParqueteerError, Long] =
    var started = false
    // Each `read` thunk is itself the pipeline "item" — up to `parallelism`
    // of them run concurrently ahead of the writer (see RowPipeline), but
    // writer.begin()/writeRow still only ever run on this thread, in order.
    val pipelineResult = RowPipeline.run(reads, parallelism)((read, sink) => read(sink)) { row =>
      if !started then
        writer.begin(); started = true
      writer.writeRow(row)
    }
    if !started && pipelineResult.isRight then
      writer.begin(); started = true
    val endFailure: Option[Throwable] =
      if started then scala.util.Try(writer.end()).failed.toOption else None
    (pipelineResult, endFailure) match
      case (Right(_), Some(ex))  => Left(ParqueteerError.IOError(ex))
      case (Left(err), Some(ex)) =>
        System.err.println(
          s"[parqueteer] warning: error flushing output: ${ParqueteerError.sanitizeMessage(
              CredentialRedactor.redact(Option(ex.getMessage).getOrElse(ex.getClass.getSimpleName))
            )}"
        )
        Left(err)
      case (Left(err), None)    => Left(err)
      case (Right(total), None) => Right(total)

end StreamingOutput

private[cli] class ProgressRowStreamWriter(
    delegate: RowStreamWriter,
    err: java.io.PrintStream,
    intervalRows: Long = 10000
) extends RowStreamWriter:
  private var count: Long = 0L

  override def begin(): Unit = delegate.begin()

  override def writeRow(row: Map[String, CellValue]): Unit =
    delegate.writeRow(row)
    count += 1
    if count % intervalRows == 0 then err.print(s"\r[parqueteer] streamed $count rows...")

  override def end(): Unit =
    if count >= intervalRows then err.println(s"\r[parqueteer] streamed $count rows — done")
    delegate.end()
