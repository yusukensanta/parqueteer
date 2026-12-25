package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.formatters.RowStreamWriter
import io.github.yusukensanta.parqueteer.core.services.{ParquetService, RowPipeline}
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor

/** Drives RowStreamWriters: deferred begin/end lifecycle and new text outputs. */
private[cli] object StreamingOutput:

  // Hands `doRead` a RowStreamWriter over a new output, local or cloud.
  // `service.writeTextOutput` refuses an existing output and deletes a partial
  // one. Shared by the single-file and multi-file parquet→text streaming
  // conversion paths, which differ only in how `doRead` drives the writer.
  private[cli] def withSafeTextOutput(
      service: ParquetService,
      outputPath: String,
      outFormat: OutputFormat
  )(
      doRead: RowStreamWriter => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    val writeError =
      if StorageLocationParser.hasCloudScheme(outputPath) then "Output stream write error"
      else "Output stream write error (disk full or broken pipe)"
    service.writeTextOutput(outputPath)(streamText(_, outFormat, writeError)(doRead))

  // Runs `doRead` over a RowStreamWriter on `out` and flushes it, leaving
  // `out` open: the caller closes (commits) it. PrintStream swallows write
  // errors, so they are surfaced through checkError, as `writeError`.
  private def streamText(out: java.io.OutputStream, outFormat: OutputFormat, writeError: String)(
      doRead: RowStreamWriter => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    val ps     = new java.io.PrintStream(new java.io.BufferedOutputStream(out, 1 << 16))
    val result = doRead(RowStreamWriter(outFormat, ps))
    ps.flush()
    if ps.checkError() && result.isRight then
      Left(ParqueteerError.IOError(new java.io.IOException(writeError)))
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
          s"[parqueteer] warning: error flushing output: ${CredentialRedactor
              .redact(Option(ex.getMessage).getOrElse(ex.getClass.getSimpleName))}"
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
