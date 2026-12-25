package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
import io.github.yusukensanta.parqueteer.core.repositories.{OutputCommit, ParquetRepository}
import scala.util.{Failure, Try}

/**
 * Helpers shared by every stream-write path (merge, parquet→parquet convert,
 * multi-raw→parquet): abort-on-read-error signalling, new text outputs,
 * explicit schema construction and row projection.
 */
private[services] class StreamWriteSupport(repository: ParquetRepository):

  /**
   * Thrown inside the writeContentStream feed callback to abort streaming on
   * read error. Propagates through writeContentStream's Try wrapper so the
   * partial output can be cleaned up before returning the real error.
   */
  private class StreamAbortException(val error: ParqueteerError)
      extends RuntimeException(error.userMessage, null, true, false)

  def abortOnReadError(result: Try[?]): Unit =
    result match
      case Failure(err) =>
        throw new StreamAbortException(
          scala.util
            .Failure(err)
            .toParqueteerError
            .fold(identity, _ => ParqueteerError.IOError(err))
        )
      case _ =>

  /**
   * Refuses to write over an existing output (parqueteer never overwrites).
   * Every write path calls this before writing, so an existing output is
   * reported before any input is read or schema inferred. An output that
   * appears later is caught when the new one is opened or committed.
   */
  def refuseExistingOutput(outputLocation: StorageLocation): Either[ParqueteerError, Unit] =
    repository.outputExists(outputLocation) match
      case scala.util.Success(true)  => Left(ParqueteerError.OutputExists(outputLocation.path))
      case scala.util.Success(false) => Right(())
      case Failure(ex)               => Failure(ex).toParqueteerError

  /**
   * Opens a new output at `outputLocation` through the repository (the same
   * FileSystem as parquet writes, so cloud URIs work) and hands its raw stream
   * to `write`. Refuses an existing output before opening it and closes the
   * stream to commit it. When `write` fails or throws, an abortable stream
   * (S3A) is aborted so nothing is published; any other stream is closed and
   * the partial output deleted. When the commit fails because another writer
   * created the output after the pre-check (object stores enforce
   * no-overwrite only at upload time), the result is OutputExists and nothing
   * is deleted: that object is not this run's. See OutputCommit for what
   * happens to the output after any other commit failure.
   */
  def writeNewOutput(outputLocation: StorageLocation)(
      write: java.io.OutputStream => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    for
      _      <- refuseExistingOutput(outputLocation)
      stream <- OutputCommit
        .opened(outputLocation, repository.createOutputStream(outputLocation))
        .toParqueteerError
      count <- writeAndCommit(outputLocation, stream, write)
    yield count

  private def writeAndCommit(
      outputLocation: StorageLocation,
      stream: java.io.OutputStream,
      write: java.io.OutputStream => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    // finally, not a catch: an OutOfMemoryError must not leave a partial file either.
    var complete = false
    val written  =
      try
        val result = Try(write(stream)).toParqueteerError.flatten
        complete = result.isRight
        result
      finally
        if !complete then
          OutputCommit.discard(outputLocation, stream)(repository.deleteFile(outputLocation))
    written.flatMap { count =>
      OutputCommit
        .commit(outputLocation, stream)(repository.deleteFile(outputLocation))
        .toParqueteerError
        .map(_ => count)
    }

  /**
   * Maps the result of a repository parquet write. The repository has already
   * removed its partial output, and only it knows whether a file at the output
   * path is this run's, so nothing is deleted here.
   */
  def handleStreamWriteResult(writeResult: Try[Long]): Either[ParqueteerError, Long] =
    writeResult match
      case Failure(ex: StreamAbortException) => Left(ex.error)
      case other                             => other.toParqueteerError

  /**
   * Builds an explicit ParquetSchema from merged/read field summaries — shared
   * by every stream-write path (merge, parquet→parquet convert, multi-raw→parquet)
   * that writes with a schema known up front rather than inferred per-row.
   */
  def buildExplicitSchema(
      fields: List[FieldSummary],
      compressionCodec: String
  ): ParquetSchema =
    ParquetSchema(
      columns = fields.map { f =>
        ColumnInfo(
          f.name,
          f.dataType,
          f.isOptional,
          if f.isOptional then 1 else 0,
          0,
          compressionCodec
        )
      },
      rowGroupCount = 1L,
      totalRowCount = 0L
    )

  /**
   * Projects a row onto a fixed field order in one pass instead of
   * `fieldNames.length` separate `row.getOrElse` ListMap lookups (each
   * O(row.size), so O(fieldNames.length * row.size) total) — iterating the
   * row once and resolving each key to an output slot via `nameToIndex` is
   * O(row.size + fieldNames.length) instead. Missing fields become
   * `CellValue.Null`. Shared by merge and multi-raw-input-to-parquet, both of
   * which reconcile per-file rows onto one merged column order.
   */
  def projectRow(
      row: Map[String, CellValue],
      fieldNames: Array[String],
      nameToIndex: Map[String, Int]
  ): Map[String, CellValue] =
    val values: Array[CellValue] = Array.fill(fieldNames.length)(CellValue.Null)
    row.foreach { case (k, v) => nameToIndex.get(k).foreach(idx => values(idx) = v) }
    val builder = scala.collection.immutable.ListMap.newBuilder[String, CellValue]
    var j       = 0
    while j < fieldNames.length do
      builder += fieldNames(j) -> values(j); j += 1
    builder.result()
end StreamWriteSupport
