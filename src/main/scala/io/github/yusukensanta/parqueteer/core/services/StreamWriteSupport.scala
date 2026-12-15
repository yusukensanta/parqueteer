package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
import io.github.yusukensanta.parqueteer.core.repositories.ParquetRepository
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import scala.util.{Failure, Try}

/**
 * Helpers shared by every stream-write path (merge, parquet→parquet convert,
 * multi-raw→parquet): abort-on-read-error signalling, partial-output cleanup,
 * explicit schema construction and row projection.
 */
private[services] class StreamWriteSupport(repository: ParquetRepository):
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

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

  private def deletePartialOutput(outputLocation: StorageLocation): Unit =
    repository.deleteFile(outputLocation) match
      case Failure(delErr) =>
        logger.warn(
          s"Failed to delete partial output at ${outputLocation.path}: ${CredentialRedactor
              .redact(delErr.getMessage)}. Partial file may remain."
        )
      case _ =>

  /**
   * Refuses to write over an existing output (parqueteer never overwrites).
   * Every write path calls this before writing, so the partial-output cleanup
   * in [[handleStreamWriteResult]] can only ever remove a file this operation
   * created — including when the write fails before the writer opens (schema
   * inference or schema build), which the writer's own create-if-absent
   * check can't distinguish from a failure after it created the file.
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
   * is deleted: that object is not this run's.
   */
  def writeNewOutput(outputLocation: StorageLocation)(
      write: java.io.OutputStream => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    for
      _      <- refuseExistingOutput(outputLocation)
      stream <- repository.createOutputStream(outputLocation) match
        case scala.util.Success(os)                        => Right(os)
        case Failure(ex) if isOutputAlreadyExistsError(ex) =>
          Left(ParqueteerError.OutputExists(outputLocation.path))
        case Failure(ex) => Failure(ex).toParqueteerError
      count <- writeAndCommit(outputLocation, stream, write)
    yield count

  private def writeAndCommit(
      outputLocation: StorageLocation,
      stream: java.io.OutputStream,
      write: java.io.OutputStream => Either[ParqueteerError, Long]
  ): Either[ParqueteerError, Long] =
    Try(write(stream)).toParqueteerError.flatten match
      case Right(count) =>
        Try(stream.close()) match
          case scala.util.Success(_)               => Right(count)
          case Failure(ex) if isCommitConflict(ex) =>
            Left(ParqueteerError.OutputExists(outputLocation.path))
          case Failure(ex) =>
            deletePartialOutput(outputLocation)
            Failure(ex).toParqueteerError
      case Left(err) =>
        discardPartialOutput(outputLocation, stream)
        Left(err)

  // Abort when the stream supports it (S3A: the upload is cancelled and no
  // object appears). Otherwise close it, which commits the partial output on
  // an object store, and delete that — unless the close shows another writer
  // owns the output.
  private def discardPartialOutput(
      outputLocation: StorageLocation,
      stream: java.io.OutputStream
  ): Unit =
    if !abortUpload(stream) then
      Try(stream.close()) match
        case Failure(ex) if isCommitConflict(ex) => ()
        case _                                   => deletePartialOutput(outputLocation)

  // FSDataOutputStream implements Abortable but throws unless the stream it
  // wraps supports abort, which it advertises through ABORTABLE_STREAM.
  private def abortUpload(stream: java.io.OutputStream): Boolean =
    stream match
      case a: org.apache.hadoop.fs.Abortable =>
        val capable = a match
          case c: org.apache.hadoop.fs.StreamCapabilities =>
            c.hasCapability(org.apache.hadoop.fs.StreamCapabilities.ABORTABLE_STREAM)
          case _ => true
        capable && Try(a.abort()).isSuccess
      case _ => false

  private val MaxCauseDepth = 10

  // AWS SDK ("Status Code: 412", "pre-conditions you specified did not hold"),
  // S3A ("PreconditionFailed") and GCS ("conditionNotMet") wordings.
  private val PreconditionFailure =
    "(?i)status code: 412|\\b412 precondition|pre-?conditions? ?(failed|you specified)|conditionnotmet".r

  // True when committing a new output failed because something now exists at
  // its path: the typed already-exists errors, S3A's conditional-create
  // RemoteFileChangedException, or an HTTP 412 precondition failure (S3
  // If-None-Match, GCS generation match) anywhere in the cause chain. Used
  // only for the commit (close) of writeNewOutput, so it never reclassifies
  // a read error.
  private def isCommitConflict(ex: Throwable): Boolean =
    Iterator
      .iterate(ex)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauseDepth)
      .exists {
        case _: org.apache.hadoop.fs.s3a.RemoteFileChangedException => true
        case e if isOutputAlreadyExistsError(e)                     => true
        case io: java.io.IOException                                =>
          Option(io.getMessage).exists(m => PreconditionFailure.findFirstIn(m).isDefined)
        case _ => false
      }

  // True when the writer never created the output file (pre-existence check),
  // so we must NOT delete a file this operation didn't write. The message
  // fallback covers writers that surface the refusal as a plain IOException
  // (e.g. some Hadoop FileSystem implementations) rather than one of the
  // typed FileAlreadyExistsExceptions; it is limited to IOException so a
  // row-conversion error that merely quotes "already exists" from the data
  // still cleans up its partial output.
  private def isOutputAlreadyExistsError(ex: Throwable): Boolean =
    ex match
      case _: org.apache.hadoop.fs.FileAlreadyExistsException => true
      case _: java.nio.file.FileAlreadyExistsException        => true
      case io: java.io.IOException => Option(io.getMessage).exists(_.contains("already exists"))
      case _                       => false

  def handleStreamWriteResult(
      outputLocation: StorageLocation,
      writeResult: Try[Long]
  ): Either[ParqueteerError, Long] =
    writeResult match
      case Failure(ex: StreamAbortException) =>
        deletePartialOutput(outputLocation)
        Left(ex.error)
      case Failure(ex) if isOutputAlreadyExistsError(ex) =>
        Left(ParqueteerError.OutputExists(outputLocation.path))
      case Failure(ex) =>
        deletePartialOutput(outputLocation)
        Failure(ex).toParqueteerError
      case other => other.toParqueteerError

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
