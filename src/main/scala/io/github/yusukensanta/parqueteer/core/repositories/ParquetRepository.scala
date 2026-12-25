package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import scala.util.{Failure, Success, Try}

/**
 * Public interface for Parquet file I/O. Implementations may choose to use
 * Hadoop, in-memory fakes for testing, etc.
 */
trait ParquetRepository:
  def readContent(file: ParquetFile, config: ReadConfig): Try[FileContent]

  def streamContent(
      file: ParquetFile,
      config: ReadConfig
  )(process: Map[String, CellValue] => Unit): Try[Long]

  def readFileInfo(
      file: ParquetFile
  ): Try[(ParquetSchema, FileMetadata, List[RowGroupInfo])]

  /**
   * Writes a new parquet file. Never overwrites: fails with an
   * OutputExistsException when something already exists at `location`, also
   * when it appeared while this write ran. After any other failure the
   * implementation has removed its own partial output, or kept an object that
   * may be another writer's (the error then says so), so callers must not
   * delete anything. The same holds for `writeContentStream`.
   */
  def writeContent(
      location: StorageLocation,
      data: List[Map[String, CellValue]],
      schema: Option[ParquetSchema],
      config: WriteConfig = WriteConfig()
  ): Try[Unit]

  def writeContentStream(
      location: StorageLocation,
      schema: ParquetSchema,
      config: WriteConfig
  )(feed: (Map[String, CellValue] => Unit) => Unit): Try[Long]

  // Infers a ParquetSchema from a single pass over rows, without ever materializing
  // them into a List — the schema-inference half of a two-pass streaming write
  // (infer, then writeContentStream). See HadoopParquetRepository for the bridge
  // through the internal MessageType-based inference used by writeContent.
  def inferSchemaFromRows(
      rows: Iterator[Map[String, CellValue]]
  ): Try[ParquetSchema]

  /**
   * Fails when a declared schema can't be written (unknown or unsupported
   * dataType), without touching storage. Defaults to accepting everything so
   * test doubles needn't implement it.
   */
  def validateWriteSchema(@scala.annotation.unused schema: ParquetSchema): Try[Unit] =
    scala.util.Success(())

  /**
   * Fails as a write would on the first of `rows` that does not fit `schema`,
   * without touching storage. Defaults to accepting everything so test doubles
   * needn't implement it.
   */
  def validateRows(
      @scala.annotation.unused schema: ParquetSchema,
      @scala.annotation.unused rows: Iterator[Map[String, CellValue]]
  ): Try[Unit] =
    scala.util.Success(())

  def validateFile(file: ParquetFile, deep: Boolean = false): Try[List[String]]
  def readSchemaFields(file: ParquetFile): Try[List[FieldSummary]]
  def deleteFile(location: StorageLocation): Try[Unit]

  /**
   * Whether something already exists at `location`. Write paths check this
   * before writing so they refuse an existing output up front and only ever
   * clean up files they created. Defaults to false so test doubles needn't
   * implement it (the writer's own create-if-absent check still applies).
   */
  def outputExists(@scala.annotation.unused location: StorageLocation): Try[Boolean] =
    scala.util.Success(false)

  /**
   * Opens a new file at `location` for raw bytes (text conversion output).
   * Never overwrites: fails with a FileAlreadyExistsException when something
   * already exists there. Closing the stream commits the file; on an object
   * store that is when the upload completes, so a close failure is a write
   * failure, or means that another writer created the file first. Defaults to
   * failing so test doubles needn't implement it.
   */
  def createOutputStream(location: StorageLocation): Try[java.io.OutputStream] =
    val _ = location
    Failure(new UnsupportedOperationException("createOutputStream is not implemented"))
  def readStats(file: ParquetFile): Try[FileStats]

  /**
   * Full footer metadata (file, key-value, per-row-group and per-column-chunk
   * detail). Defaults to failing so fake repositories used in unit tests don't
   * have to implement it to keep compiling. `options` opts into the costlier
   * parts: rarely needed footer fields (`extended`, one more footer read) and
   * the column/offset indexes and page headers (`index`/`pages`, which read
   * the file beyond its footer).
   */
  def readDetailedMetadata(
      file: ParquetFile,
      options: MetadataOptions = MetadataOptions()
  ): Try[ParquetMetadataReport] =
    val _ = (file, options)
    Failure(new UnsupportedOperationException("readDetailedMetadata is not implemented"))

  /**
   * Expand a glob pattern (containing *, ?, [, {) into the concrete files it
   * matches, sorted by path. A location with no glob metacharacters is
   * expected to already have been filtered out by the caller — this default
   * passthrough exists only so fake repositories used in unit tests don't
   * need to implement glob matching to keep compiling.
   */
  def globStatus(location: StorageLocation): Try[List[StorageLocation]] =
    Success(List(location))

  def cacheStats(): ParquetRepository.CacheStats =
    ParquetRepository.CacheStats(0, 0, 0, 0)

end ParquetRepository

object ParquetRepository:

  final case class CacheStats(
      footerHits: Long,
      footerMisses: Long,
      configHits: Long,
      configMisses: Long
  )
