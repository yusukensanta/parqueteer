package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{StorageLocation, WriteConfig}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FSDataOutputStream
import org.apache.parquet.example.data.Group
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.{OutputFile, PositionOutputStream}
import org.apache.parquet.schema.MessageType
import scala.util.Try

/**
 * Writes one new parquet file. The parquet writer closes its stream itself,
 * also when it failed, and closing publishes the object on S3 and GCS. So it
 * gets a stream whose close does nothing, and the real one is committed or
 * discarded here, once it is known whether the file is complete.
 */
private[repositories] object NewParquetFile:

  /**
   * Creates the file at `location`, hands `rows` a function that appends one
   * row, and publishes the file. Throws OutputExistsException when something
   * already exists there, now or at the commit. After a failed write nothing
   * of this run is left (`delete` removes the file at `location`); for a
   * failed commit see OutputCommit.commit.
   */
  def write(
      location: StorageLocation,
      schema: MessageType,
      conf: Configuration,
      config: WriteConfig
  )(delete: => Try[Unit])(rows: (Group => Unit) => Unit): Unit =
    val stream = OutputCommit.opened(location, Try(OutputCommit.createNew(location, conf))).get
    // finally, not a catch: an OutOfMemoryError must not leave a partial file either.
    var complete = false
    try
      writeRows(new UncommittedFile(location.path, stream), schema, conf, config)(rows)
      complete = true
    finally if !complete then OutputCommit.discard(location, stream)(delete)
    OutputCommit.commit(location, stream)(delete).get

  private def writeRows(
      file: UncommittedFile,
      schema: MessageType,
      conf: Configuration,
      config: WriteConfig
  )(rows: (Group => Unit) => Unit): Unit =
    val writer = ExampleParquetWriter
      .builder(file)
      .withType(schema)
      .withConf(conf)
      .withCompressionCodec(ParquetWriteOps.convertCompressionType(config.compressionType))
      .withRowGroupSize(config.rowGroupSize)
      .withPageSize(config.pageSize)
      .withDictionaryEncoding(config.enableDictionary)
      .withValidation(true)
      .build()
    var allRows = false
    try
      rows(writer.write)
      allRows = true
    finally
      if !allRows then
        // Closing releases the writer's buffers and codecs, but also flushes
        // the buffered rows and a footer, which are not wanted any more.
        file.dropWrites()
        val _ = Try(writer.close())
    writer.close()
  end writeRows

  private class UncommittedFile(path: String, target: FSDataOutputStream) extends OutputFile:
    @volatile private var dropping = false

    def dropWrites(): Unit = dropping = true

    private val stream = new PositionOutputStream:
      def getPos: Long                         = target.getPos
      override def write(b: Int): Unit         = if !dropping then target.write(b)
      override def write(b: Array[Byte]): Unit = write(b, 0, b.length)
      override def write(b: Array[Byte], off: Int, len: Int): Unit =
        if !dropping then target.write(b, off, len)
      override def flush(): Unit = if !dropping then target.flush()
      override def close(): Unit = () // see NewParquetFile

    def create(blockSizeHint: Long): PositionOutputStream            = stream
    def createOrOverwrite(blockSizeHint: Long): PositionOutputStream = stream
    def supportsBlockSize(): Boolean                                 = false
    def defaultBlockSize(): Long                                     = 0L
    override def getPath: String                                     = path
  end UncommittedFile
end NewParquetFile
