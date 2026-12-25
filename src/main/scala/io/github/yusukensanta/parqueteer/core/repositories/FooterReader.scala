package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{ColumnInfo, ParquetSchema}
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ParquetMetadata}
import org.apache.parquet.io.SeekableInputStream
import org.apache.parquet.format.{FileMetaData, RowGroup, Util}
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType}
import org.apache.parquet.schema.LogicalTypeAnnotation.*
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import java.io.{ByteArrayInputStream, IOException}
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
 * A parsed parquet footer. `metadata` is the raw footer object `schema` and
 * `blocks` were derived from — kept so callers that need to open a
 * ParquetFileReader (e.g. the parallel reader) can pass it in directly instead
 * of triggering another footer read+parse per row group.
 *
 * `raw` is the thrift footer `metadata` was built from. It has the fields that
 * parquet-java's metadata objects drop (column orders, sorting columns, distinct
 * count, min/max exactness, encryption algorithm). It takes more memory than
 * `metadata` itself, so a cached footer does not have it.
 */
final private[repositories] case class FooterInfo(
    schema: MessageType,
    blocks: List[BlockMetaData],
    version: String,
    createdBy: String,
    metadata: ParquetMetadata,
    raw: Option[FileMetaData]
)

private[repositories] object FooterReader:

  private val parquetMagic      = Array[Byte]('P', 'A', 'R', '1')
  private val metadataConverter = new ParquetMetadataConverter()
  private val MaxFooterBytes    = 256 * 1024 * 1024

  // Takes an already-open stream + known length rather than an InputFile so
  // callers can supply either a Hadoop-backed stream (cloud/legacy paths) or a
  // LocalInputFile-backed one (plain local reads, no Hadoop Configuration/
  // FileSystem involved at all) through the same footer-parsing logic.
  def readFooterBytes(stream: SeekableInputStream, fileLen: Long): Array[Byte] =
    Using.resource(stream) { stream =>
      if fileLen < 12 then
        throw new IOException(
          s"File too small to be a valid Parquet file (${fileLen} bytes)"
        )
      val tail = new Array[Byte](8)
      stream.seek(fileLen - 8)
      stream.readFully(tail)
      if tail(4) != parquetMagic(0) || tail(5) != parquetMagic(1) ||
        tail(6) != parquetMagic(2) || tail(7) != parquetMagic(3)
      then
        throw new IOException(
          "File does not end with PAR1 magic bytes — not a valid Parquet file"
        )
      val footerLen = ByteBuffer
        .wrap(tail, 0, 4)
        .order(ByteOrder.LITTLE_ENDIAN)
        .getInt
      if footerLen <= 0 || footerLen > fileLen - 8 || footerLen > MaxFooterBytes
      then
        throw new IOException(
          s"Invalid Parquet footer length: $footerLen (file length: $fileLen, max: ${MaxFooterBytes}B)"
        )
      stream.seek(fileLen - 8 - footerLen)
      val footerBytes = new Array[Byte](footerLen)
      stream.readFully(footerBytes)
      footerBytes
    }

  /** Reads and parses the footer from an open stream (which is closed afterwards). */
  def readFooterInfo(stream: SeekableInputStream, fileLen: Long): FooterInfo =
    val raw  = readRawFileMetaData(stream, fileLen)
    val meta = toParquetMetadata(raw)
    FooterInfo(
      schema = meta.getFileMetaData.getSchema,
      blocks = meta.getBlocks.asScala.toList,
      version = if raw.version == 2 then "2.0" else "1.0",
      createdBy = Option(raw.created_by).getOrElse(""),
      metadata = meta,
      raw = Some(raw)
    )

  /** The raw thrift footer. The stream is closed afterwards. */
  def readRawFileMetaData(stream: SeekableInputStream, fileLen: Long): FileMetaData =
    Util.readFileMetaData(new ByteArrayInputStream(readFooterBytes(stream, fileLen)))

  /**
   * What ParquetMetadataConverter.readParquetMetadata returns for a footer read
   * without a row group filter or decryption keys, from the parsed footer. The
   * converter takes the row index offsets as an argument, so they are summed up
   * here as it does itself; without them every offset would be -1.
   */
  def toParquetMetadata(raw: FileMetaData): ParquetMetadata =
    val rowIndexOffsets = new java.util.HashMap[RowGroup, java.lang.Long]()
    Option(raw.getRow_groups).foreach { rowGroups =>
      rowGroups.asScala.foldLeft(0L) { (offset, rowGroup) =>
        rowIndexOffsets.put(rowGroup, offset)
        offset + rowGroup.getNum_rows
      }
    }
    metadataConverter.fromParquetMetadata(raw, null, false, rowIndexOffsets)

  def buildParquetSchema(
      msgSchema: MessageType,
      blocks: List[BlockMetaData]
  ): ParquetSchema =
    val chunkMap = blocks.headOption
      .map(
        _.getColumns.asScala
          .map(c => c.getPath.toDotString -> c)
          .toMap
      )
      .getOrElse(Map.empty)
    val columns = msgSchema.getColumns.asScala.map { col =>
      val colPath = col.getPath.mkString(".")
      val pt      = col.getPrimitiveType
      val chunk   = chunkMap.get(colPath)
      ColumnInfo(
        name = colPath,
        dataType = logicalTypeName(pt.getPrimitiveTypeName, pt.getLogicalTypeAnnotation),
        isOptional = pt.getRepetition == Repetition.OPTIONAL,
        maxDefinitionLevel = col.getMaxDefinitionLevel,
        maxRepetitionLevel = col.getMaxRepetitionLevel,
        compressionType = chunk.map(_.getCodec.name()).getOrElse("UNKNOWN"),
        encodings = chunk
          .map(_.getEncodings.asScala.map(_.name()).toList.sorted.distinct)
          .getOrElse(Nil),
        physicalType = pt.getPrimitiveTypeName.name(),
        typeLength = Option.when(pt.getPrimitiveTypeName == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)(
          pt.getTypeLength
        ),
        logicalType = Option(pt.getLogicalTypeAnnotation).map(SchemaTypeReader.describeLogicalType),
        convertedType = SchemaTypeReader.convertedOf(pt),
        groups = SchemaTypeReader.groupsAbove(msgSchema, col.getPath),
        fieldId = Option(pt.getId).map(_.intValue)
      )
    }.toList
    ParquetSchema(
      columns = columns,
      rowGroupCount = blocks.size.toLong,
      totalRowCount = blocks.map(_.getRowCount).sum
    )

  end buildParquetSchema

  def logicalTypeName(
      primitive: PrimitiveTypeName,
      annotation: LogicalTypeAnnotation
  ): String =
    if annotation == null then primitive.name()
    else
      annotation match
        case _: DateLogicalTypeAnnotation       => "DATE"
        case ts: TimestampLogicalTypeAnnotation =>
          ts.getUnit match
            case LogicalTypeAnnotation.TimeUnit.MICROS => "TIMESTAMP_MICROS"
            case LogicalTypeAnnotation.TimeUnit.NANOS  => "TIMESTAMP_NANOS"
            case _                                     => "TIMESTAMP_MILLIS"
        case _: StringLogicalTypeAnnotation    => "STRING"
        case _: EnumLogicalTypeAnnotation      => "STRING"
        case _: JsonLogicalTypeAnnotation      => "STRING"
        case dec: DecimalLogicalTypeAnnotation =>
          s"DECIMAL(${dec.getPrecision},${dec.getScale})"
        case _ =>
          primitive match
            case PrimitiveTypeName.INT96                => "TIMESTAMP(INT96)"
            case PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY => "BINARY"
            case _                                      => primitive.name()
end FooterReader
