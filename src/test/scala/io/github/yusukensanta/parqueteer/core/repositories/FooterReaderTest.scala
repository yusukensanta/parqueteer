package io.github.yusukensanta.parqueteer.core.repositories

import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.format.{
  AesGcmV1,
  ColumnCryptoMetaData,
  EncryptionAlgorithm,
  EncryptionWithFooterKey,
  FileMetaData,
  Util
}
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.io.LocalInputFile
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.LogicalTypeAnnotation
import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException}
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

class FooterReaderTest extends AnyFlatSpec with Matchers:

  "logicalTypeName" should "return primitive name when annotation is null" in {
    FooterReader.logicalTypeName(PrimitiveTypeName.INT32, null) shouldBe "INT32"
  }

  it should "return DATE for DateLogicalTypeAnnotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT32,
      LogicalTypeAnnotation.dateType()
    ) shouldBe "DATE"
  }

  it should "return TIMESTAMP_MICROS for microsecond timestamps" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT64,
      LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS)
    ) shouldBe "TIMESTAMP_MICROS"
  }

  it should "return TIMESTAMP_NANOS for nanosecond timestamps" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT64,
      LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS)
    ) shouldBe "TIMESTAMP_NANOS"
  }

  it should "return TIMESTAMP_MILLIS for millisecond timestamps" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT64,
      LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS)
    ) shouldBe "TIMESTAMP_MILLIS"
  }

  it should "return STRING for StringLogicalTypeAnnotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.BINARY,
      LogicalTypeAnnotation.stringType()
    ) shouldBe "STRING"
  }

  it should "return STRING for EnumLogicalTypeAnnotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.BINARY,
      LogicalTypeAnnotation.enumType()
    ) shouldBe "STRING"
  }

  it should "return STRING for JsonLogicalTypeAnnotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.BINARY,
      LogicalTypeAnnotation.jsonType()
    ) shouldBe "STRING"
  }

  it should "return DECIMAL(p,s) for DecimalLogicalTypeAnnotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
      LogicalTypeAnnotation.decimalType(2, 10)
    ) shouldBe "DECIMAL(10,2)"
  }

  it should "return TIMESTAMP(INT96) for INT96 with unrecognized annotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT96,
      LogicalTypeAnnotation.intType(32, true)
    ) shouldBe "TIMESTAMP(INT96)"
  }

  it should "return BINARY for FIXED_LEN_BYTE_ARRAY with unrecognized annotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
      LogicalTypeAnnotation.intType(32, true)
    ) shouldBe "BINARY"
  }

  it should "return primitive name for other unrecognized annotation" in {
    FooterReader.logicalTypeName(
      PrimitiveTypeName.INT32,
      LogicalTypeAnnotation.intType(32, true)
    ) shouldBe "INT32"
  }

  private val message = MessageTypeParser.parseMessageType("""message m {
    required int64 id;
    optional binary name (UTF8);
    optional double score;
    optional int96 seen;
  }""")

  /** Rows in row groups of 5, with a bloom filter on `id`. */
  private def writeFile(rows: Int): Path =
    val f = Files.createTempFile("parqueteer_footer_", ".parquet")
    Files.delete(f)
    f.toFile.deleteOnExit()
    val writer = ExampleParquetWriter
      .builder(new HadoopPath(f.toString))
      .withType(message)
      .withRowGroupSize(1L)
      .withMinRowCountForPageSizeCheck(5)
      .withMaxRowCountForPageSizeCheck(5)
      .withBloomFilterEnabled("id", true)
      .withExtraMetaData(java.util.Map.of("owner", "tests"))
      .build()
    val factory = new SimpleGroupFactory(message)
    try
      (0 until rows).foreach { i =>
        val group = factory.newGroup().append("id", i.toLong)
        writer.write(if i % 3 == 0 then group
        else group.append("name", s"n$i").append("score", i / 2.0))
      }
    finally writer.close()
    f

  private def readInfo(f: Path): FooterInfo =
    FooterReader.readFooterInfo(new LocalInputFile(f).newStream(), Files.size(f))

  private def serialized(raw: FileMetaData): Array[Byte] =
    val out = new ByteArrayOutputStream()
    Util.writeFileMetaData(raw, out)
    out.toByteArray

  /** A file that is only a footer. */
  private def footerFile(footer: Array[Byte], magic: String = "PAR1"): Path =
    val f = Files.createTempFile("parqueteer_footer_only_", ".parquet")
    f.toFile.deleteOnExit()
    val length = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footer.length).array()
    Files.write(f, magic.getBytes("US-ASCII") ++ footer ++ length ++ magic.getBytes("US-ASCII"))

  private def readByParquetJava(footer: Array[Byte]): ParquetMetadata =
    new ParquetMetadataConverter().readParquetMetadata(
      new ByteArrayInputStream(footer),
      ParquetMetadataConverter.NO_FILTER
    )

  // toPrettyJSON leaves some fields out, so those are compared by hand.
  private def described(meta: ParquetMetadata): (String, List[Any]) =
    ParquetMetadata.toPrettyJSON(meta) -> meta.getBlocks.asScala.toList.flatMap { block =>
      List(block.getRowIndexOffset, block.getOrdinal, block.getPath) ++
        block.getColumns.asScala.flatMap(c =>
          List(
            Option(c.getStatistics).map(_.toString),
            c.getBloomFilterOffset,
            Option(c.getColumnIndexReference).map(r => (r.getOffset, r.getLength)),
            Option(c.getOffsetIndexReference).map(r => (r.getOffset, r.getLength))
          )
        )
    }

  "readFooterInfo" should "derive the metadata parquet-java reads itself, with the raw footer" in {
    val info = readInfo(writeFile(rows = 12))
    info.blocks.map(_.getRowIndexOffset) shouldBe List(0L, 5L, 10L)
    info.version shouldBe "1.0"
    info.createdBy should startWith("parquet-mr")
    info.raw.map(_.getRow_groups.size) shouldBe Some(3)
    described(info.metadata) shouldBe described(readByParquetJava(serialized(info.raw.get)))
  }

  it should "treat the deprecated statistics of old writers as parquet-java does" in {
    val raw = readInfo(writeFile(rows = 12)).raw.get
    raw.setCreated_by("parquet-mr version 1.6.0")
    raw.unsetColumn_orders()
    raw.getRow_groups.asScala.flatMap(_.getColumns.asScala).foreach { chunk =>
      val stats = chunk.getMeta_data.getStatistics
      if stats.isSetMin_value then
        stats.setMin(stats.getMin_value)
        stats.setMax(stats.getMax_value)
        stats.unsetMin_value()
        stats.unsetMax_value()
    }
    val footer = serialized(raw)
    val blocks = readInfo(footerFile(footer)).metadata
    described(blocks) shouldBe described(readByParquetJava(footer))
    val chunks = blocks.getBlocks.get(0).getColumns.asScala
    chunks.find(_.getPath.toDotString == "id").get.getStatistics.hasNonNullValue shouldBe true
    chunks.find(_.getPath.toDotString == "name").get.getStatistics.hasNonNullValue shouldBe false
  }

  it should "read a footer without row groups" in {
    val info = readInfo(writeFile(rows = 0))
    info.blocks shouldBe Nil
    info.metadata.getFileMetaData.getKeyValueMetaData.get("owner") shouldBe "tests"
  }

  it should "fail on a truncated footer as parquet-java does" in {
    val footer = serialized(readInfo(writeFile(rows = 12)).raw.get)
    (1 until footer.length by 37).foreach { length =>
      val cut      = footer.take(length)
      val expected = Try(readByParquetJava(cut)).failed.get
      val actual   = Try(readInfo(footerFile(cut))).failed.get
      actual.getClass shouldBe expected.getClass
      actual.getMessage shouldBe expected.getMessage
    }
  }

  it should "reject an encrypted footer by its magic" in {
    val footer = serialized(readInfo(writeFile(rows = 1)).raw.get)
    val error  = the[IOException] thrownBy readInfo(footerFile(footer, magic = "PARE"))
    error.getMessage shouldBe "File does not end with PAR1 magic bytes — not a valid Parquet file"
  }

  it should "fail without keys on a column encrypted with the footer key" in {
    val raw = readInfo(writeFile(rows = 1)).raw.get
    raw.setEncryption_algorithm(EncryptionAlgorithm.AES_GCM_V1(new AesGcmV1()))
    raw.getRow_groups
      .get(0)
      .getColumns
      .get(0)
      .setCrypto_metadata(
        ColumnCryptoMetaData.ENCRYPTION_WITH_FOOTER_KEY(new EncryptionWithFooterKey())
      )
    val result = Try(readInfo(footerFile(serialized(raw))))
    result should matchPattern { case Failure(_: ParquetCryptoRuntimeException) => }
    result.failed.get.getMessage shouldBe "Column encrypted with footer key: No keys available"
  }
end FooterReaderTest
