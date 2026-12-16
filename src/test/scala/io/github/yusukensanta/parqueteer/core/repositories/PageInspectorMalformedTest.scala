package io.github.yusukensanta.parqueteer.core.repositories

import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.format.{DataPageHeader, Encoding, PageHeader, PageType, Util}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.internal.column.columnindex.{
  BoundaryOrder,
  ColumnIndexBuilder,
  OffsetIndexBuilder
}
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.schema.MessageTypeParser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayOutputStream, IOException}
import java.nio.ByteBuffer
import java.nio.file.Files
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** `metadata --pages` / `--index` against crafted, malformed page headers and indexes. */
class PageInspectorMalformedTest extends AnyFlatSpec with Matchers:

  private def header(compressed: Int): Array[Byte] =
    val h = new PageHeader(PageType.DATA_PAGE, 8, compressed)
    h.setData_page_header(new DataPageHeader(1, Encoding.PLAIN, Encoding.RLE, Encoding.RLE))
    val out = new ByteArrayOutputStream()
    Util.writePageHeader(h, out)
    out.toByteArray

  private def walk(bytes: Array[Byte], end: Long, column: String = "c") =
    val f = Files.createTempFile("parqueteer_malformed_", ".bin")
    f.toFile.deleteOnExit()
    Files.write(f, bytes)
    Using.resource(new LocalInputFile(f).newStream())(
      PageInspector.walkPageHeaders(_, 0L, end, column)
    )

  "walkPageHeaders" should "read well-formed headers and skip their payloads" in {
    val first  = header(3) ++ Array[Byte](1, 2, 3)
    val second = header(0)
    val pages  = walk(first ++ second, (first.length + second.length).toLong)
    pages.map(_.offset) shouldBe List(0L, first.length.toLong)
    pages.map(_.compressedBytes) shouldBe List(3, 0)
  }

  it should "reject a negative page size that points back at the same header" in {
    // A size of minus the header length would seek back to offset 0 and re-read
    // the same header forever if nothing rejected it.
    val len   = header(-1).length
    val bytes = header(-len)
    bytes.length shouldBe len
    val ex = intercept[IOException](walk(bytes, 100L, "a.b"))
    ex.getMessage should include("'a.b'")
    ex.getMessage should include("offset 0")
    ex.getMessage should include(s"must not be negative but was: ${-len}")
    ex.getCause shouldBe a[org.apache.parquet.format.InvalidParquetMetadataException]
  }

  it should "reject any negative page size, even one that would still move forward" in {
    val bytes = header(-1) ++ Array.fill[Byte](16)(0)
    intercept[IOException](walk(bytes, bytes.length.toLong)).getMessage should include(
      "must not be negative but was: -1"
    )
  }

  it should "sanitize the column path it puts in the message" in {
    val ex = intercept[IOException](walk(header(-1), 100L, "evil\u001b[2Jname"))
    ex.getMessage should not include "\u001b"
  }

  private lazy val chunk: ColumnChunkMetaData =
    val message = MessageTypeParser.parseMessageType("message m { required int64 id; }")
    val f       = Files.createTempFile("parqueteer_idx_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(message).build()
    try writer.write(new SimpleGroupFactory(message).newGroup().append("id", 1L))
    finally writer.close()
    val in = HadoopInputFile.fromPath(
      new HadoopPath(f.getAbsolutePath),
      new org.apache.hadoop.conf.Configuration()
    )
    Using.resource(ParquetFileReader.open(in))(_.getFooter.getBlocks.get(0).getColumns.get(0))

  private def long(v: Long) =
    val b = ByteBuffer.allocate(8).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    b.putLong(v).flip()
    b

  private lazy val oneColumnPage = ColumnIndexBuilder.build(
    chunk.getPrimitiveType,
    BoundaryOrder.ASCENDING,
    List(java.lang.Boolean.FALSE).asJava,
    List(java.lang.Long.valueOf(0L)).asJava,
    List(long(5L)).asJava,
    List(long(9L)).asJava
  )

  private def offsets(n: Int) =
    val b = OffsetIndexBuilder.getBuilder()
    (0 until n).foreach(i => b.add(100L * i, 100, 10L * i))
    b.build()

  "joinIndexes" should "list every offset-index page when the column index is shorter" in {
    // Before the fix this threw IndexOutOfBoundsException from getNullPages.get(1).
    val pi = PageInspector.joinIndexes(chunk, Some(oneColumnPage), Some(offsets(3))).get
    pi.pages.map(_.offset) shouldBe List(Some(0L), Some(100L), Some(200L))
    pi.pages.head.minValue shouldBe Some("5")
    pi.pages.head.maxValue shouldBe Some("9")
    pi.pages.head.isNullPage shouldBe Some(false)
    pi.pages.tail.foreach { p =>
      p.isNullPage shouldBe None
      p.nullCount shouldBe None
      p.minValue shouldBe None
      p.maxValue shouldBe None
    }
  }

  it should "stop at the offset index when the column index is longer" in {
    val threeColumnPages = ColumnIndexBuilder.build(
      chunk.getPrimitiveType,
      BoundaryOrder.ASCENDING,
      List.fill(3)(java.lang.Boolean.FALSE).asJava,
      List.fill(3)(java.lang.Long.valueOf(0L)).asJava,
      List(long(1L), long(2L), long(3L)).asJava,
      List(long(1L), long(2L), long(3L)).asJava
    )
    val pi = PageInspector.joinIndexes(chunk, Some(threeColumnPages), Some(offsets(1))).get
    pi.pages.map(p => (p.offset, p.minValue)) shouldBe List((Some(0L), Some("1")))
  }

  it should "use the column index's length when there is no offset index" in {
    val pi = PageInspector.joinIndexes(chunk, Some(oneColumnPage), None).get
    pi.pages.map(_.minValue) shouldBe List(Some("5"))
    pi.pages.head.offset shouldBe None
  }

  it should "return None when the chunk has neither index" in {
    PageInspector.joinIndexes(chunk, None, None) shouldBe None
  }
end PageInspectorMalformedTest
