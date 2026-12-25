package io.github.yusukensanta.parqueteer.fuzz

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.column.ParquetProperties.WriterVersion
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.{Files, Path}
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.util.Using

/**
 * Small valid parquet files: the seed corpus of the parquet fuzz targets, and the
 * pages that ParquetFooterFuzzer puts in front of its fuzzed footer.
 */
private[fuzz] object ParquetSamples:

  private val Magic = "PAR1".getBytes("US-ASCII")

  /** Bytes after the footer: its length (little-endian) and the magic number. */
  val TailBytes = 8

  private val flat = MessageTypeParser.parseMessageType(
    """message flat {
      |  required int64 id;
      |  optional binary name (UTF8);
      |  optional double score;
      |  optional int32 day (DATE);
      |  optional binary nothing (UTF8);
      |}""".stripMargin
  )

  private val types = MessageTypeParser.parseMessageType(
    """message types {
      |  optional boolean flag;
      |  optional float ratio;
      |  optional int96 legacy;
      |  optional int32 price (DECIMAL(9,2));
      |  optional fixed_len_byte_array(5) amount (DECIMAL(10,2));
      |  optional int64 at (TIMESTAMP(MICROS,true));
      |}""".stripMargin
  )

  private val nested = MessageTypeParser.parseMessageType(
    """message nested {
      |  optional group tags (LIST) { repeated group list { optional binary element (UTF8); } }
      |  optional group attrs (MAP) {
      |    repeated group key_value { required binary key (UTF8); optional int32 value; }
      |  }
      |}""".stripMargin
  )

  private def flatRow(g: Group, i: Int): Unit =
    g.append("id", i.toLong)
    if i % 3 != 0 then g.append("name", s"n${i % 4}").append("score", i / 2.0).append("day", i)

  private def typesRow(g: Group, i: Int): Unit =
    g.append("flag", i % 2 == 0).append("ratio", i.toFloat).append("price", i * 100)
    g.append("legacy", Binary.fromConstantByteArray(Array.fill[Byte](12)(i.toByte)))
    g.append("amount", Binary.fromConstantByteArray(Array[Byte](0, 0, 0, 1, i.toByte)))
    g.append("at", i * 1000000L)

  private def nestedRow(g: Group, i: Int): Unit =
    val tags = g.addGroup("tags")
    (0 until i % 3).foreach(t => tags.addGroup("list").append("element", s"t$t"))
    g.addGroup("attrs").addGroup("key_value").append("key", s"k$i").append("value", i)

  private def file(schema: MessageType, rows: Int, row: (Group, Int) => Unit)(
      configure: ExampleParquetWriter.Builder => ExampleParquetWriter.Builder
  ): Array[Byte] =
    val dir = Files.createTempDirectory("parqueteer_fuzz_sample_")
    val out = dir.resolve("sample.parquet")
    try
      // The raw local file system writes no .crc file next to the output.
      val conf = new Configuration()
      conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
      val builder =
        ExampleParquetWriter.builder(new HadoopPath(out.toUri)).withType(schema).withConf(conf)
      Using.resource(configure(builder).build()) { writer =>
        val groups = new SimpleGroupFactory(schema)
        (0 until rows).foreach { i =>
          val group = groups.newGroup()
          row(group, i)
          writer.write(group)
        }
      }
      Files.readAllBytes(out)
    finally
      Files.deleteIfExists(out)
      Files.delete(dir)

  end file

  /** Several pages per column, dictionary pages, column and offset indexes. */
  private lazy val flatFile: Array[Byte] =
    file(flat, 20, flatRow)(_.withPageRowCountLimit(10))

  lazy val files: List[(String, Array[Byte])] = List(
    "flat"     -> flatFile,
    "v2_bloom" -> file(flat, 10, flatRow)(
      _.withWriterVersion(WriterVersion.PARQUET_2_0)
        .withCompressionCodec(CompressionCodecName.GZIP)
        .withBloomFilterEnabled("name", true)
        .withBloomFilterNDV("name", 4L)
    ),
    "types"  -> file(types, 4, typesRow)(_.withDictionaryEncoding(false)),
    "nested" -> file(nested, 5, nestedRow)(identity),
    "empty"  -> file(flat, 0, flatRow)(identity)
  )

  /** The thrift footer of a valid file, without its length and the magic number. */
  def footerOf(parquet: Array[Byte]): Array[Byte] =
    val end = parquet.length - TailBytes
    parquet.slice(end - footerLength(parquet), end)

  def footerLength(parquet: Array[Byte]): Int =
    ByteBuffer.wrap(parquet).order(ByteOrder.LITTLE_ENDIAN).getInt(parquet.length - TailBytes)

  private lazy val pages: Array[Byte] =
    flatFile.dropRight(TailBytes + footerLength(flatFile))

  /** A file with the pages and indexes of the "flat" sample and the given footer. */
  def withFooter(footer: Array[Byte]): Array[Byte] =
    val length = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footer.length).array
    pages ++ footer ++ length ++ Magic

end ParquetSamples

/**
 * Writes the seed corpora, named as ClusterFuzzLite expects, into the directory
 * given as the only argument. .clusterfuzzlite/build.sh runs it.
 */
object ParquetSeedCorpus:

  def main(args: Array[String]): Unit =
    val out = Path.of(args(0))
    zip(out.resolve("ParquetFileFuzzer_seed_corpus.zip"), ParquetSamples.files)
    zip(
      out.resolve("ParquetFooterFuzzer_seed_corpus.zip"),
      ParquetSamples.files.map((name, bytes) => name -> ParquetSamples.footerOf(bytes))
    )

  private def zip(target: Path, entries: List[(String, Array[Byte])]): Unit =
    Using.resource(new ZipOutputStream(Files.newOutputStream(target))) { out =>
      entries.foreach { (name, bytes) =>
        out.putNextEntry(new ZipEntry(name))
        out.write(bytes)
        out.closeEntry()
      }
    }
end ParquetSeedCorpus
