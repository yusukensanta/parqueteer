package io.github.yusukensanta.parqueteer.fuzz

import io.github.yusukensanta.parqueteer.core.models.{LocalPath, MetadataOptions, ParquetFile}
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import org.apache.parquet.format.Util
import org.apache.parquet.schema.InvalidSchemaException
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException}
import java.lang.reflect.Modifier
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch
import java.util.zip.ZipInputStream
import scala.concurrent.duration.*
import scala.util.Using

/**
 * Keeps the Jazzer targets honest between fuzzing runs: Jazzer can only drive a
 * class that exposes `public static fuzzerTestOneInput(byte[])`, and each target
 * must survive empty, malformed and hostile input without throwing.
 */
class FuzzTargetsTest extends AnyFlatSpec with Matchers:

  private val targets = List(
    "io.github.yusukensanta.parqueteer.fuzz.FilterParserFuzzer",
    "io.github.yusukensanta.parqueteer.fuzz.CsvParserFuzzer",
    "io.github.yusukensanta.parqueteer.fuzz.LtsvParserFuzzer",
    "io.github.yusukensanta.parqueteer.fuzz.SizeParserFuzzer",
    "io.github.yusukensanta.parqueteer.fuzz.ParquetFileFuzzer",
    "io.github.yusukensanta.parqueteer.fuzz.ParquetFooterFuzzer"
  )

  // As Jazzer does before the first input: loading the classes does not count as slow input.
  ParquetFileFuzzer.fuzzerInitialize()

  private val inputs: List[Array[Byte]] = List(
    "",
    "\u0000\u0001\u00ff",
    "a=1,b=\"unterminated",
    "col = 'x' AND (NOT y > 3 OR z IN (1,2",
    "a = 'it''s \\' OR b LIKE '%''",
    "id,name\n1,\"a\"\"b\"\n2",
    "k:v\tk2:v2\n:\t::",
    "1.5GB",
    "9999999999999999999999TB",
    "((((((((((((((((((((((((((((((((((((((((x=1))))))))))))))))))))))))))))))))))))))))"
  ).map(_.getBytes("UTF-8"))

  targets.foreach { name =>
    val short = name.substring(name.lastIndexOf('.') + 1)

    s"$short" should "expose the static entry point Jazzer looks for" in {
      val m = Class.forName(name).getMethod("fuzzerTestOneInput", classOf[Array[Byte]])
      Modifier.isStatic(m.getModifiers) shouldBe true
      Modifier.isPublic(m.getModifiers) shouldBe true
    }

    it should "accept empty, malformed and hostile input without throwing" in {
      val m = Class.forName(name).getMethod("fuzzerTestOneInput", classOf[Array[Byte]])
      inputs.foreach(in => m.invoke(null, in))
    }
  }

  private val flat = ParquetSamples.files.toMap.apply("flat")

  "The parquet samples" should "be valid files with pages, indexes and a footer" in {
    val options = MetadataOptions(extended = true, index = true, pages = true)
    ParquetSamples.files.foreach { (name, bytes) =>
      withClue(name) {
        val file = Files.createTempFile("parqueteer_sample_", ".parquet")
        try
          Files.write(file, bytes)
          val report = new HadoopParquetRepository()
            .readDetailedMetadata(ParquetFile(LocalPath(file.toString)), options)
            .get
          val chunks = report.rowGroups.flatMap(_.columns)
          if name == "empty" then chunks shouldBe empty
          else
            chunks should not be empty
            chunks.flatMap(_.pages).filter(_.nonEmpty) should have size chunks.size
            chunks.flatMap(_.pageIndex) should have size chunks.size
        finally Files.delete(file)
      }
    }
  }

  it should "survive being split into a footer and its framing" in {
    ParquetSamples.withFooter(ParquetSamples.footerOf(flat)) shouldBe flat
  }

  "ParquetSeedCorpus" should "write one zip of samples per parquet target" in {
    val dir = Files.createTempDirectory("parqueteer_seeds_")
    try
      ParquetSeedCorpus.main(Array(dir.toString))
      unzip(dir.resolve("ParquetFileFuzzer_seed_corpus.zip"))("flat") shouldBe flat
      unzip(dir.resolve("ParquetFooterFuzzer_seed_corpus.zip"))("flat") shouldBe
        ParquetSamples.footerOf(flat)
    finally
      dir.toFile.listFiles.foreach(f => Files.delete(f.toPath))
      Files.delete(dir)
  }

  private def unzip(zip: Path): Map[String, Array[Byte]] =
    Using.resource(new ZipInputStream(new ByteArrayInputStream(Files.readAllBytes(zip)))) { in =>
      Iterator
        .continually(in.getNextEntry)
        .takeWhile(_ != null)
        .map { entry =>
          val out = new ByteArrayOutputStream()
          in.transferTo(out)
          entry.getName -> out.toByteArray
        }
        .toMap
    }

  "The parquet targets" should "accept truncated and corrupted samples and leave no file behind" in {
    def leftovers = Path
      .of(System.getProperty("java.io.tmpdir"))
      .toFile
      .list
      .filter(_.startsWith("parqueteer_fuzz_"))
      .toSet
    val before = leftovers
    (0 until flat.length by 7).foreach { i =>
      ParquetFileFuzzer.fuzzerTestOneInput(flat.take(i))
      ParquetFileFuzzer.fuzzerTestOneInput(flat.updated(i, (flat(i) ^ 0x15).toByte))
    }
    leftovers -- before shouldBe empty
  }

  // A footer of one field, the schema, as a list of 2147483647 structs.
  private val oversizedList = Array(0x29, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07).map(_.toByte)

  it should "skip lists that declare more elements than the file has bytes" in {
    OversizedLists.in(ParquetSamples.withFooter(oversizedList)) shouldBe true
    ParquetFooterFuzzer.fuzzerTestOneInput(oversizedList)
    ParquetSamples.files.foreach((name, bytes) =>
      withClue(name)(OversizedLists.in(bytes) shouldBe false)
    )
  }

  it should "find an oversized list in a column or offset index" in {
    val chunk = Util
      .readFileMetaData(new ByteArrayInputStream(ParquetSamples.footerOf(flat)))
      .getRow_groups
      .get(0)
      .getColumns
      .get(0)
    // Field 1 of both indexes, as a list of 2147483647 structs.
    val huge = Array(0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07).map(_.toByte)
    List(chunk.getColumn_index_offset, chunk.getOffset_index_offset).foreach { offset =>
      offset should be > 0L
      OversizedLists.in(flat.patch(offset.toInt, huge, huge.length)) shouldBe true
    }
  }

  it should "fail on errors that are not a rejection of the file" in {
    import ParquetMetadataFuzzing.isRejection
    isRejection(new IOException("broken")) shouldBe true
    isRejection(new InvalidSchemaException("broken")) shouldBe true
    isRejection(new NumberFormatException("ours")) shouldBe false
    isRejection(new NullPointerException("ours")) shouldBe false
    isRejection(new IndexOutOfBoundsException("ours")) shouldBe false
    isRejection(new StackOverflowError()) shouldBe false
    isRejection(new OutOfMemoryError()) shouldBe false
  }

  it should "exclude parquet-java's parser errors, but not parqueteer code called by it" in {
    val parser = new StackTraceElement(classOf[Util].getName, "read", "Util.java", 1)
    val ours   = new StackTraceElement(getClass.getName, "callback", "Ours.scala", 1)
    isRejectionAt(new NullPointerException(), parser, ours) shouldBe true
    isRejectionAt(new NullPointerException(), ours, parser, ours) shouldBe false
  }

  it should "exclude only the known number error in the statistics" in {
    val stats = new StackTraceElement(
      "io.github.yusukensanta.parqueteer.core.repositories.StatsComputer$",
      "minMax",
      "StatsComputer.scala",
      1
    )
    val known = "Zero length BigInteger"
    isRejectionAt(new NumberFormatException(known), stats) shouldBe true
    isRejectionAt(new NumberFormatException("other"), stats) shouldBe false
    isRejectionAt(new NumberFormatException(known)) shouldBe false
  }

  private def isRejectionAt(e: Exception, frames: StackTraceElement*): Boolean =
    e.setStackTrace(frames.toArray)
    ParquetMetadataFuzzing.isRejection(e)

  "TimeLimit" should "fail an input that does not return, with the stack it is stuck in" in {
    val release = new CountDownLatch(1)
    try
      val e = intercept[TimeLimit.Exceeded](TimeLimit.run(100.millis)(release.await()))
      e.getStackTrace.map(_.getMethodName) should contain("await")
    finally release.countDown()
  }

  it should "rethrow what the input throws and return otherwise" in {
    intercept[StackOverflowError](TimeLimit.run(1.minute)(throw new StackOverflowError()))
    TimeLimit.run(1.minute)(())
  }
end FuzzTargetsTest
