package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.{Files, Path}

/**
 * parqueteer never overwrites: every write path must refuse an existing
 * output before writing, and must only ever clean up a file it created.
 */
class OutputNeverOverwrittenTest extends AnyFlatSpec with Matchers:

  private val service  = new ParquetService(new HadoopParquetRepository())
  private val Sentinel = "not mine to delete"

  private def tempDir(): Path =
    val d = Files.createTempDirectory("parqueteer_no_overwrite_")
    d.toFile.deleteOnExit()
    d

  private def existingOutput(dir: Path): String =
    val p = dir.resolve("out.parquet")
    Files.writeString(p, Sentinel)
    p.toString

  private def textFile(dir: Path, name: String, content: String): String =
    val p = dir.resolve(name)
    Files.writeString(p, content)
    p.toString

  private def parquetFile(dir: Path, name: String): String =
    val p = dir.resolve(name).toString
    service.writeFile(p, List(Map("id" -> CellValue.I64(1L)))) shouldBe Right(())
    p

  private def untouched(out: String): Unit =
    Files.readString(Path.of(out)) shouldBe Sentinel

  "A buffered write" should "refuse an existing output even when schema inference would fail first" in {
    val dir = tempDir()
    val out = existingOutput(dir)
    // No rows: inference fails before the writer would ever open the file.
    service.writeFile(out, Nil) shouldBe Left(ParqueteerError.OutputExists(out))
    untouched(out)
  }

  "A streaming write" should "refuse an existing output" in {
    val dir = tempDir()
    val out = existingOutput(dir)
    val in  = textFile(dir, "in.ndjson", """{"id": 1}""" + "\n")
    service.streamWriteDataFile(in, InputFormat.NDJson, out) shouldBe
      Left(ParqueteerError.OutputExists(out))
    untouched(out)
  }

  it should "delete its partial output when a row error message happens to say 'already exists'" in {
    val dir = tempDir()
    val out = dir.resolve("out.parquet").toString
    val in  =
      textFile(dir, "in.ndjson", """{"id": 1}""" + "\n" + """{"id": "already exists"}""" + "\n")
    val result = service.streamWriteDataFile(
      in,
      InputFormat.NDJson,
      out,
      explicitFields = Some(List(FieldSummary("id", "INT32", isOptional = false)))
    )
    result.isLeft shouldBe true
    result.left.toOption.get should not be a[ParqueteerError.OutputExists]
    Files.exists(Path.of(out)) shouldBe false
  }

  "A multi-file raw write" should "refuse an existing output" in {
    val dir = tempDir()
    val out = existingOutput(dir)
    val a   = textFile(dir, "a.ndjson", """{"id": 1}""" + "\n")
    val b   = textFile(dir, "b.ndjson", """{"id": 2}""" + "\n")
    service.writeMultiRawToParquet(
      List(a, b),
      InputFormat.NDJson,
      out,
      WriteConfig(),
      SchemaMode.Strict
    ) shouldBe
      Left(ParqueteerError.OutputExists(out))
    untouched(out)
  }

  "A parquet-to-parquet convert" should "refuse an existing output" in {
    val dir = tempDir()
    val in  = parquetFile(dir, "in.parquet")
    val out = existingOutput(dir)
    service.convertParquetFile(in, out, ConversionConfig()) shouldBe
      Left(ParqueteerError.OutputExists(out))
    untouched(out)
  }

  "A merge" should "refuse an existing output" in {
    val dir = tempDir()
    val a   = parquetFile(dir, "a.parquet")
    val b   = parquetFile(dir, "b.parquet")
    val out = existingOutput(dir)
    service.mergeFiles(List(a, b), out, WriteConfig(), SchemaMode.Strict) shouldBe
      Left(ParqueteerError.OutputExists(out))
    untouched(out)
  }
end OutputNeverOverwrittenTest
