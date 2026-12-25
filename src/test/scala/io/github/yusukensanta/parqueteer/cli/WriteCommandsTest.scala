package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.{
  HadoopParquetRepository,
  ParquetRepository
}
import io.github.yusukensanta.parqueteer.core.services.ParquetService
import org.scalatest.flatspec.AnyFlatSpec
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.file.Files
import scala.util.{Failure, Success, Try}

class WriteCommandsTest extends CliTestSupport:

  // ── performConvert ─────────────────────────────────────────────────────

  "performConvert" should "reject unsupported extension pairs" in {
    val result = WriteCommands.performConvert(
      newService(),
      "input.txt",
      "output.xml",
      ConversionConfig()
    )
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("Unsupported conversion")
  }

  it should "refuse to overwrite an existing file when converting parquet to a text format" in {
    val tmpFile = java.nio.file.Files.createTempFile("pqt-convert-guard", ".csv")
    try
      java.nio.file.Files.writeString(tmpFile, "PREEXISTING")
      val result = WriteCommands.performConvert(
        new ParquetService(new LocalOutputRepository()),
        "input.parquet",
        tmpFile.toString,
        ConversionConfig()
      )
      result.isLeft shouldBe true
      result.left.toOption.get.userMessage should include("already exists")
      java.nio.file.Files.readString(tmpFile) shouldBe "PREEXISTING"
    finally java.nio.file.Files.deleteIfExists(tmpFile)
  }

  it should "stream parquet to text output at a cloud URI through the repository" in {
    val sink = new java.io.ByteArrayOutputStream()
    val repo = new FakeParquetRepository():
      override def createOutputStream(
          location: StorageLocation
      ): scala.util.Try[java.io.OutputStream] =
        location shouldBe S3Location("bucket", "out/data.csv")
        scala.util.Success(sink)
    val result = WriteCommands.performConvert(
      newService(repo),
      "input.parquet",
      "s3://bucket/out/data.csv",
      ConversionConfig()
    )
    result shouldBe Right(())
    sink.toString("UTF-8").linesIterator.toList shouldBe List("id,name", "1,Alice")
  }

  it should "refuse an existing cloud text output with OutputExists" in {
    var opened = false
    val repo   = new FakeParquetRepository():
      override def outputExists(location: StorageLocation): scala.util.Try[Boolean] =
        scala.util.Success(true)
      override def createOutputStream(
          location: StorageLocation
      ): scala.util.Try[java.io.OutputStream] =
        opened = true
        scala.util.Success(new java.io.ByteArrayOutputStream())
    val result = WriteCommands.performConvert(
      newService(repo),
      "input.parquet",
      "gs://bucket/data.ndjson",
      ConversionConfig()
    )
    result shouldBe Left(ParqueteerError.OutputExists("gs://bucket/data.ndjson"))
    opened shouldBe false
  }

  it should "delete a partial cloud text output when the read fails" in {
    var deleted: List[String] = Nil
    val repo                  = new FakeParquetRepository(
      contentResult = scala.util.Failure(new java.io.IOException("corrupt footer"))
    ):
      override def createOutputStream(
          location: StorageLocation
      ): scala.util.Try[java.io.OutputStream] =
        scala.util.Success(new java.io.ByteArrayOutputStream())
      override def deleteFile(location: StorageLocation): scala.util.Try[Unit] =
        deleted = deleted :+ location.path
        scala.util.Success(())
    val result = WriteCommands.performConvert(
      newService(repo),
      "input.parquet",
      "s3://bucket/out.json",
      ConversionConfig()
    )
    result.isLeft shouldBe true
    deleted shouldBe List(S3Location("bucket", "out.json").path)
  }

  // ── performConvert: local text output on the real file system ──────────

  private def inTempDir[A](test: java.nio.file.Path => A): A =
    val dir = Files.createTempDirectory("pqt-text-out")
    try test(dir)
    finally
      val paths = Files.walk(dir)
      try
        paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => p.toFile.delete(): Unit)
      finally paths.close()

  /** The real local file I/O, with fake rows; `rows` runs in place of the parquet read. */
  private class LocalOutputRepository(
      rows: (Map[String, CellValue] => Unit) => Try[Long] = process =>
        defaultContent.rows.foreach(process); Success(1L)
  ) extends HadoopParquetRepository():

    override def streamContent(file: ParquetFile, config: ReadConfig)(
        process: Map[String, CellValue] => Unit
    ): Try[Long] = rows(process)

  private def convertTo(
      out: java.nio.file.Path,
      repo: ParquetRepository = new LocalOutputRepository()
  ): Either[ParqueteerError, Unit] =
    WriteCommands.performConvert(
      new ParquetService(repo),
      "input.parquet",
      out.toString,
      ConversionConfig()
    )

  private def filesIn(dir: java.nio.file.Path): List[String] =
    dir.toFile.list().toList.sorted

  it should "write a local text output, creating missing directories and no side files" in
    inTempDir { dir =>
      val out = dir.resolve("a/b/out.csv")
      convertTo(out) shouldBe Right(())
      Files.readString(out).linesIterator.toList shouldBe List("id,name", "1,Alice")
      filesIn(out.getParent) shouldBe List("out.csv")
    }

  it should "return OutputExists when another process creates the local output after the check" in
    inTempDir { dir =>
      val out  = dir.resolve("out.csv")
      val repo = new LocalOutputRepository():
        override def outputExists(location: StorageLocation): Try[Boolean] =
          val before = super.outputExists(location)
          Files.writeString(out, "OTHER")
          before
      val result = convertTo(out, repo)
      result shouldBe Left(ParqueteerError.OutputExists(out.toString))
      result.left.toOption.get.exitCode shouldBe 8
      Files.readString(out) shouldBe "OTHER"
    }

  it should "return OutputExists for a dangling symlink and leave it alone" in
    inTempDir { dir =>
      val out = Files.createSymbolicLink(dir.resolve("out.csv"), dir.resolve("nowhere"))
      convertTo(out) shouldBe Left(ParqueteerError.OutputExists(out.toString))
      filesIn(dir) shouldBe List("out.csv")
    }

  it should "write a local text output through a symlinked directory" in
    inTempDir { dir =>
      val target = Files.createDirectory(dir.resolve("target"))
      val link   = Files.createSymbolicLink(dir.resolve("link"), target)
      convertTo(link.resolve("out.csv")) shouldBe Right(())
      convertTo(link.resolve("sub/out.csv")) shouldBe Right(())
      filesIn(target) shouldBe List("out.csv", "sub")
    }

  it should "resolve '..' after a symlink in a local text output as the operating system does" in
    inTempDir { dir =>
      val other = Files.createDirectories(dir.resolve("other/target")).getParent
      val out   = Files
        .createSymbolicLink(dir.resolve("link"), other.resolve("target"))
        .resolve("../out.csv")
      convertTo(out) shouldBe Right(())
      filesIn(other) shouldBe List("out.csv", "target")
      filesIn(dir) shouldBe List("link", "other")
      convertTo(out) shouldBe Left(ParqueteerError.OutputExists(out.toString))
    }

  it should "keep a leading space in the name of a local text output" in {
    val out     = java.nio.file.Paths.get(" pqt683-lead.csv")
    val trimmed = java.nio.file.Paths.get("pqt683-lead.csv")
    try
      convertTo(out) shouldBe Right(())
      Files.exists(out) shouldBe true
      Files.exists(trimmed) shouldBe false
    finally List(out, trimmed).foreach(Files.deleteIfExists)
  }

  it should "suggest a full disk for a failed write to a local text output only" in {
    def writeError(outputPath: String): String =
      val repo = new FakeParquetRepository():
        override def createOutputStream(location: StorageLocation): Try[java.io.OutputStream] =
          Success(new java.io.OutputStream:
            override def write(b: Int): Unit = throw new java.io.IOException("refused"))
      WriteCommands
        .performConvert(newService(repo), "input.parquet", outputPath, ConversionConfig())
        .left
        .toOption
        .get
        .userMessage
    writeError("pqt683-full.csv") should include("write error (disk full or broken pipe)")
    val cloud = writeError("s3://bucket/out.csv")
    cloud should include("Output stream write error")
    cloud should not include "disk full"
  }

  it should "delete the partial local output when the read fails, whatever the file name" in
    inTempDir { dir =>
      val failing = new LocalOutputRepository(process =>
        defaultContent.rows.foreach(process); Failure(new java.io.IOException("corrupt page"))
      )
      // Hadoop's Path rejects a relative name with a colon in its first element.
      List(dir.resolve("out.csv"), java.nio.file.Paths.get("pqt683:partial.csv"))
        .foreach { out =>
          val result = convertTo(out, failing)
          withClue(out.toString) {
            try
              result.left.toOption.get.userMessage should include("corrupt page")
              Files.exists(out) shouldBe false
            finally Files.deleteIfExists(out)
          }
        }
    }

  it should "report an output path below a file as an I/O error, not as an existing output" in
    inTempDir { dir =>
      val plain = Files.writeString(dir.resolve("plain"), "keep")
      val error = convertTo(plain.resolve("out.csv")).left.toOption.get
      error.exitCode shouldBe 1
      error.userMessage should include(plain.toString)
      Files.readString(plain) shouldBe "keep"
    }

  it should "name an unwritable output directory, unless the output exists there" in
    inTempDir { dir =>
      val readOnly = Files.createDirectory(dir.resolve("ro"))
      val existing = Files.writeString(readOnly.resolve("existing.csv"), "keep")
      readOnly.toFile.setWritable(false)
      try
        assume(!Files.isWritable(readOnly), "running as root")
        val error = convertTo(readOnly.resolve("out.csv")).left.toOption.get
        error.exitCode shouldBe 1
        error.userMessage should include(s"Output directory is not writable: $readOnly")
        convertTo(existing) shouldBe Left(ParqueteerError.OutputExists(existing.toString))
      finally readOnly.toFile.setWritable(true)
    }

  it should "treat a file:// output as an invalid location instead of creating a 'file:' directory" in
    inTempDir { dir =>
      val result = WriteCommands.performConvert(
        newService(new FakeParquetRepository()),
        "input.parquet",
        s"file://$dir/out.csv",
        ConversionConfig()
      )
      result.left.toOption.get shouldBe a[ParqueteerError.InvalidLocation]
      filesIn(dir) shouldBe Nil
    }

  // ── executeMerge ───────────────────────────────────────────────────────

  "executeMerge" should "reject unwritable cloud-like but check local paths" in
    WriteCommands.executeMerge(
      newService(),
      MergeCommand(
        List("/tmp/a.parquet"),
        "s3://bucket/merged.parquet",
        CompressionType.Snappy,
        SchemaMode.Strict,
        dryRun = false
      ),
      quietOpts
    )

  it should "show dry-run summary without writing" in {
    val out = new java.io.ByteArrayOutputStream()
    Console.withOut(new java.io.PrintStream(out)) {
      WriteCommands.executeMerge(
        newService(),
        MergeCommand(
          List("/tmp/a.parquet", "/tmp/b.parquet"),
          "s3://bucket/merged.parquet",
          CompressionType.Snappy,
          SchemaMode.Strict,
          dryRun = true
        ),
        quietOpts
      )
    }
    val output = out.toString("UTF-8")
    output should include("Dry run")
    output should include("2 files")
  }

  // ── executeWrite ───────────────────────────────────────────────────────

  "executeWrite" should "show dry-run preview without writing" in {
    val tmpFile = java.nio.file.Files.createTempFile("pqt-test", ".json")
    try
      java.nio.file.Files.writeString(tmpFile, """[{"id":1,"name":"Alice"}]""")
      val out = new ByteArrayOutputStream()
      Console.withOut(new PrintStream(out)) {
        WriteCommands.executeWrite(
          newService(),
          WriteCommand(
            tmpFile.toString,
            "s3://bucket/out.parquet",
            InputFormat.Json,
            CompressionType.Snappy,
            rowGroupSize = None,
            dryRun = true
          ),
          quietOpts
        )
      }
      val output = out.toString("UTF-8")
      output should include("Dry run")
      output should include("s3://bucket/out.parquet")
      output should include("id")
    finally java.nio.file.Files.deleteIfExists(tmpFile)
  }

  it should "return error when dry-run input file not found" in {
    val (code, stderr) = captureStderr {
      WriteCommands.executeWrite(
        newService(),
        WriteCommand(
          "/nonexistent/input.json",
          "s3://bucket/out.parquet",
          InputFormat.Json,
          CompressionType.Snappy,
          rowGroupSize = None,
          dryRun = true
        ),
        quietOpts
      )
    }
    code should not be 0
    stderr should include("Failed to write file")
  }

  // ── executeConvert ─────────────────────────────────────────────────────

  "executeConvert" should "show dry-run preview for non-parquet input" in {
    val input = java.nio.file.Files.createTempFile("input", ".csv")
    input.toFile.deleteOnExit()
    java.nio.file.Files.writeString(input, "id\n1\n")
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      WriteCommands.executeConvert(
        newService(),
        ConvertCommand(
          input.toString,
          "output.parquet",
          CompressionType.Zstd,
          maxRows = None,
          dryRun = true
        ),
        quietOpts
      )
    }
    val output = out.toString("UTF-8")
    output should include("Dry run")
    output should include(input.toString)
    output should include("output.parquet")
    output should include("csv")
  }

  it should "show dry-run preview for parquet input" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      WriteCommands.executeConvert(
        newService(),
        ConvertCommand(
          "input.parquet",
          "output.parquet",
          CompressionType.Snappy,
          maxRows = None,
          dryRun = true
        ),
        quietOpts
      )
    }
    val output = out.toString("UTF-8")
    output should include("Dry run")
    output should include("input.parquet")
    output should include("output.parquet")
  }

  it should "return non-zero for unsupported conversion extension pair" in {
    val (code, stderr) = captureStderr {
      WriteCommands.executeConvert(
        newService(),
        ConvertCommand(
          "input.txt",
          "output.xml",
          CompressionType.Snappy,
          maxRows = None,
          dryRun = false
        ),
        quietOpts
      )
    }
    code should not be 0
    stderr should include("Unsupported conversion")
  }

  // ── writeConfigFor ───────────────────────────────────────────────────────

  "WriteCommands.writeConfigFor" should "keep writer defaults when no flags are given" in {
    WriteCommands.writeConfigFor(CompressionType.Zstd, None, WriterOptions()) shouldBe
      WriteConfig(compressionType = CompressionType.Zstd)
  }

  it should "apply row group size, page size and dictionary flags" in {
    val cfg = WriteCommands.writeConfigFor(
      CompressionType.Snappy,
      Some(64L * 1024 * 1024),
      WriterOptions(pageSize = Some(8192), dictionary = false)
    )
    cfg.rowGroupSize shouldBe 64L * 1024 * 1024
    cfg.pageSize shouldBe 8192
    cfg.enableDictionary shouldBe false
  }
end WriteCommandsTest
