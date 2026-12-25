package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import java.io.{ByteArrayOutputStream, PrintStream}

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
        newService(),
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
