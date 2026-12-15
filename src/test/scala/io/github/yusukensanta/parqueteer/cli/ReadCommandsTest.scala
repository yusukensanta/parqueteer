package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec

class ReadCommandsTest extends CliTestSupport:

  // ── executeRead branch coverage ────────────────────────────────────────

  "executeRead" should "keep --parallel with --filter and print no fallback warning" in {
    var seen: Option[ReadConfig] = None
    val repo                     = new FakeParquetRepository():
      override def readContent(file: ParquetFile, config: ReadConfig) =
        seen = Some(config)
        super.readContent(file, config)
    val (code, stderr) = captureStderr {
      ReadCommands.executeRead(
        newService(repo),
        ReadCommand(
          "/tmp/test.parquet",
          maxRows = None,
          columns = None,
          filter = Some("id > 0"),
          format = OutputFormat.Table,
          parallelism = 4,
          streaming = false
        ),
        defaultOpts
      )
    }
    code shouldBe 0
    stderr should not include "--filter disables parallel mode"
    seen.map(_.parallelism) shouldBe Some(4)
  }

  it should "use streaming for NDJSON format" in {
    ReadCommands.executeRead(
      newService(),
      ReadCommand(
        "/tmp/test.parquet",
        maxRows = None,
        columns = None,
        filter = None,
        format = OutputFormat.NDJSON,
        parallelism = 1,
        streaming = false
      ),
      quietOpts
    ) shouldBe 0
  }

  it should "use streaming when streaming flag is set" in {
    ReadCommands.executeRead(
      newService(),
      ReadCommand(
        "/tmp/test.parquet",
        maxRows = None,
        columns = None,
        filter = None,
        format = OutputFormat.CSV,
        parallelism = 1,
        streaming = true
      ),
      quietOpts
    ) shouldBe 0
  }
end ReadCommandsTest
