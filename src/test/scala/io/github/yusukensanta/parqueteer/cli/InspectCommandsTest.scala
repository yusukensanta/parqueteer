package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import java.io.{ByteArrayOutputStream, PrintStream}
import scala.util.{Success, Try}

class InspectCommandsTest extends CliTestSupport:

  // ── executeInfo ────────────────────────────────────────────────────────

  "executeInfo" should "return 0 on success with quiet" in {
    InspectCommands.executeInfo(
      newService(),
      InfoCommand("/tmp/test.parquet", OutputFormat.Table, verbose = false),
      quietOpts
    ) shouldBe 0
  }

  it should "return error exit code on failure" in {
    val repo = new FakeParquetRepository(
      schemaResult = scala.util.Failure(new java.io.FileNotFoundException("/nope")),
      metadataResult = scala.util.Failure(new java.io.FileNotFoundException("/nope"))
    )
    val (code, _) = captureStderr {
      InspectCommands.executeInfo(
        newService(repo),
        InfoCommand("/nope", OutputFormat.Table, verbose = false),
        quietOpts
      )
    }
    code should not be 0
  }

  // ── executeValidate ────────────────────────────────────────────────────

  "executeValidate" should "sanitize the issues, which quote parquet-mr's messages" in {
    val repo = new FakeParquetRepository(
      validateResult = Success(List("bad column a\u001b[2J\u009b\u202e\rb"))
    )
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(repo),
        ValidateCommand("/tmp/a.parquet"),
        defaultOpts
      )
    }
    code shouldBe 1
    out should include("  - bad column a[2J b\n")
  }

  it should "return 0 for valid file" in {
    InspectCommands.executeValidate(
      newService(),
      ValidateCommand("/tmp/test.parquet", verbose = false, deep = false),
      quietOpts
    ) shouldBe 0
  }

  it should "return 1 for file with issues" in {
    val repo = new FakeParquetRepository(
      validateResult = Success(List("column mismatch"))
    )
    InspectCommands.executeValidate(
      newService(repo),
      ValidateCommand("/tmp/test.parquet", verbose = false, deep = false),
      quietOpts
    ) shouldBe 1
  }

  // ── executeCount ───────────────────────────────────────────────────────

  "executeCount" should "return 0 on success" in {
    InspectCommands.executeCount(
      newService(),
      CountCommand("/tmp/test.parquet", OutputFormat.Table),
      quietOpts
    ) shouldBe 0
  }

  // ── executeMetadata ────────────────────────────────────────────────────

  "executeMetadata" should "return 0 on success" in {
    InspectCommands.executeMetadata(
      newService(),
      MetadataCommand("/tmp/test.parquet", OutputFormat.Table),
      quietOpts
    ) shouldBe 0
  }

  it should "pass --extended through to the repository" in {
    var seen: Option[Boolean] = None
    val repo                  = new FakeParquetRepository():
      override def readDetailedMetadata(
          file: ParquetFile,
          options: MetadataOptions
      ): Try[ParquetMetadataReport] =
        seen = Some(options.extended)
        super.readDetailedMetadata(file, options)
    InspectCommands.executeMetadata(
      newService(repo),
      MetadataCommand("/tmp/test.parquet", OutputFormat.Table, extended = true),
      quietOpts
    )
    seen shouldBe Some(true)
    InspectCommands.executeMetadata(
      newService(repo),
      MetadataCommand("/tmp/test.parquet", OutputFormat.Table),
      quietOpts
    )
    seen shouldBe Some(false)
  }

  it should "print the table report unless quiet" in {
    val out  = new ByteArrayOutputStream()
    val code = Console.withOut(new PrintStream(out)) {
      InspectCommands.executeMetadata(
        newService(),
        MetadataCommand("/tmp/test.parquet", OutputFormat.Table),
        defaultOpts
      )
    }
    code shouldBe 0
    out.toString should include("File Metadata")
  }

  it should "print JSON when requested" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      InspectCommands.executeMetadata(
        newService(),
        MetadataCommand("/tmp/test.parquet", OutputFormat.JSON),
        defaultOpts
      )
    }
    out.toString should include("\"keyValueMetadata\"")
  }

  it should "return error code on failure" in {
    val repo = new FakeParquetRepository(
      detailedMetadataResult = scala.util.Failure(new java.io.IOException("disk error"))
    )
    val (code, _) = captureStderr {
      InspectCommands.executeMetadata(
        newService(repo),
        MetadataCommand("/nope", OutputFormat.Table),
        quietOpts
      )
    }
    code should not be 0
  }

  // ── executeStats ───────────────────────────────────────────────────────

  "executeStats" should "return 0 on success" in {
    InspectCommands.executeStats(
      newService(),
      StatsCommand("/tmp/test.parquet", OutputFormat.Table),
      quietOpts
    ) shouldBe 0
  }

  it should "return error code on failure" in {
    val repo = new FakeParquetRepository(
      statsResult = scala.util.Failure(new java.io.IOException("disk error"))
    )
    val (code, _) = captureStderr {
      InspectCommands.executeStats(
        newService(repo),
        StatsCommand("/nope", OutputFormat.Table),
        quietOpts
      )
    }
    code should not be 0
  }

  // ── executeSchemaInfo ──────────────────────────────────────────────────

  "executeSchemaInfo" should "return 2 when filePath is empty" in {
    val (code, stderr) = captureStderr {
      InspectCommands.executeSchemaInfo(
        newService(),
        SchemaCommand(""),
        quietOpts
      )
    }
    code shouldBe 2
    stderr should include("schema requires a file path")
  }

  it should "return 0 when filePath is valid" in {
    InspectCommands.executeSchemaInfo(
      newService(),
      SchemaCommand("/tmp/test.parquet"),
      quietOpts
    ) shouldBe 0
  }

  // ── executeSchemaDiff ──────────────────────────────────────────────────

  "executeSchemaDiff" should "return 0 when schemas are identical" in {
    InspectCommands.executeSchemaDiff(
      newService(),
      SchemaDiffCommand("/tmp/a.parquet", "/tmp/b.parquet"),
      quietOpts
    ) shouldBe 0
  }

  it should "return error code when schema read fails" in {
    val repo = new FakeParquetRepository(
      schemaResult = scala.util.Failure(new java.io.FileNotFoundException("/nope")),
      metadataResult = scala.util.Failure(new java.io.FileNotFoundException("/nope"))
    )
    val (code, stderr) = captureStderr {
      InspectCommands.executeSchemaDiff(
        newService(repo),
        SchemaDiffCommand("/nope", "/nope"),
        quietOpts
      )
    }
    code should not be 0
    stderr should include("Failed to diff schemas")
  }

  it should "output JSON diff when format is JSON" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      InspectCommands.executeSchemaDiff(
        newService(),
        SchemaDiffCommand("/tmp/a.parquet", "/tmp/b.parquet", OutputFormat.JSON),
        defaultOpts
      )
    }
    out.toString("UTF-8") should include("{")
  }

  it should "output table diff when format is Table" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      InspectCommands.executeSchemaDiff(
        newService(),
        SchemaDiffCommand("/tmp/a.parquet", "/tmp/b.parquet", OutputFormat.Table),
        defaultOpts
      )
    }
    out.toString("UTF-8") should not be empty
  }

  // ── validate --expect-schema ─────────────────────────────────────────────

  private def contractFile(json: String): String =
    val f = java.nio.file.Files.createTempFile("parqueteer_contract_", ".json")
    f.toFile.deleteOnExit()
    java.nio.file.Files.writeString(f, json)
    f.toString

  private val matchingContract =
    """{"columns": [{"name": "id", "dataType": "INT64", "optional": false}]}"""

  "executeValidate --expect-schema" should "accept the contract that `schema --format json` produces" in {
    val schemaJson = CliOutputFormatter
      .formatSchemaJson(
        ParquetFile(LocalPath("/tmp/test.parquet"), schema = Some(defaultSchema))
      )
      .spaces2
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand("/tmp/test.parquet", expectSchema = Some(contractFile(schemaJson))),
        defaultOpts
      )
    }
    code shouldBe 0
    out should include("matches")
  }

  it should "exit 4 and print the diff when the schema differs" in {
    val contract = contractFile(
      """{"columns": [
        |  {"name": "id", "dataType": "INT32", "optional": false},
        |  {"name": "email", "dataType": "STRING", "optional": true}
        |]}""".stripMargin
    )
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand("/tmp/test.parquet", expectSchema = Some(contract)),
        defaultOpts
      )
    }
    code shouldBe 4
    out should include("does not match")
    out should include("email")
  }

  it should "exit 3 when the contract file does not exist" in {
    val (code, err) = captureStderr {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand("/tmp/test.parquet", expectSchema = Some("/nonexistent/contract.json")),
        quietOpts
      )
    }
    code shouldBe 3
    err should include("Failed to check schema contract")
  }

  it should "exit 2 when the contract is not a schema document" in {
    val (code, err) = captureStderr {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand(
          "/tmp/test.parquet",
          expectSchema = Some(contractFile("""{"columns": 1}"""))
        ),
        quietOpts
      )
    }
    code shouldBe 2
    err should include("schema contract")
  }

  it should "skip the contract check when integrity validation already failed" in {
    val repo = new FakeParquetRepository(validateResult = Success(List("corrupt page")))
    InspectCommands.executeValidate(
      newService(repo),
      ValidateCommand("/tmp/test.parquet", expectSchema = Some("/nonexistent/contract.json")),
      quietOpts
    ) shouldBe 1
  }

  "executeValidateMulti --expect-schema" should "exit 4, like single-file validate, when any matched file breaks the contract" in {
    val contract =
      contractFile("""{"columns": [{"name": "id", "dataType": "STRING", "optional": false}]}""")
    val (code, out) = captureStdout {
      InspectCommands.executeValidateMulti(
        newService(),
        List("/tmp/a.parquet", "/tmp/b.parquet"),
        ValidateCommand("/tmp/*.parquet", expectSchema = Some(contract)),
        defaultOpts
      )
    }
    code shouldBe 4
    out should include("does not match")
  }

  it should "pass when every matched file matches the contract" in {
    InspectCommands.executeValidateMulti(
      newService(),
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      ValidateCommand("/tmp/*.parquet", expectSchema = Some(contractFile(matchingContract))),
      quietOpts
    ) shouldBe 0
  }

  // ── validate --assert ────────────────────────────────────────────────────

  private def asserts(
      checks: String*
  ): List[io.github.yusukensanta.parqueteer.core.services.StatsAssertion] =
    checks.toList.map(c =>
      io.github.yusukensanta.parqueteer.core.services.StatsAssertion
        .parse(c)
        .fold(e => fail(e), identity)
    )

  "executeValidate --assert" should "exit 0 and print each passing check" in {
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand(
          "/tmp/test.parquet",
          asserts = asserts("rows > 0", "id.nulls == 0", "id.max <= 100")
        ),
        defaultOpts
      )
    }
    code shouldBe 0
    out should include("✓ assert rows > 0 (actual 1)")
    out should include("✓ assert id.max <= 100 (actual 100)")
  }

  it should "exit 1 when any check fails, still reporting all of them" in {
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand("/tmp/test.parquet", asserts = asserts("id.min >= 5", "rows > 0")),
        defaultOpts
      )
    }
    code shouldBe 1
    out should include("✗ assert id.min >= 5 (actual 1)")
    out should include("✓ assert rows > 0")
  }

  it should "prefer the contract mismatch exit code (4) when both checks fail" in {
    val contract =
      contractFile("""{"columns": [{"name": "id", "dataType": "STRING", "optional": false}]}""")
    val (code, out) = captureStdout {
      InspectCommands.executeValidate(
        newService(),
        ValidateCommand(
          "/tmp/test.parquet",
          expectSchema = Some(contract),
          asserts = asserts("rows > 5")
        ),
        defaultOpts
      )
    }
    code shouldBe 4
    out should include("does not match")
    out should include("✗ assert rows > 5")
  }

  "executeValidateMulti --assert" should "fail when a check fails on any matched file" in {
    InspectCommands.executeValidateMulti(
      newService(),
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      ValidateCommand("/tmp/*.parquet", asserts = asserts("rows > 5")),
      quietOpts
    ) shouldBe 1
    InspectCommands.executeValidateMulti(
      newService(),
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      ValidateCommand("/tmp/*.parquet", asserts = asserts("rows == 1")),
      quietOpts
    ) shouldBe 0
  }

  // ── validate: single-file and multi-file behave the same ─────────────────

  private val mismatchedContract =
    """{"columns": [{"name": "id", "dataType": "STRING", "optional": false}]}"""

  // Each case runs through both entry points: (label, run).
  private val validatePaths: List[(String, (ValidateCommand, GlobalOptions) => Int)] = List(
    "executeValidate" -> ((cmd, opts) => InspectCommands.executeValidate(newService(), cmd, opts)),
    "executeValidateMulti" -> ((cmd, opts) =>
      InspectCommands.executeValidateMulti(
        newService(),
        List("/tmp/a.parquet", "/tmp/b.parquet"),
        cmd,
        opts
      )
    )
  )

  validatePaths.foreach { case (label, run) =>
    s"$label (shared checks)" should "still run the asserts when the contract cannot be read" in {
      val ((code, out), err) = captureStderr {
        captureStdout {
          run(
            ValidateCommand(
              "/tmp/a.parquet",
              expectSchema = Some("/nonexistent/contract.json"),
              asserts = asserts("rows > 5", "rows > 0")
            ),
            defaultOpts
          )
        }
      }
      code shouldBe 3
      err should include("/nonexistent/contract.json")
      out should include("✓ File /tmp/a.parquet is valid")
      out should include("✗ assert rows > 5 (actual 1)")
      out should include("✓ assert rows > 0 (actual 1)")
    }

    it should "print nothing under --quiet when every check passes" in {
      val ((code, out), err) = captureStderr {
        captureStdout {
          run(
            ValidateCommand(
              "/tmp/a.parquet",
              verbose = true,
              expectSchema = Some(contractFile(matchingContract)),
              asserts = asserts("rows > 0")
            ),
            quietOpts
          )
        }
      }
      code shouldBe 0
      out shouldBe ""
      err shouldBe ""
    }

    it should "print only the failures under --quiet" in {
      val (code, out) = captureStdout {
        run(
          ValidateCommand(
            "/tmp/a.parquet",
            verbose = true,
            expectSchema = Some(contractFile(mismatchedContract)),
            asserts = asserts("rows > 5", "rows > 0")
          ),
          quietOpts
        )
      }
      code shouldBe 4
      out should include("✗ Schema of /tmp/a.parquet does not match")
      out should include("✗ assert rows > 5 (actual 1)")
      out should not include "✓"
      out should not include "Total rows"
    }

    it should "report a check that cannot run on stderr under --quiet" in {
      val ((code, out), err) = captureStderr {
        captureStdout {
          run(
            ValidateCommand("/tmp/a.parquet", expectSchema = Some("/nonexistent/contract.json")),
            quietOpts
          )
        }
      }
      code shouldBe 3
      out shouldBe ""
      err should include("/nonexistent/contract.json")
    }
  }

  "executeValidateMulti" should "keep a contract mismatch when the statistics cannot be read" in {
    val repo = new FakeParquetRepository(
      statsResult = scala.util.Failure(new java.io.IOException("stats unreadable"))
    )
    val ((code, out), err) = captureStderr {
      captureStdout {
        InspectCommands.executeValidateMulti(
          newService(repo),
          List("/tmp/a.parquet", "/tmp/b.parquet"),
          ValidateCommand(
            "/tmp/*.parquet",
            expectSchema = Some(contractFile(mismatchedContract)),
            asserts = asserts("rows > 0")
          ),
          defaultOpts
        )
      }
    }
    code shouldBe 4
    out should include("✗ Schema of /tmp/b.parquet does not match")
    err should include("Error: /tmp/a.parquet:")
    err should include("stats unreadable")
  }

  "formatAssertResults" should "strip terminal control codes from footer statistics and the source" in {
    import io.github.yusukensanta.parqueteer.core.services.StatsAssertion
    val evil  = "Z\u001b]0;pwned\u0007\u001b[2J\r\nok"
    val stats = FileStats(
      columns = List(ColumnStats("name", "BINARY", 0L, Some(evil), Some(evil))),
      totalRows = 1L,
      rowGroupCount = 1L
    )
    def run(source: String): String =
      InspectCommands.formatAssertResults(
        List(StatsAssertion.evaluate(StatsAssertion.parse(source).toOption.get, stats))
      )
    val asText   = run("name.max <= \"zzz\"")
    val asNumber = run("name.min >= 0")
    val inSource = run("name.max <= \"\u001b[31m\"")
    for out <- List(asText, asNumber, inSource) do
      out.exists(c => c < ' ' || (c >= '\u007f' && c <= '\u009f')) shouldBe false
    asText should include("actual Z]0;pwned[2J  ok")
    asNumber should include("'Z]0;pwned[2J  ok' is not numeric")
    inSource should include("assert name.max <= \"[31m\"")
  }
end InspectCommandsTest
