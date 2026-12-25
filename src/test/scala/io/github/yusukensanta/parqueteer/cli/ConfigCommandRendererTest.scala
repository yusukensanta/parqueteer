package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.GlobalOptions
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.file.Files

class ConfigCommandRendererTest extends AnyFlatSpec with Matchers:

  "ConfigCommandRenderer.render" should "return 0 for config display in quiet mode" in {
    val cmd  = ConfigCommand(validate = false)
    val opts = GlobalOptions(quiet = true)
    ConfigCommandRenderer.render(cmd, opts) shouldBe 0
  }

  it should "return 0 for config validate with no config file (quiet mode)" in {
    val cmd  = ConfigCommand(validate = true)
    val opts = GlobalOptions(quiet = true, configPath = Some("/nonexistent/path.yaml"))
    ConfigCommandRenderer.render(cmd, opts) shouldBe 0
  }

  it should "return 0 for config display (non-quiet)" in {
    val cmd  = ConfigCommand(validate = false)
    val opts = GlobalOptions(quiet = false)
    ConfigCommandRenderer.render(cmd, opts) shouldBe 0
  }

  it should "return 0 for config validate when no file exists (success with issues)" in {
    val cmd  = ConfigCommand(validate = true)
    val opts = GlobalOptions(configPath = Some("/nonexistent/path/config.yaml"))
    ConfigCommandRenderer.render(cmd, opts) shouldBe 0
  }

  private def configFile(content: String): String =
    val p = Files.createTempFile("parqueteer_config_", ".yaml")
    p.toFile.deleteOnExit()
    Files.writeString(p, content)
    p.toString

  private def validateWithStderr(path: String): (Int, String) =
    val err  = new ByteArrayOutputStream()
    val opts = GlobalOptions(quiet = true, configPath = Some(path))
    val prev = System.err
    System.setErr(new PrintStream(err, true))
    try (ConfigCommandRenderer.render(ConfigCommand(validate = true), opts), err.toString)
    finally System.setErr(prev)

  it should "return 1 and report the error for config validate on malformed YAML" in {
    val (code, err) = validateWithStderr(configFile("output:\n  default_format: [unclosed"))
    code shouldBe 1
    err should include("Config error: Invalid YAML syntax")
  }

  it should "return 1 for config validate when a field has the wrong type" in {
    val (code, err) = validateWithStderr(configFile("output:\n  max_rows: not-a-number\n"))
    code shouldBe 1
    err should include("Config error: Failed to parse configuration")
  }

  it should "return 0 for config validate on a well-formed file" in {
    val complete =
      """|cloud:
         |  s3: {default_region: "us-east-1", use_ssl: true, buffer_size: "64MB", multipart_threshold: "100MB"}
         |  gcs: {buffer_size: "64MB", chunk_size: "32MB"}
         |  azure: {buffer_size: "64MB"}
         |output: {default_format: "table", max_rows: 10, precision: 2, show_nulls: true, color_output: true}
         |performance: {read_buffer_size: "64MB", write_buffer_size: "64MB", max_concurrency: 4, enable_caching: true, cache_size: "256MB"}
         |logging: {level: "INFO", enable_console: true, enable_structured: false}
         |""".stripMargin
    validateWithStderr(configFile(complete)) shouldBe (0, "")
  }

  it should "print warnings and return 0 for unknown keys and unapplied settings" in {
    val path = configFile("cloud: {s3: {secret_key: abc}}\noutput: {precision: 3}\n")
    val out  = new ByteArrayOutputStream()
    val code = Console.withOut(out) {
      ConfigCommandRenderer.render(
        ConfigCommand(validate = true),
        GlobalOptions(configPath = Some(path))
      )
    }
    code shouldBe 0
    out.toString.linesIterator.toList shouldBe List(
      "  unknown key 'cloud.s3.secret_key' is ignored",
      "  output.precision: 3 is not applied"
    )
  }
end ConfigCommandRendererTest
