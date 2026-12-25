package io.github.yusukensanta.parqueteer.config

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Success
import java.nio.file.{Files, Path}

class ConfigurationManagerTest extends AnyFlatSpec with Matchers:

  private def newTempDir(): Path =
    Files.createTempDirectory("parqueteer-config-test-")

  private def deleteRecursively(dir: Path): Unit =
    if Files.exists(dir) then
      Files
        .walk(dir)
        .sorted(java.util.Comparator.reverseOrder())
        .forEach(Files.delete(_))

  "ConfigurationManager" should "create default config if not exists" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configPath = tempDir.resolve("config.yaml").toString

    val result = manager.loadConfig(Some(configPath))
    result shouldBe a[Success[?]]

    // Cleanup
    deleteRecursively(tempDir)
  }

  "ConfigurationManager.validate" should "report config-not-found for nonexistent path" in {
    val manager = new ConfigurationManager()
    val result  = manager.validate(Some("/nonexistent/path/config.yaml"))
    result.isSuccess shouldBe true
    result.get should not be empty
    result.get.head should include("not found")
  }

  it should "return empty issues for valid config" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(
      configFile,
      """|cloud:
         |  s3:
         |    defaultRegion: "us-east-1"
         |    useSsl: true
         |    bufferSize: "64MB"
         |    multipartThreshold: "100MB"
         |  gcs:
         |    bufferSize: "64MB"
         |    chunkSize: "32MB"
         |  azure:
         |    bufferSize: "64MB"
         |output:
         |  defaultFormat: "table"
         |  maxRows: 1000
         |  precision: 2
         |  showNulls: true
         |  colorOutput: true
         |performance:
         |  readBufferSize: "64MB"
         |  writeBufferSize: "64MB"
         |  maxConcurrency: 4
         |  enableCaching: true
         |  cacheSize: "256MB"
         |logging:
         |  level: "INFO"
         |  enableConsole: true
         |  enableStructured: false
         |""".stripMargin
    )

    val result = manager.validate(Some(configFile.toString))
    result.isSuccess shouldBe true
    result.get shouldBe empty

    deleteRecursively(tempDir)
  }

  it should "warn about use_ssl: false (dead security field)" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(
      configFile,
      """|cloud:
         |  s3:
         |    defaultRegion: "us-east-1"
         |    useSsl: false
         |    bufferSize: "64MB"
         |    multipartThreshold: "100MB"
         |  gcs:
         |    bufferSize: "64MB"
         |    chunkSize: "32MB"
         |  azure:
         |    bufferSize: "64MB"
         |output:
         |  defaultFormat: "table"
         |  maxRows: 1000
         |  precision: 2
         |  showNulls: true
         |  colorOutput: true
         |performance:
         |  readBufferSize: "64MB"
         |  writeBufferSize: "64MB"
         |  maxConcurrency: 4
         |  enableCaching: true
         |  cacheSize: "256MB"
         |logging:
         |  level: "INFO"
         |  enableConsole: true
         |  enableStructured: false
         |""".stripMargin
    )

    val result = manager.validate(Some(configFile.toString))
    result.isSuccess shouldBe true
    result.get.exists(_.contains("use_ssl")) shouldBe true

    deleteRecursively(tempDir)
  }

  it should "warn about non-default performance fields" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(
      configFile,
      """|cloud:
         |  s3:
         |    useSsl: true
         |    bufferSize: "64MB"
         |    multipartThreshold: "100MB"
         |  gcs:
         |    bufferSize: "64MB"
         |    chunkSize: "32MB"
         |  azure:
         |    bufferSize: "64MB"
         |output:
         |  defaultFormat: "table"
         |  maxRows: 1000
         |  precision: 2
         |  showNulls: true
         |  colorOutput: true
         |performance:
         |  readBufferSize: "64MB"
         |  writeBufferSize: "64MB"
         |  maxConcurrency: 8
         |  enableCaching: true
         |  cacheSize: "256MB"
         |logging:
         |  level: "INFO"
         |  enableConsole: true
         |  enableStructured: false
         |""".stripMargin
    )

    val result = manager.validate(Some(configFile.toString))
    result.isSuccess shouldBe true
    result.get.exists(_.contains("max_concurrency")) shouldBe true

    deleteRecursively(tempDir)
  }

  it should "parse auto-generated snake_case config (roundtrip)" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configPath = tempDir.resolve("config.yaml").toString

    // First call: file absent → createDefaultConfig writes snake_case YAML
    manager.loadConfig(Some(configPath)) shouldBe a[Success[?]]

    // Second call: file exists → parseConfigFile must decode snake_case keys
    val result = manager.loadConfig(Some(configPath))
    result shouldBe a[Success[?]]

    val config = result.get
    config.cloud.s3.defaultRegion shouldBe None
    config.cloud.s3.useSsl shouldBe true
    config.cloud.s3.bufferSize shouldBe "64MB"
    config.cloud.s3.multipartThreshold shouldBe "100MB"
    config.output.defaultFormat shouldBe "table"
    config.output.maxRows shouldBe None
    config.performance.readBufferSize shouldBe "64MB"
    config.performance.enableCaching shouldBe true
    config.logging.level shouldBe "INFO"
    config.logging.enableConsole shouldBe true

    deleteRecursively(tempDir)
  }

  it should "parse explicit snake_case YAML keys" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(
      configFile,
      """|cloud:
         |  s3:
         |    default_region: "eu-west-1"
         |    use_ssl: false
         |    buffer_size: "128MB"
         |    multipart_threshold: "200MB"
         |  gcs:
         |    project_id: "my-project"
         |    buffer_size: "32MB"
         |    chunk_size: "16MB"
         |  azure:
         |    account_name: "myaccount"
         |    auth_method: "service_principal"
         |    buffer_size: "32MB"
         |output:
         |  default_format: "json"
         |  max_rows: 500
         |  precision: 4
         |  show_nulls: false
         |  color_output: false
         |performance:
         |  read_buffer_size: "32MB"
         |  write_buffer_size: "32MB"
         |  max_concurrency: 8
         |  enable_caching: false
         |  cache_size: "128MB"
         |logging:
         |  level: "DEBUG"
         |  enable_console: false
         |  enable_structured: true
         |""".stripMargin
    )

    val result = manager.loadConfig(Some(configFile.toString))
    result shouldBe a[Success[?]]

    val config = result.get
    config.cloud.s3.defaultRegion shouldBe Some("eu-west-1")
    config.cloud.s3.useSsl shouldBe false
    config.cloud.s3.bufferSize shouldBe "128MB"
    config.cloud.s3.multipartThreshold shouldBe "200MB"
    config.cloud.gcs.projectId shouldBe Some("my-project")
    config.cloud.gcs.bufferSize shouldBe "32MB"
    config.cloud.gcs.chunkSize shouldBe "16MB"
    config.cloud.azure.accountName shouldBe Some("myaccount")
    config.output.defaultFormat shouldBe "json"
    config.output.maxRows shouldBe Some(500L)
    config.output.precision shouldBe 4
    config.output.showNulls shouldBe false
    config.output.colorOutput shouldBe false
    config.performance.readBufferSize shouldBe "32MB"
    config.performance.maxConcurrency shouldBe 8
    config.performance.enableCaching shouldBe false
    config.logging.level shouldBe "DEBUG"
    config.logging.enableConsole shouldBe false
    config.logging.enableStructured shouldBe true

    deleteRecursively(tempDir)
  }

  it should "fail for malformed YAML" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("bad.yaml")
    Files.writeString(configFile, "output:\n  default_format: [unclosed")

    val result = manager.validate(Some(configFile.toString))
    result.isFailure shouldBe true
    result.failed.get.getMessage should include("Invalid YAML syntax")

    deleteRecursively(tempDir)
  }

  it should "return default AppConfig for an empty config file" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("empty.yaml")
    Files.writeString(configFile, "")

    val result = manager.loadConfig(Some(configFile.toString))
    result.isSuccess shouldBe true

    deleteRecursively(tempDir)
  }

  it should "return default AppConfig for a whitespace-only config file" in {
    val manager    = new ConfigurationManager()
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("blank.yaml")
    Files.writeString(configFile, "   \n  \n")

    val result = manager.loadConfig(Some(configFile.toString))
    result.isSuccess shouldBe true

    deleteRecursively(tempDir)
  }

  "ConfigurationManager.resolvedConfigPath" should "prefer explicit path over env default" in {
    val manager  = new ConfigurationManager()
    val explicit = "/explicit/config.yaml"
    manager.resolvedConfigPath(Some(explicit)) shouldBe explicit
  }

  private def loadYaml(yaml: String): scala.util.Try[AppConfig] =
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(configFile, yaml)
    try new ConfigurationManager().loadConfig(Some(configFile.toString))
    finally deleteRecursively(tempDir)

  "ConfigurationManager partial files" should "fill omitted sections and fields with their defaults" in {
    val config = loadYaml("output:\n  max_rows: 10\n").get
    config.output shouldBe OutputConfig(maxRows = Some(10L))
    config.cloud shouldBe CloudConfig()
    config.performance shouldBe PerformanceConfig()
    config.logging shouldBe LoggingConfig()
  }

  it should "fill omitted fields inside a nested section" in {
    val config = loadYaml("cloud:\n  s3:\n    endpoint_url: \"http://localhost:9000\"\n").get
    config.cloud.s3 shouldBe S3Config(endpointUrl = Some("http://localhost:9000"))
    config.cloud.gcs shouldBe GCSConfig()
  }

  it should "treat an empty section as all defaults" in {
    loadYaml("output:\nlogging:\n  level: DEBUG\n").get shouldBe
      AppConfig(logging = LoggingConfig(level = "DEBUG"))
  }

  it should "treat a file with only comments as all defaults" in {
    loadYaml("# nothing set yet\n# output:\n#   max_rows: 10\n").get shouldBe AppConfig()
  }

  it should "still reject a field of the wrong type" in {
    val result = loadYaml("output:\n  max_rows: lots\n")
    result.isFailure shouldBe true
    result.failed.get.getMessage should include("Failed to parse configuration")
  }

  it should "report no warnings when validating a partial file" in {
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(configFile, "output:\n  max_rows: 10\n")
    try
      new ConfigurationManager().validate(Some(configFile.toString)) shouldBe scala.util.Success(
        Nil
      )
    finally deleteRecursively(tempDir)
  }

  private def validateYaml(yaml: String): List[String] =
    val tempDir    = newTempDir()
    val configFile = tempDir.resolve("config.yaml")
    Files.writeString(configFile, yaml)
    try new ConfigurationManager().validate(Some(configFile.toString)).get
    finally deleteRecursively(tempDir)

  "ConfigurationManager.validate warnings" should "report unknown keys at every level" in {
    val yaml =
      """|output: {max_row: 10, max_rows: 5}
         |cloud:
         |  s3: {regoin: "us-east-1"}
         |  aws: {profile: "x"}
         |extra: 1
         |""".stripMargin
    validateYaml(yaml) shouldBe List(
      "unknown key 'output.max_row' is ignored",
      "unknown key 'cloud.s3.regoin' is ignored",
      "unknown key 'cloud.aws' is ignored",
      "unknown key 'extra' is ignored"
    )
    loadYaml(yaml).get.output.maxRows shouldBe Some(5L)
  }

  it should "report unapplied settings that differ from their default" in {
    validateYaml(
      """|output: {precision: 3, show_nulls: true, max_rows: 5}
         |cloud: {gcs: {projectId: "p"}, s3: {profile: "dev"}}
         |logging: {level: "DEBUG"}
         |""".stripMargin
    ) shouldBe List(
      "cloud.gcs.project_id: 'p' is not applied",
      "output.precision: 3 is not applied",
      "logging.level: 'DEBUG' is not applied"
    )
  }

  it should "strip control characters from keys and values" in {
    validateYaml(
      "\"evil\\e[31m\\nkey\": 1\nlogging: {level: \"a\\e[2J\\rb\"}\n"
    ) shouldBe List(
      "unknown key 'evil[31m key' is ignored",
      "logging.level: 'a[2J b' is not applied"
    )
  }
end ConfigurationManagerTest
