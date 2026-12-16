package io.github.yusukensanta.parqueteer.config

import io.circe.{ACursor, Decoder, Encoder, JsonObject}
import io.circe.derivation.{Configuration, ConfiguredDecoder}
import io.circe.generic.semiauto.deriveEncoder
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import java.nio.file.{Files, Path, Paths}
import scala.util.{Success, Try}
import java.util.Locale

case class AppConfig(
    cloud: CloudConfig = CloudConfig(),
    output: OutputConfig = OutputConfig(),
    performance: PerformanceConfig = PerformanceConfig(),
    logging: LoggingConfig = LoggingConfig()
)

case class CloudConfig(
    s3: S3Config = S3Config(),
    gcs: GCSConfig = GCSConfig(),
    azure: AzureConfig = AzureConfig()
)

case class S3Config(
    defaultRegion: Option[String] = None,
    profile: Option[String] = None,
    endpointUrl: Option[String] = None,
    useSsl: Boolean = true,
    bufferSize: String = "64MB",
    multipartThreshold: String = "100MB"
)

case class GCSConfig(
    projectId: Option[String] = None,
    credentialsFile: Option[String] = None,
    bufferSize: String = "64MB",
    chunkSize: String = "32MB"
)

case class AzureConfig(
    accountName: Option[String] = None,
    bufferSize: String = "64MB"
)

case class OutputConfig(
    defaultFormat: String = "table",
    maxRows: Option[Long] = None,
    precision: Int = 2,
    showNulls: Boolean = true,
    colorOutput: Boolean = true
)

case class PerformanceConfig(
    readBufferSize: String = "64MB",
    writeBufferSize: String = "64MB",
    maxConcurrency: Int = 4,
    enableCaching: Boolean = true,
    cacheSize: String = "256MB"
)

case class LoggingConfig(
    level: String = "INFO",
    file: Option[String] = None,
    enableConsole: Boolean = true,
    enableStructured: Boolean = false
)

object AppConfig:
  private val snakeToCamelRe = "_([a-z\\d])".r

  private def normalizeKeys(cursor: ACursor): ACursor =
    cursor.withFocus(_.mapObject { obj =>
      JsonObject.fromIterable(obj.toIterable.map { case (k, v) =>
        snakeToCamelRe.replaceAllIn(k, m => m.group(1).toUpperCase(Locale.ROOT)) -> v
      })
    })

  // Every field has a default, and a config file should only need the
  // settings the user wants to change: a missing field or section falls back
  // to its default instead of failing the whole file (plain deriveDecoder
  // ignores defaults, so `output: {max_rows: 10}` used to be rejected with
  // "Missing required field .cloud").
  private given Configuration = Configuration.default.withDefaults

  given Decoder[S3Config]    = ConfiguredDecoder.derived[S3Config].prepare(normalizeKeys)
  given Encoder[S3Config]    = deriveEncoder[S3Config]
  given Decoder[GCSConfig]   = ConfiguredDecoder.derived[GCSConfig].prepare(normalizeKeys)
  given Encoder[GCSConfig]   = deriveEncoder[GCSConfig]
  given Decoder[AzureConfig] = ConfiguredDecoder.derived[AzureConfig].prepare(normalizeKeys)
  given Encoder[AzureConfig] = deriveEncoder[AzureConfig]
  given Decoder[CloudConfig] = ConfiguredDecoder.derived[CloudConfig].prepare(normalizeKeys)
  given Encoder[CloudConfig] = deriveEncoder[CloudConfig]

  given Decoder[OutputConfig] =
    ConfiguredDecoder.derived[OutputConfig].prepare(normalizeKeys)
  given Encoder[OutputConfig] = deriveEncoder[OutputConfig]

  given Decoder[PerformanceConfig] =
    ConfiguredDecoder.derived[PerformanceConfig].prepare(normalizeKeys)
  given Encoder[PerformanceConfig] = deriveEncoder[PerformanceConfig]

  given Decoder[LoggingConfig] =
    ConfiguredDecoder.derived[LoggingConfig].prepare(normalizeKeys)
  given Encoder[LoggingConfig] = deriveEncoder[LoggingConfig]
  given Decoder[AppConfig]     = ConfiguredDecoder.derived[AppConfig].prepare(normalizeKeys)
  given Encoder[AppConfig]     = deriveEncoder[AppConfig]

end AppConfig

class ConfigurationManager:

  private val defaultConfigPath =
    Paths.get(System.getProperty("user.home"), ".parqueteer", "config.yaml")

  def loadConfig(configPath: Option[String] = None): Try[AppConfig] =
    val configFile = Paths.get(resolvedConfigPath(configPath))
    if !Files.exists(configFile) then Success(AppConfig())
    else parseConfigFile(configFile)

  private def parseConfigFile(configFile: Path): Try[AppConfig] =
    import io.circe.yaml.v12.parser

    Try(
      Files.readString(configFile, java.nio.charset.StandardCharsets.UTF_8)
    ).flatMap { yamlContent =>
      // Blank or comment-only files have no YAML document at all (the parser
      // reports "no document found"); treat them as "nothing set".
      val noDocument = yamlContent.linesIterator.forall { line =>
        val t = line.trim
        t.isEmpty || t.startsWith("#")
      }
      if noDocument then Success(AppConfig())
      else
        Try {
          parser.parse(yamlContent) match
            case Right(json) =>
              json.as[AppConfig] match
                case Right(config) => config
                case Left(error)   =>
                  throw new RuntimeException(
                    s"Failed to parse configuration: ${CredentialRedactor.redact(error.getMessage)}",
                    error
                  )
            case Left(error) =>
              throw new RuntimeException(
                s"Invalid YAML syntax: ${CredentialRedactor.redact(error.getMessage)}",
                error
              )
        }
    }

  end parseConfigFile

  def validate(configPath: Option[String] = None): Try[List[String]] =
    val configFile = Paths.get(resolvedConfigPath(configPath))
    if !Files.exists(configFile) then
      Success(
        List(
          s"Config file not found: $configFile (using defaults)"
        )
      )
    else
      // A file that can't be parsed is an error, not a warning: `config --validate`
      // must exit non-zero for it, so leave it as a Failure for the caller.
      parseConfigFile(configFile).map(deadFieldWarnings)

  private def deadFieldWarnings(cfg: AppConfig): List[String] =
    val warnings = List.newBuilder[String]
    val s3       = cfg.cloud.s3
    if !s3.useSsl then
      warnings += "cloud.s3.use_ssl: false has no effect — SSL is controlled by the endpoint URL scheme (use http:// prefix in endpoint_url to disable SSL)"
    if s3.bufferSize != "64MB" then
      warnings += s"cloud.s3.buffer_size: '${s3.bufferSize}' is not yet implemented; set fs.s3a.buffer.dir via HADOOP_CONF_DIR instead"
    if s3.multipartThreshold != "100MB" then
      warnings += s"cloud.s3.multipart_threshold: '${s3.multipartThreshold}' is not yet implemented"
    val perf = cfg.performance
    if perf.maxConcurrency != 4 then
      warnings += s"performance.max_concurrency: ${perf.maxConcurrency} is not yet implemented; use --parallelism flag per command instead"
    if perf.readBufferSize != "64MB" then
      warnings += s"performance.read_buffer_size: '${perf.readBufferSize}' is not yet implemented"
    if perf.writeBufferSize != "64MB" then
      warnings += s"performance.write_buffer_size: '${perf.writeBufferSize}' is not yet implemented"
    warnings.result()

  def resolvedConfigPath(configPath: Option[String]): String =
    configPath
      .orElse(EnvConfig.configPath)
      .getOrElse(defaultConfigPath.toString)
end ConfigurationManager
