package io.github.yusukensanta.parqueteer.config

import io.circe.{ACursor, Decoder, Encoder, Json, JsonObject}
import io.circe.derivation.{Configuration, ConfiguredDecoder}
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.*
import io.github.yusukensanta.parqueteer.core.models.CellValue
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

  private[config] def normalizeKey(key: String): String =
    snakeToCamelRe.replaceAllIn(key, m => m.group(1).toUpperCase(Locale.ROOT))

  private def normalizeKeys(cursor: ACursor): ACursor =
    cursor.withFocus(_.mapObject { obj =>
      JsonObject.fromIterable(obj.toIterable.map { case (k, v) =>
        normalizeKey(k) -> v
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

  // Every setting with its value, keyed by its path as written in the config
  // file, e.g. "cloud.s3.use_ssl".
  private[parqueteer] def settings(config: AppConfig): List[(String, Json)] =
    def walk(json: Json, path: String): List[(String, Json)] =
      json.asObject match
        case None          => List(path -> json)
        case Some(section) =>
          section.toList.flatMap { case (key, value) =>
            val name = "[A-Z]".r.replaceAllIn(key, m => "_" + m.matched.toLowerCase(Locale.ROOT))
            walk(value, if path.isEmpty then name else s"$path.$name")
          }
    walk(config.asJson, "")

end AppConfig

class ConfigurationManager:

  private val defaultConfigPath =
    Paths.get(System.getProperty("user.home"), ".parqueteer", "config.yaml")

  def loadConfig(configPath: Option[String] = None): Try[AppConfig] =
    val configFile = Paths.get(resolvedConfigPath(configPath))
    if !Files.exists(configFile) then Success(AppConfig())
    else parseConfigFile(configFile).map { case (_, config) => config }

  private def parseConfigFile(configFile: Path): Try[(Json, AppConfig)] =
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
      if noDocument then Success((Json.obj(), AppConfig()))
      else
        Try {
          parser.parse(yamlContent) match
            case Right(json) =>
              json.as[AppConfig] match
                case Right(config) => (json, config)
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
      parseConfigFile(configFile).map { case (json, config) =>
        unknownKeyWarnings(json) ++ unappliedSettingWarnings(config)
      }

  // Decoding ignores keys it doesn't know, so a typo such as `max_row` would
  // otherwise pass unnoticed. A warning rather than strict decoding: a file
  // with extra keys has always loaded and must keep loading.
  private def unknownKeyWarnings(file: Json): List[String] =
    def walk(json: Json, known: Json, path: List[String]): List[String] =
      (json.asObject, known.asObject) match
        case (Some(section), Some(knownSection)) =>
          section.toList.flatMap { case (key, value) =>
            val keyPath = path :+ key
            knownSection(AppConfig.normalizeKey(key)) match
              case Some(knownValue) => walk(value, knownValue, keyPath)
              case None             =>
                // No "key: ..." form: the redactor would blank the text after "secret_key:".
                List(s"unknown key '${CellValue.sanitizeInline(keyPath.mkString("."))}' is ignored")
          }
        case _ => Nil
    walk(file, AppConfig().asJson, Nil)

  private def unappliedSettingWarnings(config: AppConfig): List[String] =
    val defaults = AppConfig.settings(AppConfig()).toMap
    AppConfig.settings(config).collect {
      case (key, value)
          if !ConfigurationManager.AppliedSettings(key) && !defaults.get(key).contains(value) =>
        val shown = CellValue.sanitizeInline(value.asString.fold(value.noSpaces)(s => s"'$s'"))
        val hint  = ConfigurationManager.UnappliedHints.get(key).fold("")(h => s"; $h")
        s"$key: $shown is not applied$hint"
    }

  def resolvedConfigPath(configPath: Option[String]): String =
    configPath
      .orElse(EnvConfig.configPath)
      .getOrElse(defaultConfigPath.toString)
end ConfigurationManager

object ConfigurationManager:

  // The settings CliApp applies to a command; `config --validate` warns about
  // any other setting that is changed from its default. CliAppTest checks this
  // list against what CliApp really applies.
  private[parqueteer] val AppliedSettings: Set[String] = Set(
    "cloud.s3.default_region",
    "cloud.s3.profile",
    "cloud.s3.endpoint_url",
    "output.max_rows"
  )

  private val UnappliedHints: Map[String, String] = Map(
    "cloud.s3.use_ssl" ->
      "SSL is controlled by the endpoint URL scheme (use http:// prefix in endpoint_url to disable SSL)",
    "cloud.s3.buffer_size"        -> "set fs.s3a.buffer.dir via HADOOP_CONF_DIR instead",
    "output.default_format"       -> "use --format or PARQUETEER_DEFAULT_FORMAT instead",
    "output.color_output"         -> "use --color or PARQUETEER_COLOR instead",
    "performance.max_concurrency" -> "use --parallelism flag per command instead"
  )
end ConfigurationManager
