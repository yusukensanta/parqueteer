package io.github.yusukensanta.parqueteer.config

import io.github.yusukensanta.parqueteer.core.cloud.S3CredentialManager
import io.github.yusukensanta.parqueteer.core.models.{ColorMode, GlobalOptions}
import io.github.yusukensanta.parqueteer.core.models.OutputFormat
import io.github.yusukensanta.parqueteer.core.util.Warnings
import java.util.Locale

object EnvConfig:

  type EnvLookup = String => Option[String]

  private[config] val defaultEnv: EnvLookup = sys.env.get

  val SupportedVars: List[String] = List(
    "PARQUETEER_CONFIG",
    "PARQUETEER_DEFAULT_FORMAT",
    "PARQUETEER_COLOR",
    "PARQUETEER_VERBOSE",
    "PARQUETEER_MAX_ROWS",
    S3CredentialManager.ConditionalCreateVar,
    "NO_COLOR"
  )

  def configPath: Option[String] = defaultEnv("PARQUETEER_CONFIG")

  def parsedDefaultFormat: Option[OutputFormat] =
    parsedDefaultFormat(defaultEnv)

  private[config] def parsedDefaultFormat(env: EnvLookup): Option[OutputFormat] =
    env("PARQUETEER_DEFAULT_FORMAT").flatMap { s =>
      val parsed = OutputFormat.fromString(s)
      if parsed.isEmpty then
        Warnings.emit(
          s"PARQUETEER_DEFAULT_FORMAT=$s is not a recognized format; ignoring"
        )
      parsed
    }

  def parsedColorMode: ColorMode = parsedColorMode(defaultEnv)

  private[config] def parsedColorMode(env: EnvLookup): ColorMode =
    if env("NO_COLOR").exists(_.nonEmpty) then ColorMode.Never
    else
      env("PARQUETEER_COLOR") match
        case None    => ColorMode.Auto
        case Some(s) =>
          ColorMode.fromString(s) match
            case Some(mode) => mode
            case None       =>
              Warnings.emit(
                s"PARQUETEER_COLOR=$s is not recognized (auto/always/never); ignoring"
              )
              ColorMode.Auto

  def verbose: Boolean = verbose(defaultEnv)

  private[config] def verbose(env: EnvLookup): Boolean =
    env("PARQUETEER_VERBOSE").exists { v =>
      Set("true", "1", "yes", "on").contains(v.toLowerCase(Locale.ROOT))
    }

  def parsedMaxRows: Option[Long] = parsedMaxRows(defaultEnv)

  private[config] def parsedMaxRows(env: EnvLookup): Option[Long] =
    env("PARQUETEER_MAX_ROWS").flatMap { raw =>
      val parsed = raw.toLongOption.filter(_ > 0)
      if parsed.isEmpty then
        Warnings.emit(
          s"PARQUETEER_MAX_ROWS=$raw is not a positive integer; ignoring"
        )
      parsed
    }

  def allSet: Map[String, String] =
    SupportedVars.flatMap(k => defaultEnv(k).map(k -> _)).toMap

  def buildInitialGlobalOptions: GlobalOptions =
    GlobalOptions(
      verbose = verbose,
      colorMode = parsedColorMode
    )
end EnvConfig
