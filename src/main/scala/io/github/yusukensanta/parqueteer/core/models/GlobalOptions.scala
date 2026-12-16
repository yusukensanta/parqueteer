package io.github.yusukensanta.parqueteer.core.models

import java.util.Locale

enum ColorMode:
  case Auto, Always, Never

object ColorMode:

  def fromString(s: String): Option[ColorMode] = s.toLowerCase(Locale.ROOT) match
    case "always" => Some(Always)
    case "never"  => Some(Never)
    case "auto"   => Some(Auto)
    case _        => None

case class GlobalOptions(
    verbose: Boolean = false,
    quiet: Boolean = false,
    configPath: Option[String] = None,
    profile: Option[String] = None,
    region: Option[String] = None,
    s3EndpointUrl: Option[String] = None,
    colorMode: ColorMode = ColorMode.Auto,
    fileParallelism: Int = 4
)
