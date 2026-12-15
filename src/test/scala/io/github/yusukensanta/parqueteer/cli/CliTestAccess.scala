package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.services.ParquetService

/**
 * Exposes the cli's private convert path to tests in other packages (the S3
 * integration suite lives in core.cloud, which CI runs by class name).
 */
object CliTestAccess:

  def convert(
      service: ParquetService,
      inputPath: String,
      outputPath: String
  ): Either[ParqueteerError, Unit] =
    WriteCommands.performConvert(service, inputPath, outputPath, ConversionConfig())
