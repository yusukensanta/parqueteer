package io.github.yusukensanta.parqueteer.core.util

private[parqueteer] object Warnings:
  private val logger = SafeLogger("io.github.yusukensanta.parqueteer")

  def emit(msg: String): Unit =
    logger.warn(msg)
