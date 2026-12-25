package io.github.yusukensanta.parqueteer.core.util

import org.slf4j.LoggerFactory

/**
 * The only way parqueteer logs. slf4j-simple writes to stderr, and messages
 * quote column names and exceptions from the files being read, so each message
 * is sanitized here instead of at the call sites (CLAUDE.md rule 6), and stays
 * on one line. SafeLoggerTest fails when other code uses slf4j directly.
 */
final private[parqueteer] class SafeLogger private (name: String):
  private val underlying = LoggerFactory.getLogger(name)

  def warn(message: String): Unit  = underlying.warn(TerminalText.singleLine(message))
  def error(message: String): Unit = underlying.error(TerminalText.singleLine(message))

private[parqueteer] object SafeLogger:
  def apply(owner: Class[?]): SafeLogger = new SafeLogger(owner.getName)
  def apply(name: String): SafeLogger    = new SafeLogger(name)
