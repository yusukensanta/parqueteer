package io.github.yusukensanta.parqueteer.core.models

import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import scala.util.Try

/**
 * Application error ADT with stable exit codes and user-facing messages.
 * Companion object also holds `RuntimeException` subclasses that bridge
 * the throwing layer (`Try`) to the result layer (`Either`).
 */
sealed trait ParqueteerError:

  /** The message before terminal sanitization; only `userMessage` reads it. */
  protected def rawMessage: String

  /**
   * The message shown to the user. Column names, parquet-mr messages and other
   * footer-derived text end up here, so it goes through
   * [[ParqueteerError.sanitizeMessage]] once for every variant (#671).
   */
  final lazy val userMessage: String = ParqueteerError.sanitizeMessage(rawMessage)

  def exitCode: Int

object ParqueteerError:

  /**
   * Makes error text safe for a terminal: strips control codes (ESC, BEL, C1)
   * and turns CR into a space, so a CR in a column name can't move the cursor
   * back and overwrite the visible error. LF and tab stay, because messages use
   * LF to separate the error from its hint.
   */
  def sanitizeMessage(s: String): String =
    val t = CellValue.sanitizeTerminal(s)
    if t.indexOf('\r') >= 0 then t.replace('\r', ' ') else t

  case class FileNotFound(path: String) extends ParqueteerError:
    val exitCode = 3

    protected def rawMessage: String =
      s"File not found: $path\nCheck the path exists and you have read permission."

  case class NoGlobMatch(pattern: String) extends ParqueteerError:
    val exitCode = 3

    protected def rawMessage: String =
      s"No files matched glob pattern: $pattern\nCheck the pattern and that the bucket/directory path is correct."

  /** Input schemas can't be combined (strict mismatch, union type conflict, duplicate columns). */
  case class SchemaMismatch(path: String, detail: String) extends ParqueteerError:
    val exitCode = 4

    protected def rawMessage: String =
      s"Schema mismatch at '$path': ${redact(detail)}"

  case class FilterParseError(expression: String, message: String) extends ParqueteerError:
    val exitCode = 7

    protected def rawMessage: String =
      s"""Invalid filter expression: "$expression"\n$message\nRun with --help to see supported filter syntax."""

  private def redact(s: String): String =
    CredentialRedactor.redact(s)

  /**
   * `detail` is the long form (e.g. why each credential in a chain failed). It is not part of
   * `userMessage`; `--verbose` prints it separately.
   */
  case class CloudAuthError(provider: String, message: String, detail: Option[String] = None)
      extends ParqueteerError:
    val exitCode = 5

    protected def rawMessage: String =
      s"Cloud authentication failed ($provider): ${redact(message)}\nCheck your credentials and environment variables."

  case class InvalidFormat(format: String, message: String) extends ParqueteerError:
    val exitCode = 6

    protected def rawMessage: String =
      s"""Unsupported format: "$format"\n${redact(
          message
        )}\nRun with --help to see supported formats."""

  case class IOError(cause: Throwable) extends ParqueteerError:
    val exitCode = 1

    protected def rawMessage: String =
      s"I/O error: ${redact(Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName))}"

  case class ParseError(format: String, message: String) extends ParqueteerError:
    val exitCode                     = 2
    protected def rawMessage: String = s"Parse error ($format): ${redact(message)}"

  /**
   * A path/URL that isn't a usable storage location: an unsupported scheme
   * (ftp://), a malformed URL (s3:/bucket), or wasb[s]://. The parser's
   * message already says what is wrong and, where it can, what to use instead.
   */
  case class InvalidLocation(path: String, message: String) extends ParqueteerError:
    val exitCode                     = 10
    protected def rawMessage: String = s"Invalid location \"$path\": ${redact(message)}"

  /** The output path already exists; parqueteer never overwrites an existing file. */
  case class OutputExists(path: String) extends ParqueteerError:
    val exitCode = 8

    protected def rawMessage: String =
      s"Output file already exists: $path\nRemove it first or choose a different output path."

  /**
   * A well-formed request the tool can't carry out (e.g. merging nested
   * columns, reading parquet from stdin). Distinct from InvalidFormat, whose
   * message points the user at the list of supported formats.
   */
  case class UnsupportedOperation(subject: String, message: String) extends ParqueteerError:
    val exitCode                     = 9
    protected def rawMessage: String = s"Unsupported operation ($subject): ${redact(message)}"

  class CloudAuthException(
      val provider: String,
      message: String,
      cause: Throwable = null,
      val detail: Option[String] = None
  ) extends RuntimeException(message, cause)

  class FilterParseException(val expression: String, message: String)
      extends RuntimeException(message)

  /**
   * Thrown when a row field is missing from the write schema — maps to
   * ParseError rather than the generic InvalidFormat to produce a clear "Parse
   * error (input): ..." message.
   */
  class RowSchemaMismatchException(message: String) extends IllegalArgumentException(message)

  /** Something already exists at the output path, and it is not this run's file. */
  class OutputExistsException(val path: String, cause: Throwable)
      extends RuntimeException(s"Output file already exists: $path", cause)

  extension [A](t: Try[A])

    def toParqueteerError: Either[ParqueteerError, A] =
      t.toEither.left.map {
        case e: FilterParseException =>
          FilterParseError(e.expression, e.getMessage)
        case e: OutputExistsException => OutputExists(e.path)
        case e: CloudAuthException    => CloudAuthError(e.provider, e.getMessage, e.detail)
        // RowSchemaMismatchException extends IllegalArgumentException — must precede it.
        case e: RowSchemaMismatchException =>
          ParseError(
            "input",
            Option(e.getMessage).getOrElse(e.getClass.getSimpleName)
          )
        case e: IllegalArgumentException =>
          ParseError(
            "data",
            Option(e.getMessage).getOrElse(e.getClass.getSimpleName)
          )
        case e: java.io.FileNotFoundException =>
          val raw = Option(e.getMessage).getOrElse("unknown")
          // getMessage is typically "path (No such file or directory)" — extract just the path
          val path = raw.indexOf(" (") match
            case -1 => raw
            case i  => raw.substring(0, i)
          FileNotFound(path)
        case e => IOError(e)
      }
end ParqueteerError
