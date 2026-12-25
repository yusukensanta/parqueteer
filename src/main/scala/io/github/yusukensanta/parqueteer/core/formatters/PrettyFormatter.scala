package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.{
  CellValue,
  FileContent,
  FileMetadata,
  ParquetSchema
}

import java.util.Locale

class PrettyFormatter(
    useColors: Boolean = !sys.env.get("NO_COLOR").exists(_.nonEmpty)
) extends OutputFormatter:

  private val Reset   = "\u001b[0m"
  private val Bold    = "\u001b[1m"
  private val Dim     = "\u001b[2m"
  private val Red     = "\u001b[31m"
  private val Green   = "\u001b[32m"
  private val Yellow  = "\u001b[33m"
  private val Blue    = "\u001b[34m"
  private val Magenta = "\u001b[35m"
  private val Cyan    = "\u001b[36m"

  private val tableFormatter = new TableFormatter()

  private object ColorStyle extends TableStyle:
    override def border(text: String): String                 = colorize(text, Dim)
    override def header(text: String): String                 = colorize(text, Bold + Cyan)
    override def cell(text: String, value: CellValue): String = colorizeFormatted(text, value)
    override def summary(text: String): String                = colorize(text, Green)
    override def noData(text: String): String                 = colorize(text, Yellow)

  override def formatContent(
      content: FileContent,
      schema: Option[ParquetSchema]
  ): String =
    tableFormatter.formatContent(
      content,
      schema,
      if useColors then ColorStyle else TableStyle.Plain
    )

  override def formatSchema(schema: ParquetSchema): String =
    if !useColors then tableFormatter.formatSchema(schema)
    else
      val sb = new StringBuilder()

      sb.append(colorize("Schema Information", Bold + Cyan))
      sb.append("\n")
      sb.append(colorize("==================", Dim))
      sb.append("\n\n")

      sb.append(
        s"Total Columns: ${colorize(schema.columns.size.toString, Yellow)}\n"
      )
      sb.append(
        s"Row Groups: ${colorize(schema.rowGroupCount.toString, Yellow)}\n"
      )
      sb.append(
        s"Total Rows: ${colorize(schema.totalRowCount.toString, Yellow)}\n\n"
      )

      sb.append(colorize("Columns:", Bold))
      sb.append("\n\n")

      schema.columns.foreach { col =>
        sb.append(s"  ${colorize(CellValue.sanitizeInline(col.name), Cyan)}\n")
        sb.append(s"    Type: ${colorizeType(col.dataType)}\n")
        sb.append(
          s"    Optional: ${
              if col.isOptional then colorize("Yes", Green) else colorize("No", Red)
            }\n"
        )
        sb.append(
          s"    Compression: ${colorize(col.compressionType, Yellow)}\n"
        )
        sb.append("\n")
      }

      sb.toString

  override def formatMetadata(metadata: FileMetadata): String =
    if !useColors then tableFormatter.formatMetadata(metadata)
    else
      val sb = new StringBuilder()

      sb.append(colorize("File Metadata", Bold + Cyan))
      sb.append("\n")
      sb.append(colorize("=============", Dim))
      sb.append("\n\n")

      sb.append(
        s"File Size: ${colorize(tableFormatter.formatBytes(metadata.fileSize), Yellow)}\n"
      )

      metadata.createdAt.foreach { created =>
        sb.append(s"Created: ${colorize(created.toString, Cyan)}\n")
      }

      metadata.modifiedAt.foreach { modified =>
        sb.append(s"Modified: ${colorize(modified.toString, Cyan)}\n")
      }

      sb.append(s"Version: ${colorize(CellValue.sanitizeInline(metadata.version), Yellow)}\n")

      metadata.createdBy.foreach { creator =>
        sb.append(s"Created By: ${colorize(CellValue.sanitizeInline(creator), Cyan)}\n")
      }

      metadata.compressionRatio.foreach { ratio =>
        sb.append(s"Compression Ratio: ${colorize(f"${ratio}%.2f", Yellow)}\n")
      }

      sb.toString

  // Column names, version and created-by come from the file footer: strip
  // terminal control codes before wrapping them in our own color codes.
  private def colorize(text: String, color: String): String =
    val safe = CellValue.sanitizeTerminal(text)
    if useColors then s"$color$safe$Reset"
    else safe

  private def colorizeType(dataType: String): String =
    dataType.toUpperCase(Locale.ROOT) match
      case t if t.contains("INT")                           => colorize(dataType, Blue)
      case t if t.contains("FLOAT") || t.contains("DOUBLE") =>
        colorize(dataType, Magenta)
      case t if t.contains("STRING") || t.contains("BINARY") =>
        colorize(dataType, Green)
      case t if t.contains("BOOL") => colorize(dataType, Yellow)
      case _                       => colorize(dataType, Cyan)

  private def colorizeFormatted(formatted: String, cv: CellValue): String =
    cv match
      case CellValue.Null                      => colorize(formatted, Dim)
      case CellValue.I32(_) | CellValue.I64(_) => colorize(formatted, Blue)
      case CellValue.F64(_) | CellValue.F32(_) => colorize(formatted, Magenta)
      case CellValue.Bool(true)                => colorize(formatted, Green)
      case CellValue.Bool(false)               => colorize(formatted, Red)
      case _                                   => colorize(formatted, Reset)
end PrettyFormatter
