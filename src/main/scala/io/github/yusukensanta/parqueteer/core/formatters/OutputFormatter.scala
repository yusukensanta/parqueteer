package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.{
  CellValue,
  FileContent,
  FileMetadata,
  ParquetSchema
}

trait OutputFormatter:
  def formatContent(content: FileContent, schema: Option[ParquetSchema]): String
  def formatSchema(schema: ParquetSchema): String
  def formatMetadata(metadata: FileMetadata): String

  protected def extractColumns(
      rows: List[Map[String, CellValue]],
      schema: Option[ParquetSchema] = None
  ): List[String] =
    val seen =
      val s = scala.collection.mutable.LinkedHashSet.empty[String]
      rows.foreach(_.keysIterator.foreach(s += _))
      s
    // A nested column is listed in the schema as its leaves (address.city);
    // rows carry it once, under its top-level name (address).
    schema
      .map(_.columns.map(c => c.groups.headOption.fold(c.name)(_.name)).distinct.filter(seen))
      .getOrElse(seen.toList)

object OutputFormatter:
  import io.github.yusukensanta.parqueteer.core.models.OutputFormat

  def apply(format: OutputFormat, useColors: Boolean = true): OutputFormatter =
    format match
      case OutputFormat.Table    => new TableFormatter()
      case OutputFormat.JSON     => new JSONFormatter()
      case OutputFormat.CSV      => new CSVFormatter()
      case OutputFormat.Pretty   => new PrettyFormatter(useColors)
      case OutputFormat.Markdown => new MarkdownFormatter()
      case OutputFormat.NDJSON   => new NDJSONFormatter()
      case OutputFormat.LTSV     => new LTSVFormatter()

  // A row's values in the order of a fixed column list. Missing columns are left
  // as `null` (a real absence marker, distinct from a present CellValue.Null)
  // so each caller can pick its own missing-value rendering. Shared by every
  // batch OutputFormatter's formatContent and by RowStreamWriter's per-row
  // writers.
  private[formatters] def projectRow(
      row: Map[String, CellValue],
      columns: List[String]
  ): Array[CellValue] =
    columns.iterator.map(row.getOrElse(_, null)).toArray
end OutputFormatter
