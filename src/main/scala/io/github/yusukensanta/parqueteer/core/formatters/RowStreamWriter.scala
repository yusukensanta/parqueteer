package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.{CellValue, OutputFormat}
import java.io.PrintStream

trait RowStreamWriter:
  def begin(): Unit = ()
  def writeRow(row: Map[String, CellValue]): Unit
  def end(): Unit = ()

object RowStreamWriter:
  private val SampleSize = 50

  private def discoverColumns(
      rows: Iterable[Map[String, CellValue]]
  ): List[String] =
    val seen = scala.collection.mutable.LinkedHashSet.empty[String]
    rows.foreach(_.keysIterator.foreach(seen += _))
    seen.toList

  private def warnUnseenColumns(
      rowKeys: Set[String],
      knownColumns: Set[String],
      formatLabel: String
  ): Boolean =
    val unseen = rowKeys -- knownColumns
    if unseen.nonEmpty then
      io.github.yusukensanta.parqueteer.core.util.Warnings.emit(
        s"$formatLabel output drops columns first seen after the $SampleSize-row " +
          s"sample window: ${unseen.toList.sorted.mkString(", ")}. " +
          "Use --format ndjson to preserve all columns."
      )
      true
    else false

  def apply(format: OutputFormat, out: PrintStream): RowStreamWriter =
    format match
      case OutputFormat.NDJSON | OutputFormat.Pretty =>
        new NDJSONRowStreamWriter(out)
      case OutputFormat.JSON     => new JSONRowStreamWriter(out)
      case OutputFormat.CSV      => new CSVRowStreamWriter(out)
      case OutputFormat.Table    => new TableRowStreamWriter(out)
      case OutputFormat.Markdown => new MarkdownRowStreamWriter(out)
      case OutputFormat.LTSV     => new LTSVRowStreamWriter(out)

  private def rowToJson(row: Map[String, CellValue]): String =
    JsonEncoder.encodeRow(row).noSpaces

  private class NDJSONRowStreamWriter(out: PrintStream) extends RowStreamWriter:

    // NDJSON spec requires LF line endings; println emits CRLF on Windows.
    override def writeRow(row: Map[String, CellValue]): Unit =
      out.print(rowToJson(row))
      out.print('\n')

  private class JSONRowStreamWriter(out: PrintStream) extends RowStreamWriter:
    private var first = true
    private var begun = false
    // Defer writing `[` until the first row so a failed read produces no stdout
    // output rather than a stray `[` before the error on stderr.
    override def begin(): Unit = begun = true

    override def writeRow(row: Map[String, CellValue]): Unit =
      if first then
        out.print("["); first = false
      else out.print(",")
      out.print(rowToJson(row))

    override def end(): Unit =
      if !first then out.println("]")
      else if begun then out.println("[]")

  private class CSVRowStreamWriter(out: PrintStream) extends RowStreamWriter:

    private val sample: scala.collection.mutable.ListBuffer[Map[String, CellValue]] =
      scala.collection.mutable.ListBuffer.empty
    private var columns: List[String]         = Nil
    private var columnsSet: Set[String]       = Set.empty
    private var nameToIndex: Map[String, Int] = Map.empty
    private var flushed                       = false
    private var warnedUnseen                  = false

    private def emitRow(row: Map[String, CellValue]): Unit =
      val values = OutputFormatter.projectRow(row, nameToIndex, columns.length)
      out.print(
        values.iterator
          .map(v => CSVFormatter.escapeField(if v == null then "" else v.safeDisplay))
          .mkString(",") + CSVFormatter.Newline
      )

    private def flushSample(): Unit =
      columns = discoverColumns(sample)
      columnsSet = columns.toSet
      nameToIndex = OutputFormatter.indexColumns(columns)
      // Column names come from the file footer (CLAUDE.md rule 6).
      out.print(
        columns
          .map(c => CSVFormatter.escapeField(CellValue.sanitizeTerminal(c)))
          .mkString(",") + CSVFormatter.Newline
      )
      sample.foreach(emitRow)
      flushed = true

    override def writeRow(row: Map[String, CellValue]): Unit =
      if !flushed then
        sample += row
        if sample.size >= SampleSize then flushSample()
      else
        if !warnedUnseen then warnedUnseen = warnUnseenColumns(row.keySet, columnsSet, "CSV")
        emitRow(row)

    override def end(): Unit =
      if !flushed && sample.nonEmpty then flushSample()

  end CSVRowStreamWriter

  private class TableRowStreamWriter(out: PrintStream) extends RowStreamWriter:
    private val tf = new TableFormatter()

    private val sample: scala.collection.mutable.ListBuffer[Map[String, CellValue]] =
      scala.collection.mutable.ListBuffer.empty
    private var columns: List[String]         = Nil
    private var columnsSet: Set[String]       = Set.empty
    private var nameToIndex: Map[String, Int] = Map.empty
    private var widths: List[Int]             = Nil
    private var flushed                       = false
    private var warnedUnseen                  = false

    private def projectedDisplay(row: Map[String, CellValue]): List[String] =
      OutputFormatter
        .projectRow(row, nameToIndex, columns.length)
        .iterator
        .map(v => tf.formatValue(if v == null then CellValue.Null else v))
        .toList

    private def flushSample(): Unit =
      columns = discoverColumns(sample)
      columnsSet = columns.toSet
      nameToIndex = OutputFormatter.indexColumns(columns)
      widths = tf.calculateColumnWidths(columns, sample.toList)
      out.println(tf.drawTopBorder(widths))
      out.println(tf.drawRow(columns.map(CellValue.sanitizeInline), widths))
      out.println(tf.drawSeparator(widths))
      sample.foreach(r => out.println(tf.drawRow(projectedDisplay(r), widths)))
      flushed = true

    override def writeRow(row: Map[String, CellValue]): Unit =
      if !flushed then
        sample += row
        if sample.size >= SampleSize then flushSample()
      else
        if !warnedUnseen then warnedUnseen = warnUnseenColumns(row.keySet, columnsSet, "table")
        out.println(tf.drawRow(projectedDisplay(row), widths))

    override def end(): Unit =
      if !flushed && sample.nonEmpty then flushSample()
      if widths.nonEmpty then out.println(tf.drawBottomBorder(widths))

  end TableRowStreamWriter

  private class LTSVRowStreamWriter(out: PrintStream) extends RowStreamWriter:
    private val fmt = new LTSVFormatter()

    // LTSV spec requires LF line endings; println emits CRLF on Windows.
    override def writeRow(row: Map[String, CellValue]): Unit =
      out.print(fmt.rowToLtsv(row))
      out.print('\n')

  private class MarkdownRowStreamWriter(out: PrintStream) extends RowStreamWriter:

    private val sample: scala.collection.mutable.ListBuffer[Map[String, CellValue]] =
      scala.collection.mutable.ListBuffer.empty
    private var columns: List[String]         = Nil
    private var columnsSet: Set[String]       = Set.empty
    private var nameToIndex: Map[String, Int] = Map.empty
    private var flushed                       = false
    private var warnedUnseen                  = false

    private def cell(v: CellValue): String = MarkdownFormatter.escapeCell(v.display)

    private def renderRow(row: Map[String, CellValue]): String =
      "| " + OutputFormatter
        .projectRow(row, nameToIndex, columns.length)
        .iterator
        .map(v => cell(if v == null then CellValue.Null else v))
        .mkString(" | ") + " |"

    private def flushSample(): Unit =
      columns = discoverColumns(sample)
      columnsSet = columns.toSet
      nameToIndex = OutputFormatter.indexColumns(columns)
      out.println("| " + columns.map(MarkdownFormatter.escapeCell).mkString(" | ") + " |")
      out.println("| " + columns.map(_ => "---").mkString(" | ") + " |")
      sample.foreach(r => out.println(renderRow(r)))
      flushed = true

    override def writeRow(row: Map[String, CellValue]): Unit =
      if !flushed then
        sample += row
        if sample.size >= SampleSize then flushSample()
      else
        if !warnedUnseen then warnedUnseen = warnUnseenColumns(row.keySet, columnsSet, "markdown")
        out.println(renderRow(row))

    override def end(): Unit =
      if !flushed && sample.nonEmpty then flushSample()
  end MarkdownRowStreamWriter
end RowStreamWriter
