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

  /**
   * Base for the formats that need their columns before the first row: buffers
   * the first SampleSize rows, takes the columns from them, and then writes
   * each row as it arrives. A column first seen later is dropped with one
   * warning.
   *
   * `R` is a row made ready to write, so a sampled row is formatted only once
   * even where the header depends on it (table widths).
   */
  abstract private class SampledRowStreamWriter[R](formatLabel: String) extends RowStreamWriter:
    private val sample = scala.collection.mutable.ListBuffer.empty[Map[String, CellValue]]
    private var columnsSet: Set[String]       = Set.empty
    private var nameToIndex: Map[String, Int] = Map.empty
    private var flushed                       = false
    private var warnedUnseen                  = false

    /** Takes a projected row: one value per column, `null` where the row has none. */
    protected def prepare(values: Array[CellValue]): R
    protected def writeHeader(columns: List[String], sampled: List[R]): Unit
    protected def writePrepared(row: R): Unit

    private def project(row: Map[String, CellValue]): R =
      prepare(OutputFormatter.projectRow(row, nameToIndex, nameToIndex.size))

    private def flushSample(): Unit =
      val columns = discoverColumns(sample)
      columnsSet = columns.toSet
      nameToIndex = OutputFormatter.indexColumns(columns)
      val sampled = sample.iterator.map(project).toList
      writeHeader(columns, sampled)
      sampled.foreach(writePrepared)
      sample.clear()
      flushed = true

    override def writeRow(row: Map[String, CellValue]): Unit =
      if !flushed then
        sample += row
        if sample.size >= SampleSize then flushSample()
      else
        if !warnedUnseen then warnedUnseen = warnUnseenColumns(row.keySet, columnsSet, formatLabel)
        writePrepared(project(row))

    override def end(): Unit =
      if !flushed && sample.nonEmpty then flushSample()
  end SampledRowStreamWriter

  private class CSVRowStreamWriter(out: PrintStream) extends SampledRowStreamWriter[String]("CSV"):

    override protected def prepare(values: Array[CellValue]): String =
      line(values.iterator.map(v => if v == null then "" else v.safeDisplay))

    // Column names come from the file footer (CLAUDE.md rule 6).
    override protected def writeHeader(columns: List[String], sampled: List[String]): Unit =
      out.print(line(columns.iterator.map(CellValue.sanitizeTerminal)))

    override protected def writePrepared(row: String): Unit = out.print(row)

    private def line(fields: Iterator[String]): String =
      fields.map(CSVFormatter.escapeField).mkString(",") + CSVFormatter.Newline

  private class TableRowStreamWriter(out: PrintStream)
      extends SampledRowStreamWriter[TableRow]("table"):
    private val tf                = new TableFormatter()
    private var widths: List[Int] = Nil

    override protected def prepare(values: Array[CellValue]): TableRow = tf.prepareRow(values)

    override protected def writeHeader(columns: List[String], sampled: List[TableRow]): Unit =
      widths = tf.columnWidths(columns, sampled)
      out.println(tf.drawTopBorder(widths))
      out.println(tf.drawHeader(columns, widths))
      out.println(tf.drawSeparator(widths))

    override protected def writePrepared(row: TableRow): Unit =
      out.println(tf.drawDataRow(row, widths))

    override def end(): Unit =
      super.end()
      if widths.nonEmpty then out.println(tf.drawBottomBorder(widths))

  private class LTSVRowStreamWriter(out: PrintStream) extends RowStreamWriter:
    private val fmt = new LTSVFormatter()

    // LTSV spec requires LF line endings; println emits CRLF on Windows.
    override def writeRow(row: Map[String, CellValue]): Unit =
      out.print(fmt.rowToLtsv(row))
      out.print('\n')

  private class MarkdownRowStreamWriter(out: PrintStream)
      extends SampledRowStreamWriter[String]("markdown"):

    override protected def prepare(values: Array[CellValue]): String =
      line(values.iterator.map(v => (if v == null then CellValue.Null else v).display))

    override protected def writeHeader(columns: List[String], sampled: List[String]): Unit =
      out.println(line(columns.iterator))
      out.println("| " + columns.map(_ => "---").mkString(" | ") + " |")

    override protected def writePrepared(row: String): Unit = out.println(row)

    private def line(cells: Iterator[String]): String =
      cells.map(MarkdownFormatter.escapeCell).mkString("| ", " | ", " |")
end RowStreamWriter
