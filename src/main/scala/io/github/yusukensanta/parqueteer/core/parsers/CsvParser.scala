package io.github.yusukensanta.parqueteer.core.parsers

import io.github.yusukensanta.parqueteer.core.models.CellValue
import io.github.yusukensanta.parqueteer.core.util.Warnings

object CsvParser:

  def parse(content: String): List[Map[String, CellValue]] =
    parseStream(content).toList

  def parseStream(content: String): Iterator[Map[String, CellValue]] =
    rowsToMaps(parseRfc4180(content).iterator)

  /**
   * Converts a header row + data rows into typed record maps. Shared by the
   * whole-content path (`parseRfc4180(content).iterator`) and the streaming
   * path (`parseRecords`) so both apply identical header/trailing
   * comma/field-count handling.
   */
  def rowsToMaps(
      records: Iterator[Array[String]]
  ): Iterator[Map[String, CellValue]] =
    if !records.hasNext then Iterator.empty
    else
      val headers = records.next()
      requireUniqueHeaders(headers)
      var trailingCommaWarned = false
      var rowNum              = 1
      records.map { values =>
        rowNum += 1
        val normalized =
          if values.length == headers.length + 1 && values.last.isEmpty then
            if !trailingCommaWarned then
              Warnings.emit(
                s"CSV row $rowNum has a trailing comma — extra empty field ignored. Suppress with a consistent schema."
              )
              trailingCommaWarned = true
            values.init
          else values
        if normalized.length != headers.length then
          throw new IllegalArgumentException(
            s"Row $rowNum has ${normalized.length} fields, expected ${headers.length}"
          )
        scala.collection.immutable.ListMap.from(
          headers.zip(normalized).map { case (h, v) =>
            h -> TypeInferrer.inferCsvValue(v)
          }
        )
      }

  /**
   * A repeated header name would collapse into one map key and silently drop
   * a column, so reject it once per file. Names come from the input file and
   * are sanitized before they can reach a terminal.
   */
  private def requireUniqueHeaders(headers: Array[String]): Unit =
    val duplicates = headers.toSeq.diff(headers.toSeq.distinct).distinct
    if duplicates.nonEmpty then
      val names = duplicates.map(h => s"'${CellValue.sanitizeInline(h)}'").mkString(", ")
      val noun  = if duplicates.size == 1 then "name" else "names"
      throw new IllegalArgumentException(
        s"CSV header has duplicate column $noun $names; every column needs a unique name"
      )

  /** All records of a CSV text held in memory; see `parseRecords`. */
  def parseRfc4180(content: String): List[Array[String]] =
    parseRecords(new java.io.StringReader(content)).toList

  /**
   * Parses RFC 4180 records lazily from a character stream: each character is
   * read once and only the current record is held in memory. Line breaks inside
   * quotes are kept as they are. The caller owns `input` and closes it.
   */
  def parseRecords(input: java.io.Reader): Iterator[Array[String]] =
    new RecordIterator(input)

  private enum State:
    case Unquoted, Quoted
    // A quote was read inside a quoted field: it either closes the field or is
    // the first half of an escaped quote, depending on the next character.
    case QuoteInQuoted

  private class RecordIterator(input: java.io.Reader) extends Iterator[Array[String]]:
    // Same size as scala.io.Source's own buffer.
    private val buffer        = new Array[Char](scala.io.Source.DefaultBufSize)
    private var bufferLength  = 0
    private var bufferIndex   = 0
    private var position      = -1L // of the last character read, from 0
    private var previousWasCr = false
    private var finished      = false
    private var record        = Option.empty[Array[String]]
    private val fields        = scala.collection.mutable.ArrayBuffer.empty[String]
    private val current       = new StringBuilder
    private var state         = State.Unquoted
    // A row whose only field is a quoted empty string ("") is a real record
    // with one empty value, not a blank line, even though both leave a single
    // empty field behind.
    private var rowHadQuote = false

    def hasNext: Boolean =
      while record.isEmpty && !finished do step()
      record.nonEmpty

    def next(): Array[String] =
      if !hasNext then throw new NoSuchElementException("next on empty iterator")
      val row = record.get
      record = None
      row

    /** The next character, or -1 at the end of the input. */
    private def read(): Int =
      if bufferIndex == bufferLength then
        bufferLength = input.read(buffer).max(0)
        bufferIndex = 0
      if bufferLength == 0 then -1
      else
        val c = buffer(bufferIndex)
        bufferIndex += 1
        position += 1
        c.toInt

    private def step(): Unit =
      val c = read()
      if c < 0 then finishInput()
      else
        state match
          case State.Quoted =>
            if c == '"' then state = State.QuoteInQuoted else current.append(c.toChar)
          case State.QuoteInQuoted =>
            if c == '"' then
              current.append('"')
              state = State.Quoted
            else if c == ',' || c == '\r' || c == '\n' then
              state = State.Unquoted
              unquoted(c.toChar)
            else
              fail(
                s"Malformed CSV: data after closing quote at position $position — " +
                  "use double-quotes to include quotes inside a field"
              )
          case State.Unquoted => unquoted(c.toChar)

    private def unquoted(c: Char): Unit =
      // The \n of a \r\n that already ended a row is skipped when it arrives, so
      // a row is available without reading past its \r.
      val completesCrLf = c == '\n' && previousWasCr
      previousWasCr = c == '\r'
      c match
        // RFC 4180: a quote is only meaningful at the start of a field
        case '"' if current.isEmpty =>
          state = State.Quoted
          rowHadQuote = true
        case ',' =>
          fields += current.toString
          current.clear()
        case '\r' | '\n' => if !completesCrLf then finishRow()
        case _           => current.append(c)

    private def finishRow(): Unit =
      fields += current.toString
      current.clear()
      // A completely blank line produces exactly one empty field; skip it.
      if fields.length > 1 || fields(0).nonEmpty || rowHadQuote then record = Some(fields.toArray)
      fields.clear()
      rowHadQuote = false

    private def finishInput(): Unit =
      if state == State.Quoted then fail("Unterminated quoted field in CSV input")
      finished = true
      // The last row may lack a line break; after one, this is a blank line.
      finishRow()

    private def fail(message: String): Nothing =
      finished = true
      throw new IllegalArgumentException(message)
  end RecordIterator
end CsvParser
