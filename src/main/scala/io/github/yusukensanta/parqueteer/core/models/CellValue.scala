package io.github.yusukensanta.parqueteer.core.models

/**
 * A typed cell from a Parquet row. Each variant maps to a Parquet
 * logical/primitive type and carries the decoded JVM value.
 */
enum CellValue:
  case Null
  case Str(s: String)
  case I32(i: Int)
  case I64(l: Long)
  case F32(f: Float)
  case F64(d: Double)
  case Bool(b: Boolean)
  case Date(d: java.time.LocalDate)
  case Ts(i: java.time.Instant)
  case Dec(bd: BigDecimal)
  // ArraySeq (not Array[Byte]) so the compiler-generated equals/hashCode compare
  // contents instead of reference identity — Array's default equals doesn't.
  case Bytes(b: scala.collection.immutable.ArraySeq[Byte])
  // A STRUCT value (a JSON object): field name to value, in field order.
  case Struct(fields: scala.collection.immutable.VectorMap[String, CellValue])
  // A LIST value (a JSON array); a null element is CellValue.Null.
  case Arr(items: Vector[CellValue])

object CellValue:

  extension (v: CellValue)

    def display: String = v match
      case Null   => "null"
      case Str(s) => s
      case I32(i) => i.toString
      case I64(l) => l.toString
      case F32(f) =>
        if f.isNaN || f.isInfinite then f.toString
        else new java.math.BigDecimal(f.toString).stripTrailingZeros.toPlainString
      case F64(d) =>
        if d.isNaN || d.isInfinite then d.toString
        else java.math.BigDecimal.valueOf(d).stripTrailingZeros.toPlainString
      case Bool(b)  => b.toString
      case Date(d)  => d.toString
      case Ts(i)    => i.toString
      case Dec(bd)  => bd.underlying.stripTrailingZeros.toPlainString
      case Bytes(b) => java.util.Base64.getEncoder.encodeToString(b.toArray)
      // Nested values display as compact JSON, the same text the JSON output
      // prints for them.
      case Struct(_) | Arr(_) =>
        io.github.yusukensanta.parqueteer.core.formatters.JsonEncoder.encode(v).noSpaces
    // Safe for terminal output: strips ESC and other control codes that can
    // embed ANSI/OSC sequences from attacker-controlled string data.
    def safeDisplay: String = sanitizeTerminal(v.display)

  // Strips terminal-control codes from an arbitrary string (for column names etc.).
  // Keeps tab/LF/CR; removes other C0 controls (incl. ESC 0x1B), DEL (0x7F), C1 (0x80-0x9F).
  def sanitizeTerminal(s: String): String =
    if s.exists(isControlCode) then s.filterNot(isControlCode) else s

  // For single-line fields read from a file (column names, created_by,
  // key-value metadata, statistics): also turns tab/CR/LF into spaces. A CR
  // in a footer string can overwrite what the terminal already shows on that
  // line, and a LF splits a table row.
  def sanitizeInline(s: String): String =
    val t = sanitizeTerminal(s)
    if t.exists(isLineBreakOrTab) then t.map(c => if isLineBreakOrTab(c) then ' ' else c) else t

  // For a table or pretty cell: like sanitizeTerminal, but shows tab, LF and
  // CR as the escapes \t, \n and \r, so a value stays on its row and its width
  // is counted right. JSON and CSV keep the real characters.
  def sanitizeCell(s: String): String =
    val t = sanitizeTerminal(s)
    if !t.exists(isLineBreakOrTab) then t
    else
      val sb = new StringBuilder(t.length + 8)
      t.foreach {
        case '\t' => sb.append("\\t")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case c    => sb.append(c)
      }
      sb.toString

  private def isLineBreakOrTab(c: Char): Boolean = c == '\t' || c == '\n' || c == '\r'

  private def isControlCode(c: Char): Boolean =
    (c < ' ' && c != '\t' && c != '\n' && c != '\r') ||
      c == '\u007F' ||
      (c >= '\u0080' && c <= '\u009F')
end CellValue
