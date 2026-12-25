package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.time.Instant

class PrettyFormatterTest extends AnyFlatSpec with Matchers:

  private val content = FileContent(
    rows = List(
      Map("name" -> CellValue.Str("Alice"), "score" -> CellValue.F64(9.5))
    ),
    totalRows = 1L,
    isPartial = false
  )

  private def stripAnsi(s: String): String =
    s.replaceAll("\\x1B\\[[^m]*m", "")

  private def captureStderr[A](block: => A): (A, String) =
    val baos = new java.io.ByteArrayOutputStream()
    val ps   = new java.io.PrintStream(baos, true, "UTF-8")
    val old  = System.err
    System.setErr(ps)
    try
      val result = block
      (result, baos.toString("UTF-8"))
    finally System.setErr(old)

  "PrettyFormatter" should "emit ANSI codes when useColors = true" in {
    val result =
      new PrettyFormatter(useColors = true).formatContent(content, None)
    result should include("[")
  }

  it should "emit no ANSI codes when useColors = false" in {
    val result =
      new PrettyFormatter(useColors = false).formatContent(content, None)
    result should not include "["
  }

  it should "fall back to plain table when useColors = false" in {
    val pretty =
      new PrettyFormatter(useColors = false).formatContent(content, None)
    val table = new TableFormatter().formatContent(content, None)
    pretty shouldBe table
  }

  it should "render Double with full precision" in {
    val c = FileContent(
      List(Map("v" -> CellValue.F64(1.234567))),
      1L,
      isPartial = false
    )
    val result = new PrettyFormatter(useColors = false).formatContent(c, None)
    result should include("1.234567")
  }

  it should "not over-pad CJK values (uses displayWidth, not .length)" in {
    val c = FileContent(
      List(Map("lang" -> CellValue.Str("日本語"))),
      1L,
      isPartial = false
    )
    val result   = new PrettyFormatter(useColors = true).formatContent(c, None)
    val stripped = stripAnsi(result)
    stripped should include("│日本語│")
  }

  it should "return 'No data to display' for empty rows with colors" in {
    val empty  = FileContent(rows = Nil, totalRows = 0L, isPartial = false)
    val result = new PrettyFormatter(useColors = true).formatContent(empty, None)
    stripAnsi(result) should include("No data to display")
  }

  it should "delegate to TableFormatter for empty rows without colors" in {
    val empty  = FileContent(rows = Nil, totalRows = 0L, isPartial = false)
    val result = new PrettyFormatter(useColors = false).formatContent(empty, None)
    result shouldBe new TableFormatter().formatContent(empty, None)
  }

  // The cap and its notices are the table format's: a colored table must show
  // the same rows, and say the same about the ones it leaves out.
  it should "cap rows like the table format and say how many it left out" in {
    val big = FileContent(
      rows = List.tabulate(10_001)(i => Map("id" -> CellValue.I64(i + 1L))),
      totalRows = 25_000L,
      isPartial = true
    )
    val (result, stderr) = captureStderr(
      new PrettyFormatter(useColors = true).formatContent(big, None)
    )
    val lines = stripAnsi(result).linesIterator.toList
    lines.count(_.startsWith("│")) shouldBe 10_001 // header + 10,000 rows
    lines.last shouldBe "25000 rows total (showing first 10000)"
    stderr should include("10001 rows exceeds table limit (10000)")
  }

  it should "show every row and no warning at exactly 10,000 rows" in {
    val edge = FileContent(
      rows = List.tabulate(10_000)(i => Map("id" -> CellValue.I64(i + 1L))),
      totalRows = 10_000L,
      isPartial = false
    )
    val (result, stderr) = captureStderr(
      new PrettyFormatter(useColors = true).formatContent(edge, None)
    )
    val lines = stripAnsi(result).linesIterator.toList
    lines.count(_.startsWith("│")) shouldBe 10_001
    lines.last shouldBe "10000 rows (showing all)"
    stderr shouldBe ""
  }

  it should "draw exactly the table format's text once the colors are removed" in {
    val rows = List(
      Map(
        "名前"            -> CellValue.Str("日本語"),
        "a\nb\u001b[2J" -> CellValue.Str("tab\there\u001b[31m"),
        "long"          -> CellValue.Str("漢" * 40)
      ),
      Map("long" -> CellValue.Null, "late" -> CellValue.Bool(false))
    )
    val c = FileContent(rows, totalRows = 9L, isPartial = true)
    stripAnsi(new PrettyFormatter(useColors = true).formatContent(c, None)) shouldBe
      new TableFormatter().formatContent(c, None)

    val noColumns = FileContent(List(Map.empty[String, CellValue]), 1L, isPartial = false)
    stripAnsi(new PrettyFormatter(useColors = true).formatContent(noColumns, None)) shouldBe
      new TableFormatter().formatContent(noColumns, None)
  }

  it should "color the borders, header, summary and each cell by its type" in {
    val esc = "\u001b["
    val c   = FileContent(
      List(
        Map(
          "i" -> CellValue.I64(1L),
          "f" -> CellValue.F64(2.5),
          "t" -> CellValue.Bool(true),
          "n" -> CellValue.Bool(false)
        ),
        Map("i" -> CellValue.Null, "s" -> CellValue.Str("x"))
      ),
      totalRows = 2L,
      isPartial = false
    )
    def dim(s: String)                = s"${esc}2m${s}${esc}0m"
    def line(cells: List[String])     = cells.mkString(dim("│"), dim("│"), dim("│"))
    def row(cells: (String, String)*) =
      line(cells.toList.map { case (code, text) =>
        s"${esc}${code}m${text}${esc}0m" + " " * (5 - text.length)
      })
    val rule     = List.fill(5)("─" * 5)
    val expected = List(
      dim(rule.mkString("┌", "┬", "┐")),
      line(List("i", "f", "t", "n", "s").map(h => s"${esc}1m${esc}36m${h}${esc}0m    ")),
      dim(rule.mkString("├", "┼", "┤")),
      row("34" -> "1", "35"   -> "2.5", "32" -> "true", "31" -> "false", "2" -> "null"),
      row("2"  -> "null", "2" -> "null", "2" -> "null", "2"  -> "null", "0"  -> "x"),
      dim(rule.mkString("└", "┴", "┘")),
      s"${esc}32m2 rows (showing all)${esc}0m"
    ).mkString("\n")
    new PrettyFormatter(useColors = true).formatContent(c, None) shouldBe expected
  }

  "PrettyFormatter.formatSchema" should "include ANSI codes when useColors = true" in {
    val schema = ParquetSchema(
      columns = List(
        ColumnInfo("id", "INT64", isOptional = false, 1, 0, "SNAPPY"),
        ColumnInfo("name", "BINARY", isOptional = true, 1, 0, "SNAPPY"),
        ColumnInfo("score", "DOUBLE", isOptional = true, 1, 0, "ZSTD"),
        ColumnInfo("active", "BOOLEAN", isOptional = false, 1, 0, "SNAPPY"),
        ColumnInfo("ratio", "FLOAT", isOptional = true, 1, 0, "SNAPPY"),
        ColumnInfo("tag", "UTF8", isOptional = true, 1, 0, "SNAPPY")
      ),
      rowGroupCount = 2L,
      totalRowCount = 100L
    )
    val result = new PrettyFormatter(useColors = true).formatSchema(schema)
    result should include("[")
    result should include("id")
    result should include("name")
    result should include("INT64")
    result should include("BINARY")
    result should include("Yes")
    result should include("No")
  }

  it should "delegate to TableFormatter when useColors = false" in {
    val schema = ParquetSchema(
      columns = List(ColumnInfo("x", "INT32", isOptional = false, 1, 0, "SNAPPY")),
      rowGroupCount = 1L,
      totalRowCount = 5L
    )
    val pretty = new PrettyFormatter(useColors = false).formatSchema(schema)
    val table  = new TableFormatter().formatSchema(schema)
    pretty shouldBe table
  }

  "PrettyFormatter.formatMetadata" should "include ANSI codes when useColors = true" in {
    val meta = FileMetadata(
      fileSize = 1024L,
      createdAt = Some(Instant.parse("2024-01-01T00:00:00Z")),
      modifiedAt = Some(Instant.parse("2024-06-01T00:00:00Z")),
      compressionRatio = Some(3.14),
      version = "2.0",
      createdBy = Some("parquet-mr")
    )
    val result = new PrettyFormatter(useColors = true).formatMetadata(meta)
    result should include("[")
    result should include("1 KB")
    result should include("2.0")
    result should include("parquet-mr")
    result should include("3.14")
  }

  it should "delegate to TableFormatter when useColors = false" in {
    val meta = FileMetadata(
      fileSize = 512L,
      createdAt = None,
      modifiedAt = None,
      compressionRatio = None,
      version = "1.0",
      createdBy = None
    )
    val pretty = new PrettyFormatter(useColors = false).formatMetadata(meta)
    val table  = new TableFormatter().formatMetadata(meta)
    pretty shouldBe table
  }

  it should "omit optional fields when they are None" in {
    val meta = FileMetadata(
      fileSize = 256L,
      createdAt = None,
      modifiedAt = None,
      compressionRatio = None,
      version = "2.0",
      createdBy = None
    )
    val result = new PrettyFormatter(useColors = true).formatMetadata(meta)
    result should not include "Created:"
    result should not include "Modified:"
    result should not include "Created By:"
    result should not include "Compression Ratio:"
  }

  "PrettyFormatter colorizeFormatted" should "color Bool(false) differently from Bool(true)" in {
    val cTrue = FileContent(
      List(Map("ok" -> CellValue.Bool(true))),
      1L,
      isPartial = false
    )
    val cFalse = FileContent(
      List(Map("ok" -> CellValue.Bool(false))),
      1L,
      isPartial = false
    )
    val formatter = new PrettyFormatter(useColors = true)
    val resTrue   = formatter.formatContent(cTrue, None)
    val resFalse  = formatter.formatContent(cFalse, None)
    val greenCode = "[32m"
    val redCode   = "[31m"
    resTrue should include(greenCode)
    resFalse should include(redCode)
  }

  it should "color numeric types distinctly from strings" in {
    val c = FileContent(
      List(
        Map(
          "i"   -> CellValue.I64(1L),
          "f"   -> CellValue.F64(1.0),
          "s"   -> CellValue.Str("hello"),
          "nul" -> CellValue.Null
        )
      ),
      1L,
      isPartial = false
    )
    val result   = new PrettyFormatter(useColors = true).formatContent(c, None)
    val blueCode = "[34m"
    result should include(blueCode)
  }

  "PrettyFormatter terminal safety" should "strip control codes from column names but keep its own colors" in {
    val content = FileContent(
      List(Map("a\u001b]0;pwned\u0007b" -> CellValue.I64(1L))),
      totalRows = 1L,
      isPartial = false
    )
    val out = new PrettyFormatter(useColors = true).formatContent(content, None)
    out should not include "\u001b]0;pwned"
    out should not include "\u0007"
    out should include("a]0;pwnedb")
    out should include("\u001b[") // its own SGR color codes are still there
  }

  it should "strip control codes from schema names and created-by in color mode" in {
    val f      = new PrettyFormatter(useColors = true)
    val schema = ParquetSchema(
      columns = List(ColumnInfo("x\u001b[2Jy", "INT64", isOptional = false, 0, 0, "SNAPPY")),
      rowGroupCount = 1L,
      totalRowCount = 1L
    )
    f.formatSchema(schema) should not include "\u001b[2J"
    val meta = FileMetadata(1L, None, None, None, "1", Some("w\u001b[2Jz"))
    f.formatMetadata(meta) should not include "\u001b[2J"
  }

  it should "keep a cell with tab, LF and CR on one aligned row in color mode" in {
    val c = FileContent(
      List(Map("v" -> CellValue.Str("a\tb\nc\rd"))),
      totalRows = 1L,
      isPartial = false
    )
    val out = stripAnsi(new PrettyFormatter(useColors = true).formatContent(c, None))
    out should not include "\t"
    out should not include "\r"
    val lines = out.linesIterator.toList
    lines(3) should include("a\\tb\\nc\\rd")
    lines(4) should startWith("└")
    lines.take(5).map(_.length).distinct should have size 1
  }
end PrettyFormatterTest
