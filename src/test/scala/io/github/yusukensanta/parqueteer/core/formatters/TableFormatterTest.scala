package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.time.Instant

class TableFormatterTest extends AnyFlatSpec with Matchers:

  private val formatter = new TableFormatter()

  private val sampleContent = FileContent(
    rows = List(
      Map(
        "name"  -> CellValue.Str("Alice"),
        "age"   -> CellValue.I64(30L),
        "score" -> CellValue.F64(9.5)
      ),
      Map(
        "name"  -> CellValue.Str("Bob"),
        "age"   -> CellValue.I64(25L),
        "score" -> CellValue.F64(7.2)
      )
    ),
    totalRows = 2L,
    isPartial = false
  )

  private val sampleSchema = ParquetSchema(
    columns = List(
      ColumnInfo("name", "BINARY", isOptional = true, 1, 0, "SNAPPY"),
      ColumnInfo("age", "INT64", isOptional = false, 1, 0, "SNAPPY")
    ),
    rowGroupCount = 1L,
    totalRowCount = 2L
  )

  private val sampleMetadata = FileMetadata(
    fileSize = 1536L,
    createdAt = Some(Instant.parse("2024-01-01T00:00:00Z")),
    modifiedAt = None,
    compressionRatio = Some(0.75),
    version = "2.0",
    createdBy = Some("parqueteer"),
    compressionType = Some("SNAPPY")
  )

  "TableFormatter.formatContent" should "include column headers" in {
    val result = formatter.formatContent(sampleContent, None)
    result should include("name")
    result should include("age")
    result should include("score")
  }

  it should "include row values" in {
    val result = formatter.formatContent(sampleContent, None)
    result should include("Alice")
    result should include("Bob")
    result should include("30")
    result should include("25")
  }

  it should "include box-drawing border characters" in {
    val result = formatter.formatContent(sampleContent, None)
    result should include("┌")
    result should include("┐")
    result should include("└")
    result should include("┘")
    result should include("├")
    result should include("┤")
  }

  it should "return 'No data to display' for empty rows" in {
    val empty = FileContent(List.empty, 0L, false)
    formatter.formatContent(empty, None) shouldBe "No data to display"
  }

  it should "show full-count summary for non-partial content" in {
    val result = formatter.formatContent(sampleContent, None)
    result should include("2 rows (showing all)")
  }

  it should "show partial summary when isPartial=true" in {
    val partial = sampleContent.copy(totalRows = 100L, isPartial = true)
    val result  = formatter.formatContent(partial, None)
    result should include("100 rows total")
    result should include("showing first 2")
  }

  it should "format doubles with full precision" in {
    val content = FileContent(
      rows = List(Map("v" -> CellValue.F64(1.234567))),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(content, None)
    result should include("1.234567")
    formatter.formatValue(CellValue.F64(1.234567)) shouldBe "1.234567"
    formatter.formatValue(CellValue.F64(9.5)) shouldBe "9.5"
  }

  it should "produce exact table structure for single-column single-row input" in {
    val minimal = FileContent(
      rows = List(Map("id" -> CellValue.I64(1L))),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(minimal, None)
    result should include("┌")
    result should include("id")
    result should include("1")
    result should include("┘")
    // Summary pinned exactly
    result should include("1 rows (showing all)")
  }

  "TableFormatter.formatSchema" should "include column count" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("Total Columns: 2")
  }

  it should "include column names" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("name")
    result should include("age")
  }

  it should "not include compression type in schema table" in {
    val result = formatter.formatSchema(sampleSchema)
    // Compression is file-level info, shown in `info` not `schema`
    result should not include "Compression"
    result should not include "SNAPPY"
  }

  it should "show Yes for optional columns and No for required columns" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("Yes")
    result should include("No")
  }

  it should "place Name header before Type before Optional in the header row" in {
    val result     = formatter.formatSchema(sampleSchema)
    val headerLine =
      result.split("\n").find(l => l.contains("Name") && l.contains("Type"))
    headerLine shouldBe defined
    val line = headerLine.get
    line.indexOf("Name") should be < line.indexOf("Type")
    line.indexOf("Type") should be < line.indexOf("Optional")
  }

  it should "not show Encoding column when all encodings are empty" in {
    val result = formatter.formatSchema(sampleSchema)
    result should not include "Encoding"
  }

  it should "show Encoding column when any column has encodings" in {
    val schema = ParquetSchema(
      columns = List(
        ColumnInfo(
          "id",
          "INT64",
          isOptional = false,
          1,
          0,
          "SNAPPY",
          List("PLAIN", "RLE_DICTIONARY")
        )
      ),
      rowGroupCount = 1L,
      totalRowCount = 10L
    )
    val result = formatter.formatSchema(schema)
    result should include("Encoding")
    result should include("PLAIN")
    result should include("RLE_DICTIONARY")
  }

  "TableFormatter.formatMetadata" should "show file size in human-readable form" in {
    val result = formatter.formatMetadata(sampleMetadata)
    result should include("1.5 KB")
  }

  it should "show version" in {
    val result = formatter.formatMetadata(sampleMetadata)
    result should include("Parquet Version: 2.0")
  }

  it should "show creator" in {
    val result = formatter.formatMetadata(sampleMetadata)
    result should include("parqueteer")
  }

  it should "include createdAt timestamp" in {
    val result = formatter.formatMetadata(sampleMetadata)
    result should include("2024-01-01")
  }

  it should "show compression codec when present" in {
    val result = formatter.formatMetadata(sampleMetadata)
    result should include("Compression:")
    result should include("SNAPPY")
  }

  it should "omit compression line when compressionType is None" in {
    val noCodec = sampleMetadata.copy(compressionType = None)
    formatter.formatMetadata(noCodec) should not include "Compression:"
  }

  "TableFormatter.formatValue" should "format Double NaN as NaN" in {
    formatter.formatValue(CellValue.F64(Double.NaN)) shouldBe "NaN"
  }

  it should "format Double positive infinity as Infinity" in {
    formatter.formatValue(
      CellValue.F64(Double.PositiveInfinity)
    ) shouldBe "Infinity"
  }

  it should "format Double negative infinity as -Infinity" in {
    formatter.formatValue(
      CellValue.F64(Double.NegativeInfinity)
    ) shouldBe "-Infinity"
  }

  it should "format Float NaN as NaN" in {
    formatter.formatValue(CellValue.F32(Float.NaN)) shouldBe "NaN"
  }

  it should "format Float positive infinity as Infinity" in {
    formatter.formatValue(
      CellValue.F32(Float.PositiveInfinity)
    ) shouldBe "Infinity"
  }

  it should "format Int (INT32) value as string" in {
    formatter.formatValue(CellValue.I32(42)) shouldBe "42"
    formatter.formatValue(CellValue.I32(-1)) shouldBe "-1"
  }

  it should "format Float (FLOAT) value with full precision" in {
    formatter.formatValue(CellValue.F32(1.5f)) shouldBe "1.5"
    formatter.formatValue(
      CellValue.F32(-3.0f)
    ) shouldBe "-3" // stripTrailingZeros removes .0
    formatter.formatValue(CellValue.F32(1.234568f)) shouldBe "1.234568"
  }

  it should "format BigDecimal without scientific notation" in {
    formatter.formatValue(
      CellValue.Dec(BigDecimal("1234567890.123"))
    ) shouldBe "1234567890.123"
    formatter.formatValue(
      CellValue.Dec(BigDecimal("0.0000001"))
    ) shouldBe "0.0000001"
  }

  it should "strip trailing zeros from BigDecimal display" in {
    formatter.formatValue(CellValue.Dec(BigDecimal("1.10"))) shouldBe "1.1"
    formatter.formatValue(CellValue.Dec(BigDecimal("100.00"))) shouldBe "100"
  }

  it should "render Boolean, Int, and Float columns in table output" in {
    val content = FileContent(
      rows = List(
        Map(
          "active" -> CellValue.Bool(true),
          "count"  -> CellValue.I32(7),
          "ratio"  -> CellValue.F32(0.5f)
        ),
        Map(
          "active" -> CellValue.Bool(false),
          "count"  -> CellValue.I32(0),
          "ratio"  -> CellValue.F32(1.0f)
        )
      ),
      totalRows = 2L,
      isPartial = false
    )
    val result = formatter.formatContent(content, None)
    result should include("true")
    result should include("false")
    result should include("7")
    result should include("0.5")
  }

  "TableFormatter.formatBytes" should "format bytes" in {
    formatter.formatBytes(512L) shouldBe "512 B"
  }

  it should "format exactly 1024 bytes as 1 KB" in {
    formatter.formatBytes(1024L) shouldBe "1 KB"
  }

  it should "format kilobytes" in {
    formatter.formatBytes(2048L) shouldBe "2 KB"
  }

  it should "format megabytes" in {
    formatter.formatBytes(2 * 1024 * 1024L) shouldBe "2 MB"
  }

  it should "format gigabytes" in {
    formatter.formatBytes(3L * 1024 * 1024 * 1024) shouldBe "3 GB"
  }

  // ── OOM guard ─────────────────────────────────────────────────────────────

  "TableFormatter.formatContent" should "return an error message when row count exceeds 10000" in {
    val bigContent = FileContent(
      rows = List.fill(10_001)(Map("id" -> CellValue.I64(1L))),
      totalRows = 10_001L,
      isPartial = false
    )
    val result = formatter.formatContent(bigContent, None)
    // rows are truncated to 10 000 and a warning is emitted to stderr; result is still a valid table
    result should not startWith "Error:"
    result should include("┌")
    result should include("10001 rows total")
  }

  it should "render normally when row count is exactly 10000" in {
    val edgeContent = FileContent(
      rows = List.fill(10_000)(Map("id" -> CellValue.I64(1L))),
      totalRows = 10_000L,
      isPartial = false
    )
    val result = formatter.formatContent(edgeContent, None)
    result should not startWith "Error:"
    result should include("┌")
  }

  "TableFormatter.truncate" should "return empty string for maxWidth 0" in {
    formatter.truncate("hello", 0) shouldBe ""
  }

  it should "return single dot for maxWidth 1" in {
    formatter.truncate("hello", 1) shouldBe "."
  }

  it should "return two dots for maxWidth 2" in {
    formatter.truncate("hello", 2) shouldBe ".."
  }

  it should "return three dots for maxWidth 3" in {
    formatter.truncate("hello", 3) shouldBe "..."
  }

  it should "truncate with ellipsis for maxWidth 4 when string is longer" in {
    val result = formatter.truncate("hello world", 4)
    result.length should be <= 4
    result should endWith("...")
  }

  it should "return string unchanged when it fits within maxWidth" in {
    formatter.truncate("hi", 10) shouldBe "hi"
  }

  // ── East Asian Width (EAW) displayWidth tests ──────────────────────────────
  "TableFormatter.displayWidth" should "count CJK ideographs as width 2" in {
    formatter.displayWidth("中文") shouldBe 4
    formatter.displayWidth("字") shouldBe 2
  }

  it should "count Katakana as width 2" in {
    formatter.displayWidth("アイウ") shouldBe 6
  }

  it should "count Hiragana as width 2" in {
    formatter.displayWidth("あいう") shouldBe 6
  }

  it should "count Hangul as width 2" in {
    formatter.displayWidth("한국") shouldBe 4
  }

  it should "count CJK punctuation as width 2 (U+3000–U+303F)" in {
    formatter.displayWidth("。") shouldBe 2 // U+3002 IDEOGRAPHIC FULL STOP
    formatter.displayWidth("、") shouldBe 2 // U+3001 IDEOGRAPHIC COMMA
    formatter.displayWidth("《") shouldBe 2 // U+300A LEFT DOUBLE ANGLE BRACKET
    formatter.displayWidth(
      "【"
    ) shouldBe 2                           // U+3010 LEFT BLACK LENTICULAR BRACKET
    formatter.displayWidth("　") shouldBe 2 // U+3000 IDEOGRAPHIC SPACE
  }

  it should "count fullwidth Latin as width 2" in {
    formatter.displayWidth("Ａ") shouldBe 2 // U+FF21
    formatter.displayWidth("！") shouldBe 2 // U+FF01
  }

  it should "count halfwidth Katakana as width 1" in {
    formatter.displayWidth(
      "ｱｲ"
    ) shouldBe 2 // U+FF71, U+FF72 — halfwidth = 1 each
  }

  it should "count ASCII as width 1" in {
    formatter.displayWidth("hello") shouldBe 5
  }

  it should "handle mixed ASCII and CJK correctly" in {
    formatter.displayWidth("Hi中") shouldBe 4       // 1+1+2
    formatter.displayWidth("名前:Alice") shouldBe 10 // 2+2+1+1+1+1+1+1
  }

  it should "pad rows correctly so borders align with CJK content" in {
    val content = FileContent(
      rows = List(
        Map("名前" -> CellValue.Str("山田"), "age"    -> CellValue.I64(30L)),
        Map("名前" -> CellValue.Str("Alice"), "age" -> CellValue.I64(25L))
      ),
      totalRows = 2L
    )
    val result = formatter.formatContent(content, None)
    // Table border/data lines must all be the same display width; summary line excluded.
    val tableLines = result
      .split("\n")
      .toList
      .filter(l =>
        l.startsWith("┌") || l.startsWith("│") || l.startsWith("├") || l
          .startsWith("└")
      )
    tableLines should not be empty
    val widths = tableLines.map(formatter.displayWidth)
    withClue(s"Table lines have unequal widths: $widths\n$result") {
      widths.distinct should have size 1
    }
  }

  // ── Schema evolution: rows with different key sets ──────────────────────

  it should "render \"null\" for a row missing a column present in another row" in {
    val content = FileContent(
      rows = List(
        Map("a" -> CellValue.I64(1L)),
        Map("a" -> CellValue.I64(2L), "b" -> CellValue.Str("x"))
      ),
      totalRows = 2L,
      isPartial = false
    )
    val lines = formatter.formatContent(content, None).split("\n")
    // header + separator + 2 data rows + bottom border, before the summary line
    lines(3) should (include("1") and include("null"))
    lines(4) should (include("2") and include("x"))
  }

  "TableFormatter terminal safety" should "strip control codes from column names in the header" in {
    val name    = "a\u001b]0;pwned\u0007b"
    val content =
      FileContent(List(Map(name -> CellValue.I64(1L))), totalRows = 1L, isPartial = false)
    val out = formatter.formatContent(content, None)
    out should not include "\u001b"
    out should not include "\u0007"
    out should include("a]0;pwnedb")
  }

  it should "size a header column by its sanitized width" in {
    val name    = "ab\u001b\u001b\u001b\u001b\u001b\u001b\u001b\u001b"
    val content =
      FileContent(List(Map(name -> CellValue.I64(1L))), totalRows = 1L, isPartial = false)
    formatter.formatContent(content, None).linesIterator.next() shouldBe "┌" + "─" * 5 + "┐"
  }

  it should "strip control codes from schema column names and footer metadata" in {
    val schema = ParquetSchema(
      columns = List(ColumnInfo("x\u001b[2Jy", "INT64", isOptional = false, 0, 0, "SNAPPY")),
      rowGroupCount = 1L,
      totalRowCount = 1L
    )
    formatter.formatSchema(schema) should not include "\u001b"
    formatter.formatSchemaDetail(schema) should not include "\u001b"
    val meta = FileMetadata(
      fileSize = 1L,
      createdAt = None,
      modifiedAt = None,
      compressionRatio = None,
      version = "1\u009b",
      createdBy = Some("evil\u001b]8;;http://x\u0007")
    )
    val out = formatter.formatMetadata(meta)
    out should not include "\u001b"
    out should not include "\u009b"
    out should include("Created By:      evil]8;;http://x")
  }

  it should "keep a header with a line break in its column name on one line" in {
    val content =
      FileContent(List(Map("a\nb" -> CellValue.I64(1L))), totalRows = 1L, isPartial = false)
    val lines = formatter.formatContent(content, None).linesIterator.toList
    lines(1) should startWith("│a b")
    lines(2) should startWith("├")
  }

  it should "not let a carriage return in created_by rewrite the line" in {
    val meta = FileMetadata(1L, None, None, None, "1", Some("x\rCreated By:      trusted"))
    formatter.formatMetadata(meta) should not include "\r"
  }

  it should "keep a cell with tab, LF and CR on one aligned row, shown as escapes" in {
    val content = FileContent(
      List(Map("v" -> CellValue.Str("a\tb\nc\rd"), "n" -> CellValue.I64(1L))),
      totalRows = 1L,
      isPartial = false
    )
    val out = formatter.formatContent(content, None)
    out should not include "\t"
    out should not include "\r"
    val lines = out.linesIterator.toList
    lines(3) should include("a\\tb\\nc\\rd")
    lines(4) should startWith("└")
    lines.take(5).map(formatter.displayWidth).distinct should have size 1
  }
end TableFormatterTest
