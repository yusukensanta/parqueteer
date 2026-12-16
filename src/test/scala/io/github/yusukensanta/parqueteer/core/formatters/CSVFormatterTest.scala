package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CSVFormatterTest extends AnyFlatSpec with Matchers:

  private val formatter = new CSVFormatter()

  private val sampleContent = FileContent(
    rows = List(
      Map("age" -> CellValue.I64(30L), "name" -> CellValue.Str("Alice")),
      Map("age" -> CellValue.I64(25L), "name" -> CellValue.Str("Bob"))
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

  "CSVFormatter.formatContent" should "produce header row from column names" in {
    val result = formatter.formatContent(sampleContent, None)
    val lines  = result.split("\r\n")
    lines.head should include("age")
    lines.head should include("name")
  }

  it should "produce correct number of lines (header + 2 data)" in {
    val result = formatter.formatContent(sampleContent, None)
    val lines  = result.strip().split("\r\n")
    lines.length shouldBe 3
  }

  it should "contain row values" in {
    val result = formatter.formatContent(sampleContent, None)
    result should include("Alice")
    result should include("Bob")
    result should include("30")
  }

  it should "return empty string for empty rows" in {
    val empty = FileContent(List.empty, 0L, false)
    formatter.formatContent(empty, None) shouldBe ""
  }

  it should "quote fields containing commas" in {
    val withComma = FileContent(
      rows = List(Map("desc" -> CellValue.Str("hello, world"))),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(withComma, None)
    result should include(""""hello, world"""")
  }

  it should "escape internal quotes by doubling them" in {
    val withQuote = FileContent(
      rows = List(Map("desc" -> CellValue.Str("""say "hi""""))),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(withQuote, None)
    result should include(""""say ""hi""""")
  }

  it should "render null as empty field" in {
    val withNull = FileContent(
      rows = List(Map("key" -> CellValue.Null)),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(withNull, None)
    val lines  = result.split("\r\n", -1)
    lines.length shouldBe 3
    lines(0) shouldBe "key"
    lines(1) shouldBe ""
  }

  it should "render Double NaN as NaN string" in {
    val content = FileContent(
      rows = List(Map("val" -> CellValue.F64(Double.NaN))),
      totalRows = 1L,
      isPartial = false
    )
    val lines = formatter.formatContent(content, None).strip().split("\r\n")
    lines(1) shouldBe "NaN"
  }

  it should "render Double Infinity as Infinity string" in {
    val content = FileContent(
      rows = List(Map("val" -> CellValue.F64(Double.PositiveInfinity))),
      totalRows = 1L,
      isPartial = false
    )
    val lines = formatter.formatContent(content, None).strip().split("\r\n")
    lines(1) shouldBe "Infinity"
  }

  it should "render BigDecimal without scientific notation" in {
    val content = FileContent(
      rows = List(Map("amount" -> CellValue.Dec(BigDecimal("0.0000001")))),
      totalRows = 1L,
      isPartial = false
    )
    val result = formatter.formatContent(content, None)
    result should include("0.0000001")
    result should not include "E"
  }

  it should "render Float values as plain decimal string" in {
    val content = FileContent(
      rows = List(Map("ratio" -> CellValue.F32(1.5f))),
      totalRows = 1L,
      isPartial = false
    )
    val lines = formatter.formatContent(content, None).strip().split("\r\n")
    lines(1) shouldBe "1.5"
  }

  it should "render Boolean values as true/false" in {
    val content = FileContent(
      rows = List(
        Map("active" -> CellValue.Bool(true)),
        Map("active" -> CellValue.Bool(false))
      ),
      totalRows = 2L,
      isPartial = false
    )
    val result = formatter.formatContent(content, None)
    result should include("true")
    result should include("false")
  }

  it should "prefix formula-injection trigger chars with single quote (CWE-1236)" in {
    val injectionContent = FileContent(
      rows = List(
        Map("cmd" -> CellValue.Str("=SUM(A1:A10)")),
        Map("cmd" -> CellValue.Str("+malicious()")),
        Map("cmd" -> CellValue.Str("-cmd()")),
        Map("cmd" -> CellValue.Str("@SUM(1+1)")),
        Map("cmd" -> CellValue.Str("safe value")),
        Map("cmd" -> CellValue.Str("-42")),
        Map("cmd" -> CellValue.Str("-3.14")),
        Map("cmd" -> CellValue.Str("-1+1")),
        Map("cmd" -> CellValue.Str("-2+cmd|' /C calc'!A0"))
      ),
      totalRows = 9L,
      isPartial = false
    )
    val result = formatter.formatContent(injectionContent, None)
    result should include("'=SUM(A1:A10)")
    result should include("'+malicious()")
    result should include("'-cmd()")
    result should include("'@SUM(1+1)")
    result should include("safe value")
    result should not include ",=SUM"
    result should not include "\r\n=SUM"
    result should include("-42")
    result should not include "'-42"
    result should include("-3.14")
    result should not include "'-3.14"
    // "-1+1" and "-2+cmd|..." start with -digit but are NOT plain numbers —
    // must be escaped, or a formula payload disguised as a negative number
    // (e.g. "-2+cmd|' /C calc'!A0") slips past the guard unescaped.
    result should include("'-1+1")
    result should include("'-2+cmd|' /C calc'!A0")
  }

  "CSVFormatter.formatSchema" should "include header with Column Name and Data Type" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("Column Name")
    result should include("Data Type")
  }

  it should "include column rows" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("name")
    result should include("BINARY")
  }

  it should "include Optional column in schema rows" in {
    val result = formatter.formatSchema(sampleSchema)
    result should include("Yes")
    result should include("No")
  }

  "CSVFormatter.formatMetadata" should "include property header and file size" in {
    import java.time.Instant
    val meta = FileMetadata(
      fileSize = 2048L,
      createdAt = Some(Instant.parse("2024-01-01T00:00:00Z")),
      modifiedAt = Some(Instant.parse("2024-06-15T00:00:00Z")),
      compressionRatio = None,
      version = "2.0",
      createdBy = Some("test-writer")
    )
    val result = formatter.formatMetadata(meta)
    result should include("Property")
    result should include("Value")
    result should include("File Size")
    result should include("2048")
    result should include("Version")
    result should include("2.0")
    result should include("Created At")
    result should include("Modified At")
  }

  it should "omit Created At and Modified At rows when fields are None" in {
    val meta = FileMetadata(
      fileSize = 512L,
      createdAt = None,
      modifiedAt = None,
      compressionRatio = None,
      version = "1.0",
      createdBy = None
    )
    val result = formatter.formatMetadata(meta)
    result should include("File Size")
    result should not include "Created At"
    result should not include "Modified At"
  }

  // ── Schema evolution: rows with different key sets ──────────────────────

  it should "render an empty field for a row missing a column present in another row" in {
    val content = FileContent(
      rows = List(
        Map("a" -> CellValue.I64(1L)),
        Map("a" -> CellValue.I64(2L), "b" -> CellValue.Str("x"))
      ),
      totalRows = 2L,
      isPartial = false
    )
    val lines = formatter.formatContent(content, None).trim.split("\r\n")
    lines(0) shouldBe "a,b"
    lines(1) shouldBe "1,"
    lines(2) shouldBe "2,x"
  }
  // ── Terminal sanitization of footer column names (CLAUDE.md rule 6) ─────────

  "CSVFormatter.formatContent" should "strip terminal control codes from header column names" in {
    val name    = "a\u001b]0;pwned\u0007b"
    val content = FileContent(List(Map(name -> CellValue.I64(1L))), 1L, isPartial = false)
    val lines   = formatter.formatContent(content, None).split("\r\n")
    lines(0) shouldBe "a]0;pwnedb"
    lines(1) shouldBe "1"
  }

  it should "keep a newline in a header name as a quoted CSV field" in {
    val content = FileContent(List(Map("a\nb" -> CellValue.I64(1L))), 1L, isPartial = false)
    formatter.formatContent(content, None) should startWith("\"a\nb\"\r\n")
  }

  "CSVFormatter.formatSchema" should "strip terminal control codes from column names" in {
    val schema = ParquetSchema(
      columns = List(ColumnInfo("x\u001b[2Jy", "INT64", isOptional = false, 0, 0, "SNAPPY")),
      rowGroupCount = 1L,
      totalRowCount = 0L
    )
    val out = formatter.formatSchema(schema)
    out should not include "\u001b"
    out should include("x[2Jy,INT64")
  }
end CSVFormatterTest
