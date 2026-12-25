package io.github.yusukensanta.parqueteer.core.parsers

import io.github.yusukensanta.parqueteer.core.formatters.CSVFormatter
import io.github.yusukensanta.parqueteer.core.models.{CellValue, FileContent}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import org.scalacheck.Gen

class CsvParserTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  // Generator: alpha-only strings that TypeInferrer won't re-infer as another type
  private val safeStr: Gen[String] = for
    head <- Gen.alphaChar
    tail <- Gen.listOf(Gen.alphaChar).map(_.mkString)
    s = head.toString + tail
    if !s.equalsIgnoreCase("true") && !s.equalsIgnoreCase("false")
  yield s

  // Generator: column names safe for CSV headers (no commas, quotes, or newlines)
  private val colName: Gen[String] = Gen.identifier.filter(s =>
    s.nonEmpty && !s.equalsIgnoreCase("true") && !s.equalsIgnoreCase("false")
  )

  "CsvParser.parse" should "parse basic CSV into typed rows" in {
    val rows = CsvParser.parse("a,b\n1,2\n3,4\n")
    rows should have size 2
    rows(0)("a") shouldBe CellValue.I64(1L)
    rows(0)("b") shouldBe CellValue.I64(2L)
  }

  it should "return empty list for empty input" in {
    CsvParser.parse("") shouldBe empty
  }

  it should "infer date strings" in {
    val rows = CsvParser.parse("name,dob\nAlice,1990-06-15\nBob,2001-12-01\n")
    rows(0)("dob").toString should include("1990")
  }

  it should "preserve leading zeros as strings" in {
    val rows = CsvParser.parse("code\n007\n042\n")
    rows(0)("code") shouldBe CellValue.Str("007")
    rows(1)("code") shouldBe CellValue.Str("042")
  }

  it should "reject rows with wrong field count" in {
    an[IllegalArgumentException] should be thrownBy
      CsvParser.parse("a,b\n1,2,3\n")
  }

  // ── RFC 4180 compliance: trailing empty field (#126) ─────────────────────

  it should "reject a header that repeats a column name, naming the column" in {
    val e = the[IllegalArgumentException] thrownBy CsvParser.parse("a,a\n1,2\n")
    e.getMessage should include("duplicate column name 'a'")
  }

  it should "reject a duplicate header even when the file has no data rows" in {
    an[IllegalArgumentException] should be thrownBy CsvParser.parse("id,name,id\n")
  }

  it should "list every repeated column name once" in {
    val e = the[IllegalArgumentException] thrownBy CsvParser.parse("a,b,a,b,a,c\n1,2,3,4,5,6\n")
    e.getMessage should include("'a', 'b'")
    e.getMessage should not include "'c'"
  }

  it should "strip control characters from a duplicate column name in the message" in {
    val e = the[IllegalArgumentException] thrownBy CsvParser.parse("x\u001b[31m,x\u001b[31m\n1,2\n")
    e.getMessage should not include "\u001b"
    e.getMessage should include("'x[31m'")
  }

  it should "map a duplicate header to a ParseError with exit code 2" in {
    import io.github.yusukensanta.parqueteer.core.models.ParqueteerError
    import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
    val result = scala.util.Try(CsvParser.parse("a,a\n1,2\n")).toParqueteerError
    result.left.map(_.exitCode) shouldBe Left(2)
    result.left.toOption.get shouldBe a[ParqueteerError.ParseError]
  }

  it should "reject a duplicate header on the streaming path" in {
    an[IllegalArgumentException] should be thrownBy CsvParser.rowsToMaps(
      CsvParser.parseRecords(new java.io.StringReader("a,b,a\n1,2,3\n"))
    )
  }

  it should "accept a data row with a trailing comma when header has one fewer column" in {
    val rows = CsvParser.parse("a,b\n1,2,\n")
    rows should have size 1
    rows(0)("a") shouldBe CellValue.I64(1L)
    rows(0)("b") shouldBe CellValue.I64(2L)
  }

  it should "not strip a trailing comma that is NOT the (header+1)th field" in {
    // header has 2 cols, row has 4 fields → genuine mismatch, should still throw
    an[IllegalArgumentException] should be thrownBy
      CsvParser.parse("a,b\n1,2,3,\n")
  }

  // ── RFC 4180 compliance: all-empty rows (#126) ───────────────────────────

  it should "preserve a row where every field is empty (e.g. ,,,)" in {
    val records = CsvParser.parseRfc4180("a,b,c\n,,\n")
    records should have size 2 // header + data row of all-empty fields
    records(1) shouldBe Array("", "", "")
  }

  it should "preserve an all-empty row in parse and include it as a row with null values" in {
    val rows = CsvParser.parse("a,b\n,\n")
    rows should have size 1
    rows(0)("a") shouldBe CellValue.Null
    rows(0)("b") shouldBe CellValue.Null
  }

  it should "drop genuinely blank lines (only a newline, no commas)" in {
    val records = CsvParser.parseRfc4180("a,b\n1,2\n\n3,4\n")
    records should have size 3 // header + 2 data rows, blank line skipped
  }

  it should "keep a single-column row whose only field is a quoted empty string" in {
    val records = CsvParser.parseRfc4180("name\n\"\"\nx\n")
    records.map(_.toList) shouldBe List(List("name"), List(""), List("x"))
  }

  it should "keep a quoted empty single-column row at end of input without a newline" in {
    CsvParser.parseRfc4180("name\n\"\"").map(_.toList) shouldBe List(List("name"), List(""))
  }

  it should "still drop blank lines in a single-column file" in {
    CsvParser.parseRfc4180("name\n\nx\n\n").map(_.toList) shouldBe List(List("name"), List("x"))
  }

  it should "count a quoted empty single-column row as a row with a null value" in {
    val rows = CsvParser.parse("name\n\"\"\nx\n")
    rows should have size 2
    rows(0)("name") shouldBe CellValue.Null
    rows(1)("name") shouldBe CellValue.Str("x")
  }

  it should "reject a quoted-empty-only line in a multi-column file as a short row" in {
    // Per RFC 4180 a line holding only "" is a one-field record, not a blank
    // line, so in a two-column file it is a field-count mismatch.
    an[IllegalArgumentException] should be thrownBy CsvParser.parse("a,b\n\"\"\n1,2\n")
  }

  it should "keep a quoted empty single-column row in the incremental parser" in {
    CsvParser
      .parseRecords(new ShortReads("name\n\"\"\n\nx\n"))
      .map(_.toList)
      .toList shouldBe List(List("name"), List(""), List("x"))
  }

  // ── RFC 4180 compliance: mid-field quote (#126) ──────────────────────────

  it should "treat an unescaped quote mid-field as a literal character" in {
    val records = CsvParser.parseRfc4180("foo\"bar,baz\n")
    records should have size 1
    records(0)(0) shouldBe "foo\"bar"
    records(0)(1) shouldBe "baz"
  }

  it should "not enter quote mode when quote appears after field content" in {
    val records = CsvParser.parseRfc4180("a\",b\n")
    records should have size 1
    records(0)(0) shouldBe "a\""
    records(0)(1) shouldBe "b"
  }

  // ── RFC 4180 compliance: content after closing quote (#C6) ───────────────

  it should "throw when a non-delimiter character follows a closing quote" in {
    // "a"b is malformed — RFC 4180 §2.5 requires delimiter or EOF after closing quote
    an[IllegalArgumentException] should be thrownBy CsvParser.parseRfc4180(
      "\"a\"b,c\n"
    )
  }

  it should "not throw for a valid quoted field followed by comma" in {
    val records = CsvParser.parseRfc4180("\"a\",b\n")
    records should have size 1
    records(0)(0) shouldBe "a"
    records(0)(1) shouldBe "b"
  }

  it should "not throw for a valid quoted field followed by newline" in {
    val records = CsvParser.parseRfc4180("\"hello\"\n")
    records should have size 1
    records(0)(0) shouldBe "hello"
  }

  // ── pre-existing RFC 4180 features (regression) ──────────────────────────

  "CsvParser.parseRfc4180" should "handle quoted fields with commas" in {
    val records = CsvParser.parseRfc4180("\"a,b\",c\n\"x,y\",z\n")
    records should have size 2
    records(0)(0) shouldBe "a,b"
    records(1)(1) shouldBe "z"
  }

  it should "handle escaped quotes inside quoted fields" in {
    val records = CsvParser.parseRfc4180("\"say \"\"hi\"\"\",b\n")
    records(0)(0) shouldBe "say \"hi\""
  }

  it should "handle CRLF line endings" in {
    val records = CsvParser.parseRfc4180("a,b\r\n1,2\r\n")
    records should have size 2
    records(1)(0) shouldBe "1"
  }

  it should "handle a quoted field containing a newline" in {
    val records = CsvParser.parseRfc4180("a,\"line1\nline2\",b\n")
    records should have size 1
    records(0)(1) shouldBe "line1\nline2"
  }

  it should "handle content without a trailing newline" in {
    val records = CsvParser.parseRfc4180("a,b\n1,2")
    records should have size 2
    records(1)(0) shouldBe "1"
  }

  it should "throw IllegalArgumentException for unterminated quoted field" in {
    an[IllegalArgumentException] should be thrownBy CsvParser.parseRfc4180(
      "a,\"unterminated\n"
    )
    an[IllegalArgumentException] should be thrownBy CsvParser.parseRfc4180(
      "\"no end"
    )
  }

  // ─── CSVFormatter → CsvParser round-trip ────────────────────────────────────

  private def roundTrip(
      rows: List[Map[String, CellValue]]
  ): List[Map[String, CellValue]] =
    val csv = new CSVFormatter().formatContent(
      FileContent(rows, rows.length.toLong, isPartial = false),
      None
    )
    CsvParser.parse(csv)

  "CSVFormatter → CsvParser round-trip" should "preserve string values with embedded double-quotes" in {
    val rows =
      List(
        Map(
          "a" -> CellValue.Str("say \"hello\""),
          "b" -> CellValue.Str("normal")
        )
      )
    val parsed = roundTrip(rows)
    parsed should have size 1
    parsed(0)("a") shouldBe CellValue.Str("say \"hello\"")
    parsed(0)("b") shouldBe CellValue.Str("normal")
  }

  it should "preserve string values containing commas" in {
    val rows =
      List(
        Map(
          "name"  -> CellValue.Str("Smith, John"),
          "score" -> CellValue.Str("42")
        )
      )
    val parsed = roundTrip(rows)
    parsed(0)("name") shouldBe CellValue.Str("Smith, John")
    parsed(0)("score") shouldBe CellValue.I64(42L)
  }

  it should "preserve Unicode characters" in {
    val rows = List(
      Map(
        "greeting" -> CellValue.Str("こんにちは"),
        "lang"     -> CellValue.Str("日本語")
      )
    )
    val parsed = roundTrip(rows)
    parsed(0)("greeting") shouldBe CellValue.Str("こんにちは")
    parsed(0)("lang") shouldBe CellValue.Str("日本語")
  }

  it should "preserve multiple rows" in {
    val rows = List(
      Map("id" -> CellValue.I64(1L), "val" -> CellValue.Str("a,b")),
      Map("id" -> CellValue.I64(2L), "val" -> CellValue.Str("c\"d"))
    )
    val parsed = roundTrip(rows)
    parsed should have size 2
    parsed(0)("val") shouldBe CellValue.Str("a,b")
    parsed(1)("val") shouldBe CellValue.Str("c\"d")
  }

  // ── Property-based: CSVFormatter → CsvParser round-trip ─────────────────
  // Rows of safe alpha-only strings survive the encode→parse round-trip intact.

  "CSVFormatter → CsvParser round-trip (property)" should "preserve any safe string value" in
    forAll(colName, colName, safeStr, safeStr) { (col1, col2, v1, v2) =>
      whenever(col1 != col2) {
        val rows =
          List(Map(col1 -> CellValue.Str(v1), col2 -> CellValue.Str(v2)))
        val parsed = roundTrip(rows)
        parsed should have size 1
        parsed(0)(col1) shouldBe CellValue.Str(v1)
        parsed(0)(col2) shouldBe CellValue.Str(v2)
      }
    }

  it should "preserve row count for multi-row input" in {
    val rowGen = for
      c  <- colName
      vs <- Gen.nonEmptyListOf(safeStr)
    yield vs.map(v => Map(c -> CellValue.Str(v)))
    forAll(rowGen) { rows =>
      roundTrip(rows) should have size rows.size
    }
  }

  // ── parseRecords: streaming path ─────────────────────────────────────────
  // Hands out a few characters per read, so records, quotes and \r\n pairs are
  // split across reads.

  private class ShortReads(content: String, size: Int = 1) extends java.io.StringReader(content):
    var served = 0

    override def read(buf: Array[Char], off: Int, len: Int): Int =
      val n = super.read(buf, off, len.min(size))
      served += n.max(0)
      n

  "CsvParser.parseRecords" should "match parseRfc4180 for single-line rows" in {
    val content        = "a,b\n1,2\n3,4\n"
    val viaIncremental =
      CsvParser.parseRecords(new ShortReads(content)).map(_.toList).toList
    val viaWhole = CsvParser.parseRfc4180(content).map(_.toList)
    viaIncremental shouldBe viaWhole
  }

  it should "keep a newline inside a quoted field" in {
    val content = "a,b\n1,\"line1\nline2\"\n3,4\n"
    val records = CsvParser.parseRecords(new ShortReads(content)).toList
    records should have size 3
    records(1)(1) shouldBe "line1\nline2"
  }

  it should "parse a quoted field spanning more than two lines" in {
    val content = "a\n\"x\ny\nz\"\n"
    val records = CsvParser.parseRecords(new ShortReads(content)).toList
    records should have size 2
    records(1)(0) shouldBe "x\ny\nz"
  }

  it should "propagate a real syntax error instead of buffering forever" in {
    // "x"y after the closing quote is malformed (RFC 4180 §2.5), not "more input needed"
    val content = "a,b\n\"x\"y,z\n"
    an[IllegalArgumentException] should be thrownBy
      CsvParser.parseRecords(new ShortReads(content)).toList
  }

  it should "throw for a quote left unterminated at end of input" in {
    val content = "a,b\n1,\"unterminated\n"
    an[IllegalArgumentException] should be thrownBy
      CsvParser.parseRecords(new ShortReads(content)).toList
  }

  it should "return no records for empty input" in {
    CsvParser.parseRecords(new ShortReads("")).toList shouldBe empty
  }

  it should "read no further than the record it returns" in {
    val reader  = new ShortReads("a\r\n1\r\n2\r\n\"unterminated")
    val records = CsvParser.parseRecords(reader)
    records.next().toList shouldBe List("a")
    reader.served shouldBe "a\r".length
    records.next().toList shouldBe List("1")
    reader.served shouldBe "a\r\n1\r".length
  }

  it should "keep a BOM as part of the first field" in {
    CsvParser.parseRecords(new ShortReads("\ufeffa,b\n")).next().toList shouldBe
      List("\ufeffa", "b")
  }

  it should "report the position of data after a closing quote from the start of the input" in {
    val e = the[IllegalArgumentException] thrownBy
      CsvParser.parseRecords(new ShortReads("a,b\n\"x\"y,z\n")).toList
    e.getMessage should include("at position 7")
  }

  // The whole-string parser that parseRecords replaced, kept as the reference.
  private def referenceParse(content: String): List[List[String]] =
    val records           = scala.collection.mutable.ListBuffer.empty[List[String]]
    val fields            = scala.collection.mutable.ListBuffer.empty[String]
    val current           = new StringBuilder
    var inQuote           = false
    var postQuote         = false
    var rowHadQuote       = false
    var i                 = 0
    def finishRow(): Unit =
      val row = (fields :+ current.toString).toList
      current.clear()
      fields.clear()
      if row.length > 1 || row.head.nonEmpty || rowHadQuote then records += row
      rowHadQuote = false
    while i < content.length do
      val next = content.lift(i + 1)
      content(i) match
        case '"' if !inQuote && current.isEmpty =>
          inQuote = true
          rowHadQuote = true
        case '"' if !inQuote =>
          postQuote = false
          current.append('"')
        case '"' if next.contains('"') =>
          current.append('"')
          i += 1
        case '"' =>
          inQuote = false
          postQuote = true
        case ',' if !inQuote =>
          postQuote = false
          fields += current.toString
          current.clear()
        case '\r' if !inQuote =>
          postQuote = false
          finishRow()
          if next.contains('\n') then i += 1
        case '\n' if !inQuote =>
          postQuote = false
          finishRow()
        case c =>
          if postQuote then
            throw new IllegalArgumentException(
              s"Malformed CSV: data after closing quote at position $i — " +
                "use double-quotes to include quotes inside a field"
            )
          current.append(c)
      end match
      i += 1
    end while
    if inQuote then throw new IllegalArgumentException("Unterminated quoted field in CSV input")
    if current.nonEmpty || fields.nonEmpty || rowHadQuote then finishRow()
    records.toList
  end referenceParse

  private def outcome(parse: => List[List[String]]): Either[String, List[List[String]]] =
    try Right(parse)
    catch case e: IllegalArgumentException => Left(e.getMessage)

  it should "agree with the whole-string reference on any mix of quotes and line breaks" in {
    val token = Gen.oneOf("a", "b c", " ", ",", "\"", "\"\"", "\r", "\n", "\r\n", "\ufeff", "é")
    // Quoted fields as a unit, so that long valid inputs are common too.
    val quoted  = Gen.listOf(token).map(_.mkString.replace("\"", "\"\"")).map(s => s"\"$s\"")
    val field   = Gen.oneOf(quoted, Gen.oneOf("", "a", " x "))
    val ending  = Gen.oneOf("\n", "\r\n", "\r", "\n\n")
    val valid   = Gen.listOf(Gen.zip(field, Gen.oneOf(Gen.const(","), ending)).map(_ + _))
    val content = Gen.oneOf(Gen.listOf(token), valid).map(_.mkString)
    forAll(content, Gen.choose(1, 5), minSuccessful(5000)) { (text, size) =>
      val expected = outcome(referenceParse(text))
      outcome(CsvParser.parseRecords(new ShortReads(text, size)).map(_.toList).toList) shouldBe
        expected
      outcome(CsvParser.parseRfc4180(text).map(_.toList)) shouldBe expected
    }
  }

  "CsvParser.parse" should "keep whitespace inside quoted and unquoted string fields" in {
    val rows = CsvParser.parse("a,b,c\n\"  padded \", plain ,\" 42 \"\n")
    rows(0)("a") shouldBe CellValue.Str("  padded ")
    rows(0)("b") shouldBe CellValue.Str(" plain ")
    rows(0)("c") shouldBe CellValue.I64(42L)
  }
end CsvParserTest
