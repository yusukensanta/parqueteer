package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.FilterPredicates
import org.apache.parquet.filter2.predicate.FilterPredicate
import org.apache.parquet.filter2.predicate.Operators
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.time.{Instant, LocalDate}

class FilterParserOrderedLiteralTest
    extends AnyFlatSpec
    with Matchers
    with ScalaCheckPropertyChecks:

  private def field(name: String, t: PrimitiveTypeName, ann: Option[LogicalTypeAnnotation] = None) =
    val b = Types.primitive(t, Repetition.OPTIONAL)
    ann.fold(b)(a => b.as(a)).named(name)

  private val s: MessageType = new MessageType(
    "test",
    field("name", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.stringType())),
    field("d", PrimitiveTypeName.INT32, Some(LogicalTypeAnnotation.dateType())),
    field(
      "ts",
      PrimitiveTypeName.INT64,
      Some(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
    ),
    field(
      "ts_ms",
      PrimitiveTypeName.INT64,
      Some(LogicalTypeAnnotation.timestampType(true, TimeUnit.MILLIS))
    ),
    field(
      "ts_ns",
      PrimitiveTypeName.INT64,
      Some(LogicalTypeAnnotation.timestampType(true, TimeUnit.NANOS))
    ),
    field(
      "local_ts",
      PrimitiveTypeName.INT64,
      Some(LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS))
    ),
    field("legacy_ts", PrimitiveTypeName.INT96),
    field("score", PrimitiveTypeName.DOUBLE),
    field("age", PrimitiveTypeName.INT32),
    field("price", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.decimalType(2, 10)))
  )

  private def predicate(expr: String): FilterPredicate =
    FilterParser.parseWithSchema(expr, s) match
      case Right(f)  => FilterPredicates.of(f)
      case Left(err) => fail(s"expected '$expr' to parse, got: ${err.message}")

  private def error(expr: String): String =
    FilterParser.parseWithSchema(expr, s) match
      case Left(err) => err.message
      case Right(_)  => fail(s"expected '$expr' to be rejected")

  private def micros(i: Instant): Long = i.getEpochSecond * 1000000L + i.getNano / 1000

  // ── Strings ───────────────────────────────────────────────────────────────

  "Ordered comparisons on a string column" should "compare as Parquet binary values" in {
    predicate("""name >= "m"""") match
      case p: Operators.GtEq[?] => p.getValue shouldBe Binary.fromString("m")
      case other                => fail(s"expected gteq, got $other")
  }

  it should "build all four operators" in {
    predicate("""name > "a"""").toString shouldBe "gt(name, Binary{\"a\"})"
    predicate("""name >= "a"""").toString shouldBe "gteq(name, Binary{\"a\"})"
    predicate("""name < "a"""").toString shouldBe "lt(name, Binary{\"a\"})"
    predicate("""name <= "a"""").toString shouldBe "lteq(name, Binary{\"a\"})"
  }

  it should "accept a string literal without a schema" in {
    FilterParser.parse("""name > "Alice"""") shouldBe a[Right[?, ?]]
    FilterParser.parse("""name BETWEEN "a" AND "m"""") shouldBe a[Right[?, ?]]
  }

  "BETWEEN on a string column" should "be an inclusive range" in {
    predicate("""name BETWEEN "a" AND "m"""").toString shouldBe
      "and(gteq(name, Binary{\"a\"}), lteq(name, Binary{\"m\"}))"
  }

  it should "reject an empty range in Parquet's unsigned byte order" in {
    error("""name BETWEEN "m" AND "a"""") should include("BETWEEN range is empty")
    // 'é' (0xC3 0xA9) sorts after 'z' as unsigned UTF-8 bytes.
    FilterParser.parseWithSchema("""name BETWEEN "z" AND "é"""", s) shouldBe a[Right[?, ?]]
  }

  it should "agree with unsigned UTF-8 byte order for any pair of strings" in {
    val str = Gen.oneOf(
      Gen.alphaNumStr,
      Gen.asciiPrintableStr,
      Gen.listOf(Gen.oneOf('a', 'z', 'é', '日')).map(_.mkString)
    )
    forAll(str, str) { (a, b) =>
      whenever(!a.contains('"') && !a.contains('\\') && !b.contains('"') && !b.contains('\\')) {
        val ordered =
          java.util.Arrays.compareUnsigned(a.getBytes("UTF-8"), b.getBytes("UTF-8")) <= 0
        FilterParser.parseWithSchema(s"""name BETWEEN "$a" AND "$b"""", s).isRight shouldBe ordered
      }
    }
  }

  it should "reject mixed string and numeric bounds" in {
    error("""name BETWEEN "a" AND 5""") should include("both")
  }

  // ── DATE ──────────────────────────────────────────────────────────────────

  "Ordered comparisons on a DATE column" should "compare the epoch day" in {
    val day = LocalDate.parse("2026-01-01").toEpochDay
    predicate("""d >= "2026-01-01"""").toString shouldBe s"gteq(d, $day)"
    predicate("""d < "2026-01-01"""").toString shouldBe s"lt(d, $day)"
  }

  it should "encode any ISO date as its epoch day" in {
    val dates =
      Gen.choose(LocalDate.parse("1000-01-01").toEpochDay, LocalDate.parse("9999-12-31").toEpochDay)
    forAll(dates) { day =>
      val date = LocalDate.ofEpochDay(day)
      predicate(s"""d > "$date"""").toString shouldBe s"gt(d, $day)"
    }
  }

  it should "support BETWEEN" in {
    val lo = LocalDate.parse("2026-01-01").toEpochDay
    val hi = LocalDate.parse("2026-01-31").toEpochDay
    predicate(
      """d BETWEEN "2026-01-01" AND "2026-01-31""""
    ).toString shouldBe s"and(gteq(d, $lo), lteq(d, $hi))"
    error("""d BETWEEN "2026-02-01" AND "2026-01-01"""") should include("BETWEEN range is empty")
  }

  it should "name the column and the expected format for an unparseable literal" in {
    val msg = error("""d >= "2026-13-01"""")
    msg should include("Filter parse error")
    msg should include("'d'")
    msg should include("DATE")
    msg should include("yyyy-MM-dd")
    error("""d >= "2026-01-01T00:00:00Z"""") should include("yyyy-MM-dd")
    error("""d BETWEEN "2026-01-01" AND "soon"""") should include("yyyy-MM-dd")
  }

  it should "keep numeric literals as before" in {
    predicate("d > 20000").toString shouldBe "gt(d, 20000)"
  }

  // ── TIMESTAMP ─────────────────────────────────────────────────────────────

  "Ordered comparisons on a TIMESTAMP column" should "compare in the column's unit" in {
    val i = Instant.parse("2026-01-01T00:00:00Z")
    predicate("""ts >= "2026-01-01T00:00:00Z"""").toString shouldBe s"gteq(ts, ${micros(i)})"
    predicate(
      """ts_ms >= "2026-01-01T00:00:00Z""""
    ).toString shouldBe s"gteq(ts_ms, ${i.toEpochMilli})"
    predicate(
      """ts_ns >= "2026-01-01T00:00:00Z""""
    ).toString shouldBe s"gteq(ts_ns, ${micros(i) * 1000})"
  }

  it should "accept an offset, a local date-time (read as UTC) and a bare date (midnight UTC)" in {
    val i = Instant.parse("2026-01-01T00:00:00Z")
    predicate("""ts < "2026-01-01T09:00:00+09:00"""").toString shouldBe s"lt(ts, ${micros(i)})"
    predicate("""ts < "2026-01-01T00:00:00"""").toString shouldBe s"lt(ts, ${micros(i)})"
    predicate("""ts < "2026-01-01"""").toString shouldBe s"lt(ts, ${micros(i)})"
  }

  it should "encode any instant at the column's precision" in {
    val instants = Gen
      .choose(-2000000000000000L, 4000000000000000L)
      .map(us => Instant.EPOCH.plusNanos(us * 1000))
    forAll(instants) { i =>
      predicate(s"""ts <= "$i"""").toString shouldBe s"lteq(ts, ${micros(i)})"
    }
  }

  it should "keep the comparison exact when the literal is finer than the column's unit" in {
    // 1.5 ms after the epoch on a MILLIS column: x >= 1.5ms means x > 1ms, x < 1.5ms means x <= 1ms.
    predicate("""ts_ms >= "1970-01-01T00:00:00.0015Z"""").toString shouldBe "gt(ts_ms, 1)"
    predicate("""ts_ms > "1970-01-01T00:00:00.0015Z"""").toString shouldBe "gt(ts_ms, 1)"
    predicate("""ts_ms < "1970-01-01T00:00:00.0015Z"""").toString shouldBe "lteq(ts_ms, 1)"
    predicate("""ts_ms <= "1970-01-01T00:00:00.0015Z"""").toString shouldBe "lteq(ts_ms, 1)"
    predicate("""ts_ms >= "1969-12-31T23:59:59.9995Z"""").toString shouldBe "gt(ts_ms, -1)"
  }

  it should "support BETWEEN" in {
    val lo = micros(Instant.parse("2026-01-01T00:00:00Z"))
    val hi = micros(Instant.parse("2026-02-01T00:00:00Z"))
    predicate("""ts BETWEEN "2026-01-01T00:00:00Z" AND "2026-02-01T00:00:00Z"""").toString shouldBe
      s"and(gteq(ts, $lo), lteq(ts, $hi))"
    error("""ts BETWEEN "2026-02-01T00:00:00Z" AND "2026-01-01T00:00:00Z"""") should include(
      "BETWEEN range is empty"
    )
  }

  it should "compare a local (not UTC-adjusted) timestamp by wall-clock time" in {
    val i = Instant.parse("2026-01-01T10:00:00Z")
    predicate(
      """local_ts >= "2026-01-01T10:00:00""""
    ).toString shouldBe s"gteq(local_ts, ${micros(i)})"
    error("""local_ts >= "2026-01-01T10:00:00Z"""") should include("offset")
  }

  it should "name the column and the expected format for an unparseable literal" in {
    val msg = error("""ts >= "yesterday"""")
    msg should include("Filter parse error")
    msg should include("'ts'")
    msg should include("TIMESTAMP")
    msg should include("ISO-8601")
  }

  it should "reject a literal outside the range of a NANOS column" in {
    error("""ts_ns >= "2300-01-01T00:00:00Z"""") should include("out of range")
  }

  it should "reject INT96 timestamps, whose binary encoding does not sort by time" in {
    error("""legacy_ts >= "2026-01-01T00:00:00Z"""") should include("INT96")
  }

  // ── Equality and IN with string literals ─────────────────────────────────

  "= and != on a DATE column" should "compare the epoch day" in {
    val day = LocalDate.parse("2026-01-01").toEpochDay
    predicate("""d = "2026-01-01"""").toString shouldBe s"eq(d, $day)"
    predicate("""d != "2026-01-01"""").toString shouldBe s"noteq(d, $day)"
  }

  it should "reject an unparseable literal" in {
    error("""d = "2026-13-01"""") should include("yyyy-MM-dd")
    error("""d IN ("2026-01-01", "soon")""") should include("yyyy-MM-dd")
  }

  "= and != on a TIMESTAMP column" should "compare in the column's unit" in {
    val i = Instant.parse("2026-01-01T00:00:00Z")
    predicate("""ts = "2026-01-01T00:00:00Z"""").toString shouldBe s"eq(ts, ${micros(i)})"
    predicate("""ts != "2026-01-01T00:00:00Z"""").toString shouldBe s"noteq(ts, ${micros(i)})"
    predicate("""ts_ms = "2026-01-01"""").toString shouldBe s"eq(ts_ms, ${i.toEpochMilli})"
  }

  it should "match nothing for = and everything for != when the literal is finer than the unit" in {
    // No MILLIS value equals 1.5 ms. = becomes (null AND not null); != keeps every row,
    // nulls included, as notEq does for a value that is present.
    predicate("""ts_ms = "1970-01-01T00:00:00.0015Z"""").toString shouldBe
      "and(eq(ts_ms, null), noteq(ts_ms, null))"
    predicate("""ts_ms != "1970-01-01T00:00:00.0015Z"""").toString shouldBe
      "or(eq(ts_ms, null), noteq(ts_ms, null))"
  }

  it should "reject an offset on a local timestamp" in {
    error("""local_ts = "2026-01-01T10:00:00Z"""") should include("offset")
  }

  "IN with string literals" should "build an INT32 IN on a DATE column" in {
    val d1  = LocalDate.parse("2026-01-01").toEpochDay
    val d2  = LocalDate.parse("2026-01-02").toEpochDay
    val str = predicate("""d IN ("2026-01-01", "2026-01-02")""").toString
    str should startWith("and(noteq(d, null), userdefinedbyinstance(d, in(")
    str should include(d1.toString)
    str should include(d2.toString)
    str should not include "Binary"
  }

  it should "build an INT64 IN on a TIMESTAMP column, dropping literals finer than the unit" in {
    val ms = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli
    predicate(
      """ts_ms IN ("2026-01-01T00:00:00Z", "1970-01-01T00:00:00.0015Z")"""
    ).toString shouldBe s"and(noteq(ts_ms, null), userdefinedbyinstance(ts_ms, in($ms)))"
  }

  it should "match nothing when no literal is exact at the column's unit" in {
    predicate("""ts_ms IN ("1970-01-01T00:00:00.0015Z")""").toString shouldBe
      "and(eq(ts_ms, null), noteq(ts_ms, null))"
  }

  it should "keep a BINARY IN on a string column and without a schema" in {
    predicate("""name IN ("a", "b")""").toString should include("Binary{\"a\"}")
    FilterParser.parse("""d IN ("2026-01-01")""") shouldBe a[Right[?, ?]]
    predicate("""name = "a"""").toString shouldBe "eq(name, Binary{\"a\"})"
  }

  // ── Nested columns ────────────────────────────────────────────────────────

  "Ordered comparisons on a nested column" should "resolve the leaf's DATE or TIMESTAMP type" in {
    val nested = new MessageType(
      "test",
      Types
        .optionalGroup()
        .addField(field("d", PrimitiveTypeName.INT32, Some(LogicalTypeAnnotation.dateType())))
        .addField(
          field(
            "ts",
            PrimitiveTypeName.INT64,
            Some(LogicalTypeAnnotation.timestampType(true, TimeUnit.MILLIS))
          )
        )
        .named("a")
    )
    def p(expr: String) =
      FilterParser.parseWithSchema(expr, nested).map(FilterPredicates.of(_).toString)
    val day = LocalDate.parse("2026-01-01").toEpochDay
    val ms  = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli
    p("""a.ts >= "2026-01-01T00:00:00Z"""") shouldBe Right(s"gteq(a.ts, $ms)")
    p("""a.d BETWEEN "2026-01-01" AND "2026-01-01"""") shouldBe Right(
      s"and(gteq(a.d, $day), lteq(a.d, $day))"
    )
    p("""a.d >= "nope"""").left.map(_.message).left.toOption.get should include("'a.d'")
  }

  // ── Other columns ─────────────────────────────────────────────────────────

  "A string literal in an ordered comparison" should "be rejected on a numeric column" in {
    val msg = error("""score > "hello"""")
    msg should include("requires a numeric value")
    msg should include("'score'")
    error("""age BETWEEN "1" AND "2"""") should include("requires a numeric value")
  }

  it should "be rejected on a DECIMAL column" in {
    error("""price > "1.50"""") should include("DECIMAL")
  }

  it should "still reject a boolean literal" in {
    error("score > true") should include("requires a numeric value")
  }
end FilterParserOrderedLiteralTest
