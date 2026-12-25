package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.FilterPredicates
import org.apache.parquet.filter2.predicate.Operators
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.nio.file.{Files, Path}

class FilterParserSingleQuoteTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val s: MessageType = new MessageType(
    "test",
    Types
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .named("name"),
    Types.optional(PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.dateType()).named("d"),
    Types
      .optional(PrimitiveTypeName.INT64)
      .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
      .named("ts")
  )

  private def predicate(expr: String): String =
    FilterParser.parseWithSchema(expr, s) match
      case Right(f)  => FilterPredicates.of(f).toString
      case Left(err) => fail(s"expected '$expr' to parse, got: ${err.message}")

  private def error(expr: String): String =
    FilterParser.parse(expr) match
      case Left(err) => err.message
      case Right(_)  => fail(s"expected '$expr' to be rejected")

  // The string that "name = <literal>" compares with.
  private def literal(lit: String): Binary =
    FilterParser.parse(s"name = $lit").map(FilterPredicates.of(_)) match
      case Right(e: Operators.Eq[?]) => e.getValue.asInstanceOf[Binary]
      case other                     => fail(s"expected $lit to give an equality, got $other")

  "A single-quoted literal" should "mean the same as a double-quoted one in every operator" in {
    for expr <- List(
        """name = "a"""",
        """name != "a"""",
        """name >= "a"""",
        """name IN ("a", "b")""",
        """name BETWEEN "a" AND "b"""",
        """name LIKE "a%"""",
        """name NOT LIKE "a!%%" ESCAPE "!"""",
        """d = "2026-01-31"""",
        """d IN ("2026-01-31", "2026-02-01")""",
        """d BETWEEN "2026-01-01" AND "2026-01-31"""",
        """ts < "2026-01-01T00:00:00Z"""",
        """ts BETWEEN "2026-01-01T00:00:00Z" AND "2026-02-01"""",
        """NOT (name = "a" OR d > "2026-01-31")"""
      )
    do withClue(expr)(predicate(expr.replace('"', '\'')) shouldBe predicate(expr))
  }

  it should "mix with double-quoted literals" in {
    predicate("""name IN ('a', "b")""") shouldBe predicate("""name IN ("a", "b")""")
  }

  it should "read a doubled quote as one quote" in {
    literal("'O''Brien'") shouldBe Binary.fromString("O'Brien")
    literal("''''") shouldBe Binary.fromString("'")
    literal("''") shouldBe Binary.fromString("")
  }

  it should "take a backslash and a double quote literally, as SQL does" in {
    literal("""'C:\temp\new'""") shouldBe Binary.fromString("""C:\temp\new""")
    literal("""'a\'""") shouldBe Binary.fromString("a\\")
    literal("""'say "hi"!'""") shouldBe Binary.fromString("""say "hi"!""")
  }

  it should "hold any text once its quotes are doubled" in
    forAll { (text: String) =>
      literal("'" + text.replace("'", "''") + "'") shouldBe Binary.fromString(text)
    }

  it should "leave escapes and single quotes in a double-quoted literal as they were" in {
    literal(""""a\tb\"c''d"""") shouldBe Binary.fromString("a\tb\"c''d")
  }

  it should "report where an unterminated one starts" in {
    for expr <- List("name = 'abc", "name = '", "name = 'abc''") do
      withClue(expr) {
        error(expr) should include("Unterminated string literal starting at position 7")
      }
  }

  it should "say how to write a quote inside one that ends too early" in {
    for expr <- List("name = 'O'Brien'", """name = 'O\'Brien'""") do
      withClue(expr)(error(expr) should include("write a quote inside single quotes as ''"))
  }

  "A smart quote" should "still get the smart-quote hint" in {
    for expr <- List("name = ‘a’", "name = “a”") do
      withClue(expr)(error(expr) should include("smart quotes"))
  }

  // Tests run with the repository root as working directory.
  "Every README --filter example" should "parse" in {
    val readme   = Files.readString(Path.of("README.md"))
    val examples = """--filter\s+(?:"([^"\n]*)"|'([^'\n]*)')""".r
      .findAllMatchIn(readme)
      .map(m => Option(m.group(1)).getOrElse(m.group(2)))
      .toList
    examples should contain("address.city = 'Tokyo'")
    for expr <- examples do withClue(expr)(FilterParser.parse(expr) shouldBe a[Right[?, ?]])
  }
end FilterParserSingleQuoteTest
