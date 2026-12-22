package io.github.yusukensanta.parqueteer.core.filters

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// Parse errors name the offending input as the user wrote it, never the parser's
// internal token objects (Kw(AND), Eof, Str(x)).
class FilterParserErrorMessageTest extends AnyFlatSpec with Matchers:

  private def errorOf(expr: String): String =
    FilterParser.parse(expr).left.toOption.map(_.message).getOrElse(fail(s"'$expr' parsed"))

  private val internalName =
    """\b(Kw|Id|Str|Lng|Dbl|Op)\(|\b(Eof|LParen|RParen|Comma|Dot)\b""".r

  "FilterParser errors" should "show a keyword as written" in {
    errorOf("AND") should include("unexpected 'AND'")
    errorOf("a = AND") should include("expected value, got 'AND'")
    errorOf("a BETWEEN 1 OR 2") should include("expected AND in BETWEEN, got 'OR'")
  }

  it should "say end of input instead of Eof" in {
    errorOf("a = 1 AND") should include("unexpected end of input")
    errorOf("a =") should include("expected value, got end of input")
    errorOf("a.") should include("expected identifier after '.', got end of input")
    errorOf("a IN (1, 2") should include("expected ')' after IN list, got end of input")
    errorOf("a IS") should include("expected NULL after IS, got end of input")
    errorOf("a") should include("expected operator after column 'a', got end of input")
  }

  it should "show a string literal in double quotes" in {
    errorOf("a \"x\"") should include("expected operator after column 'a', got \"x\"")
    errorOf("\"x\" = 1") should include("unexpected \"x\"")
  }

  it should "show numbers, identifiers and punctuation as written" in {
    errorOf("a IN 1") should include("expected '(' after IN, got '1'")
    errorOf("a IS NOT 2.5") should include("expected NULL after IS NOT, got '2.5'")
    errorOf("a BETWEEN x AND 2") should include("expected numeric or string value, got 'x'")
    errorOf("a NOT b") should include("expected LIKE after 'a NOT', got 'b'")
    errorOf("a LIKE 5") should include("got '5'")
    errorOf("a LIKE \"x\" ESCAPE 1") should include("got '1'")
    errorOf("a.=") should include("expected identifier after '.', got '='")
    errorOf("a , 1") should include("expected operator after column 'a', got ','")
    errorOf(")") should include("unexpected ')'")
    errorOf("a IN (1 2)") should include("expected ')' after IN list, got '2'")
  }

  it should "sanitize control characters in an echoed string literal" in {
    val msg = errorOf("a \"x\\ny\"")
    msg should not include "\n"
  }

  it should "never name an internal token in any message" in {
    val exprs = List(
      "AND",
      "a = AND",
      "a = 1 AND",
      "a =",
      "a.",
      "a \"x\"",
      "a IN 1",
      "a IN (1, 2",
      "a IS 5",
      "a NOT b",
      "a LIKE 5",
      "a LIKE \"x\" ESCAPE 1",
      "a BETWEEN 1 OR 2",
      "a BETWEEN x AND 2",
      "(",
      ".",
      ","
    )
    exprs.foreach { e =>
      withClue(e)(internalName.findFirstIn(errorOf(e)) shouldBe None)
    }
  }
end FilterParserErrorMessageTest
