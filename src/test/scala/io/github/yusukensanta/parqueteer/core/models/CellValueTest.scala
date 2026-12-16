package io.github.yusukensanta.parqueteer.core.models

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CellValueTest extends AnyFlatSpec with Matchers:

  private val ESC = 0x1b.toChar.toString // ANSI escape character
  private val DEL = 0x7f.toChar.toString // DEL (0x7F)
  private val C1  = 0x9f.toChar.toString // last C1 control code

  "CellValue.sanitizeTerminal" should "pass through normal strings unchanged" in {
    CellValue.sanitizeTerminal("hello world") shouldBe "hello world"
  }

  it should "pass through strings with tab, LF, and CR" in {
    CellValue.sanitizeTerminal("a\tb\nc\r") shouldBe "a\tb\nc\r"
  }

  it should "strip ESC (0x1B)" in {
    CellValue.sanitizeTerminal(ESC + "[2Jhello") shouldBe "[2Jhello"
  }

  it should "strip full ANSI clear-screen sequence" in {
    CellValue.sanitizeTerminal(ESC + "[2J" + ESC + "[1;1H") shouldBe "[2J[1;1H"
  }

  it should "strip NUL (0x00)" in {
    CellValue.sanitizeTerminal(0.toChar.toString) shouldBe ""
  }

  it should "strip DEL (0x7F)" in {
    CellValue.sanitizeTerminal("abc" + DEL + "def") shouldBe "abcdef"
  }

  it should "strip C1 control codes (0x80-0x9F)" in {
    CellValue.sanitizeTerminal(C1) shouldBe ""
  }

  it should "preserve Unicode non-control characters above 0xA0" in {
    CellValue.sanitizeTerminal(" 中文") shouldBe " 中文"
  }

  "CellValue.safeDisplay" should "strip ESC from Str values" in {
    CellValue
      .Str(ESC + "[31mred" + ESC + "[0m")
      .safeDisplay shouldBe "[31mred[0m"
  }

  it should "not affect numeric display values" in {
    CellValue.I32(42).safeDisplay shouldBe "42"
    CellValue.F64(3.14).safeDisplay shouldBe "3.14"
  }

  "CellValue.Bytes" should "compare equal for distinct arrays with the same content" in {
    val a = scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](1, 2, 3))
    val b = scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](1, 2, 3))
    CellValue.Bytes(a) shouldBe CellValue.Bytes(b)
    CellValue.Bytes(a).hashCode shouldBe CellValue.Bytes(b).hashCode
  }

  it should "compare unequal for different content" in {
    val a = scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](1, 2, 3))
    val b = scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](1, 2, 4))
    CellValue.Bytes(a) should not be CellValue.Bytes(b)
  }

  "CellValue.sanitizeInline" should "turn tab, CR and LF into spaces and strip control codes" in {
    CellValue.sanitizeInline("a\tb\nc\rd\u001b[31me") shouldBe "a b c d[31me"
  }

  it should "pass through normal strings unchanged" in {
    CellValue.sanitizeInline("plain name") shouldBe "plain name"
  }

  "CellValue.sanitizeCell" should "show tab, LF and CR as visible escapes and strip control codes" in {
    CellValue.sanitizeCell("a\tb\nc\rd\u001b[31me") shouldBe "a\\tb\\nc\\rd[31me"
  }

  it should "pass through normal strings unchanged" in {
    CellValue.sanitizeCell("plain value") shouldBe "plain value"
  }
end CellValueTest
