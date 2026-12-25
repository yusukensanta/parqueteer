package io.github.yusukensanta.parqueteer.core.util

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TerminalTextTest extends AnyFlatSpec with Matchers:

  private val evil = "a\u001b[2J\u0007\u009b\u007f\u202e\u2066b\r\n\tc"

  "stripControls" should "remove control codes and keep line breaks, tabs and bidi controls" in {
    TerminalText.stripControls(evil) shouldBe "a[2J\u202e\u2066b\r\n\tc"
  }

  "multiLine" should "also remove bidirectional overrides and turn CR into a space" in {
    TerminalText.multiLine(evil) shouldBe "a[2Jb \n\tc"
  }

  "singleLine" should "also turn LF and tab into spaces" in {
    TerminalText.singleLine(evil) shouldBe "a[2Jb   c"
  }

  "every function" should "leave ordinary text alone, right-to-left text and its marks included" in {
    val text = "col_1 été 中文 \u05d0\u05d1\u200f {}"
    List(TerminalText.stripControls, TerminalText.multiLine, TerminalText.singleLine)
      .foreach(f => f(text) shouldBe text)
  }

  it should "change nothing the second time" in
    List(TerminalText.stripControls, TerminalText.multiLine, TerminalText.singleLine)
      .foreach(f => f(f(evil)) shouldBe f(evil))
end TerminalTextTest
