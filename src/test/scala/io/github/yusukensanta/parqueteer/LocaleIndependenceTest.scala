package io.github.yusukensanta.parqueteer

import io.github.yusukensanta.parqueteer.core.filters.FilterParser
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.util.{FileExtension, SizeParser}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.Locale

/**
 * Parsing must not depend on the JVM default locale. Under tr_TR, "i".toUpperCase
 * is a dotted capital I and "I".toLowerCase a dotless small i, which broke
 * keywords such as IN and IS and names such as GZIP, BROTLI and INT.
 */
class LocaleIndependenceTest extends AnyFlatSpec with Matchers:

  private val turkish = Locale.forLanguageTag("tr-TR")

  // Forked tests run one suite at a time, so changing the default is safe here.
  private def underTurkish[A](body: => A): A =
    val saved = Locale.getDefault
    Locale.setDefault(turkish)
    try body
    finally Locale.setDefault(saved)

  "the tr_TR locale" should "actually change the case mapping of i and I" in
    underTurkish {
      "i".toUpperCase shouldBe 0x130.toChar.toString
      "I".toLowerCase shouldBe 0x131.toChar.toString
    }

  "FilterParser" should "recognise lowercase keywords containing i under tr_TR" in
    underTurkish {
      FilterParser.parse("col in (1, 2)").isRight shouldBe true
      FilterParser.parse("col is null").isRight shouldBe true
      FilterParser.parse("col is not null").isRight shouldBe true
      FilterParser.parse("col between 1 and 2").isRight shouldBe true
      FilterParser.parse("""name like "a%"""").isRight shouldBe true
    }

  "CompressionType.fromString" should "accept uppercase names containing I under tr_TR" in
    underTurkish {
      CompressionType.fromString("GZIP") shouldBe Some(CompressionType.Gzip)
      CompressionType.fromString("BROTLI") shouldBe Some(CompressionType.Brotli)
      CompressionType.values.foreach(ct =>
        CompressionType.fromString(ct.toString) shouldBe Some(ct)
      )
    }

  "InputFormat.fromString" should "accept uppercase names under tr_TR" in
    underTurkish {
      InputFormat.values.foreach(f =>
        InputFormat.fromString(f.name.toUpperCase(Locale.ROOT)) shouldBe Some(f)
      )
    }

  "ColorMode.fromString" should "accept uppercase names under tr_TR" in
    underTurkish {
      ColorMode.values.foreach(m =>
        ColorMode.fromString(m.toString.toUpperCase(Locale.ROOT)) shouldBe Some(m)
      )
    }

  "SizeParser.parse" should "accept lowercase units under tr_TR" in
    underTurkish {
      SizeParser.parse("1kb") shouldBe 1024L
      SizeParser.parse("2m") shouldBe 2L * 1024 * 1024
    }

  "FileExtension.of" should "lowercase an uppercase extension to ASCII under tr_TR" in
    underTurkish {
      FileExtension.of("data.PARQUET") shouldBe "parquet"
      FileExtension.of("rows.CSV") shouldBe "csv"
      FileExtension.of("events.LTSV") shouldBe "ltsv"
    }
end LocaleIndependenceTest
