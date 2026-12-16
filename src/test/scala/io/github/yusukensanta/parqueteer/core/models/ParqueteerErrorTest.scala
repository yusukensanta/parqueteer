package io.github.yusukensanta.parqueteer.core.models

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Try
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError

class ParqueteerErrorTest extends AnyFlatSpec with Matchers:

  // ── toParqueteerError case ordering ────────────────────────────────────────
  // RowSchemaMismatchException extends IllegalArgumentException.
  // The match arm for RowSchemaMismatchException MUST precede the
  // IllegalArgumentException arm, otherwise it silently becomes ParseError("data")
  // instead of ParseError("input").

  "toParqueteerError" should "map RowSchemaMismatchException to ParseError(input)" in {
    val ex     = new ParqueteerError.RowSchemaMismatchException("field 'x' not in schema")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.ParseError("input", "field 'x' not in schema"))
  }

  it should "map plain IllegalArgumentException to ParseError(data)" in {
    val ex     = new IllegalArgumentException("bad value")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.ParseError("data", "bad value"))
  }

  it should "map FilterParseException to FilterParseError" in {
    val ex     = new ParqueteerError.FilterParseException("col > 5", "unknown column")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.FilterParseError("col > 5", "unknown column"))
  }

  it should "map CloudAuthException to CloudAuthError" in {
    val ex     = new ParqueteerError.CloudAuthException("S3", "credentials expired")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.CloudAuthError("S3", "credentials expired"))
  }

  it should "carry the CloudAuthException detail into CloudAuthError without printing it" in {
    val ex  = new ParqueteerError.CloudAuthException("Azure", "short", null, Some("long detail"))
    val err = Try[Unit](throw ex).toParqueteerError.left.toOption.get
    err shouldBe ParqueteerError.CloudAuthError("Azure", "short", Some("long detail"))
    err.userMessage should not include "long detail"
  }

  it should "map FileNotFoundException to FileNotFound with path extraction" in {
    val ex = new java.io.FileNotFoundException("/tmp/missing.parquet (No such file or directory)")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.FileNotFound("/tmp/missing.parquet"))
  }

  it should "map FileNotFoundException without parenthetical suffix" in {
    val ex     = new java.io.FileNotFoundException("/tmp/missing.parquet")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.FileNotFound("/tmp/missing.parquet"))
  }

  it should "map unknown throwable to IOError" in {
    val ex     = new RuntimeException("something broke")
    val result = Try[Unit](throw ex).toParqueteerError
    result shouldBe Left(ParqueteerError.IOError(ex))
  }

  it should "pass through Success unchanged" in {
    val result = Try(42).toParqueteerError
    result shouldBe Right(42)
  }

  // ── NoGlobMatch ────────────────────────────────────────────────────────────

  "NoGlobMatch" should "have exit code 3, same family as FileNotFound" in {
    ParqueteerError.NoGlobMatch("s3://bucket/*.parquet").exitCode shouldBe 3
  }

  it should "name the unresolved pattern in its message" in {
    ParqueteerError
      .NoGlobMatch("s3://bucket/2026-*.parquet")
      .userMessage should include("s3://bucket/2026-*.parquet")
  }

  // ── Exit codes ─────────────────────────────────────────────────────────────

  "ParqueteerError exit codes" should "be distinct per variant" in {
    val errors: List[ParqueteerError] = List(
      ParqueteerError.IOError(new RuntimeException("x")),
      ParqueteerError.ParseError("f", "m"),
      ParqueteerError.FileNotFound("p"),
      ParqueteerError.SchemaMismatch("a", "b"),
      ParqueteerError.CloudAuthError("S3", "m"),
      ParqueteerError.InvalidFormat("f", "m"),
      ParqueteerError.FilterParseError("e", "m"),
      ParqueteerError.OutputExists("p"),
      ParqueteerError.UnsupportedOperation("s", "m"),
      ParqueteerError.InvalidLocation("p", "m")
    )
    val codes = errors.map(_.exitCode)
    codes.distinct.size shouldBe codes.size
  }

  "ParqueteerError exit codes" should "all be positive" in {
    val errors: List[ParqueteerError] = List(
      ParqueteerError.IOError(new RuntimeException("x")),
      ParqueteerError.ParseError("f", "m"),
      ParqueteerError.FileNotFound("p"),
      ParqueteerError.SchemaMismatch("a", "b"),
      ParqueteerError.CloudAuthError("S3", "m"),
      ParqueteerError.InvalidFormat("f", "m"),
      ParqueteerError.FilterParseError("e", "m"),
      ParqueteerError.OutputExists("p"),
      ParqueteerError.UnsupportedOperation("s", "m"),
      ParqueteerError.InvalidLocation("p", "m")
    )
    errors.foreach(e => e.exitCode should be > 0)
  }

  "ParqueteerError.InvalidLocation" should "name the location, not a format, and exit 10" in {
    val err = ParqueteerError.InvalidLocation(
      "ftp://host/f",
      "Unsupported storage location format: ftp://host/f"
    )
    err.exitCode shouldBe 10
    err.userMessage should startWith("Invalid location \"ftp://host/f\"")
    err.userMessage should not include "supported formats"
  }

  // ── terminal sanitization (#671) ───────────────────────────────────────────
  // Footer text (column names, parquet-mr messages) reaches userMessage; it
  // must not carry ESC/BEL/C1 codes to the terminal.

  private val evil = "col\u001b]0;pwned\u0007\u009b2J\u007f"

  private def assertSanitized(err: ParqueteerError): Unit =
    val msg = err.userMessage
    withClue(s"${err.getClass.getSimpleName}: ") {
      msg.exists(c =>
        (c < ' ' && c != '\t' && c != '\n' && c != '\r') || c == '\u007f' ||
          (c >= '\u0080' && c <= '\u009f')
      ) shouldBe false
      msg should include("col]0;pwned2J")
    }

  "userMessage" should "strip terminal control codes from every error variant" in
    List[ParqueteerError](
      ParqueteerError.FileNotFound(evil),
      ParqueteerError.NoGlobMatch(evil),
      ParqueteerError.SchemaMismatch("/a.parquet", s"missing column $evil"),
      ParqueteerError.FilterParseError(evil, evil),
      ParqueteerError.CloudAuthError("S3", evil),
      ParqueteerError.InvalidFormat(evil, evil),
      ParqueteerError.IOError(new java.io.IOException(evil)),
      ParqueteerError.ParseError("data", evil),
      ParqueteerError.InvalidLocation(evil, evil),
      ParqueteerError.OutputExists(evil),
      ParqueteerError.UnsupportedOperation(evil, evil)
    ).foreach(assertSanitized)

  it should "keep the line breaks that separate a message from its hint" in {
    ParqueteerError.FileNotFound("/x").userMessage should include("\nCheck the path")
  }
end ParqueteerErrorTest
