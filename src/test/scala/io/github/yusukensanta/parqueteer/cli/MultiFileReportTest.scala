package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import java.io.{ByteArrayOutputStream, PrintStream}

class MultiFileReportTest extends CliTestSupport:

  // ── runMultiFileReport ──────────────────────────────────────────────────

  "runMultiFileReport" should "print one table block per file and return 0 when all succeed" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      val code = MultiFileReport.runMultiFileReport(
        List("/a.parquet", "/b.parquet"),
        OutputFormat.Table,
        GlobalOptions()
      )(path => Right((s"text for $path", 0)))
      code shouldBe 0
    }
    val printed = out.toString
    printed should include("==> /a.parquet <==")
    printed should include("text for /a.parquet")
    printed should include("==> /b.parquet <==")
    printed should include("text for /b.parquet")
  }

  it should "return the error's exit code and skip nothing when one file errors" in {
    val code = MultiFileReport.runMultiFileReport(
      List("/a.parquet", "/b.parquet"),
      OutputFormat.Table,
      GlobalOptions()
    ) {
      case "/a.parquet" => Right(("ok", 0))
      case path         => Left(ParqueteerError.FileNotFound(path))
    }
    code shouldBe 3
  }

  it should "return 1 when a file renders successfully but is marked unsuccessful" in {
    val code = MultiFileReport.runMultiFileReport(
      List("/a.parquet"),
      OutputFormat.Table,
      GlobalOptions()
    )(_ => Right(("has issues", 1)))
    code shouldBe 1
  }

  it should "wrap per-file JSON text into a single JSON array in JSON mode" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      MultiFileReport.runMultiFileReport(
        List("/a.parquet", "/b.parquet"),
        OutputFormat.JSON,
        GlobalOptions()
      )(_ => Right((s"""{"count":42}""", 0)))
    }
    val parsed = io.circe.parser.parse(out.toString).getOrElse(fail("not valid JSON"))
    parsed.asArray.map(_.size) shouldBe Some(2)
  }

  it should "tag each successful JSON element with its own path and an ok status" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      MultiFileReport.runMultiFileReport(
        List("/a.parquet", "/b.parquet"),
        OutputFormat.JSON,
        GlobalOptions()
      )(path => Right((s"""{"count":${path.length}}""", 0)))
    }
    val elements = io.circe.parser
      .parse(out.toString)
      .getOrElse(fail("not valid JSON"))
      .asArray
      .getOrElse(fail("not a JSON array"))
    elements.map(_.hcursor.get[String]("path")) shouldBe Vector(
      Right("/a.parquet"),
      Right("/b.parquet")
    )
    elements.map(_.hcursor.get[String]("status")) shouldBe Vector(Right("ok"), Right("ok"))
    // Distinguishable by path, not merely structurally identical objects.
    elements(0) should not be elements(1)
    elements(0).hcursor.get[Int]("count") shouldBe Right("/a.parquet".length)
    elements(1).hcursor.get[Int]("count") shouldBe Right("/b.parquet".length)
  }

  it should "tag each errored JSON element with its own path and an error status" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      MultiFileReport.runMultiFileReport(
        List("/a.parquet", "/b.parquet"),
        OutputFormat.JSON,
        GlobalOptions()
      ) {
        case "/a.parquet" => Right((s"""{"count":1}""", 0))
        case path         => Left(ParqueteerError.FileNotFound(path))
      }
    }
    val elements = io.circe.parser
      .parse(out.toString)
      .getOrElse(fail("not valid JSON"))
      .asArray
      .getOrElse(fail("not a JSON array"))
    elements.map(_.hcursor.get[String]("path")) shouldBe Vector(
      Right("/a.parquet"),
      Right("/b.parquet")
    )
    elements(0).hcursor.get[String]("status") shouldBe Right("ok")
    elements(1).hcursor.get[String]("status") shouldBe Right("error")
    elements(1).hcursor.get[String]("error").toOption shouldBe defined
  }

  it should "redact credential material from a per-file error's JSON message" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      MultiFileReport.runMultiFileReport(
        List("/secret.parquet"),
        OutputFormat.JSON,
        GlobalOptions()
      ) { _ =>
        Left(
          ParqueteerError.FileNotFound(
            "/secret.parquet?X-Amz-Signature=SUPERSECRET123"
          )
        )
      }
    }
    val printed = out.toString
    printed should not include "SUPERSECRET123"
    printed should include("[REDACTED]")
  }

  it should "never run more than file-parallelism renders concurrently" in {
    val inFlight    = new java.util.concurrent.atomic.AtomicInteger(0)
    val maxObserved = new java.util.concurrent.atomic.AtomicInteger(0)
    val paths       = (1 to 12).map(i => s"/f$i.parquet").toList
    val code        = MultiFileReport.runMultiFileReport(
      paths,
      OutputFormat.Table,
      GlobalOptions(quiet = true, fileParallelism = 3)
    ) { path =>
      val current = inFlight.incrementAndGet()
      maxObserved.updateAndGet(prev => prev.max(current))
      Thread.sleep(20)
      inFlight.decrementAndGet()
      Right((path, 0))
    }
    code shouldBe 0
    maxObserved.get should be <= 3
  }

  it should "preserve input order in output even when later files finish first" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      MultiFileReport.runMultiFileReport(
        List("/slow.parquet", "/fast.parquet"),
        OutputFormat.Table,
        GlobalOptions(fileParallelism = 4)
      ) {
        case "/slow.parquet" =>
          Thread.sleep(50)
          Right(("slow result", 0))
        case _ =>
          Right(("fast result", 0))
      }
    }
    val printed = out.toString
    // The block for /slow.parquet must still appear before /fast.parquet's,
    // regardless of which one's renderOne call actually finished first.
    printed.indexOf("==> /slow.parquet <==") should be < printed.indexOf("==> /fast.parquet <==")
  }

  it should "capture a thrown exception from one file without losing the others" in {
    val code = MultiFileReport.runMultiFileReport(
      List("/a.parquet", "/boom.parquet", "/c.parquet"),
      OutputFormat.Table,
      GlobalOptions(quiet = true, fileParallelism = 4)
    ) {
      case "/boom.parquet" => throw new RuntimeException("simulated network failure")
      case path            => Right((path, 0))
    }
    code shouldBe 1
  }

  it should "fall back to sequential execution when file-parallelism is 1" in {
    val order = scala.collection.mutable.ListBuffer.empty[String]
    MultiFileReport.runMultiFileReport(
      List("/a.parquet", "/b.parquet", "/c.parquet"),
      OutputFormat.Table,
      GlobalOptions(quiet = true, fileParallelism = 1)
    ) { path =>
      order += path
      Right((path, 0))
    }
    order.toList shouldBe List("/a.parquet", "/b.parquet", "/c.parquet")
  }
  // ── errors under -q and exit codes ──────────────────────────────────────

  it should "print a per-file error to stderr with its path under -q in table mode" in {
    val out              = new ByteArrayOutputStream()
    val ((code, _), err) = captureStderr {
      Console.withOut(new PrintStream(out)) {
        MultiFileReport.runMultiFileReport(
          List("/a.parquet", "/missing.parquet"),
          OutputFormat.Table,
          quietOpts
        ) {
          case "/a.parquet" => Right(("ok text", 0))
          case path         => Left(ParqueteerError.FileNotFound(path))
        }
      } -> ()
    }
    code shouldBe 3
    err should include("/missing.parquet")
    err should include("File not found")
    out.toString should not include "ok text"
  }

  it should "print a per-file error to stderr under -q in JSON mode and keep stdout empty" in {
    val out              = new ByteArrayOutputStream()
    val ((code, _), err) = captureStderr {
      Console.withOut(new PrintStream(out)) {
        MultiFileReport.runMultiFileReport(
          List("/a.parquet", "/missing.parquet"),
          OutputFormat.JSON,
          quietOpts
        ) {
          case "/a.parquet" => Right(("{}", 0))
          case path         => Left(ParqueteerError.FileNotFound(path))
        }
      } -> ()
    }
    code shouldBe 3
    err should include("/missing.parquet")
    out.toString shouldBe empty
  }

  it should "also print a per-file error to stderr in JSON mode without -q" in {
    val out      = new ByteArrayOutputStream()
    val (_, err) = captureStderr {
      Console.withOut(new PrintStream(out)) {
        MultiFileReport.runMultiFileReport(
          List("/missing.parquet"),
          OutputFormat.JSON,
          defaultOpts
        )(path => Left(ParqueteerError.FileNotFound(path)))
      }
    }
    err should include("/missing.parquet")
    io.circe.parser.parse(out.toString).isRight shouldBe true
  }

  it should "still print the report of a file that failed its check under -q" in {
    val out       = new ByteArrayOutputStream()
    val (code, _) = captureStderr {
      Console.withOut(new PrintStream(out)) {
        MultiFileReport.runMultiFileReport(
          List("/good.parquet", "/bad.parquet"),
          OutputFormat.Table,
          quietOpts
        ) {
          case "/good.parquet" => Right(("all good", 0))
          case _               => Right(("check failed", 4))
        }
      }
    }
    code shouldBe 4
    val printed = out.toString
    printed should include("==> /bad.parquet <==")
    printed should include("check failed")
    printed should not include "all good"
  }

  it should "print each error right after its own block header in table mode" in {
    val buf = new ByteArrayOutputStream()
    val ps  = new PrintStream(buf, true)
    val old = System.err
    System.setErr(ps)
    try
      Console.withOut(ps) {
        MultiFileReport.runMultiFileReport(
          List("/missing.parquet", "/b.parquet"),
          OutputFormat.Table,
          defaultOpts
        ) {
          case "/b.parquet" => Right(("b text", 0))
          case path         => Left(ParqueteerError.FileNotFound(path))
        }
      }
    finally System.setErr(old)
    val printed = buf.toString
    printed.indexOf("==> /missing.parquet <==") should be < printed.indexOf("File not found")
    printed.indexOf("File not found") should be < printed.indexOf("==> /b.parquet <==")
  }

  it should "redact credential material from a per-file error on stderr" in {
    val (_, err) = captureStderr {
      MultiFileReport.runMultiFileReport(
        List("/s.parquet?X-Amz-Signature=SUPERSECRET123"),
        OutputFormat.Table,
        quietOpts
      )(path => Left(ParqueteerError.FileNotFound(path)))
    }
    err should not include "SUPERSECRET123"
  }

  it should "exit with the shared code when every failed file fails the same way" in {
    MultiFileReport.runMultiFileReport(
      List("/a.parquet", "/b.parquet", "/c.parquet"),
      OutputFormat.Table,
      quietOpts
    ) {
      case "/a.parquet" => Right(("ok", 0))
      case path         => Left(ParqueteerError.SchemaMismatch(path, "differs"))
    } shouldBe 4
  }

  it should "exit 1 when failed files fail with different codes" in {
    captureStderr {
      MultiFileReport.runMultiFileReport(
        List("/a.parquet", "/b.parquet"),
        OutputFormat.Table,
        quietOpts
      ) {
        case "/a.parquet" => Left(ParqueteerError.FileNotFound("/a.parquet"))
        case _            => Right(("contract mismatch", 4))
      }
    }._1 shouldBe 1
  }
end MultiFileReportTest
