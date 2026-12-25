package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import java.io.{ByteArrayOutputStream, PrintStream}

class MultiFileReportTest extends CliTestSupport:

  private def reportTable(paths: List[String], opts: GlobalOptions)(
      fetch: String => Either[ParqueteerError, String]
  ): Int =
    MultiFileReport.runMultiFileReport(paths, OutputFormat.Table, opts)(fetch)(
      _ => fail("rendered JSON in table mode"),
      identity
    )

  private def reportJson(paths: List[String], opts: GlobalOptions)(
      fetch: String => Either[ParqueteerError, Json]
  ): Int =
    MultiFileReport.runMultiFileReport(paths, OutputFormat.JSON, opts)(fetch)(
      identity,
      _ => fail("rendered a table in JSON mode")
    )

  // ── runMultiFileReport ──────────────────────────────────────────────────

  "runMultiFileReport" should "print one table block per file and return 0 when all succeed" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      val code = reportTable(
        List("/a.parquet", "/b.parquet"),
        GlobalOptions()
      )(path => Right(s"text for $path"))
      code shouldBe 0
    }
    val printed = out.toString
    printed should include("==> /a.parquet <==")
    printed should include("text for /a.parquet")
    printed should include("==> /b.parquet <==")
    printed should include("text for /b.parquet")
  }

  it should "return the error's exit code and skip nothing when one file errors" in {
    val code = reportTable(
      List("/a.parquet", "/b.parquet"),
      GlobalOptions()
    ) {
      case "/a.parquet" => Right("ok")
      case path         => Left(ParqueteerError.FileNotFound(path))
    }
    code shouldBe 3
  }

  it should "combine the files' JSON into a single JSON array in JSON mode" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      reportJson(
        List("/a.parquet", "/b.parquet"),
        GlobalOptions()
      )(_ => Right(Json.obj("count" -> Json.fromInt(42))))
    }
    val parsed = io.circe.parser.parse(out.toString).getOrElse(fail("not valid JSON"))
    parsed.asArray.map(_.size) shouldBe Some(2)
  }

  it should "tag each successful JSON element with its own path and an ok status" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      reportJson(
        List("/a.parquet", "/b.parquet"),
        GlobalOptions()
      )(path => Right(Json.obj("count" -> Json.fromInt(path.length))))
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
      reportJson(
        List("/a.parquet", "/b.parquet"),
        GlobalOptions()
      ) {
        case "/a.parquet" => Right(Json.obj("count" -> Json.fromInt(1)))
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
    elements(0).hcursor.keys.map(_.toList) shouldBe Some(List("count", "path", "status"))
    elements(1).hcursor.keys.map(_.toList) shouldBe Some(List("path", "status", "error"))
  }

  it should "redact credential material from a per-file error's JSON message" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      reportJson(
        List("/secret.parquet"),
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
    val code        = reportTable(
      paths,
      GlobalOptions(quiet = true, fileParallelism = 3)
    ) { path =>
      val current = inFlight.incrementAndGet()
      maxObserved.updateAndGet(prev => prev.max(current))
      Thread.sleep(20)
      inFlight.decrementAndGet()
      Right(path)
    }
    code shouldBe 0
    maxObserved.get should be <= 3
  }

  it should "preserve input order in output even when later files finish first" in {
    val out = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(out)) {
      reportTable(
        List("/slow.parquet", "/fast.parquet"),
        GlobalOptions(fileParallelism = 4)
      ) {
        case "/slow.parquet" =>
          Thread.sleep(50)
          Right("slow result")
        case _ =>
          Right("fast result")
      }
    }
    val printed = out.toString
    // The block for /slow.parquet must still appear before /fast.parquet's,
    // regardless of which one's renderOne call actually finished first.
    printed.indexOf("==> /slow.parquet <==") should be < printed.indexOf("==> /fast.parquet <==")
  }

  it should "capture a thrown exception from one file without losing the others" in {
    val code = reportTable(
      List("/a.parquet", "/boom.parquet", "/c.parquet"),
      GlobalOptions(quiet = true, fileParallelism = 4)
    ) {
      case "/boom.parquet" => throw new RuntimeException("simulated network failure")
      case path            => Right(path)
    }
    code shouldBe 1
  }

  it should "fall back to sequential execution when file-parallelism is 1" in {
    val order = scala.collection.mutable.ListBuffer.empty[String]
    reportTable(
      List("/a.parquet", "/b.parquet", "/c.parquet"),
      GlobalOptions(quiet = true, fileParallelism = 1)
    ) { path =>
      order += path
      Right(path)
    }
    order.toList shouldBe List("/a.parquet", "/b.parquet", "/c.parquet")
  }
  // ── errors under -q and exit codes ──────────────────────────────────────

  it should "print a per-file error to stderr with its path under -q in table mode" in {
    val out              = new ByteArrayOutputStream()
    val ((code, _), err) = captureStderr {
      Console.withOut(new PrintStream(out)) {
        reportTable(
          List("/a.parquet", "/missing.parquet"),
          quietOpts
        ) {
          case "/a.parquet" => Right("ok text")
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
        reportJson(
          List("/a.parquet", "/missing.parquet"),
          quietOpts
        ) {
          case "/a.parquet" => Right(Json.obj())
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
        reportJson(
          List("/missing.parquet"),
          defaultOpts
        )(path => Left(ParqueteerError.FileNotFound(path)))
      }
    }
    err should include("/missing.parquet")
    io.circe.parser.parse(out.toString).isRight shouldBe true
  }

  it should "print each error right after its own block header in table mode" in {
    val buf = new ByteArrayOutputStream()
    val ps  = new PrintStream(buf, true)
    val old = System.err
    System.setErr(ps)
    try
      Console.withOut(ps) {
        reportTable(
          List("/missing.parquet", "/b.parquet"),
          defaultOpts
        ) {
          case "/b.parquet" => Right("b text")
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
      reportTable(
        List("/s.parquet?X-Amz-Signature=SUPERSECRET123"),
        quietOpts
      )(path => Left(ParqueteerError.FileNotFound(path)))
    }
    err should not include "SUPERSECRET123"
  }

  it should "exit with the shared code when every failed file fails the same way" in {
    reportTable(
      List("/a.parquet", "/b.parquet", "/c.parquet"),
      quietOpts
    ) {
      case "/a.parquet" => Right("ok")
      case path         => Left(ParqueteerError.SchemaMismatch(path, "differs"))
    } shouldBe 4
  }

  it should "exit 1 when failed files fail with different codes" in {
    captureStderr {
      reportTable(
        List("/a.parquet", "/b.parquet"),
        quietOpts
      ) {
        case "/a.parquet" => Left(ParqueteerError.FileNotFound("/a.parquet"))
        case path         => Left(ParqueteerError.SchemaMismatch(path, "differs"))
      }
    }._1 shouldBe 1
  }

  // ── printBlocks ─────────────────────────────────────────────────────────

  "printBlocks" should "give only shown results a header but run every body and report every error" in {
    val results = List(
      "/good.parquet"    -> Right("all good"),
      "/bad.parquet"     -> Right("check failed"),
      "/missing.parquet" -> Left(ParqueteerError.FileNotFound("/missing.parquet")),
      "/bad2.parquet"    -> Right("check failed")
    )
    val bodies          = scala.collection.mutable.ListBuffer.empty[String]
    val ((_, out), err) = captureStderr {
      captureStdout {
        MultiFileReport.printBlocks(results, show = _.contains("check failed")) { (path, _) =>
          bodies += path
          ()
        }
      }
    }
    out.linesIterator.toList shouldBe List("==> /bad.parquet <==", "", "==> /bad2.parquet <==")
    bodies.toList shouldBe List("/good.parquet", "/bad.parquet", "/bad2.parquet")
    err should include("Error: /missing.parquet:")
  }
end MultiFileReportTest
