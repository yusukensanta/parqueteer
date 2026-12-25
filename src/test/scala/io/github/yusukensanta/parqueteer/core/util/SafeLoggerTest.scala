package io.github.yusukensanta.parqueteer.core.util

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

class SafeLoggerTest extends AnyFlatSpec with Matchers:

  private def captureStderr(block: => Unit): String =
    val buf = new ByteArrayOutputStream()
    val old = System.err
    System.setErr(new PrintStream(buf, true, UTF_8))
    try block
    finally System.setErr(old)
    buf.toString(UTF_8)

  "SafeLogger" should "print one line without control characters for each message" in {
    val logger = SafeLogger("test.logger")
    val evil   = "column 'a\u001b[2J\u009b\u202e\r\n[main] ERROR forged {}'"
    val lines  = captureStderr {
      logger.warn(evil)
      logger.error(evil)
    }.linesIterator.toList
    lines should have size 2
    lines(0) should endWith("WARN test.logger - column 'a[2J  [main] ERROR forged {}'")
    lines(1) should endWith("ERROR test.logger - column 'a[2J  [main] ERROR forged {}'")
  }

  // A log call that goes around SafeLogger prints footer strings as they are.
  "main sources" should "log only through SafeLogger" in {
    val walk    = Files.walk(Path.of("src/main/scala"))
    val sources =
      try walk.iterator.asScala.filter(_.toString.endsWith(".scala")).toList
      finally walk.close()
    sources.map(_.getFileName.toString) should contain("SafeLogger.scala")
    val direct = for
      file <- sources if file.getFileName.toString != "SafeLogger.scala"
      line <- Files.readAllLines(file).asScala
      // The bridge only routes java.util.logging to slf4j.
      code = line.replace("org.slf4j.bridge", "")
      if List("slf4j.", "LoggerFactory", "java.util.logging").exists(code.contains)
    yield s"$file: ${line.trim}"
    direct shouldBe empty
  }
end SafeLoggerTest
