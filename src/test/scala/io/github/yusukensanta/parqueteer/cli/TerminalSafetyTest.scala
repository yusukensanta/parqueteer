package io.github.yusukensanta.parqueteer.cli

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroup
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.util.HadoopOutputFile
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scopt.OParser
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Comparator
import scala.jdk.CollectionConverters.*

/**
 * Runs every command that reads a file on inputs whose names and metadata hold
 * terminal control characters, and checks what reaches stdout and stderr
 * (CLAUDE.md rule 6).
 */
class TerminalSafetyTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  // An OSC title, CSI, C1 CSI, BEL, DEL and bidirectional overrides.
  private val Controls = "\u001b]0;pwned\u0007\u001b[2J\u009b1m\u007f\u202e\u2066"
  private val Evil     = s"evil${Controls}\rx\ny"

  private lazy val dir: Path = Files.createTempDirectory("terminal_safety_")

  override protected def afterAll(): Unit =
    val paths = Files.walk(dir)
    try paths.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
    finally paths.close()
    super.afterAll()

  private def writeParquet(name: String, schema: MessageType, rows: Int)(
      fill: (Group, Int) => Unit
  ): String =
    val file   = dir.resolve(name)
    val writer = ExampleParquetWriter
      .builder(HadoopOutputFile.fromPath(new HadoopPath(file.toUri), new Configuration()))
      .withType(schema)
      .withExtraMetaData(Map(s"key$Evil" -> s"value$Evil").asJava)
      .build()
    try
      (0 until rows).foreach { i =>
        val group = new SimpleGroup(schema)
        fill(group, i)
        writer.write(group)
      }
    finally writer.close()
    file.toString

  private def inputFormat(path: String): Seq[String] =
    Seq("--input-format", path.substring(path.lastIndexOf('.') + 1))

  private def writeText(name: String, content: String): String =
    Files.write(dir.resolve(name), content.getBytes(UTF_8)).toString

  // One column of each kind the decoder warns about, next to ordinary ones.
  private lazy val hostile: String =
    val string = LogicalTypeAnnotation.stringType()
    val schema = Types
      .buildMessage()
      .addField(Types.required(PrimitiveTypeName.INT64).named(s"id$Evil"))
      .addField(Types.optional(PrimitiveTypeName.BINARY).as(string).named(s"name$Evil"))
      .addField(Types.repeated(PrimitiveTypeName.INT32).named(s"many$Evil"))
      .addField(
        Types
          .optionalMap()
          .key(Types.required(PrimitiveTypeName.BINARY).as(string).named("key"))
          .value(Types.optional(PrimitiveTypeName.INT32).named("value"))
          .named(s"map$Evil")
      )
      .named("schema")
    writeParquet("hostile.parquet", schema, 3) { (g, i) =>
      g.add(0, i.toLong)
      g.add(1, "v\u001b[31m\rz")
      g.add(2, 1)
      g.add(2, 2)
      val entry = g.addGroup(3).addGroup(0)
      entry.add(0, "k")
      entry.add(1, 1)
    }
  end hostile

  private def flat(name: String, rows: Int, columns: (String, PrimitiveTypeName)*): String =
    val fields = columns.map((n, t) => Types.optional(t).named(n))
    writeParquet(name, new MessageType("schema", fields*), rows) { (g, i) =>
      columns.zipWithIndex.foreach {
        case ((_, PrimitiveTypeName.INT64), c) => g.add(c, i.toLong)
        case (_, c)                            => g.add(c, "text")
      }
    }

  // The second file brings a column after the writers' sample window.
  private lazy val lateColumns: String =
    val int64 = PrimitiveTypeName.INT64
    val _     = flat("late_1.parquet", 60, "id" -> int64)
    val _     = flat("late_2.parquet", 3, "id" -> int64, s"new$Evil" -> int64)
    dir.resolve("late_*.parquet").toString

  private lazy val conflicting: List[String] = List(
    flat("conflict_1.parquet", 2, s"c$Evil" -> PrimitiveTypeName.INT64),
    flat("conflict_2.parquet", 2, s"c$Evil" -> PrimitiveTypeName.BINARY)
  )

  // The footer is intact and the pages are not.
  private lazy val corrupt: String =
    val bytes = Files.readAllBytes(Path.of(hostile))
    java.util.Arrays.fill(bytes, 4, 100, 0xff.toByte)
    Files.write(dir.resolve("corrupt.parquet"), bytes).toString

  private def outputPath(name: String): String = dir.resolve(name).toString

  /** Exit code, stdout and stderr of one command line. */
  private def run(args: Seq[String]): (Int, String, String) =
    val config = OParser
      .parse(ArgumentParser.parser, args, ArgumentParser.Config())
      .getOrElse(fail(s"cannot parse $args"))
    val out    = new ByteArrayOutputStream()
    val err    = new ByteArrayOutputStream()
    val stdout = new PrintStream(out, true, UTF_8)
    val stderr = new PrintStream(err, true, UTF_8)
    val oldOut = System.out
    val oldErr = System.err
    System.setOut(stdout)
    System.setErr(stderr)
    val code =
      try Console.withOut(stdout)(Console.withErr(stderr)(CliApp.run(config)))
      finally
        System.setOut(oldOut)
        System.setErr(oldErr)
    (code, out.toString(UTF_8), err.toString(UTF_8))

  private def isBidi(c: Char): Boolean =
    (c >= '\u202a' && c <= '\u202e') || (c >= '\u2066' && c <= '\u2069')

  private def controls(s: String, allowed: Char => Boolean): Seq[String] =
    s.distinct
      .filter(c => (Character.isISOControl(c) && c != '\n' && c != '\t') || isBidi(c))
      .filterNot(allowed)
      .map(c => f"U+${c.toInt}%04X")

  /**
   * Runs a command and checks both streams. With `dataOnStdout`, stdout is a
   * data format (CSV, JSON, ...), which keeps CR and bidirectional characters.
   */
  private def check(args: Seq[String], dataOnStdout: Boolean = false): (Int, String, String) =
    val (code, out, err) = run(args)
    withClue(s"$args\nstdout: $out\nstderr: $err\n") {
      withClue("stderr: ")(controls(err, _ => false) shouldBe empty)
      withClue("stdout: ")(
        controls(out, c => dataOnStdout && (c == '\r' || isBidi(c))) shouldBe empty
      )
    }
    (code, out, err)

  "read" should "print no raw control characters in any format" in
    List("table", "pretty", "json", "ndjson", "csv", "markdown", "ltsv").foreach { format =>
      val read = Seq("read", hostile, "--format", format, "--color", "never")
      val data = format != "table" && format != "pretty"
      check(read, data)._1 shouldBe 0
      check(read ++ Seq("--parallel", "4"), data)._1 shouldBe 0
      check(read :+ "--stream", format != "table")._1 shouldBe 0
    }

  it should "sanitize column names in warnings and errors" in {
    val (code, _, warning) = check(Seq("read", hostile, "--columns", s"id$Evil,missing"))
    code shouldBe 0
    warning should include("which do not exist in the file")
    warning should include("nameevil")
    List(
      Seq("read", hostile, "--columns", "missing"),
      Seq("read", hostile, "--filter", "missing = 1"),
      Seq("read", corrupt),
      Seq("read", corrupt, "--verbose"),
      Seq("read", corrupt, "--parallel", "4", "--verbose")
    ).foreach(args => check(args)._1 should not be 0)
  }

  it should "sanitize the names of columns first seen after the sample window" in
    List("csv", "table", "markdown").foreach { format =>
      val (code, _, err) =
        check(
          Seq("read", lateColumns, "--schema-mode", "union", "--format", format),
          format == "csv"
        )
      code shouldBe 0
      err should include("drops columns first seen after")
      err should include("newevil")
      // The warning stays on one line, so a name can't forge another.
      err.linesIterator.count(_.nonEmpty) shouldBe 1
    }

  "the metadata commands" should "print no raw control characters" in {
    for
      command <- List(
        Seq("info"),
        Seq("info", "--verbose"),
        Seq("schema"),
        Seq("schema", "--detail"),
        Seq("stats"),
        Seq("metadata"),
        Seq("metadata", "--extended"),
        Seq("metadata", "--pages"),
        Seq("count"),
        Seq("validate", "--verbose")
      )
      file <- List(hostile, corrupt)
    do
      val _ = check(command :+ file)
    List("info", "schema", "stats", "metadata").foreach { command =>
      check(Seq(command, hostile, "--format", "json"), dataOnStdout = true)._1 shouldBe 0
    }
  }

  "schema diff" should "print no raw control characters" in {
    check(Seq("schema", "diff") ++ conflicting)._1 shouldBe 1
    check(Seq("schema", "diff", hostile, conflicting.head))._1 shouldBe 1
  }

  "convert and merge" should "print no raw control characters" in {
    List("csv", "json", "ndjson").foreach { ext =>
      check(Seq("convert", hostile, outputPath(s"converted.$ext")))._1 shouldBe 0
    }
    check(Seq("convert", hostile, outputPath("dry.csv"), "--dry-run"))._1 shouldBe 0
    check(Seq("convert", corrupt, outputPath("corrupt.csv")))._1 should not be 0
    val merge = "merge" +: conflicting
    check(merge ++ Seq("-o", outputPath("strict.parquet")))._3 should include("cevil")
    check(
      merge ++ Seq("-o", outputPath("union.parquet"), "--schema-mode", "union")
    )._3 should include(
      "cevil"
    )
  }

  "write" should "print no raw control characters for hostile names and values" in {
    // A CR or LF ends a line in LTSV, and needs quotes in CSV.
    val csv    = writeText("in.csv", s"\"a$Evil\",b\n1,x\n\"t$Evil\",y\n")
    val nested = writeText("in.ndjson", s"{$jsonName: 1}\n{$jsonName: {\"b\": 1}}\n")
    val inputs = List(
      csv,
      nested,
      writeText("duplicate.csv", s"\"a$Evil\",\"a$Evil\"\n1,2\n"),
      writeText("in.ltsv", s"a$Controls:1\ta$Controls:2\na$Controls:text\n"),
      writeText("empty.ndjson", s"{$jsonName: {}}\n"),
      writeText("broken.ndjson", s"{\"a$Controls\": \n")
    )
    inputs.zipWithIndex.foreach { (input, i) =>
      val _ = check(Seq("write", input, outputPath(s"written_$i.parquet")) ++ inputFormat(input))
      val _ =
        check(Seq("write", input, outputPath(s"dry_$i.parquet"), "--dry-run") ++ inputFormat(input))
    }
    val widened =
      check(Seq("write", nested, outputPath("widened.parquet")) ++ inputFormat(nested))._3
    widened should include("falling back to STRING")
    widened should include("aevil")
    check(
      Seq("write", csv, outputPath("shown.parquet"), "--dry-run") ++ inputFormat(csv)
    )._2 should include("aevil")
  }

  private lazy val jsonName: String =
    io.circe.Json.fromString(s"a$Evil").noSpaces
end TerminalSafetyTest
