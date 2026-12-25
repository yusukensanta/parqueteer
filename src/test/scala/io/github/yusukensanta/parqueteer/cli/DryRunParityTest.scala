package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import io.github.yusukensanta.parqueteer.core.services.ParquetService
import org.scalatest.prop.TableDrivenPropertyChecks
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

/**
 * A dry run must exit with the code and message of the real run. Every case
 * runs the same command twice in one directory, first as a dry run, which must
 * leave the directory unchanged, then for real.
 */
class DryRunParityTest extends CliTestSupport with TableDrivenPropertyChecks:

  private val service = new ParquetService(new HadoopParquetRepository())

  private val Formats = List("parquet", "json", "ndjson", "csv", "ltsv", "txt")

  private enum Input:
    case Good, Missing, Broken, Empty

  private def withDir[A](f: Path => A): A =
    val dir = Files.createTempDirectory("parqueteer_dry_run_")
    try f(dir)
    finally
      val paths = Files.walk(dir)
      try paths.iterator.asScala.toList.reverse.foreach(Files.delete)
      finally paths.close()

  private def snapshot(dir: Path): Map[String, String] =
    val paths = Files.walk(dir)
    try
      paths.iterator.asScala
        .map(p =>
          dir.relativize(p).toString ->
            (if Files.isDirectory(p) then "dir"
             else java.util.Arrays.hashCode(Files.readAllBytes(p)).toString)
        )
        .toMap
    finally paths.close()

  private def textRows(format: String, column: String): String = format match
    case "json"   => s"""[{"$column": 1}]"""
    case "ndjson" => s"""{"$column": 1}"""
    case "ltsv"   => s"$column:1"
    case _        => s"$column\n1"

  private def parquet(path: Path, column: String): Unit =
    service.writeFile(path.toString, List(Map(column -> CellValue.I64(1L)))) shouldBe Right(())

  private def createInput(path: Path, state: Input, column: String = "id"): Unit =
    val format = FileExtensionOf(path)
    state match
      case Input.Missing                     => ()
      case Input.Broken                      => val _ = Files.writeString(path, "{ broken")
      case Input.Empty if format == "json"   => val _ = Files.writeString(path, "[]")
      case Input.Empty                       => val _ = Files.writeString(path, "")
      case Input.Good if format == "parquet" => parquet(path, column)
      case Input.Good => val _ = Files.writeString(path, textRows(format, column))

  private def FileExtensionOf(path: Path): String =
    path.toString.substring(path.toString.lastIndexOf('.') + 1)

  private def run(cmd: Command): (Int, String) =
    captureStderr {
      Console.withOut(new PrintStream(new ByteArrayOutputStream())) {
        CommandExecutor.execute(cmd, service, quietOpts)
      }
    }

  // Runs `dry`, then `real`, and returns the exit code they share.
  private def sameOutcome(dir: Path, dry: Command, real: Command): Int =
    val before = snapshot(dir)
    val dryRun = run(dry)
    snapshot(dir) shouldBe before
    val realRun = run(real)
    dryRun shouldBe realRun
    dryRun._1

  private def convert(dir: Path, input: String, output: String, schema: Option[String] = None) =
    val cmd = ConvertCommand(
      dir.resolve(input).toString,
      dir.resolve(output).toString,
      schemaFile = schema.map(dir.resolve(_).toString)
    )
    sameOutcome(dir, cmd.copy(dryRun = true), cmd)

  private def write(
      dir: Path,
      input: String,
      output: String,
      format: InputFormat,
      schema: Option[String] = None
  ) =
    val cmd = WriteCommand(
      dir.resolve(input).toString,
      dir.resolve(output).toString,
      inputFormat = format,
      schemaFile = schema.map(dir.resolve(_).toString)
    )
    sameOutcome(dir, cmd.copy(dryRun = true), cmd)

  private def merge(dir: Path, output: String, inputs: String*) =
    val cmd =
      MergeCommand(inputs.toList.map(dir.resolve(_).toString), dir.resolve(output).toString)
    sameOutcome(dir, cmd.copy(dryRun = true), cmd)

  private val pairs = Table(
    ("input format", "output format"),
    (for in <- Formats; out <- Formats yield (in, out))*
  )

  private def supported(in: String, out: String): Boolean =
    if in == "parquet" then Set("parquet", "json", "ndjson", "csv")(out)
    else out == "parquet" && in != "txt"

  "convert --dry-run" should "exit like the real run for every format pair" in
    forAll(pairs) { (in, out) =>
      for
        state  <- Input.values
        exists <- List(false, true)
      do
        withClue(s"$state input, output exists: $exists: ") {
          withDir { dir =>
            createInput(dir.resolve(s"in.$in"), state)
            if exists then Files.writeString(dir.resolve(s"out.$out"), "theirs")
            val code = convert(dir, s"in.$in", s"out.$out")
            if !supported(in, out) then code shouldBe 6
            else if state == Input.Good then code shouldBe (if exists then 8 else 0)
            else code should not be 0
            if exists then Files.readString(dir.resolve(s"out.$out")) shouldBe "theirs"
          }
        }
    }

  it should "exit like the real run for every format pair with several inputs" in
    forAll(pairs) { (in, out) =>
      for
        second <- List(Input.Good, Input.Broken, Input.Empty)
        exists <- List(false, true)
      do
        withClue(s"second input $second, output exists: $exists: ") {
          withDir { dir =>
            createInput(dir.resolve(s"in1.$in"), Input.Good)
            createInput(dir.resolve(s"in2.$in"), second)
            if exists then Files.writeString(dir.resolve(s"out.$out"), "theirs")
            val code = convert(dir, s"in*.$in", s"out.$out")
            if !supported(in, out) then code shouldBe 6
            else if second == Input.Good then code shouldBe (if exists then 8 else 0)
            else code should not be 0
          }
        }
    }

  it should "report incompatible JSON or parquet inputs before an existing output" in
    forAll(Table(("in", "out"), ("json", "parquet"), ("parquet", "parquet"), ("parquet", "csv"))) {
      (in, out) =>
        withDir { dir =>
          createInput(dir.resolve(s"in1.$in"), Input.Good, "id")
          createInput(dir.resolve(s"in2.$in"), Input.Good, "other")
          Files.writeString(dir.resolve(s"out.$out"), "theirs")
          convert(dir, s"in*.$in", s"out.$out") shouldBe 4
        }
    }

  it should "refuse mixed input formats like the real run" in withDir { dir =>
    createInput(dir.resolve("in1.csv"), Input.Good)
    createInput(dir.resolve("in2.json"), Input.Good)
    convert(dir, "in*", "out.parquet") shouldBe 6
  }

  private val contracts = Table(
    ("contract", "content", "code when the output is new"),
    ("valid", Some("""{"columns": [{"name": "id", "dataType": "INT64", "optional": true}]}"""), 0),
    (
      "bad type",
      Some("""{"columns": [{"name": "id", "dataType": "NOPE", "optional": true}]}"""),
      2
    ),
    ("malformed", Some("{"), 2),
    ("missing", None, 3)
  )

  "convert and write --dry-run with --schema" should "exit like the real run" in
    forAll(contracts) { (_, content, code) =>
      for
        exists <- List(false, true)
        input  <- List("in1.json", "in1.csv", "in*.json", "in*.csv")
      do
        withClue(s"$input, output exists: $exists: ") {
          withDir { dir =>
            for name <- List("in1.json", "in2.json", "in1.csv", "in2.csv") do
              createInput(dir.resolve(name), Input.Good)
            content.foreach(Files.writeString(dir.resolve("contract.schema"), _))
            for out <- List("convert.parquet", "write.parquet") do
              if exists then Files.writeString(dir.resolve(out), "theirs")
            val expected = if exists && code == 0 then 8 else code
            val schema   = Some("contract.schema")
            val format   = if input.endsWith("csv") then InputFormat.Csv else InputFormat.Json
            convert(dir, input, "convert.parquet", schema) shouldBe expected
            write(dir, input, "write.parquet", format, schema) shouldBe expected
          }
        }
    }

  private val misfits = Table(
    ("row problem", "column in the contract", "type", "optional"),
    ("unknown column", "other", "INT64", true),
    ("missing required column", "other", "INT64", false),
    ("wrong type", "id", "DATE", true)
  )

  it should "refuse a first row that does not fit the contract" in
    forAll(misfits) { (_, column, dataType, optional) =>
      for
        format <- InputFormat.values
        exists <- List(false, true)
        input  <- List("in1", "in*")
      do
        withClue(s"$input.${format.name}, output exists: $exists: ") {
          withDir { dir =>
            for name <- List("in1", "in2") do
              createInput(dir.resolve(s"$name.${format.name}"), Input.Good)
            Files.writeString(
              dir.resolve("contract.schema"),
              s"""{"columns": [{"name": "$column", "dataType": "$dataType", "optional": $optional}]}"""
            )
            if exists then Files.writeString(dir.resolve("out.parquet"), "theirs")
            val expected = if exists then 8 else 2
            val path     = s"$input.${format.name}"
            convert(dir, path, "out.parquet", Some("contract.schema")) shouldBe expected
            write(dir, path, "out.parquet", format, Some("contract.schema")) shouldBe expected
          }
        }
    }

  it should "refuse --schema for parquet input before checking the output" in withDir { dir =>
    createInput(dir.resolve("in1.parquet"), Input.Good)
    createInput(dir.resolve("in2.parquet"), Input.Good)
    Files.writeString(dir.resolve("out.csv"), "theirs")
    convert(dir, "in1.parquet", "out.csv", Some("none.schema")) shouldBe 9
    convert(dir, "in*.parquet", "out.csv", Some("none.schema")) shouldBe 9
  }

  "write --dry-run" should "exit like the real run for every input format" in
    forAll(Table("format", InputFormat.values.toSeq*)) { format =>
      for
        state  <- Input.values
        exists <- List(false, true)
        glob   <- List(false, true)
      do
        withClue(s"$state input, output exists: $exists, several inputs: $glob: ") {
          withDir { dir =>
            createInput(dir.resolve(s"in1.${format.name}"), Input.Good)
            createInput(dir.resolve(s"in2.${format.name}"), Input.Good)
            createInput(dir.resolve(s"in3.${format.name}"), state)
            if exists then Files.writeString(dir.resolve("out.parquet"), "theirs")
            val input = if glob then s"in*.${format.name}" else s"in3.${format.name}"
            val code  = write(dir, input, "out.parquet", format)
            if state == Input.Good || (glob && state == Input.Missing) then
              code shouldBe (if exists then 8 else 0)
            else code should not be 0
          }
        }
    }

  "merge --dry-run" should "exit like the real run" in {
    val cases = Table(
      ("inputs", "output exists", "exit code"),
      (List("a.parquet", "b.parquet"), false, 0),
      (List("a.parquet", "b.parquet"), true, 8),
      (List("a.parquet"), false, 9),
      (List("a.parquet"), true, 9),
      (List("a.parquet", "missing.parquet"), false, 3),
      (List("a.parquet", "missing.parquet"), true, 3),
      (List("a.parquet", "other.parquet"), false, 4),
      (List("a.parquet", "other.parquet"), true, 4)
    )
    forAll(cases) { (inputs, exists, code) =>
      withDir { dir =>
        for name <- List("a", "b") do parquet(dir.resolve(s"$name.parquet"), "id")
        parquet(dir.resolve("other.parquet"), "other")
        if exists then Files.writeString(dir.resolve("out.parquet"), "theirs")
        merge(dir, "out.parquet", inputs*) shouldBe code
      }
    }
  }

  "convert and merge --dry-run" should "refuse a MAP column like the real run" in withDir { dir =>
    val mapService = new ParquetService(
      new HadoopParquetRepository():
        override def readSchemaFields(file: ParquetFile): scala.util.Try[List[FieldSummary]] =
          scala.util.Success(List(FieldSummary("tags", "MAP<key:STRING,value:STRING>", true)))
    )
    for name <- List("in1", "in2") do parquet(dir.resolve(s"$name.parquet"), "id")
    def outcome(cmd: Command) = captureStderr(CommandExecutor.execute(cmd, mapService, quietOpts))

    val inputs = List("in1", "in2").map(n => dir.resolve(s"$n.parquet").toString)
    val output = dir.resolve("out.parquet").toString
    val merge  = MergeCommand(inputs, output)
    val dry    = outcome(merge.copy(dryRun = true))
    dry shouldBe outcome(merge)
    dry._1 shouldBe 9

    val convert    = ConvertCommand(inputs.head, output)
    val dryConvert = outcome(convert.copy(dryRun = true))
    dryConvert shouldBe outcome(convert)
    dryConvert._1 should not be 0
  }

  "Every dry run" should "refuse a parent that is not a directory or not writable" in
    forAll(Table("parent", "file", "read-only")) { parent =>
      withDir { dir =>
        for name <- List("in1", "in2") do
          createInput(dir.resolve(s"$name.csv"), Input.Good)
          createInput(dir.resolve(s"$name.parquet"), Input.Good)
        Files.writeString(dir.resolve("file"), "theirs")
        val readOnly = Files.createDirectory(dir.resolve("read-only"))
        readOnly.toFile.setWritable(false)
        assume(!Files.isWritable(readOnly), "needs a user that file permissions apply to")
        for input <- List("in1.csv", "in*.csv", "in1.parquet", "in*.parquet") do
          withClue(s"$input: ")(convert(dir, input, s"$parent/out.parquet") shouldBe 1)
        for input <- List("in1.parquet", "in*.parquet") do
          withClue(s"$input: ")(convert(dir, input, s"$parent/out.csv") shouldBe 1)
        for input <- List("in1.csv", "in*.csv") do
          withClue(s"$input: ")(
            write(dir, input, s"$parent/out.parquet", InputFormat.Csv) shouldBe 1
          )
        merge(dir, s"$parent/out.parquet", "in1.parquet", "in2.parquet") shouldBe 1
        readOnly.toFile.setWritable(true)
      }
    }

  "Every run" should "refuse an existing output in a read-only directory with OutputExists" in
    withDir { dir =>
      for name <- List("in1", "in2") do
        createInput(dir.resolve(s"$name.csv"), Input.Good)
        createInput(dir.resolve(s"$name.parquet"), Input.Good)
      val readOnly = Files.createDirectory(dir.resolve("read-only"))
      val _        = Files.writeString(readOnly.resolve("out.parquet"), "theirs")
      val _        = Files.writeString(readOnly.resolve("out.csv"), "theirs")
      readOnly.toFile.setWritable(false)
      try
        assume(!Files.isWritable(readOnly), "needs a user that file permissions apply to")
        for input <- List("in1.csv", "in*.csv", "in1.parquet", "in*.parquet") do
          withClue(s"$input: ")(convert(dir, input, "read-only/out.parquet") shouldBe 8)
        for input <- List("in1.parquet", "in*.parquet") do
          withClue(s"$input: ")(convert(dir, input, "read-only/out.csv") shouldBe 8)
        for input <- List("in1.csv", "in*.csv") do
          withClue(s"$input: ")(
            write(dir, input, "read-only/out.parquet", InputFormat.Csv) shouldBe 8
          )
        merge(dir, "read-only/out.parquet", "in1.parquet", "in2.parquet") shouldBe 8
      finally readOnly.toFile.setWritable(true)
    }

  "A dry run" should "not create the output's missing parent directories" in withDir { dir =>
    createInput(dir.resolve("in.csv"), Input.Good)
    convert(dir, "in.csv", "new/dir/out.parquet") shouldBe 0
    parquet(dir.resolve("in.parquet"), "id")
    convert(dir, "in.parquet", "text/dir/out.csv") shouldBe 0
  }
end DryRunParityTest
