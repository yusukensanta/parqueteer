package io.github.yusukensanta.parqueteer.core.services

import io.circe.Json
import io.github.yusukensanta.parqueteer.core.formatters.JsonEncoder
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import java.nio.file.{Files, Path}
import scala.collection.immutable.VectorMap

/** JSON/NDJSON with objects and arrays → STRUCT/LIST parquet → the same JSON. */
class NestedWriteTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val repo    = new HadoopParquetRepository()
  private val service = new ParquetService(repo)

  private def tempDir(): Path =
    val d = Files.createTempDirectory("parqueteer_nested_write_")
    d.toFile.deleteOnExit()
    d

  private def input(dir: Path, name: String, content: String): String =
    val p = dir.resolve(name)
    Files.writeString(p, content)
    p.toFile.deleteOnExit()
    p.toString

  private def out(dir: Path, name: String = "out.parquet"): String =
    val p = dir.resolve(name)
    p.toFile.deleteOnExit()
    p.toString

  private def rowsOf(path: String, parallelism: Int = 1): List[Map[String, CellValue]] =
    repo.readContent(ParquetFile(LocalPath(path)), ReadConfig(parallelism = parallelism)).get.rows

  private def jsonOf(path: String, parallelism: Int = 1): List[Json] =
    rowsOf(path, parallelism).map(JsonEncoder.encodeRow)

  private def fieldsOf(path: String): List[(String, String)] =
    repo.readSchemaFields(ParquetFile(LocalPath(path))).get.map(f => f.name -> f.dataType)

  private def parse(s: String): Json = io.circe.parser.parse(s).toOption.get

  private def writeNdjson(dir: Path, ndjson: String): String =
    val o = out(dir)
    service
      .streamWriteDataFile(input(dir, "in.ndjson", ndjson), InputFormat.NDJson, o)
      .left
      .map(_.userMessage) shouldBe a[Right[?, ?]]
    o

  private val nested =
    """{"id":1,"address":{"city":"Tokyo","zip":100},"tags":["a","b"],"items":[{"sku":"x","qty":2}],"matrix":[[1,2],[3]]}
      |{"id":2,"address":{"city":null,"zip":200},"tags":[],"items":[{"sku":"y","qty":null},null],"matrix":[[],null]}
      |{"id":3,"address":null,"tags":null,"items":null,"matrix":null}
      |""".stripMargin

  private val nestedJson = nested.linesIterator.map(parse).toList

  "writing NDJSON with objects and arrays" should "infer STRUCT and LIST columns, recursively" in {
    val o = writeNdjson(tempDir(), nested)
    fieldsOf(o) shouldBe List(
      "id"      -> "INT64",
      "address" -> "STRUCT<city:STRING,zip:INT64>",
      "tags"    -> "LIST<STRING>",
      "items"   -> "LIST<STRUCT<sku:STRING,qty:INT64>>",
      "matrix"  -> "LIST<LIST<INT64>>"
    )
  }

  it should "read back to the same JSON, sequentially and in parallel" in {
    val o = writeNdjson(tempDir(), nested)
    jsonOf(o) shouldBe nestedJson
    jsonOf(o, parallelism = 4) shouldBe nestedJson
  }

  it should "decode nested values as Struct and Arr cells" in {
    val o     = writeNdjson(tempDir(), nested)
    val first = rowsOf(o).head
    first("address") shouldBe CellValue.Struct(
      VectorMap("city" -> CellValue.Str("Tokyo"), "zip" -> CellValue.I64(100L))
    )
    first("tags") shouldBe CellValue.Arr(Vector(CellValue.Str("a"), CellValue.Str("b")))
  }

  it should "write the standard 3-level LIST layout" in {
    val o      = writeNdjson(tempDir(), nested)
    val leaves = service.getFileInfo(o).toOption.get.schema.get.columns.map(_.name)
    leaves should contain allOf (
      "tags.list.element",
      "items.list.element.sku",
      "matrix.list.element.list.element"
    )
  }

  it should "give the same result through the buffered JSON-array path" in {
    val dir  = tempDir()
    val json = nestedJson.map(_.noSpaces).mkString("[", ",", "]")
    val o    = out(dir)
    service
      .streamWriteDataFile(input(dir, "in.json", json), InputFormat.Json, o) shouldBe a[Right[?, ?]]
    jsonOf(o) shouldBe nestedJson
  }

  it should "keep dates, timestamps and decimals typed inside nested values" in {
    val o = writeNdjson(
      tempDir(),
      """{"e":{"day":"2026-01-02","at":"2026-01-02T03:04:05Z","price":12345678901234567890.5}}""" + "\n"
    )
    fieldsOf(o) shouldBe List("e" -> "STRUCT<day:DATE,at:TIMESTAMP_MILLIS,price:DECIMAL(21,1)>")
    rowsOf(o).head("e") shouldBe CellValue.Struct(
      VectorMap(
        "day"   -> CellValue.Date(java.time.LocalDate.parse("2026-01-02")),
        "at"    -> CellValue.Ts(java.time.Instant.parse("2026-01-02T03:04:05Z")),
        "price" -> CellValue.Dec(BigDecimal("12345678901234567890.5"))
      )
    )
  }

  // ── inference conflicts ───────────────────────────────────────────────────

  "inference" should "union struct fields across rows" in {
    val o = writeNdjson(tempDir(), "{\"s\":{\"a\":1}}\n{\"s\":{\"b\":\"x\"}}\n")
    fieldsOf(o) shouldBe List("s" -> "STRUCT<a:INT64,b:STRING>")
    jsonOf(o) shouldBe List(
      parse("""{"s":{"a":1,"b":null}}"""),
      parse("""{"s":{"a":null,"b":"x"}}""")
    )
  }

  it should "widen a column mixing an object and a scalar to STRING holding JSON text" in {
    val o = writeNdjson(tempDir(), "{\"v\":{\"a\":1}}\n{\"v\":5}\n{\"v\":[1]}\n")
    fieldsOf(o) shouldBe List("v" -> "STRING")
    rowsOf(o).map(_("v")) shouldBe List(
      CellValue.Str("{\"a\":1}"),
      CellValue.Str("5"),
      CellValue.Str("[1]")
    )
  }

  it should "widen an object meeting an array to STRING" in {
    val o = writeNdjson(tempDir(), "{\"v\":[1]}\n{\"v\":{\"a\":1}}\n")
    fieldsOf(o) shouldBe List("v" -> "STRING")
  }

  it should "widen mixed numeric list elements like scalar columns" in {
    val o = writeNdjson(tempDir(), "{\"v\":[1, 2.5]}\n{\"v\":[3]}\n")
    fieldsOf(o) shouldBe List("v" -> "LIST<DOUBLE>")
    jsonOf(o) shouldBe List(parse("""{"v":[1.0,2.5]}"""), parse("""{"v":[3.0]}"""))
  }

  it should "widen list elements mixing objects and scalars to STRING" in {
    val o = writeNdjson(tempDir(), "{\"v\":[{\"a\":1}, \"x\"]}\n")
    fieldsOf(o) shouldBe List("v" -> "LIST<STRING>")
    rowsOf(o).head("v") shouldBe CellValue.Arr(
      Vector(CellValue.Str("{\"a\":1}"), CellValue.Str("x"))
    )
  }

  it should "type a list seen only empty or with null elements as LIST<STRING>" in {
    val o = writeNdjson(tempDir(), "{\"v\":[]}\n{\"v\":[null]}\n")
    fieldsOf(o) shouldBe List("v" -> "LIST<STRING>")
    jsonOf(o) shouldBe List(parse("""{"v":[]}"""), parse("""{"v":[null]}"""))
  }

  it should "type a list's element from a later row when earlier rows are empty" in {
    val o = writeNdjson(tempDir(), "{\"v\":[]}\n{\"v\":[true]}\n")
    fieldsOf(o) shouldBe List("v" -> "LIST<BOOLEAN>")
  }

  it should "write a column seen only as {} as STRING, since parquet has no empty groups" in {
    val o = writeNdjson(tempDir(), "{\"v\":{}}\n")
    fieldsOf(o) shouldBe List("v" -> "STRING")
    rowsOf(o).head("v") shouldBe CellValue.Str("{}")
  }

  it should "write an object with an empty key through the streaming and buffered paths" in {
    val dir = tempDir()
    val o   = writeNdjson(dir, "{\"a\":{\"\":1,\"b\":[{\"\":\"x\"}]}}\n")
    fieldsOf(o) shouldBe List("a" -> "STRUCT<``:INT64,b:LIST<STRUCT<``:STRING>>>")
    jsonOf(o) shouldBe List(parse("""{"a":{"":1,"b":[{"":"x"}]}}"""))
    val copy = out(dir, "copy.parquet")
    service.convertParquetFile(o, copy, ConversionConfig()) shouldBe Right(1L)
    jsonOf(copy) shouldBe jsonOf(o)
  }

  it should "reject JSON nested deeper than the limit, leaving no output" in {
    val dir  = tempDir()
    val deep =
      "[" * (DataFileReader.MaxNestingDepth + 1) + "]" * (DataFileReader.MaxNestingDepth + 1)
    val o   = out(dir)
    val res = service.streamWriteDataFile(
      input(dir, "in.ndjson", s"{\"v\":$deep}\n"),
      InputFormat.NDJson,
      o
    )
    res.left.toOption.get.userMessage should include("nested more than")
    Files.exists(Path.of(o)) shouldBe false
  }

  // ── explicit schema ─────────────────────────────────────────────────────

  "writing with an explicit STRUCT/LIST schema" should "use the declared nested types" in {
    val dir    = tempDir()
    val o      = out(dir)
    val fields = List(
      FieldSummary("id", "INT32", isOptional = false),
      FieldSummary("tags", "LIST<STRING>", isOptional = true),
      FieldSummary("pos", "STRUCT<x:DOUBLE,y:DOUBLE>", isOptional = true)
    )
    service.streamWriteDataFile(
      input(dir, "in.ndjson", "{\"id\":1,\"tags\":[\"a\"],\"pos\":{\"x\":1,\"y\":2}}\n"),
      InputFormat.NDJson,
      o,
      explicitFields = Some(fields)
    ) shouldBe a[Right[?, ?]]
    fieldsOf(o) shouldBe fields.map(f => f.name -> f.dataType)
    jsonOf(o) shouldBe List(parse("""{"id":1,"tags":["a"],"pos":{"x":1.0,"y":2.0}}"""))
  }

  it should "fail on a scalar given for a STRUCT column and delete the partial output" in {
    val dir = tempDir()
    val o   = out(dir)
    val res = service.streamWriteDataFile(
      input(dir, "in.ndjson", "{\"pos\":{\"x\":1}}\n{\"pos\":7}\n"),
      InputFormat.NDJson,
      o,
      explicitFields = Some(List(FieldSummary("pos", "STRUCT<x:INT64>", isOptional = true)))
    )
    res.left.toOption.get.userMessage should include("to a STRUCT column")
    Files.exists(Path.of(o)) shouldBe false
  }

  it should "reject a MAP type before reading any input" in {
    val dir = tempDir()
    val res = service.streamWriteDataFile(
      input(dir, "in.ndjson", "{\"m\":{\"a\":1}}\n"),
      InputFormat.NDJson,
      out(dir),
      explicitFields = Some(List(FieldSummary("m", "MAP<STRING,INT64>", isOptional = true)))
    )
    res.left.toOption.get.userMessage should include("not supported for writing")
  }

  // ── convert and merge ────────────────────────────────────────────────────

  "convertParquetFile" should "copy STRUCT and LIST columns" in {
    val dir = tempDir()
    val src = writeNdjson(dir, nested)
    val dst = out(dir, "copy.parquet")
    service.convertParquetFile(src, dst, ConversionConfig()) shouldBe a[Right[?, ?]]
    fieldsOf(dst) shouldBe fieldsOf(src)
    jsonOf(dst) shouldBe nestedJson
  }

  "mergeFiles" should "merge files with the same nested schema" in {
    val dir    = tempDir()
    val first  = out(dir, "a.parquet")
    val second = out(dir, "b.parquet")
    service.streamWriteDataFile(
      input(dir, "a.ndjson", nested),
      InputFormat.NDJson,
      first
    ) shouldBe a[Right[?, ?]]
    service.streamWriteDataFile(
      input(dir, "b.ndjson", nested),
      InputFormat.NDJson,
      second
    ) shouldBe a[Right[?, ?]]
    val merged = out(dir, "merged.parquet")
    service.mergeFiles(
      List(first, second),
      merged,
      WriteConfig(),
      SchemaMode.Strict
    ) shouldBe Right(6L)
    jsonOf(merged) shouldBe nestedJson ++ nestedJson
  }

  "writing several NDJSON files to one output" should "reconcile nested columns" in {
    val dir    = tempDir()
    val first  = input(dir, "a.ndjson", "{\"s\":{\"a\":1},\"l\":[1]}\n")
    val second = input(dir, "b.ndjson", "{\"s\":{\"a\":2},\"l\":[2,3]}\n")
    val o      = out(dir)
    service.writeMultiRawToParquet(
      List(first, second),
      InputFormat.NDJson,
      o,
      WriteConfig(),
      SchemaMode.Strict
    ) shouldBe
      Right(2L)
    jsonOf(o) shouldBe List(
      parse("""{"s":{"a":1},"l":[1]}"""),
      parse("""{"s":{"a":2},"l":[2,3]}""")
    )
  }

  // ── property: JSON → parquet → JSON ───────────────────────────────────────

  private enum Shape:
    case Lng, Dbl, Txt, Flag
    case Obj(fields: List[(String, Shape)])
    case Seq(element: Shape)

  private def genShape(depth: Int): Gen[Shape] =
    val leaf = Gen.oneOf(Shape.Lng, Shape.Dbl, Shape.Txt, Shape.Flag)
    if depth == 0 then leaf
    else
      Gen.frequency(
        2 -> leaf,
        1 -> Gen
          .choose(1, 3)
          .flatMap(n => Gen.listOfN(n, genShape(depth - 1)))
          .map(ts => Shape.Obj(ts.zipWithIndex.map((t, i) => s"f$i" -> t))),
        1 -> genShape(depth - 1).map(Shape.Seq(_))
      )

  private def genValue(shape: Shape): Gen[Json] =
    val value: Gen[Json] = shape match
      case Shape.Lng         => Gen.choose(Long.MinValue, Long.MaxValue).map(Json.fromLong)
      case Shape.Dbl         => Gen.choose(-1e6, 1e6).map(Json.fromDoubleOrNull)
      case Shape.Txt         => Gen.alphaStr.map(Json.fromString)
      case Shape.Flag        => Gen.oneOf(true, false).map(Json.fromBoolean)
      case Shape.Obj(fields) =>
        Gen
          .sequence[List[(String, Json)], (String, Json)](
            fields.map((n, t) => genValue(t).map(n -> _))
          )
          .map(Json.fromFields)
      case Shape.Seq(element) =>
        Gen.choose(0, 3).flatMap(n => Gen.listOfN(n, genValue(element))).map(Json.fromValues)
    Gen.frequency(1 -> Gen.const(Json.Null), 6 -> value)

  private val genRows: Gen[List[Json]] =
    for
      columns <- Gen.choose(1, 3).flatMap(n => Gen.listOfN(n, genShape(3)))
      count   <- Gen.choose(1, 5)
      rows    <- Gen.listOfN(
        count,
        Gen
          .sequence[List[(String, Json)], (String, Json)](
            columns.zipWithIndex.map((t, i) => genValue(t).map(s"c$i" -> _))
          )
          .map(Json.fromFields)
      )
    yield rows

  // Re-parsed so numbers compare by value whatever their representation.
  private def normalized(js: List[Json]): List[Json] = js.map(j => parse(j.noSpaces))

  "a nested JSON row" should "round-trip through parquet unchanged" in
    forAll(genRows, minSuccessful(40)) { rows =>
      val o = writeNdjson(tempDir(), rows.map(_.noSpaces).mkString("", "\n", "\n"))
      normalized(jsonOf(o)) shouldBe normalized(rows)
      normalized(jsonOf(o, parallelism = 4)) shouldBe normalized(rows)
    }
end NestedWriteTest
