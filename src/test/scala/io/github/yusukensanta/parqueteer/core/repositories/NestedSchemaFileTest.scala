package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.schema.MessageTypeParser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files

/** Reads LIST/MAP annotations back from a real file's footer, not an in-memory schema. */
class NestedSchemaFileTest extends AnyFlatSpec with Matchers:

  private val message = MessageTypeParser.parseMessageType(
    """message m {
      |  required int64 id;
      |  optional group tags (LIST) {
      |    repeated group list {
      |      optional binary element (STRING);
      |    }
      |  }
      |  optional group attrs (MAP) {
      |    repeated group key_value {
      |      required binary key (STRING);
      |      optional binary value (STRING);
      |    }
      |  }
      |}""".stripMargin
  )

  private def writeFile(): ParquetFile =
    val f = Files.createTempFile("parqueteer_nested_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(message).build()
    try writer.write(new SimpleGroupFactory(message).newGroup().append("id", 1L))
    finally writer.close()
    ParquetFile(LocalPath(f.getAbsolutePath))

  private val repo = new HadoopParquetRepository()

  "schema read from a real footer" should "carry LIST and MAP group annotations on the leaves" in {
    val (schema, _, _) = repo.readFileInfo(writeFile()).get
    val byName         = schema.columns.map(c => c.name -> c).toMap
    byName("tags.list.element").groups.flatMap(_.annotation) shouldBe List("tags=LIST")
    byName("attrs.key_value.key").groups.flatMap(_.annotation) shouldBe List("attrs=MAP")
    byName("id").groups shouldBe Nil
  }

  "metadata read from a real footer" should "carry groups per column and a schema tree" in {
    val report = repo.readDetailedMetadata(writeFile()).get
    report.columns.find(_.path == "tags.list.element").get.groups.map(_.name) shouldBe
      List("tags", "list")
    val tags = report.schemaTree.get.children.find(_.name == "tags").get
    tags.logicalType.map(_.name) shouldBe Some("LIST")
    tags.children.head.children.map(_.name) shouldBe List("element")
  }

  "schema fields read from a real footer" should "render a LIST as its write type and a MAP as MAP<...>" in {
    val fields = repo.readSchemaFields(writeFile()).get.map(f => f.name -> f.dataType)
    fields.toMap.apply("tags") shouldBe "LIST<STRING>"
    fields.toMap.apply("attrs") should startWith("MAP<")
    NestedType.isWritable(fields.toMap.apply("attrs")) shouldBe false
  }

  "content read from a real footer" should "decode MAP columns as Null next to LIST columns, on both decoders" in {
    val f = Files.createTempFile("parqueteer_nested_map_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(message).build()
    try
      val g = new SimpleGroupFactory(message).newGroup().append("id", 1L)
      g.addGroup("tags").addGroup("list").append("element", "t")
      g.addGroup("attrs").addGroup("key_value").append("key", "k").append("value", "v")
      writer.write(g)
    finally writer.close()
    val file = ParquetFile(LocalPath(f.getAbsolutePath))
    // With the LIST column the read takes the Group-API decoder; without it, parquet4s.
    val rows = repo.readContent(file, ReadConfig()).get.rows
    rows.head("tags") shouldBe CellValue.Arr(Vector(CellValue.Str("t")))
    rows.head("attrs") shouldBe CellValue.Null
    List(1, 4).foreach { parallelism =>
      repo
        .readContent(
          file,
          ReadConfig(columns = Some(List("id", "attrs")), parallelism = parallelism)
        )
        .get
        .rows shouldBe List(Map("id" -> CellValue.I64(1L), "attrs" -> CellValue.Null))
    }
  }

  // Flat columns of every kind, next to a LIST column that sends a sequential
  // read through the Group-API decoder: both decoders must print them alike.
  private val mixed = MessageTypeParser.parseMessageType(
    """message m {
      |  required int64 id;
      |  optional binary raw;
      |  optional binary s (STRING);
      |  optional fixed_len_byte_array(16) u (UUID);
      |  optional fixed_len_byte_array(4) h;
      |  optional fixed_len_byte_array(5) d (DECIMAL(10,2));
      |  optional int96 t;
      |  optional int32 day (DATE);
      |  optional int64 ts (TIMESTAMP(MILLIS,true));
      |  optional group attrs (MAP) {
      |    repeated group key_value { required binary key (STRING); optional binary value (STRING); }
      |  }
      |  optional group st { optional int32 a; optional binary b; }
      |  optional group tags (LIST) { repeated group list { optional binary element (STRING); } }
      |}""".stripMargin
  )

  private def writeMixed(): ParquetFile =
    val f = Files.createTempFile("parqueteer_mixed_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(mixed).build()
    def bin(bytes: Int*) =
      org.apache.parquet.io.api.Binary.fromConstantByteArray(bytes.map(_.toByte).toArray)
    try
      val factory = new SimpleGroupFactory(mixed)
      val g       = factory.newGroup().append("id", 1L)
      g.append("raw", bin(0xff, 0x00, 0xc3))
      g.append("s", "text")
      g.append("u", bin((0 until 16).map(_ * 17)*))
      g.append("h", bin(0xde, 0xad, 0xbe, 0xef))
      g.append("d", bin(0, 0, 0, 0x30, 0x39))
      g.append("t", bin(0, 0, 0, 0, 0, 0, 0, 0, 0x8c, 0x3d, 0x25, 0))
      g.append("day", 19000)
      g.append("ts", 1700000000000L)
      g.addGroup("attrs").addGroup("key_value").append("key", "k").append("value", "v")
      g.addGroup("st").append("a", 7).append("b", bin(0x80))
      g.addGroup("tags").addGroup("list").append("element", "t")
      writer.write(g)
      writer.write(factory.newGroup().append("id", 2L))
    finally writer.close()
    ParquetFile(LocalPath(f.getAbsolutePath))

  "flat columns" should "decode the same through the parquet4s and Group-API decoders" in {
    val file = writeMixed()
    val flat = List("id", "raw", "s", "u", "h", "d", "t", "day", "ts", "attrs", "st")
    // No LIST column: the sequential read takes parquet4s, the parallel one the Group API.
    val viaParquet4s = repo.readContent(file, ReadConfig(columns = Some(flat))).get.rows
    val viaGroup     =
      repo.readContent(file, ReadConfig(columns = Some(flat), parallelism = 4)).get.rows
    viaParquet4s shouldBe viaGroup
    // With the LIST column, the sequential read takes the Group API too.
    repo.readContent(file, ReadConfig()).get.rows.map(_ - "tags") shouldBe viaParquet4s
    val first = viaParquet4s.head
    first("u") shouldBe CellValue.Bytes(
      scala.collection.immutable.ArraySeq.from((0 until 16).map(i => (i * 17).toByte))
    )
    first("h") shouldBe CellValue.Bytes(
      scala.collection.immutable.ArraySeq(0xde, 0xad, 0xbe, 0xef).map(_.toByte)
    )
    first("raw") shouldBe a[CellValue.Bytes]
    first("attrs") shouldBe CellValue.Null
    first("d") shouldBe CellValue.Dec(BigDecimal("123.45"))
  }

  // A file whose LIST column sends a sequential read through the Group API.
  private def writeFilterable(): ParquetFile =
    val schema = MessageTypeParser.parseMessageType(
      """message m {
        |  required int64 id;
        |  optional binary name (STRING);
        |  optional group tags (LIST) { repeated group list { optional binary element (STRING); } }
        |}""".stripMargin
    )
    val f = Files.createTempFile("parqueteer_filterable_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(schema).build()
    try
      List("alpha", "beta", "apple", "avocado", "berry").zipWithIndex.foreach { (name, i) =>
        val g = new SimpleGroupFactory(schema).newGroup().append("id", i + 1L).append("name", name)
        g.addGroup("tags").addGroup("list").append("element", name.take(1))
        writer.write(g)
      }
    finally writer.close()
    ParquetFile(LocalPath(f.getAbsolutePath))

  private def ids(rows: List[Map[String, CellValue]]) = rows.map(_("id"))

  private def idList(values: Long*) = values.map(CellValue.I64(_)).toList

  "a file with a LIST column" should "apply --filter and --limit on every read path" in {
    val file = writeFilterable()
    List(1, 4).foreach { parallelism =>
      def read(filter: Option[String], maxRows: Option[Long]) =
        repo
          .readContent(
            file,
            ReadConfig(filter = filter, maxRows = maxRows, parallelism = parallelism)
          )
          .get
      ids(read(Some("""name LIKE "a%""""), None).rows) shouldBe idList(1, 3, 4)
      ids(read(Some("""id > 2 AND name NOT LIKE "b%""""), None).rows) shouldBe idList(3, 4)
      read(Some("""name LIKE "a%""""), None).rows.head("tags") shouldBe
        CellValue.Arr(Vector(CellValue.Str("a")))
      // Exactly as many matches as the limit: complete; one more: partial.
      val exact = read(Some("id >= 3"), Some(3L))
      (ids(exact.rows), exact.isPartial) shouldBe (idList(3, 4, 5), false)
      val cut = read(Some("id >= 3"), Some(2L))
      (ids(cut.rows), cut.isPartial) shouldBe (idList(3, 4), true)
      val all = read(None, Some(5L))
      (ids(all.rows), all.isPartial) shouldBe (idList(1, 2, 3, 4, 5), false)
      val some = read(None, Some(4L))
      (ids(some.rows), some.isPartial) shouldBe (idList(1, 2, 3, 4), true)
      read(Some("id > 9"), Some(2L)).rows shouldBe Nil
    }
    def stream(config: ReadConfig) =
      val rows  = List.newBuilder[Map[String, CellValue]]
      val count = repo.streamContent(file, config)(rows += _).get
      (count, ids(rows.result()))
    stream(ReadConfig(filter = Some("""name LIKE "a%""""))) shouldBe (3L, idList(1, 3, 4))
    stream(ReadConfig(filter = Some("""name LIKE "a%""""), maxRows = Some(2L))) shouldBe
      (2L, idList(1, 3))
    stream(ReadConfig(filter = Some("id <= 2"))) shouldBe (2L, idList(1, 2))
    stream(ReadConfig(maxRows = Some(5L))) shouldBe (5L, idList(1, 2, 3, 4, 5))
  }

  // Legacy LIST layouts the Parquet spec's backward-compatibility rules read
  // as lists: the repeated field itself is the element.
  private val legacy = MessageTypeParser.parseMessageType(
    """message m {
      |  optional group a (LIST) { repeated int32 array; }
      |  optional group b (LIST) { repeated group array { optional int32 x; } }
      |  optional group c (LIST) { repeated group c_tuple { optional int32 x; } }
      |  optional group d (LIST) { repeated group list { optional int32 x; optional binary y (STRING); } }
      |  optional group e (LIST) { repeated group b { repeated int32 c; } }
      |  optional group f (LIST) { repeated group array (LIST) { repeated int32 array; } }
      |}""".stripMargin
  )

  private def writeLegacy(): String =
    val f = Files.createTempFile("parqueteer_legacy_list_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(legacy).build()
    try
      val g = new SimpleGroupFactory(legacy).newGroup()
      val a = g.addGroup("a")
      a.append("array", 1).append("array", 2)
      val b = g.addGroup("b")
      b.addGroup("array").append("x", 1)
      b.addGroup("array").append("x", 2)
      g.addGroup("c").addGroup("c_tuple").append("x", 3)
      val d = g.addGroup("d")
      d.addGroup("list").append("x", 4).append("y", "p")
      d.addGroup("list").append("x", 5)
      // Spec rule 3: a repeated group whose one field is repeated is the
      // element, a struct holding that field as a list: [{"c":[1,2]},{"c":[3]}].
      val e = g.addGroup("e")
      e.addGroup("b").append("c", 1).append("c", 2)
      e.addGroup("b").append("c", 3)
      val f = g.addGroup("f")
      f.addGroup("array").append("array", 1).append("array", 2)
      f.addGroup("array").append("array", 3)
      writer.write(g)
    finally writer.close()
    f.getAbsolutePath

  private lazy val listOfLists = CellValue.Arr(
    Vector(
      CellValue.Arr(Vector(CellValue.I32(1), CellValue.I32(2))),
      CellValue.Arr(Vector(CellValue.I32(3)))
    )
  )

  private def struct(fields: (String, CellValue)*) =
    CellValue.Struct(scala.collection.immutable.VectorMap(fields*))

  private val legacyExpected = Map(
    "a" -> CellValue.Arr(Vector(CellValue.I32(1), CellValue.I32(2))),
    "b" -> CellValue.Arr(Vector(struct("x" -> CellValue.I32(1)), struct("x" -> CellValue.I32(2)))),
    "c" -> CellValue.Arr(Vector(struct("x" -> CellValue.I32(3)))),
    "d" -> CellValue.Arr(
      Vector(
        struct("x" -> CellValue.I32(4), "y" -> CellValue.Str("p")),
        struct("x" -> CellValue.I32(5), "y" -> CellValue.Null)
      )
    ),
    "e" -> CellValue.Arr(
      Vector(
        struct("c" -> CellValue.Arr(Vector(CellValue.I32(1), CellValue.I32(2)))),
        struct("c" -> CellValue.Arr(Vector(CellValue.I32(3))))
      )
    ),
    "f" -> listOfLists
  )

  "legacy LIST layouts" should "decode as lists, sequentially and in parallel" in {
    val path = writeLegacy()
    List(1, 4).foreach { parallelism =>
      repo
        .readContent(ParquetFile(LocalPath(path)), ReadConfig(parallelism = parallelism))
        .get
        .rows
        .head shouldBe legacyExpected
    }
    // Also when projected to the rule-3 column alone.
    repo
      .readContent(ParquetFile(LocalPath(path)), ReadConfig(columns = Some(List("e"))))
      .get
      .rows
      .head shouldBe Map("e" -> legacyExpected("e"))
  }

  it should "have write types, so convert copies them as standard lists" in {
    val path = writeLegacy()
    repo
      .readSchemaFields(ParquetFile(LocalPath(path)))
      .get
      .map(f => f.name -> f.dataType) shouldBe List(
      "a" -> "LIST<INT32>",
      "b" -> "LIST<STRUCT<x:INT32>>",
      "c" -> "LIST<STRUCT<x:INT32>>",
      "d" -> "LIST<STRUCT<x:INT32,y:STRING>>",
      "e" -> "LIST<STRUCT<c:LIST<INT32>>>",
      "f" -> "LIST<LIST<INT32>>"
    )
    val out = Files.createTempFile("parqueteer_legacy_copy_", ".parquet").toFile
    out.delete()
    out.deleteOnExit()
    val service = new io.github.yusukensanta.parqueteer.core.services.ParquetService(repo)
    service.convertParquetFile(path, out.getAbsolutePath, ConversionConfig()) shouldBe Right(1L)
    // Rewritten as standard 3-level lists (of lists).
    repo
      .readSchemaFields(ParquetFile(LocalPath(out.getAbsolutePath)))
      .get
      .map(_.dataType) shouldBe List(
      "LIST<INT32>",
      "LIST<STRUCT<x:INT32>>",
      "LIST<STRUCT<x:INT32>>",
      "LIST<STRUCT<x:INT32,y:STRING>>",
      "LIST<STRUCT<c:LIST<INT32>>>",
      "LIST<LIST<INT32>>"
    )
    service
      .getFileInfo(out.getAbsolutePath)
      .toOption
      .get
      .schema
      .get
      .columns
      .map(_.name) should contain(
      "e.list.element.c.list.element"
    )
    repo
      .readContent(ParquetFile(LocalPath(out.getAbsolutePath)), ReadConfig())
      .get
      .rows
      .head shouldBe
      legacyExpected
  }

  // Repeated fields nested in records, at any depth: each is a list of its
  // values, as pyarrow reads them, on every read path.
  private val nestedRepeated = MessageTypeParser.parseMessageType(
    """message m {
      |  optional group n1 (LIST) { repeated group b { repeated group c { repeated int32 d; } } }
      |  optional group n2 (LIST) { repeated group b { repeated group c { repeated group e { repeated int32 d; } } } }
      |  optional group n3 (LIST) { repeated group list { optional int32 x; repeated int32 y; } }
      |  optional group n4 (LIST) { repeated group list { optional group element { repeated int32 y; optional int32 z; } } }
      |  optional group n5 { optional int32 k; repeated group r { optional int32 v; } }
      |  optional group n6 (LIST) { repeated group list { optional int32 foo; } }
      |}""".stripMargin
  )

  private def writeNestedRepeated(): String =
    val f = Files.createTempFile("parqueteer_nested_repeated_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer =
      ExampleParquetWriter
        .builder(new HadoopPath(f.getAbsolutePath))
        .withType(nestedRepeated)
        .build()
    try
      val factory = new SimpleGroupFactory(nestedRepeated)
      val g       = factory.newGroup()
      g.addGroup("n1").addGroup("b").addGroup("c").append("d", 1).append("d", 2).append("d", 3)
      g.addGroup("n2")
        .addGroup("b")
        .addGroup("c")
        .addGroup("e")
        .append("d", 1)
        .append("d", 2)
        .append("d", 3)
      g.addGroup("n3").addGroup("list").append("x", 1).append("y", 1).append("y", 2)
      g.addGroup("n4")
        .addGroup("list")
        .addGroup("element")
        .append("y", 7)
        .append("y", 8)
        .append("z", 9)
      val n5 = g.addGroup("n5").append("k", 1)
      n5.addGroup("r").append("v", 1)
      n5.addGroup("r").append("v", 2)
      val n6 = g.addGroup("n6")
      n6.addGroup("list").append("foo", 1)
      n6.addGroup("list")
      writer.write(g)
      // A nested repeated field with no values is an empty list.
      val empty = factory.newGroup()
      empty.addGroup("n3").addGroup("list").append("x", 2)
      empty.addGroup("n5").append("k", 2)
      writer.write(empty)
    finally writer.close()
    end try
    f.getAbsolutePath
  end writeNestedRepeated

  private def ints(values: Int*) = CellValue.Arr(values.map(CellValue.I32(_)).toVector)

  private val nestedRepeatedExpected = List(
    Map(
      "n1" -> CellValue.Arr(
        Vector(struct("c" -> CellValue.Arr(Vector(struct("d" -> ints(1, 2, 3))))))
      ),
      "n2" -> CellValue.Arr(
        Vector(
          struct(
            "c" -> CellValue.Arr(
              Vector(struct("e" -> CellValue.Arr(Vector(struct("d" -> ints(1, 2, 3))))))
            )
          )
        )
      ),
      "n3" -> CellValue.Arr(Vector(struct("x" -> CellValue.I32(1), "y" -> ints(1, 2)))),
      "n4" -> CellValue.Arr(Vector(struct("y" -> ints(7, 8), "z" -> CellValue.I32(9)))),
      "n5" -> struct(
        "k" -> CellValue.I32(1),
        "r" -> CellValue.Arr(
          Vector(struct("v" -> CellValue.I32(1)), struct("v" -> CellValue.I32(2)))
        )
      ),
      "n6" -> CellValue.Arr(Vector(CellValue.I32(1), CellValue.Null))
    ),
    Map(
      "n1" -> CellValue.Null,
      "n2" -> CellValue.Null,
      "n3" -> CellValue.Arr(Vector(struct("x" -> CellValue.I32(2), "y" -> ints()))),
      "n4" -> CellValue.Null,
      "n5" -> struct("k" -> CellValue.I32(2), "r" -> CellValue.Arr(Vector.empty)),
      "n6" -> CellValue.Null
    )
  )

  "repeated fields nested in records" should "decode as complete lists on every read path" in {
    val file = ParquetFile(LocalPath(writeNestedRepeated()))
    List(1, 4).foreach { parallelism =>
      repo.readContent(file, ReadConfig(parallelism = parallelism)).get.rows shouldBe
        nestedRepeatedExpected
      val streamed = List.newBuilder[Map[String, CellValue]]
      repo.streamContent(file, ReadConfig(parallelism = parallelism))(streamed += _).get shouldBe 2L
      streamed.result() shouldBe nestedRepeatedExpected
      List("n1", "n2", "n3", "n4", "n5", "n6").foreach { column =>
        repo
          .readContent(file, ReadConfig(columns = Some(List(column)), parallelism = parallelism))
          .get
          .rows shouldBe nestedRepeatedExpected.map(row => Map(column -> row(column)))
      }
    }
  }

  it should "have write types, so convert copies them as standard lists" in {
    val path  = writeNestedRepeated()
    val types = List(
      "n1" -> "LIST<STRUCT<c:LIST<STRUCT<d:LIST<INT32>>>>>",
      "n2" -> "LIST<STRUCT<c:LIST<STRUCT<e:LIST<STRUCT<d:LIST<INT32>>>>>>>",
      "n3" -> "LIST<STRUCT<x:INT32,y:LIST<INT32>>>",
      "n4" -> "LIST<STRUCT<y:LIST<INT32>,z:INT32>>",
      "n5" -> "STRUCT<k:INT32,r:LIST<STRUCT<v:INT32>>>",
      "n6" -> "LIST<INT32>"
    )
    repo.readSchemaFields(ParquetFile(LocalPath(path))).get.map(f => f.name -> f.dataType) shouldBe
      types
    val out = Files.createTempFile("parqueteer_nested_repeated_copy_", ".parquet").toFile
    out.delete()
    out.deleteOnExit()
    val service = new io.github.yusukensanta.parqueteer.core.services.ParquetService(repo)
    service.convertParquetFile(path, out.getAbsolutePath, ConversionConfig()) shouldBe Right(2L)
    val copy = ParquetFile(LocalPath(out.getAbsolutePath))
    repo.readSchemaFields(copy).get.map(f => f.name -> f.dataType) shouldBe types
    List(1, 4).foreach { parallelism =>
      repo.readContent(copy, ReadConfig(parallelism = parallelism)).get.rows shouldBe
        nestedRepeatedExpected
    }
  }
end NestedSchemaFileTest
