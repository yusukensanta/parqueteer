package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.scalacheck.{Gen, Shrink}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import java.math.{BigDecimal as JBigDecimal, BigInteger}
import java.nio.file.Files
import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate}
import scala.collection.immutable.{ArraySeq, VectorMap}
import scala.util.Using

/**
 * Sequential, parallel and streaming reads return the same rows for generated files. Each generated value comes with
 * the cell it must decode to, so a rule that is wrong on every path fails too.
 */
class ReadPathEquivalenceTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val repo = new HadoopParquetRepository()

  /** One value: how to add it to a record, and the cell a read must return for it. */
  private case class Value(add: Group => Unit, cell: CellValue)

  /** A column type: its declaration in a message type, and its non-null values, both by field name. */
  private case class Kind(
      label: String,
      declare: (String, String) => String,
      values: String => Gen[Value]
  )

  private def leaf[A](physical: String, annotation: String, gen: Gen[A])(
      add: (Group, String, A) => Unit
  )(cell: A => CellValue): Kind =
    val suffix = if annotation.isEmpty then "" else s" ($annotation)"
    Kind(
      s"$physical$suffix",
      (repetition, name) => s"$repetition $physical $name$suffix;",
      name => gen.map(a => Value(add(_, name, a), cell(a)))
    )

  private val ints = Gen.oneOf(Gen.choose(Int.MinValue, Int.MaxValue), Gen.oneOf(0, -1, 1))

  private val longs = Gen.oneOf(
    Gen.choose(Long.MinValue, Long.MaxValue),
    Gen.oneOf(0L, -1L, 1L, Long.MinValue, Long.MaxValue)
  )
  private val texts = Gen.oneOf(Gen.alphaNumStr, Gen.oneOf("", "日本語", "a,b\n\"c\"", "é"))

  private def byteArrays(length: Gen[Int]): Gen[Array[Byte]] =
    length.flatMap(n => Gen.listOfN(n, Gen.choose(-128, 127).map(_.toByte))).map(_.toArray)

  private def int32(annotation: String, gen: Gen[Int] = ints)(cell: Int => CellValue): Kind =
    leaf("int32", annotation, gen)((g, n, v) => g.add(n, v))(cell)

  private def int64(annotation: String, gen: Gen[Long] = longs)(cell: Long => CellValue): Kind =
    leaf("int64", annotation, gen)((g, n, v) => g.add(n, v))(cell)

  private def text(annotation: String): Kind =
    leaf("binary", annotation, texts)((g, n, v) => g.add(n, v))(CellValue.Str(_))

  private def bytes(physical: String, annotation: String, length: Gen[Int]): Kind =
    leaf(physical, annotation, byteArrays(length))((g, n, v) =>
      g.add(n, Binary.fromConstantByteArray(v))
    )(v => CellValue.Bytes(ArraySeq.unsafeWrapArray(v)))

  private def decimal(unscaled: BigInteger, scale: Int): CellValue =
    CellValue.Dec(BigDecimal(new JBigDecimal(unscaled, scale)))

  // The unscaled value in `length` bytes, or in as few as it needs.
  private def bytesDecimal(physical: String, annotation: String, scale: Int, length: Option[Int]) =
    leaf(physical, annotation, Gen.choose(-(1L << 60), 1L << 60).map(BigInteger.valueOf))(
      (g, n, v) =>
        val minimal = v.toByteArray
        val sign    = (if v.signum < 0 then -1 else 0).toByte
        g.add(
          n,
          Binary.fromConstantByteArray(length.fold(minimal)(minimal.reverse.padTo(_, sign).reverse))
        )
    )(decimal(_, scale))

  private val leaves: List[Kind] = List(
    leaf("boolean", "", Gen.oneOf(true, false))((g, n, v) => g.add(n, v))(CellValue.Bool(_)),
    leaf("float", "", Gen.choose(-1e6f, 1e6f))((g, n, v) => g.add(n, v))(CellValue.F32(_)),
    leaf("double", "", Gen.choose(-1e12, 1e12))((g, n, v) => g.add(n, v))(CellValue.F64(_)),
    int32("")(CellValue.I32(_)),
    int32("INTEGER(8,true)", Gen.choose(-128, 127))(CellValue.I32(_)),
    int32("INTEGER(16,false)", Gen.choose(0, 65535))(CellValue.I32(_)),
    int32("INTEGER(32,false)")(CellValue.I32(_)),
    int32("DATE", Gen.choose(-1000000, 1000000))(d => CellValue.Date(LocalDate.ofEpochDay(d))),
    int32("TIME(MILLIS,true)", Gen.choose(0, 86399999))(CellValue.I32(_)),
    int32("DECIMAL(9,2)", Gen.choose(-999999999, 999999999))(v =>
      decimal(BigInteger.valueOf(v), 2)
    ),
    int64("")(CellValue.I64(_)),
    int64("INTEGER(64,false)")(CellValue.I64(_)),
    int64("TIME(MICROS,true)", Gen.choose(0L, 86399999999L))(CellValue.I64(_)),
    int64("TIME(NANOS,false)", Gen.choose(0L, 86399999999999L))(CellValue.I64(_)),
    int64("TIMESTAMP(MILLIS,true)")(v => CellValue.Ts(Instant.ofEpochMilli(v))),
    int64("TIMESTAMP(MICROS,false)")(v => CellValue.Ts(Instant.EPOCH.plus(v, ChronoUnit.MICROS))),
    int64("TIMESTAMP(NANOS,true)")(v => CellValue.Ts(Instant.EPOCH.plusNanos(v))),
    int64("DECIMAL(18,4)", Gen.choose(-999999999999999999L, 999999999999999999L))(v =>
      decimal(BigInteger.valueOf(v), 4)
    ),
    text("STRING"),
    text("ENUM"),
    text("JSON"),
    bytes("binary", "", Gen.choose(0, 12)),
    bytes("binary", "BSON", Gen.choose(0, 12)),
    bytes("fixed_len_byte_array(5)", "", 5),
    bytes("fixed_len_byte_array(16)", "UUID", 16),
    bytes("fixed_len_byte_array(2)", "FLOAT16", 2),
    bytes("fixed_len_byte_array(12)", "INTERVAL", 12),
    bytesDecimal("binary", "DECIMAL(30,3)", 3, None),
    bytesDecimal("fixed_len_byte_array(16)", "DECIMAL(38,9)", 9, Some(16)),
    leaf("int96", "", Gen.zip(Gen.choose(-100000, 100000), Gen.choose(0L, 86399999999999L))) {
      case (g, n, (day, nanos)) =>
        val buf = java.nio.ByteBuffer.allocate(12).order(java.nio.ByteOrder.LITTLE_ENDIAN)
        buf.putLong(nanos).putInt(2440588 + day)
        g.add(n, Binary.fromConstantByteArray(buf.array))
    }((day, nanos) => CellValue.Ts(Instant.EPOCH.plus(day, ChronoUnit.DAYS).plusNanos(nanos)))
  )

  private def struct(fields: List[Kind]): Kind =
    val named = fields.zipWithIndex.map((k, i) => s"f$i" -> k)
    Kind(
      s"STRUCT<${fields.map(_.label).mkString(",")}>",
      (repetition, name) =>
        s"$repetition group $name { ${named.map((n, k) => k.declare("optional", n)).mkString(" ")} }",
      name =>
        inOrder(named.map((n, k) => Gen.option(k.values(n)))).map { values =>
          Value(
            g =>
              val inner = g.addGroup(name)
              values.foreach(_.foreach(_.add(inner)))
            ,
            CellValue.Struct(VectorMap.from(named.map(_._1).zip(values.map(cellOf))))
          )
        }
    )

  private def list(element: Kind): Kind =
    Kind(
      s"LIST<${element.label}>",
      (repetition, name) =>
        s"$repetition group $name (LIST) { repeated group list { ${element.declare("optional", "element")} } }",
      name =>
        Gen.choose(0, 3).flatMap(Gen.listOfN(_, Gen.option(element.values("element")))).map {
          values =>
            Value(
              g =>
                val inner = g.addGroup(name)
                values.foreach { v =>
                  val wrapper = inner.addGroup("list")
                  v.foreach(_.add(wrapper))
                }
              ,
              CellValue.Arr(values.map(cellOf).toVector)
            )
        }
    )

  // parqueteer reads a MAP as null, with or without a value field.
  private def map(valueField: String)(addValue: Group => Unit): Kind =
    Kind(
      s"MAP<$valueField>",
      (repetition, name) =>
        s"$repetition group $name (MAP) { repeated group key_value { required binary key (STRING); $valueField } }",
      name =>
        Gen.choose(0, 3).map { n =>
          Value(
            g =>
              val inner = g.addGroup(name)
              (1 to n).foreach(i => addValue(inner.addGroup("key_value").append("key", s"k$i")))
            ,
            CellValue.Null
          )
        }
    )

  private val keyOnlyMap = map("")(_ => ())
  private val fullMap    = map("optional int32 value;")(_.add("value", 1))

  private def inOrder[A](gens: List[Gen[A]]): Gen[List[A]] =
    gens.foldRight(Gen.const(List.empty[A]))((g, rest) => g.flatMap(a => rest.map(a :: _)))

  private def cellOf(value: Option[Value]): CellValue = value.fold(CellValue.Null)(_.cell)

  private val anyLeaf  = Gen.oneOf(leaves)
  private val leafList = Gen.choose(1, 3).flatMap(Gen.listOfN(_, anyLeaf))

  private val nested: Gen[Kind] = Gen.oneOf(
    leafList.map(struct),
    leafList.map(ls => struct(List(struct(ls)))),
    anyLeaf.map(list),
    anyLeaf.map(l => list(list(l))),
    leafList.map(ls => list(struct(ls))),
    leafList.map(ls => struct(list(ls.head) :: ls.tail)),
    Gen.oneOf(keyOnlyMap, fullMap)
  )

  /** Rows of a file with an `id` column (1, 2, ...) and the generated columns `c0`, `c1`, ... */
  private case class Dataset(
      schema: MessageType,
      rows: List[(Group => Unit, List[(String, CellValue)])]
  )

  private def tableOf(kinds: List[Kind]): Gen[Dataset] =
    val columns = kinds.zipWithIndex.map((k, i) => s"c$i" -> k)
    val fields  = columns.map((n, k) => k.declare("optional", n)).mkString(" ")
    val row     = inOrder(
      columns.map((n, k) => Gen.frequency(4 -> k.values(n).map(Some(_)), 1 -> None))
    )
    for
      distinct <- Gen.choose(1, 20).flatMap(Gen.listOfN(_, row))
      // A few hundred rows make several row groups: parquet-mr checks the size every 100 records.
      count <- Gen.oneOf(Gen.choose(1, 30), Gen.choose(150, 350))
    yield Dataset(
      MessageTypeParser.parseMessageType(s"message m { required int64 id; $fields }"),
      (1 to count).toList.map { i =>
        val values = distinct(i % distinct.size)
        val add    = (g: Group) =>
          g.add("id", i.toLong)
          values.foreach(_.foreach(_.add(g)))
        add -> (("id" -> CellValue.I64(i.toLong)) :: columns.map(_._1).zip(values.map(cellOf)))
      }
    )

  private def withFile[A](table: Dataset, dictionary: Boolean)(use: ParquetFile => A): A =
    val f = Files.createTempFile("parqueteer_paths_", ".parquet")
    Files.delete(f)
    try
      Using.resource(
        ExampleParquetWriter
          .builder(new HadoopPath(f.toString))
          .withType(table.schema)
          .withRowGroupSize(1L)
          .withDictionaryEncoding(dictionary)
          .build()
      ) { w =>
        val factory = new SimpleGroupFactory(table.schema)
        table.rows.foreach { (add, _) =>
          val g = factory.newGroup()
          add(g)
          w.write(g)
        }
      }
      use(ParquetFile(LocalPath(f.toString)))
    finally
      Files.deleteIfExists(f)
      Files.deleteIfExists(f.resolveSibling(s".${f.getFileName}.crc"))

  // Rows as lists, so that the column order counts too.
  private def checkAllPaths(
      file: ParquetFile,
      config: ReadConfig,
      expected: List[List[(String, CellValue)]]
  ): Unit =
    val sequential = repo.readContent(file, config.copy(parallelism = 1)).get
    val parallel   = repo.readContent(file, config.copy(parallelism = 4)).get
    val streamed   = List.newBuilder[Map[String, CellValue]]
    repo.streamContent(file, config)(streamed += _).get
    withClue("sequential: ")(sequential.rows.map(_.toList) shouldBe expected)
    withClue("parallel: ")(parallel.rows.map(_.toList) shouldBe expected)
    withClue("streaming: ")(streamed.result().map(_.toList) shouldBe expected)
    sequential.isPartial shouldBe parallel.isPartial

  // A smaller case would drop columns or values the expected cells depend on.
  given noShrink[A]: Shrink[A] = Shrink.shrinkAny

  private val generated: Gen[(Dataset, Boolean, Int)] = for
    flat       <- Gen.choose(1, 5).flatMap(Gen.listOfN(_, anyLeaf))
    groups     <- Gen.choose(0, 2).flatMap(Gen.listOfN(_, nested))
    table      <- tableOf(flat ++ groups)
    dictionary <- Gen.oneOf(true, false)
    pick       <- Gen.choose(1, table.rows.size)
  yield (table, dictionary, pick)

  "Sequential, parallel and streaming reads" should "return the same, correct rows for any schema" in
    forAll(generated, minSuccessful(150)) { (table, dictionary, pick) =>
      withClue(s"${table.schema}\n") {
        withFile(table, dictionary) { file =>
          val rows = table.rows.map(_._2)
          checkAllPaths(file, ReadConfig(), rows)
          checkAllPaths(file, ReadConfig(maxRows = Some(pick.toLong)), rows.take(pick))
          // The filter column is left out of the requested columns.
          checkAllPaths(
            file,
            ReadConfig(
              columns = Some(List("c0")),
              filter = Some(s"id >= $pick"),
              maxRows = Some(7L)
            ),
            rows.drop(pick - 1).take(7).map(_.filter(_._1 == "c0"))
          )
        }
      }
    }

  // The property picks column types at random; this reads every one of them on each run.
  it should "return the same, correct rows for a column of every type" in {
    val kinds =
      leaves ++ List(struct(leaves), list(struct(leaves)), keyOnlyMap, fullMap) ++ leaves.map(list)
    forAll(tableOf(kinds), minSuccessful(5)) { table =>
      withFile(table, dictionary = true)(checkAllPaths(_, ReadConfig(), table.rows.map(_._2)))
    }
  }

  private def checkOnly(kind: Kind): Unit =
    forAll(tableOf(List(kind)), minSuccessful(5)) { table =>
      withFile(table, dictionary = true)(checkAllPaths(_, ReadConfig(), table.rows.map(_._2)))
    }

  it should "read a key-only MAP as null in a file without a LIST column" in checkOnly(keyOnlyMap)

  it should "read a DECIMAL stored as BINARY in a file without a LIST column" in
    checkOnly(bytesDecimal("binary", "DECIMAL(30,3)", 3, None))

  it should "return the first value of a repeated top-level column, or null when it has none" in {
    val schema =
      MessageTypeParser.parseMessageType("message m { required int64 id; repeated int32 r; }")
    val rows = List(Nil, List(5), List(7, 8, 9)).zipWithIndex.map { (values, i) =>
      val add = (g: Group) =>
        g.add("id", i.toLong)
        values.foreach(g.add("r", _))
      add -> List(
        "id" -> CellValue.I64(i.toLong),
        "r"  -> values.headOption.fold(CellValue.Null)(CellValue.I32(_))
      )
    }
    withFile(Dataset(schema, rows), dictionary = true)(
      checkAllPaths(_, ReadConfig(), rows.map(_._2))
    )
  }

  // Hadoop's convention hides files whose name starts with `_` or `.` when it lists a directory;
  // a file that was named, or matched by a glob, is read.
  it should "read files whose name starts with an underscore or a dot, by name and by glob" in {
    val dir = Files.createTempDirectory("parqueteer_hidden_")
    try
      val service = io.github.yusukensanta.parqueteer.core.services.ParquetService(repo)
      val names   = List("_x.parquet", ".x.parquet", "x.parquet")
      names.zipWithIndex.foreach { (name, i) =>
        val file = ParquetFile(LocalPath(dir.resolve(name).toString))
        val row  = List("id" -> CellValue.I64(i.toLong))
        repo.writeContent(file.location, List(row.toMap), None).get
        withClue(s"$name: ") {
          checkAllPaths(file, ReadConfig(), List(row))
          val copy = dir.resolve(s"copy$i.out").toString
          service.convertParquetFile(file.location.path, copy, ConversionConfig()) shouldBe Right(
            1L
          )
        }
      }
      val matched = repo.globStatus(LocalPath(dir.resolve("*.parquet").toString)).get
      matched.map(l => new java.io.File(l.path).getName).toSet shouldBe names.toSet
    finally
      Using.resource(Files.list(dir))(_.forEach(Files.delete(_)))
      Files.delete(dir)
  }
end ReadPathEquivalenceTest
