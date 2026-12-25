package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.filters.FilterParser
import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import java.math.{BigDecimal as JBigDecimal, BigInteger}
import java.nio.file.Files
import scala.util.Using

/**
 * Numeric literals in --filter against every numeric physical type, read back sequentially and in parallel.
 * The expected rows come from comparing exact decimal values, so a wrong conversion shows as a wrong row.
 */
class NumericFilterReadTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val repo = new HadoopParquetRepository()

  // parquet4s cannot decode a DECIMAL stored as BINARY (#680), so that column goes in a file with a
  // LIST column, which a sequential read decodes through the Group API.
  private def schemaOf(binaryDecimal: Boolean): MessageType =
    val extra =
      if binaryDecimal then
        "optional binary decbin (DECIMAL(30,3)); " +
          "optional group l (LIST) { repeated group list { optional int32 element; } }"
      else ""
    MessageTypeParser.parseMessageType(s"""
    message m {
      required int64 id;
      optional int32 i32;
      optional int64 i64;
      optional int32 u32 (INTEGER(32,false));
      optional int64 u64 (INTEGER(64,false));
      optional float f;
      optional double d;
      optional int32 dec32 (DECIMAL(5,3));
      optional int64 dec64 (DECIMAL(18,3));
      optional fixed_len_byte_array(9) decfix (DECIMAL(20,3));
      optional group n { optional int32 k; optional double x; }
      $extra
    }""")

  private val schema = schemaOf(binaryDecimal = true)

  private val RowCount = 1000

  // -50.0 to 49.9 in steps of 0.1, so integer columns hold every value ten times; every 7th row is null.
  private def tenths(i: Int): Option[Int] = if i % 7 == 0 then None else Some(i - 501)

  private def whole(t: Int): Int = Math.floorDiv(t, 10)

  private def decimal(t: Int): JBigDecimal = JBigDecimal.valueOf(t.toLong, 1)

  private val u32Base = 2147483648L // 2^31: stored as a negative int
  private val u64Base = new BigInteger("9223372036854775808")

  // The value each column holds for a row, as an exact decimal.
  private val columns: Map[String, Int => JBigDecimal] = Map(
    "i32"    -> (t => JBigDecimal.valueOf(whole(t).toLong)),
    "i64"    -> (t => JBigDecimal.valueOf(whole(t).toLong)),
    "u32"    -> (t => JBigDecimal.valueOf(u32Base + whole(t))),
    "u64"    -> (t => new JBigDecimal(u64Base.add(BigInteger.valueOf(whole(t).toLong)))),
    "f"      -> (t => new JBigDecimal((whole(t) / 4.0f).toDouble)),
    "d"      -> (t => new JBigDecimal(whole(t) / 4.0)),
    "dec32"  -> decimal,
    "dec64"  -> decimal,
    "decbin" -> decimal,
    "decfix" -> decimal,
    "n.k"    -> (t => JBigDecimal.valueOf(whole(t).toLong)),
    "n.x"    -> (t => new JBigDecimal(whole(t) / 4.0))
  )

  private def fixed(v: BigInteger, length: Int): Binary =
    val bytes = v.toByteArray
    val pad   = Array.fill[Byte](length - bytes.length)(if v.signum < 0 then -1 else 0)
    Binary.fromConstantByteArray(pad ++ bytes)

  // About ten row groups: parquet-mr checks the 1-byte row-group size every 100 records.
  private lazy val flatFile       = writeFile(binaryDecimal = false)
  private lazy val fileWithBinary = writeFile(binaryDecimal = true)

  private def writeFile(binaryDecimal: Boolean): LocalPath =
    val schema = schemaOf(binaryDecimal)
    val f      = Files.createTempFile("parqueteer_numeric_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val factory = new SimpleGroupFactory(schema)
    Using.resource(
      ExampleParquetWriter
        .builder(new HadoopPath(f.getAbsolutePath))
        .withType(schema)
        .withRowGroupSize(1L)
        .build()
    ) { w =>
      (1 to RowCount).foreach { i =>
        val g: Group = factory.newGroup().append("id", i.toLong)
        val n        = g.addGroup("n")
        tenths(i).foreach { t =>
          val unscaled = BigInteger.valueOf(t * 100L)
          g.add("i32", whole(t))
          g.add("i64", whole(t).toLong)
          g.add("u32", (u32Base + whole(t)).toInt)
          g.add("u64", u64Base.add(BigInteger.valueOf(whole(t).toLong)).longValue)
          g.add("f", whole(t) / 4.0f)
          g.add("d", whole(t) / 4.0)
          g.add("dec32", unscaled.intValue)
          g.add("dec64", unscaled.longValue)
          if binaryDecimal then g.add("decbin", Binary.fromConstantByteArray(unscaled.toByteArray))
          g.add("decfix", fixed(unscaled, 9))
          n.add("k", whole(t))
          n.add("x", whole(t) / 4.0)
        }
        w.write(g)
      }
    }
    LocalPath(f.getAbsolutePath)

  end writeFile

  private def ids(file: LocalPath, filter: String, parallelism: Int): List[Long] =
    repo
      .readContent(ParquetFile(file), ReadConfig(filter = Some(filter), parallelism = parallelism))
      .get
      .rows
      .map(_("id"))
      .collect { case CellValue.I64(l) => l }

  private def check(filter: String, col: String, nulls: Boolean)(p: JBigDecimal => Boolean): Unit =
    val value    = columns(col)
    val expected = (1 to RowCount).toList.collect {
      case i if tenths(i).fold(nulls)(t => p(value(t))) => i.toLong
    }
    for parallelism <- List(1, 4) do
      withClue(s"$filter with --parallel $parallelism: ") {
        ids(
          if col == "decbin" then fileWithBinary else flatFile,
          filter,
          parallelism
        ) shouldBe expected
      }

  // Literals inside each column's range, on and between its values, and far outside it.
  private def literals(col: String): List[String] =
    val base = col match
      case "u32" => List("2147483648", "2147483640", "2147483650.5")
      case "u64" => List("9223372036854775807", "9223372036854775810.0", "9223372036854775810.5")
      case _     => List("0", "25", "-3", "2.5", "-2.5", "0.1", "-12.34567")
    base ++ List("9000000000", "-9000000000", "1.0e30", "-1.0e30", "1.0e400", "-1.0e400")

  private val comparisons: List[(String, Int => Boolean)] = List(
    ">"  -> (_ > 0),
    ">=" -> (_ >= 0),
    "<"  -> (_ < 0),
    "<=" -> (_ <= 0)
  )

  "A numeric literal" should "compare by value with a column of any numeric type" in {
    for
      col <- columns.keys
      lit <- literals(col)
      v = new JBigDecimal(lit)
    do
      comparisons.foreach { case (op, holds) =>
        check(s"$col $op $lit", col, nulls = false)(x => holds(x.compareTo(v)))
        check(s"NOT ($col $op $lit)", col, nulls = false)(x => !holds(x.compareTo(v)))
      }
      check(s"$col = $lit", col, nulls = false)(_.compareTo(v) == 0)
      // As for the other column types, != and NOT ( = ) keep nulls.
      check(s"$col != $lit", col, nulls = true)(_.compareTo(v) != 0)
      check(s"NOT ($col = $lit)", col, nulls = true)(_.compareTo(v) != 0)
  }

  it should "work in BETWEEN and IN, mixing integers and decimals" in {
    for col <- columns.keys if col != "u32" && col != "u64" do
      check(s"$col BETWEEN -2 AND 7.5", col, nulls = false)(x =>
        x.compareTo(new JBigDecimal("-2")) >= 0 && x.compareTo(new JBigDecimal("7.5")) <= 0
      )
      val in = List("3", "-2.5", "4.25", "9000000000").map(new JBigDecimal(_))
      check(s"$col IN (3, -2.5, 4.25, 9000000000)", col, nulls = false)(x =>
        in.exists(_.compareTo(x) == 0)
      )
      check(s"NOT ($col IN (3, -2.5, 4.25, 9000000000))", col, nulls = true)(x =>
        !in.exists(_.compareTo(x) == 0)
      )
      check(s"$col IN (1.0e30, 0.00001)", col, nulls = false)(_ => false)
  }

  it should "work in IN on an unsigned column, whose larger values are stored as negative numbers" in {
    for (col, base) <- List("u32" -> "2147483648", "u64" -> "9223372036854775808.0") do
      val v = new JBigDecimal(base)
      check(s"$col IN ($base, 1.5, -7)", col, nulls = false)(_.compareTo(v) == 0)
      check(s"NOT ($col IN ($base, 1.5, -7))", col, nulls = true)(_.compareTo(v) != 0)
  }

  it should "accept a long IN list" in {
    val list = (1 to 20000).mkString(", ")
    for col <- List("i32", "decbin") do
      check(s"$col IN ($list)", col, nulls = false)(x =>
        x.signum > 0 && x.stripTrailingZeros.scale <= 0
      )
  }

  it should "compare with the nearest float on a FLOAT column" in {
    // 0.1 has no exact float: a value written as 0.1f is found by = 0.1 and not by > 0.1.
    val f = Files.createTempFile("parqueteer_float_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val loc = LocalPath(f.getAbsolutePath)
    repo.writeContent(loc, List(Map("x" -> CellValue.F32(0.1f))), None).get
    def count(filter: String) =
      repo.readContent(ParquetFile(loc), ReadConfig(filter = Some(filter))).get.rows.size
    count("x = 0.1") shouldBe 1
    count("x > 0.1") shouldBe 0
    count("x >= 0.1") shouldBe 1
  }

  it should "find a BINARY decimal its writer padded" in {
    // Repeated values get a dictionary, which Parquet's own eq is looked up in by bytes.
    val f = Files.createTempFile("parqueteer_padded_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val factory = new SimpleGroupFactory(schema)
    Using.resource(
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(schema).build()
    ) { w =>
      (1 to RowCount).foreach { i =>
        val g: Group = factory.newGroup().append("id", i.toLong)
        g.add("decbin", fixed(BigInteger.valueOf(if i % 2 == 0 then 2500L else -1000L), 12))
        w.write(g)
      }
    }
    val (odd, even) = (1L to RowCount.toLong).toList.partition(_ % 2 == 1)
    for parallelism <- List(1, 4) do
      ids(LocalPath(f.getAbsolutePath), "decbin = 2.5", parallelism) shouldBe even
      ids(LocalPath(f.getAbsolutePath), "decbin IN (-1, 7)", parallelism) shouldBe odd
      ids(LocalPath(f.getAbsolutePath), "decbin != 2.5", parallelism) shouldBe odd
  }

  it should "agree with a plain comparison for IN on decimals of any padding, sign and row group" in {
    val decimals = MessageTypeParser.parseMessageType(
      """message m {
        |  required int64 id;
        |  optional binary b (DECIMAL(30,1));
        |  optional fixed_len_byte_array(12) f (DECIMAL(28,1));
        |  optional group l (LIST) { repeated group list { optional int32 element; } }
        |}""".stripMargin
    )
    val big    = BigInt(2).pow(70)
    val number = Gen.oneOf(
      Gen.choose(-4, 4).map(BigInt(_)),
      Gen.oneOf(BigInt(127), BigInt(128), BigInt(-128), BigInt(-129), big, -big)
    )
    // The unscaled values and paddings that the 100 rows of each row group repeat.
    val cell     = Gen.zip(Gen.option(number), Gen.choose(0, 3))
    val rowGroup = Gen.choose(1, 3).flatMap(Gen.listOfN(_, cell))

    forAll(Gen.listOfN(4, rowGroup), Gen.nonEmptyListOf(number), minSuccessful(25)) {
      (groups, list) =>
        val values = groups.flatMap(cells => List.tabulate(100)(i => cells(i % cells.size)))
        val f      = Files.createTempFile("parqueteer_in_prop_", ".parquet").toFile
        f.delete()
        try
          // The LIST column makes a sequential read decode through the Group API, as in schemaOf.
          val factory = new SimpleGroupFactory(decimals)
          Using.resource(
            ExampleParquetWriter
              .builder(new HadoopPath(f.getAbsolutePath))
              .withType(decimals)
              .withRowGroupSize(1L)
              .build()
          ) { w =>
            values.zipWithIndex.foreach { case ((value, padding), i) =>
              val g: Group = factory.newGroup().append("id", i.toLong)
              value.foreach { v =>
                g.add("b", fixed(v.bigInteger, v.toByteArray.length + padding))
                g.add("f", fixed(v.bigInteger, 12))
              }
              w.write(g)
            }
          }
          val literals = list.map(v => new JBigDecimal(v.bigInteger, 1).toPlainString)
          def expected(p: Option[BigInt] => Boolean) =
            values.zipWithIndex.collect { case ((v, _), i) if p(v) => i.toLong }
          for
            col         <- List("b", "f")
            parallelism <- List(1, 4)
          do
            val in = s"$col IN (${literals.mkString(", ")})"
            withClue(s"$in with --parallel $parallelism: ") {
              val loc = LocalPath(f.getAbsolutePath)
              ids(loc, in, parallelism) shouldBe expected(_.exists(list.contains))
              ids(loc, s"NOT ($in)", parallelism) shouldBe expected(!_.exists(list.contains))
            }
        finally f.delete()
        end try
    }
  }

  it should "keep nulls in NOT ( IN ) when the list holds every other value" in {
    // Repeated values get a dictionary; parquet-mr drops a row group whose dictionary is all in the
    // list without looking for nulls.
    val f = Files.createTempFile("parqueteer_not_in_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val factory = new SimpleGroupFactory(schema)
    Using.resource(
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(schema).build()
    ) { w =>
      (1 to RowCount).foreach { i =>
        val g: Group = factory.newGroup().append("id", i.toLong)
        if i % 100 != 0 then
          val v        = 1 + i % 2
          val unscaled = BigInteger.valueOf(v * 1000L)
          List("i32", "u32").foreach(g.add(_, v))
          List("i64", "u64").foreach(g.add(_, v.toLong))
          g.add("f", v.toFloat)
          g.add("d", v.toDouble)
          g.add("dec32", unscaled.intValue)
          g.add("dec64", unscaled.longValue)
          g.add("decbin", Binary.fromConstantByteArray(unscaled.toByteArray))
          g.add("decfix", fixed(unscaled, 9))
        w.write(g)
      }
    }
    val nulls = (100L to RowCount.toLong by 100L).toList
    for
      col         <- columns.keys if !col.startsWith("n.")
      parallelism <- List(1, 4)
    do
      withClue(s"$col with --parallel $parallelism: ") {
        val loc = LocalPath(f.getAbsolutePath)
        ids(loc, s"NOT ($col IN (1, 2))", parallelism) shouldBe nulls
        ids(loc, s"$col IN (1, 2)", parallelism) should have size (RowCount - nulls.size).toLong
      }
  }

  it should "treat both zeros as zero, and place infinities and NaN past every literal" in {
    val stored = List(-0.0, 0.0, 1.5, Double.PositiveInfinity, Double.NegativeInfinity, Double.NaN)
    val f      = Files.createTempFile("parqueteer_special_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val loc  = LocalPath(f.getAbsolutePath)
    val rows = stored.zipWithIndex.map { (v, i) =>
      Map("id" -> CellValue.I64(i), "d" -> CellValue.F64(v), "f" -> CellValue.F32(v.toFloat))
    }
    repo.writeContent(loc, rows, None).get
    // Positions in `stored`; NaN sorts above every number.
    val expected = List(
      "= 0"                   -> List(0, 1),
      "= -0.0"                -> List(0, 1),
      "!= 0.0"                -> List(2, 3, 4, 5),
      ">= 0"                  -> List(0, 1, 2, 3, 5),
      "> -0.0"                -> List(2, 3, 5),
      "< 0"                   -> List(4),
      "<= -0.0"               -> List(0, 1, 4),
      "BETWEEN 0 AND 2"       -> List(0, 1, 2),
      "BETWEEN -1.5 AND -0.0" -> List(0, 1),
      "IN (0)"                -> List(0, 1),
      "IN (-0.0, 1.5)"        -> List(0, 1, 2),
      "= 1.0e400"             -> Nil,
      "> 1.0e400"             -> List(3, 5),
      "< -1.0e400"            -> List(4)
    )
    for
      col                 <- List("d", "f")
      (condition, wanted) <- expected
      parallelism         <- List(1, 4)
    do
      withClue(s"$col $condition with --parallel $parallelism: ") {
        ids(loc, s"$col $condition", parallelism) shouldBe wanted.map(_.toLong)
      }
    ids(loc, "NOT (d IN (0, 1.5))", 1) shouldBe List(3L, 4L, 5L)
  }

  it should "report a reversed BETWEEN even when its bounds are the same Double" in {
    for col <- List("i32", "dec32", "d") do
      FilterParser
        .parseWithSchema(s"$col BETWEEN 5.00000000000000000001 AND 5.0", schema)
        .left
        .map(_.message)
        .left
        .getOrElse("") should include("range is empty")
  }

  "A string literal on a DECIMAL column" should "be rejected by every comparison" in {
    for
      col    <- List("dec32", "dec64", "decbin", "decfix")
      filter <- List(s"$col = \"9.5\"", s"$col != \"9.5\"", s"$col > \"9.5\"", s"$col IN (\"9.5\")")
    do
      withClue(filter) {
        FilterParser.parseWithSchema(filter, schema).left.map(_.message) match
          case Left(msg) => msg should include("use a number")
          case Right(_)  => fail("expected an error")
      }
  }

  "A literal with a huge exponent" should "be rejected instead of expanded" in {
    FilterParser.parseWithSchema("dec32 > 1.0e999999999", schema).isLeft shouldBe true
    FilterParser.parseWithSchema("dec32 > 1.0e-999999999", schema).isLeft shouldBe true
    FilterParser.parseWithSchema("dec32 > 1.0e99999999999", schema).isLeft shouldBe true
  }

  "An exponent without digits" should "be reported as such" in {
    FilterParser.parseWithSchema("dec32 > 1.5e", schema).left.map(_.message) match
      case Left(msg) => msg should include("no digits after the exponent")
      case Right(_)  => fail("expected an error")
  }

  "A DECIMAL column with an absurd scale or length" should "be rejected instead of expanded" in {
    val crafted = MessageTypeParser.parseMessageType("""
      message m {
        optional binary b (DECIMAL(1000000000,1000000000));
        optional fixed_len_byte_array(100000000) f (DECIMAL(9,2));
      }""")
    for
      col       <- List("b", "f")
      condition <- List("> 1", "= 1.5", "IN (1, 2)", "BETWEEN 1 AND 2")
    do
      withClue(s"$col $condition") {
        FilterParser.parseWithSchema(s"$col $condition", crafted).left.map(_.message) match
          case Left(msg) => msg should include("too wide")
          case Right(_)  => fail("expected an error")
      }
  }
end NumericFilterReadTest
