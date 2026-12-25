package io.github.yusukensanta.parqueteer.core.repositories

import com.github.mjakubowski84.parquet4s.FilterPredicates
import io.github.yusukensanta.parqueteer.core.filters.FilterParser
import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetReader}
import org.apache.parquet.hadoop.example.{ExampleParquetWriter, GroupReadSupport}
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.MessageTypeParser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import java.time.LocalDate
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
 * IN and NOT ( IN ) on columns with nulls whose row groups are dictionary-encoded. parquet-mr drops a row
 * group for NOT ( IN ) when its dictionary is all in the list, without looking for nulls.
 */
class InFilterReadTest extends AnyFlatSpec with Matchers:

  private val repo     = new HadoopParquetRepository()
  private val RowCount = 400

  private val leaves =
    """optional binary s (STRING);
      |optional int32 d (DATE);
      |optional int64 ms (TIMESTAMP(MILLIS,true));
      |optional int64 us (TIMESTAMP(MICROS,false));
      |optional int64 ns (TIMESTAMP(NANOS,true));""".stripMargin

  private val schema = MessageTypeParser.parseMessageType(
    s"""message root {
       |  required int64 id;
       |  $leaves
       |  optional int64 l;
       |  optional double x;
       |  optional group n { $leaves }
       |}""".stripMargin
  )

  private def isNullRow(i: Int): Boolean = i % 100 == 0

  // Odd rows hold a and 2026-01-01; even rows b and 2026-01-02.
  private def addLeaves(g: Group, i: Int): Unit =
    val second = i % 2 == 0
    val day    = LocalDate.of(2026, 1, if second then 2 else 1).toEpochDay
    g.add("s", if second then "b" else "a")
    g.add("d", day.toInt)
    g.add("ms", day * 86400L * 1000L)
    g.add("us", day * 86400L * 1000000L)
    g.add("ns", day * 86400L * 1000000000L)

  // Every 100th row has nulls; in n, alternately a null struct and a struct of null leaves.
  private lazy val file: LocalPath =
    val f = Files.createTempFile("parqueteer_in_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val factory = new SimpleGroupFactory(schema)
    Using.resource(
      ExampleParquetWriter.builder(new HadoopPath(f.getAbsolutePath)).withType(schema).build()
    ) { w =>
      (1 to RowCount).foreach { i =>
        val g: Group = factory.newGroup().append("id", i.toLong)
        if !isNullRow(i) then
          addLeaves(g, i)
          g.add("l", 1L + i  % 2)
          g.add("x", 1.5 + i % 2)
          addLeaves(g.addGroup("n"), i)
        else if i % 200 == 0 then g.addGroup("n")
        w.write(g)
      }
    }
    LocalPath(f.getAbsolutePath)

  private val (nullIds, otherIds) = (1 to RowCount).toList.partition(isNullRow) match
    case (a, b) => (a.map(_.toLong), b.map(_.toLong))
  private val oddIds = otherIds.filter(_ % 2 == 1)

  private def ids(filter: String, parallelism: Int): List[Long] =
    repo
      .readContent(ParquetFile(file), ReadConfig(filter = Some(filter), parallelism = parallelism))
      .get
      .rows
      .map(_("id"))
      .collect { case CellValue.I64(l) => l }

  // Column -> (a list of every value in the file, a list of the odd rows' value).
  private val lists: List[(String, (String, String))] =
    val text  = (""""a", "b"""", """"a", "z"""")
    val dates = (""""2026-01-01", "2026-01-02"""", """"2026-01-01", "2030-01-01"""")
    val top   = List("s" -> text) ++ List("d", "ms", "us", "ns").map(_ -> dates)
    top ++ top.map((col, l) => s"n.$col" -> l)

  "The test file" should "hold dictionary-encoded columns" in {
    val blocks = Using.resource(
      ParquetFileReader.open(
        HadoopInputFile.fromPath(new HadoopPath(file.path), new Configuration())
      )
    )(_.getFooter.getBlocks.asScala.toList)
    for
      block <- blocks
      col   <- block.getColumns.asScala if col.getPath.toDotString != "id"
    do
      withClue(s"${col.getPath}: ") {
        col.getEncodingStats.hasDictionaryEncodedPages shouldBe true
        col.getEncodingStats.hasNonDictionaryEncodedPages shouldBe false
      }
  }

  "NOT ( IN )" should "keep nulls when the list holds every other value" in {
    for
      (col, (all, _)) <- lists
      parallelism     <- List(1, 4)
    do
      withClue(s"$col with --parallel $parallelism: ") {
        ids(s"NOT ($col IN ($all))", parallelism) shouldBe nullIds
      }
  }

  it should "keep nulls and the values that are not in the list" in {
    for
      (col, (_, odd)) <- lists
      parallelism     <- List(1, 4)
    do
      withClue(s"$col with --parallel $parallelism: ") {
        ids(s"NOT ($col IN ($odd))", parallelism) shouldBe
          (1L to RowCount.toLong).filterNot(oddIds.toSet).toList
      }
  }

  "IN" should "never return a null" in {
    for
      (col, (all, odd)) <- lists
      parallelism       <- List(1, 4)
    do
      withClue(s"$col with --parallel $parallelism: ") {
        ids(s"$col IN ($all)", parallelism) shouldBe otherIds
        ids(s"$col IN ($odd)", parallelism) shouldBe oddIds
      }
  }

  it should "still name the column's valid types when the literals have another type" in {
    val result = repo.readContent(ParquetFile(file), ReadConfig(filter = Some("s IN (1, 2)")))
    result.failed.get.getMessage should include("does not match the schema")
  }

  "IN parsed without a schema" should "treat nulls the same way" in {
    def untypedIds(filter: String): List[Long] =
      val predicate = FilterPredicates.of(FilterParser.parse(filter).toOption.get)
      Using.resource(
        ParquetReader
          .builder(new GroupReadSupport(), new HadoopPath(file.path))
          .withFilter(FilterCompat.get(predicate))
          .build()
      )(r => Iterator.continually(r.read()).takeWhile(_ != null).map(_.getLong("id", 0)).toList)

    for (col, all) <- List(
        "s"   -> """"a", "b"""",
        "n.s" -> """"a", "b"""",
        "l"   -> "1, 2",
        "x"   -> "1.5, 2.5"
      )
    do
      withClue(s"$col: ") {
        untypedIds(s"NOT ($col IN ($all))") shouldBe nullIds
        untypedIds(s"$col IN ($all)") shouldBe otherIds
      }
  }

end InFilterReadTest
