package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.parsers.{CsvParser, LTSVParser}
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import scala.collection.immutable.ListMap

/**
 * Every source of rows gives them constant-time column lookup and keeps the column order. A ListMap scans its keys on
 * each lookup and each insert, which made wide rows cost O(columns^2).
 */
class WideRowTest extends AnyFlatSpec with Matchers:

  // Not in alphabetical or hash order, so a wrong order can't pass by chance.
  private val names  = Vector.tabulate(2000)(i => s"c${(i * 7) % 2000}")
  private val values = Vector.tabulate(2000)(i => CellValue.I64(i.toLong))

  private def checkRows(rows: Iterable[Map[String, CellValue]], count: Int): Unit =
    rows should have size count.toLong
    rows.foreach { row =>
      row should not be a[ListMap[?, ?]]
      row.keysIterator.toVector shouldBe names
      row.valuesIterator.toVector shouldBe values
      names.map(row) shouldBe values
    }

  "a wide row" should "be indexed and in file order when read from parquet" in {
    val path = Files.createTempDirectory("wide-row").resolve("wide.parquet")
    val repo = new HadoopParquetRepository()
    val file = ParquetFile(LocalPath(path.toString))
    val row  = scala.collection.immutable.VectorMap.from(names.zip(values))
    repo.writeContent(file.location, List(row, row), None).get
    for parallelism <- List(1, 2) do
      checkRows(repo.readContent(file, ReadConfig(parallelism = parallelism)).get.rows, 2)
  }

  it should "be indexed and in input order when parsed from text" in {
    val fields = names.zip(values.map(_.display))
    val json   = fields.map((n, v) => s"\"$n\":$v").mkString("{", ",", "}")
    val line   = fields.map((n, v) => s"$n:$v").mkString("\t")
    val csv    = fields.map(_._2).mkString(",")
    checkRows(DataFileReader.parseNdjsonContent(s"$json\n$json"), 2)
    checkRows(DataFileReader.parseJsonContent(s"[$json,$json]"), 2)
    checkRows(LTSVParser.parse(s"$line\n$line"), 2)
    checkRows(CsvParser.parse(s"${names.mkString(",")}\n$csv\n$csv"), 2)
  }
end WideRowTest
