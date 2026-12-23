package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import scala.collection.immutable.VectorMap

/** --filter on columns that --columns leaves out: they decide the rows and never appear in them. */
class FilterOutsideProjectionTest extends AnyFlatSpec with Matchers:

  private val repo = new HadoopParquetRepository()

  private def address(i: Int): CellValue =
    CellValue.Struct(
      VectorMap("city" -> CellValue.Str(s"c${i % 3}"), "zip" -> CellValue.I64(i.toLong))
    )

  private def row(i: Int): Map[String, CellValue] =
    Map(
      "id"   -> CellValue.I64(i.toLong),
      "name" -> CellValue.Str(s"n$i"),
      "age"  -> (if i % 5 == 0 then CellValue.Null else CellValue.I64((i % 50).toLong)),
      "addr" -> address(i),
      "tags" -> CellValue.Arr(Vector(CellValue.Str(s"t$i")))
    )

  private val rows = (1 to 1000).map(row).toList

  // About ten row groups: parquet-mr checks the 1-byte row-group size every 100 records.
  private def writeFile(rows: List[Map[String, CellValue]]): LocalPath =
    val f = Files.createTempFile("parqueteer_projection_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val loc = LocalPath(f.getAbsolutePath)
    repo.writeContent(loc, rows, None, WriteConfig(rowGroupSize = 1L)).get
    loc

  private lazy val nested = writeFile(rows)
  // Without the LIST column a sequential read goes through parquet4s instead of the Group API.
  private lazy val flat = writeFile(rows.map(_ - "tags"))

  private def config(columns: List[String], filter: String, limit: Option[Long], parallelism: Int) =
    ReadConfig(
      columns = Some(columns),
      filter = Some(filter),
      maxRows = limit,
      parallelism = parallelism
    )

  private def streamed(file: LocalPath, config: ReadConfig): List[Map[String, CellValue]] =
    val out = List.newBuilder[Map[String, CellValue]]
    repo.streamContent(ParquetFile(file), config)(out += _).get
    out.result()

  private def check(columns: List[String], filter: String)(p: Int => Boolean): Unit =
    val expected =
      (1 to 1000).toList.filter(p).map(i => row(i).filter((name, _) => columns.contains(name)))
    expected should not be empty
    for file <- List(flat, nested) if file == nested || !columns.contains("tags") do
      for parallelism <- List(1, 4) do
        withClue(
          s"--columns ${columns.mkString(",")} --filter '$filter' --parallel $parallelism: "
        ) {
          val content =
            repo.readContent(ParquetFile(file), config(columns, filter, None, parallelism)).get
          content.rows shouldBe expected
          content.isPartial shouldBe false
          val limited =
            repo.readContent(ParquetFile(file), config(columns, filter, Some(3L), parallelism)).get
          limited.rows shouldBe expected.take(3)
          limited.isPartial shouldBe true
        }
      streamed(file, config(columns, filter, None, 1)) shouldBe expected
    end for

  private def age(i: Int): Option[Int] = if i % 5 == 0 then None else Some(i % 50)

  "A filter on a column outside --columns" should "select rows by that column and leave it out" in {
    check(List("id", "name"), "age > 25")(age(_).exists(_ > 25))
    check(List("name"), "age IS NULL")(age(_).isEmpty)
    check(List("name"), "age IN (1, 2) OR id = 7")(i => age(i).exists(Set(1, 2)) || i == 7)
    check(List("tags"), "age BETWEEN 10 AND 12")(age(_).exists(a => a >= 10 && a <= 12))
  }

  it should "work together with a filter on a requested column" in
    check(List("id"), "id > 500 AND age < 10")(i => i > 500 && age(i).exists(_ < 10))

  it should "work on a leaf of a struct" in {
    check(List("id"), "addr.city = \"c1\"")(_ % 3 == 1)
    check(List("id", "addr"), "addr.zip <= 20 AND age != 3")(i => i <= 20 && !age(i).contains(3))
  }
end FilterOutsideProjectionTest
