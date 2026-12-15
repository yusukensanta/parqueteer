package io.github.yusukensanta.parqueteer.core.repositories

import com.github.mjakubowski84.parquet4s.FilterPredicates
import io.github.yusukensanta.parqueteer.core.filters.FilterParser
import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** LIKE and NOT LIKE read end to end: written rows back through the sequential and parallel readers. */
class LikeFilterReadTest extends AnyFlatSpec with Matchers:

  private val repo = new HadoopParquetRepository()

  private def tempFile(): java.io.File =
    val f = Files.createTempFile("parqueteer_like_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    f

  // Sorted names, so each row group covers a narrow range of them; every 7th is null,
  // and a few hold multi-byte characters, wildcards and regex metacharacters.
  private def name(i: Int): Option[String] =
    if i % 7 == 0 then None
    else
      Some(i % 50 match
        case 1 => f"k$i%04d_日本"
        case 2 => f"k$i%04d%%off"
        case 3 => f"k$i%04d.*\uD83D\uDE00"
        case _ => f"k$i%04d")

  private val RowCount = 1000

  private def row(i: Int): Map[String, CellValue] =
    Map(
      "id"   -> CellValue.I64(i.toLong),
      "name" -> name(i).fold(CellValue.Null)(CellValue.Str(_))
    )

  // Written with a 1-byte row-group size: parquet-mr checks the size every 100 records,
  // so about ten row groups.
  private lazy val file: LocalPath =
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, (1 to RowCount).map(row).toList, None, WriteConfig(rowGroupSize = 1L))
      .get
    loc

  private def ids(filter: String, parallelism: Int): List[Long] =
    repo
      .readContent(ParquetFile(file), ReadConfig(filter = Some(filter), parallelism = parallelism))
      .get
      .rows
      .map(_("id"))
      .collect { case CellValue.I64(l) => l }

  // The expected ids, from a regex translation of the pattern (no ESCAPE in these patterns).
  private def expected(pattern: String, negated: Boolean): List[Long] =
    val regex = Pattern.compile(
      pattern
        .codePoints()
        .toArray
        .map { cp =>
          if cp == '%' then ".*"
          else if cp == '_' then "."
          else Pattern.quote(new String(Character.toChars(cp)))
        }
        .mkString,
      Pattern.DOTALL
    )
    (1 to RowCount).toList.flatMap { i =>
      name(i).filter(n => regex.matcher(n).matches() != negated).map(_ => i.toLong)
    }

  private val patterns = List(
    "k00%",
    "k01_0",
    "k0%_日本",
    "%off",
    "%.*_",
    "k0123",
    "%",
    "_",
    "x%",
    "k099_%",
    "%日%"
  )

  "LIKE and NOT LIKE" should "return the rows whose non-null value matches, sequentially and in parallel" in {
    rowGroupCount should be > 4
    for
      p           <- patterns
      negated     <- List(false, true)
      parallelism <- List(1, 4)
    do
      val op = if negated then "NOT LIKE" else "LIKE"
      withClue(s"name $op \"$p\" with --parallel $parallelism: ") {
        ids(s"""name $op "$p"""", parallelism) shouldBe expected(p, negated)
      }
  }

  it should "never return a null value" in {
    val nullIds = (1 to RowCount).filter(_ % 7 == 0).map(_.toLong).toSet
    for parallelism <- List(1, 4) do
      ids("""name LIKE "%"""", parallelism).toSet.intersect(nullIds) shouldBe empty
      ids("""name NOT LIKE "x%"""", parallelism).toSet.intersect(nullIds) shouldBe empty
      ids("""name NOT LIKE "%"""", parallelism) shouldBe empty
  }

  it should "match a literal % with ESCAPE" in {
    for parallelism <- List(1, 4) do
      ids("""name LIKE "%!%off" ESCAPE "!"""", parallelism) shouldBe
        (1 to RowCount).filter(i => name(i).exists(_.endsWith("%off"))).map(_.toLong).toList
      ids("""name LIKE "%!%" ESCAPE "!"""", parallelism) shouldBe empty
  }

  it should "prune row groups by the literal prefix, keeping every group that can match" in {
    val conf             = new Configuration()
    val (schema, blocks) = Using.resource(
      ParquetFileReader.open(HadoopInputFile.fromPath(new HadoopPath(file.path), conf))
    )(r => (r.getFooter.getFileMetaData.getSchema, r.getFooter.getBlocks.asScala.toList))
    def kept(filter: String) =
      val p = FilterPredicates.of(FilterParser.parseWithSchema(filter, schema).toOption.get)
      blocks.filterNot(b => StatisticsFilter.canDrop(p, b.getColumns))
    blocks.size should be > 4
    // Names k0001..k0099 lie in the first row group or two.
    kept("""name LIKE "k00%"""").size should be < blocks.size / 2
    kept("""name LIKE "x%"""") shouldBe empty
    // No prefix, so no pruning.
    kept("""name LIKE "%off"""").size shouldBe blocks.size
    // Every group holds a name that does not start with k00.
    kept("""name NOT LIKE "k00%"""").size shouldBe blocks.size
    kept("""name NOT LIKE "k%"""") shouldBe empty
  }

  it should "test a nested string leaf, where a null struct makes the leaf null" in {
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    import org.apache.parquet.schema.MessageTypeParser
    import org.apache.parquet.example.data.simple.SimpleGroupFactory

    val nestedSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 id;
        |  optional group address {
        |    optional binary city (STRING);
        |  }
        |}""".stripMargin
    )
    val f       = tempFile()
    val factory = new SimpleGroupFactory(nestedSchema)
    val writer  = ExampleParquetWriter
      .builder(new HadoopPath(f.getAbsolutePath))
      .withType(nestedSchema)
      .withConf(new Configuration())
      .build()
    // 1: Tokyo; 2: city null; 3: address struct null; 4: Toyama; 5: Osaka
    val rows = List(
      1L -> Some(Some("Tokyo")),
      2L -> Some(None),
      3L -> None,
      4L -> Some(Some("Toyama")),
      5L -> Some(Some("Osaka"))
    )
    rows.foreach { case (id, address) =>
      val g = factory.newGroup()
      g.add("id", id)
      address.foreach(city => city.foreach(g.addGroup("address").add("city", _)))
      if address.exists(_.isEmpty) then g.addGroup("address")
      writer.write(g)
    }
    writer.close()
    val loc = LocalPath(f.getAbsolutePath)

    def nestedIds(filter: String, parallelism: Int): List[Long] =
      repo
        .readContent(ParquetFile(loc), ReadConfig(filter = Some(filter), parallelism = parallelism))
        .get
        .rows
        .map(_("id"))
        .collect { case CellValue.I64(l) => l }
        .sorted

    for parallelism <- List(1, 4) do
      withClue(s"--parallel $parallelism: ") {
        nestedIds("""address.city LIKE "To%"""", parallelism) shouldBe List(1L, 4L)
        nestedIds("""address.city NOT LIKE "To%"""", parallelism) shouldBe List(5L)
        nestedIds("""address.city LIKE "_s%"""", parallelism) shouldBe List(5L)
      }
  }

  it should "fail with a filter parse error naming a non-string column" in {
    val result = repo.readContent(ParquetFile(file), ReadConfig(filter = Some("""id LIKE "1%"""")))
    result.failed.get shouldBe a[ParqueteerError.FilterParseException]
    result.failed.get.getMessage should include("'id'")
  }

  private lazy val rowGroupCount: Int =
    Using.resource(
      ParquetFileReader.open(
        HadoopInputFile.fromPath(new HadoopPath(file.path), new Configuration())
      )
    )(_.getFooter.getBlocks.size)
end LikeFilterReadTest
