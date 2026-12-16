package io.github.yusukensanta.parqueteer.core.repositories

import com.github.mjakubowski84.parquet4s.{FilterCompatBridge, ParquetReader}
import io.github.yusukensanta.parqueteer.core.filters.FilterParser
import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.filter.{RecordFilter, UnboundRecordFilter}
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.scalacheck.{Gen, Shrink}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
 * Filtered reads with --parallel must match the sequential reader exactly: same rows in the same order, same limit
 * handling and the same isPartial flag.
 */
class ParallelFilterReadTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val repo = new HadoopParquetRepository()

  private def tempFile(): java.io.File =
    val f = Files.createTempFile("parqueteer_pf_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    f

  private def row(i: Int): Map[String, CellValue] =
    Map(
      "id"   -> CellValue.I64(i.toLong),
      "grp"  -> (if i % 7 == 0 then CellValue.Null else CellValue.I64((i % 5).toLong)),
      "name" -> CellValue.Str(s"user${i % 3}")
    )

  private val RowCount = 1000

  // One file shared by every property case, written with a 1-byte row-group
  // size: parquet-mr checks the size every 100 records, so ~10 row groups.
  private lazy val multiGroupFile: LocalPath =
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, (1 to RowCount).map(row).toList, None, WriteConfig(rowGroupSize = 1L))
      .get
    loc

  private def rowGroupCount(loc: LocalPath): Int =
    val conf = new Configuration()
    Using.resource(
      ParquetFileReader.open(HadoopInputFile.fromPath(new HadoopPath(loc.path), conf))
    )(_.getFooter.getBlocks.size)

  // Shrinking a filter string produces unparsable filters; report the case as generated.
  given noShrink[A]: Shrink[A] = Shrink.shrinkAny

  private val filters = Gen.oneOf(
    None,
    Some("grp = 2"),
    Some("grp > 2"),
    Some("grp IS NULL"),
    Some("grp IS NOT NULL"),
    Some("id > 1000"),
    Some("id < 4"),
    Some("id BETWEEN 10 AND 45"),
    Some("id BETWEEN 95 AND 305"),
    Some("id >= 990"),
    Some("""name = "user1""""),
    Some("""name = "user1" AND grp != 0"""),
    Some("""NOT (name = "user0") OR grp = 4"""),
    Some("""name LIKE "user_" AND grp IS NOT NULL"""),
    Some("""name NOT LIKE "%1"""")
  )
  private val limits = Gen.option(Gen.chooseNum(0L, 400L))

  private val columns =
    Gen.oneOf(None, Some(List("id")), Some(List("id", "grp")), Some(List("name")))

  "readContent" should "return the same rows, order and isPartial with --parallel as sequentially, filtered or not" in {
    rowGroupCount(multiGroupFile) should be > 4
    forAll(filters, limits, columns, Gen.chooseNum(2, 8), minSuccessful(200)) {
      (filter, maxRows, cols, par) => assertSameAsSequential(filter, maxRows, cols, par)
    }
  }

  it should "match the sequential read for a filter with no limit" in {
    for filter <- List("grp = 2", "grp IS NULL", "id >= 990", "id > 1000") do
      assertSameAsSequential(Some(filter), None, None, 4)
  }

  it should "match the sequential read for a filter on a column left out by --columns" in {
    // What a filter on an unprojected column should return is issue #648;
    // here the parallel path only has to agree with the sequential one.
    for
      filter  <- List("grp = 2", "id < 4", "grp IS NULL")
      maxRows <- List(None, Some(0L), Some(5L))
    do assertSameAsSequential(Some(filter), maxRows, Some(List("name")), 4)
  }

  private def assertSameAsSequential(
      filter: Option[String],
      maxRows: Option[Long],
      cols: Option[List[String]],
      par: Int
  ): Unit =
    val base       = ReadConfig(maxRows = maxRows, columns = cols, filter = filter)
    val sequential = repo.readContent(ParquetFile(multiGroupFile), base).get
    val parallel   =
      repo.readContent(ParquetFile(multiGroupFile), base.copy(parallelism = par)).get
    withClue(s"filter=$filter maxRows=$maxRows columns=$cols parallelism=$par: ") {
      parallel.rows.size shouldBe sequential.rows.size
      parallel.rows shouldBe sequential.rows
      parallel.isPartial shouldBe sequential.isPartial
      parallel.totalRows shouldBe sequential.totalRows
    }

  it should "mark a parallel filtered read partial only when more matches exist past the limit" in {
    val matching = (1 to RowCount).map(row).filter(_("grp") == CellValue.I64(2L))
    val exact    = repo
      .readContent(
        ParquetFile(multiGroupFile),
        ReadConfig(filter = Some("grp = 2"), maxRows = Some(matching.size.toLong), parallelism = 4)
      )
      .get
    exact.rows.map(_("id")) shouldBe matching.map(_("id"))
    exact.isPartial shouldBe false

    val cut = repo
      .readContent(
        ParquetFile(multiGroupFile),
        ReadConfig(filter = Some("grp = 2"), maxRows = Some(3L), parallelism = 4)
      )
      .get
    cut.rows.map(_("id")) shouldBe matching.take(3).map(_("id"))
    cut.isPartial shouldBe true
  }

  it should "succeed or fail on an unusual filter in parallel mode as it does sequentially" in {
    for filter <- List("nope = 1", "name = 5", """id = "x"""", "id >") do
      val base       = ReadConfig(filter = Some(filter))
      val sequential = repo.readContent(ParquetFile(multiGroupFile), base)
      val parallel   =
        repo.readContent(ParquetFile(multiGroupFile), base.copy(parallelism = 4))
      withClue(filter) {
        parallel.isFailure shouldBe sequential.isFailure
        parallel.failed.toOption.map(_.getClass) shouldBe sequential.failed.toOption.map(_.getClass)
        parallel.toOption.map(_.rows) shouldBe sequential.toOption.map(_.rows)
      }
  }

  "ParallelRowGroupReader" should "apply a record filter inside each row-group worker" in {
    val conf                     = new Configuration()
    val path                     = new HadoopPath(multiGroupFile.path)
    val (footer, schema, blocks) = Using.resource(
      ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
    ) { r =>
      (r.getFooter, r.getFooter.getFileMetaData.getSchema, r.getFooter.getBlocks.asScala.toList)
    }
    val filter = FilterCompatBridge.toFilterCompat(
      FilterParser.parseWithSchema("id < 4", schema).toOption.get,
      ParquetReader.Options(hadoopConf = conf)
    )
    val (rows, hasMore) = ParallelRowGroupReader.read(
      path,
      conf,
      ReadConfig(parallelism = 4, maxRows = Some(2L)),
      schema,
      blocks,
      footer,
      Some(filter)
    )
    rows.map(_("id")) shouldBe List(CellValue.I64(1L), CellValue.I64(2L))
    hasMore shouldBe true
  }

  // A record filter that matches every row and counts the rows parquet-mr
  // tests against it: one per row the reader decodes.
  final private class CountingMatchAll extends UnboundRecordFilter:
    val examined = new AtomicLong(0L)

    def bind(readers: java.lang.Iterable[ColumnReader]): RecordFilter =
      () =>
        examined.incrementAndGet()
        true

  private def footerOf(loc: LocalPath) =
    val conf = new Configuration()
    val path = new HadoopPath(loc.path)
    Using.resource(ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) { r =>
      (
        conf,
        path,
        r.getFooter,
        r.getFooter.getFileMetaData.getSchema,
        r.getFooter.getBlocks.asScala.toList
      )
    }

  it should "stop decoding a filtered row group once it has the rows the limit needs" in {
    val (conf, path, footer, schema, blocks) = footerOf(multiGroupFile)
    blocks.map(_.getRowCount).min should be > 10L
    val counting        = new CountingMatchAll
    val (rows, hasMore) = ParallelRowGroupReader.read(
      path,
      conf,
      ReadConfig(parallelism = 4, maxRows = Some(2L)),
      schema,
      blocks,
      footer,
      Some(FilterCompat.get(counting))
    )
    rows.map(_("id")) shouldBe List(CellValue.I64(1L), CellValue.I64(2L))
    hasMore shouldBe true
    // At most limit + 1 rows per row group, not whole row groups.
    counting.examined.get should be <= (blocks.size * 3L)
  }

  it should "decode an unfiltered read only up to the limit" in {
    val (conf, path, footer, schema, blocks) = footerOf(multiGroupFile)
    blocks.size should be > 3
    val counting = new CountingMatchAll
    // Decodes as the reader would, with a filter that keeps every row and
    // counts it in place of the NOOP filter an unfiltered read passes.
    val countingDecode: ParallelRowGroupReader.Decode = (store, fileSchema, requested, _, cap) =>
      ParquetRecordDecoder.decodePageStore(
        store,
        fileSchema,
        requested,
        FilterCompat.get(counting),
        cap
      )
    val limit           = blocks.head.getRowCount + 5L
    val (rows, hasMore) = ParallelRowGroupReader.read(
      path,
      conf,
      ReadConfig(parallelism = 4, maxRows = Some(limit)),
      schema,
      blocks,
      footer,
      None,
      countingDecode
    )
    rows.map(_("id")) shouldBe (1L to limit).map(CellValue.I64(_)).toList
    hasMore shouldBe false
    counting.examined.get shouldBe limit
  }

  "ParquetRecordDecoder.decodePageStore" should "decode no more rows than its cap" in {
    val (conf, path, footer, schema, _) = footerOf(multiGroupFile)
    val counting                        = new CountingMatchAll
    val rows                            = Using.resource(
      new ParquetFileReader(
        conf,
        path,
        footer,
        org.apache.parquet.ParquetReadOptions.builder().build()
      )
    ) { reader =>
      ParquetRecordDecoder.decodePageStore(
        reader.readRowGroup(0),
        schema,
        schema,
        FilterCompat.get(counting),
        maxRows = 5L
      )
    }
    rows.map(_("id")) shouldBe (1 to 5).map(i => CellValue.I64(i.toLong)).toList
    counting.examined.get shouldBe 5L
  }

  "ParallelRowGroupReader.blocksWithinLimit" should "give each needed row group the rows still missing" in {
    ParallelRowGroupReader.blocksWithinLimit(List(100L, 100L, 100L), Some(150L)) shouldBe
      List(0 -> 150L, 1 -> 50L)
    ParallelRowGroupReader.blocksWithinLimit(List(100L, 100L), Some(100L)) shouldBe List(0 -> 100L)
    ParallelRowGroupReader.blocksWithinLimit(List(0L, 5L, 5L), Some(7L)) shouldBe
      List(0 -> 7L, 1 -> 7L, 2 -> 2L)
    ParallelRowGroupReader.blocksWithinLimit(List(100L), Some(0L)) shouldBe Nil
    ParallelRowGroupReader.blocksWithinLimit(List(3L, 4L), None) shouldBe
      List(0 -> Long.MaxValue, 1 -> Long.MaxValue)
  }
end ParallelFilterReadTest
