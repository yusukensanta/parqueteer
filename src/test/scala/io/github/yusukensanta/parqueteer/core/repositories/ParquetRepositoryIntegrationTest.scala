package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
import org.scalatest.Tag
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files

object IntegrationTest extends Tag("IntegrationTest")

class ParquetRepositoryIntegrationTest extends AnyFlatSpec with Matchers:

  private val repo = new HadoopParquetRepository()

  private def tempFile(): java.io.File =
    val f = Files.createTempFile("parqueteer_it_", ".parquet").toFile
    f.delete() // Hadoop refuses to overwrite existing files; free the path
    f.deleteOnExit()
    f

  private val sampleData: List[Map[String, CellValue]] = List(
    Map(
      "id"    -> CellValue.I64(1L),
      "name"  -> CellValue.Str("Alice"),
      "score" -> CellValue.F64(95.5)
    ),
    Map(
      "id"    -> CellValue.I64(2L),
      "name"  -> CellValue.Str("Bob"),
      "score" -> CellValue.F64(87.3)
    ),
    Map(
      "id"    -> CellValue.I64(3L),
      "name"  -> CellValue.Str("Charlie"),
      "score" -> CellValue.F64(92.1)
    )
  )

  // ── Local checksum files (#661) ──────────────────────────────────────────

  private def crcOf(f: java.io.File): java.io.File =
    new java.io.File(f.getParentFile, s".${f.getName}.crc")

  private def otherData: List[Map[String, CellValue]] =
    List.tabulate(50)(i => Map("x" -> CellValue.Str(s"row-$i"), "n" -> CellValue.I32(i)))

  "ParquetRepository local writes" should "leave no .crc file next to the output" taggedAs IntegrationTest in {
    val out = tempFile()
    repo.writeContent(LocalPath(out.getAbsolutePath), sampleData, None).isSuccess shouldBe true
    out.exists() shouldBe true
    crcOf(out).exists() shouldBe false
  }

  it should "read a local file whose bytes were replaced after the write" taggedAs IntegrationTest in {
    val out   = tempFile()
    val other = tempFile()
    repo.writeContent(LocalPath(out.getAbsolutePath), sampleData, None).isSuccess shouldBe true
    repo.writeContent(LocalPath(other.getAbsolutePath), otherData, None).isSuccess shouldBe true
    Files.copy(other.toPath, out.toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)

    val result = new HadoopParquetRepository()
      .readContent(ParquetFile(LocalPath(out.getAbsolutePath)), ReadConfig())
    result.map(_.totalRows) shouldBe scala.util.Success(50L)
  }

  it should "read a local file despite a stale .crc left by another tool" taggedAs IntegrationTest in {
    val out   = tempFile()
    val other = tempFile()
    crcOf(out).deleteOnExit()
    // Hadoop's checksumming LocalFileSystem writes .<name>.crc next to the file.
    val fs = org.apache.hadoop.fs.FileSystem.getLocal(new org.apache.hadoop.conf.Configuration())
    val os = fs.create(new org.apache.hadoop.fs.Path(out.getAbsolutePath))
    try os.write("stale".getBytes)
    finally os.close()
    crcOf(out).exists() shouldBe true

    repo.writeContent(LocalPath(other.getAbsolutePath), otherData, None).isSuccess shouldBe true
    Files.copy(other.toPath, out.toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)

    val result = new HadoopParquetRepository()
      .readContent(ParquetFile(LocalPath(out.getAbsolutePath)), ReadConfig())
    result.map(_.totalRows) shouldBe scala.util.Success(50L)
  }

  // ── Compression roundtrips ──────────────────────────────────────────────

  "ParquetRepository" should "write and read back data with Snappy compression" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(
        loc,
        sampleData,
        None,
        WriteConfig(compressionType = CompressionType.Snappy)
      )
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows should have length 3
    result.get.totalRows shouldBe 3L
    result.get.rows.head.keys should contain allOf ("id", "name", "score")
  }

  it should "write and read back data with Gzip compression" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(
        loc,
        sampleData,
        None,
        WriteConfig(compressionType = CompressionType.Gzip)
      )
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows should have length 3
    result.get.totalRows shouldBe 3L
    result.get.rows.head.keys should contain allOf ("id", "name", "score")
  }

  it should "write and read back data with Uncompressed" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(
        loc,
        sampleData,
        None,
        WriteConfig(compressionType = CompressionType.Uncompressed)
      )
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows should have length 3
  }

  it should "write and read back data with Zstd compression" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(
        loc,
        sampleData,
        None,
        WriteConfig(compressionType = CompressionType.Zstd)
      )
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows should have length 3
  }

  // ── Schema ─────────────────────────────────────────────────────────────

  it should "read schema columns from a written file" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readFileInfo(ParquetFile(loc)).map(_._1)
    result.isSuccess shouldBe true
    result.get.columns.map(_.name) should contain allOf ("id", "name", "score")
    result.get.totalRowCount shouldBe 3L
    result.get.rowGroupCount shouldBe 1L
  }

  // ── Metadata ───────────────────────────────────────────────────────────

  it should "read metadata with non-zero file size" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readFileInfo(ParquetFile(loc)).map(_._2)
    result.isSuccess shouldBe true
    result.get.fileSize should be > 0L
    result.get.createdAt shouldBe None
    result.get.modifiedAt shouldBe defined
  }

  it should "report Parquet format version (1.0 or 2.0), not writer library string" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readFileInfo(ParquetFile(loc)).map(_._2)
    result.isSuccess shouldBe true
    val version = result.get.version
    version should (equal("1.0") or equal("2.0"))
    version should not include "parquet"
    version should not include "version"
  }

  // ── Profile/region threading ───────────────────────────────────────────

  it should "accept profile and region params without breaking local file operations" taggedAs IntegrationTest in {
    val repoWithOpts = new HadoopParquetRepository(
      profile = Some("custom"),
      region = Some("us-east-2")
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repoWithOpts.writeContent(loc, sampleData, None).isSuccess shouldBe true
    val result = repoWithOpts.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows should have size 3
  }

  // ── Validation ─────────────────────────────────────────────────────────

  it should "report no issues for a valid written file" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.validateFile(ParquetFile(loc))
    result.isSuccess shouldBe true
    result.get shouldBe empty
  }

  it should "fail with FileNotFoundException for missing path" taggedAs IntegrationTest in {
    val loc    = LocalPath("/tmp/parqueteer_no_such_file_xyz.parquet")
    val result = repo.validateFile(ParquetFile(loc))
    result.isFailure shouldBe true
    result.failed.get shouldBe a[java.io.FileNotFoundException]
  }

  // ── ReadConfig ─────────────────────────────────────────────────────────

  it should "respect maxRows limit and mark content as partial" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result =
      repo.readContent(ParquetFile(loc), ReadConfig(maxRows = Some(2L)))
    result.isSuccess shouldBe true
    result.get.rows should have length 2
    result.get.isPartial shouldBe true
  }

  it should "return zero rows for maxRows = Some(0L)" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result =
      repo.readContent(ParquetFile(loc), ReadConfig(maxRows = Some(0L)))
    result.isSuccess shouldBe true
    result.get.rows shouldBe empty
  }

  it should "return only requested columns (column projection)" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(columns = Some(List("id", "name")))
    )
    result.isSuccess shouldBe true
    result.get.rows should have length 3
    result.get.rows.foreach { row =>
      row.keys should contain allOf ("id", "name")
      row.keys should not contain "score"
    }
  }

  it should "return all columns when columns is None" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head.keys should contain allOf ("id", "name", "score")
  }

  it should "return single projected column" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(columns = Some(List("name")))
    )
    result.isSuccess shouldBe true
    result.get.rows.map(_("name")) shouldBe List(
      CellValue.Str("Alice"),
      CellValue.Str("Bob"),
      CellValue.Str("Charlie")
    )
    result.get.rows.head.keys should not contain "id"
    result.get.rows.head.keys should not contain "score"
  }

  it should "fail when no requested columns exist in the file" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(columns = Some(List("nonexistent")))
    )
    result.isFailure shouldBe true
    result.failed.get.getMessage should include(
      "None of the requested columns exist"
    )
  }

  // ── Streaming ──────────────────────────────────────────────────────────

  it should "stream all rows via streamContent callback" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result =
      repo.streamContent(ParquetFile(loc), ReadConfig())(collected += _)
    result.isSuccess shouldBe true
    result.get shouldBe 3L
    collected.map(_("name")).toSet shouldBe Set(
      CellValue.Str("Alice"),
      CellValue.Str("Bob"),
      CellValue.Str("Charlie")
    )
  }

  it should "stream respects maxRows limit" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result =
      repo.streamContent(ParquetFile(loc), ReadConfig(maxRows = Some(2L)))(
        collected += _
      )
    result.isSuccess shouldBe true
    result.get shouldBe 2L
    collected should have length 2
  }

  it should "stream projects requested columns" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result = repo.streamContent(
      ParquetFile(loc),
      ReadConfig(columns = Some(List("name")))
    )(collected += _)
    result.isSuccess shouldBe true
    collected.foreach { row =>
      row.keys should contain("name")
      row.keys should not contain "id"
    }
  }

  it should "stream returns rows matching filter" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result = repo.streamContent(
      ParquetFile(loc),
      ReadConfig(filter = Some("""name = "Alice""""))
    )(collected += _)
    result.isSuccess shouldBe true
    collected should have length 1
    collected.head("name") shouldBe CellValue.Str("Alice")
  }

  // ── Parallel row group reading ──────────────────────────────────────────

  it should "return same rows with parallelism > 1 as sequential (single row group)" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val sequential = repo.readContent(ParquetFile(loc), ReadConfig()).get
    val parallel   =
      repo.readContent(ParquetFile(loc), ReadConfig(parallelism = 4)).get

    parallel.rows.map(_("name")).toSet shouldBe sequential.rows
      .map(_("name"))
      .toSet
    parallel.totalRows shouldBe sequential.totalRows
  }

  it should "read multiple row groups in parallel and return all rows" taggedAs IntegrationTest in {
    val loc      = LocalPath(tempFile().getAbsolutePath)
    val manyRows = (1 to 30)
      .map(i =>
        Map[String, CellValue](
          "id"   -> CellValue.I64(i.toLong),
          "name" -> CellValue.Str(s"user$i")
        )
      )
      .toList
    repo
      .writeContent(loc, manyRows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig(parallelism = 4))
    result.isSuccess shouldBe true
    result.get.rows should have length 30
    result.get.rows
      .map(_("id"))
      .toSet shouldBe (1L to 30L).map(CellValue.I64(_)).toSet
  }

  it should "respect maxRows limit in parallel mode" taggedAs IntegrationTest in {
    val loc      = LocalPath(tempFile().getAbsolutePath)
    val manyRows = (1 to 20)
      .map(i =>
        Map[String, CellValue](
          "id"   -> CellValue.I64(i.toLong),
          "name" -> CellValue.Str(s"u$i")
        )
      )
      .toList
    repo
      .writeContent(loc, manyRows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(parallelism = 4, maxRows = Some(5L))
    )
    result.isSuccess shouldBe true
    result.get.rows should have length 5
    result.get.isPartial shouldBe true
  }

  it should "return exactly maxRows rows when parallel + maxRows spans fewer row groups than total" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 100)
      .map(i => Map[String, CellValue]("id" -> CellValue.I64(i.toLong)))
      .toList
    // rowGroupSize = 1L forces one row per row group → 100 row groups total
    repo
      .writeContent(loc, rows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val config = ReadConfig(maxRows = Some(5L), parallelism = 4)
    val result = repo.readContent(ParquetFile(loc), config)
    result.isSuccess shouldBe true
    result.get.rows should have length 5
    result.get.isPartial shouldBe true
  }

  it should "project columns in parallel mode" taggedAs IntegrationTest in {
    val loc      = LocalPath(tempFile().getAbsolutePath)
    val manyRows = (1 to 10)
      .map(i =>
        Map[String, CellValue](
          "id"    -> CellValue.I64(i.toLong),
          "name"  -> CellValue.Str(s"u$i"),
          "score" -> CellValue.F64(i.toDouble)
        )
      )
      .toList
    repo
      .writeContent(loc, manyRows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(parallelism = 4, columns = Some(List("id", "name")))
    )
    result.isSuccess shouldBe true
    result.get.rows should have length 10
    result.get.rows.foreach { row =>
      row.keys should contain allOf ("id", "name")
      row.keys should not contain "score"
    }
  }

  it should "apply a filter in parallel mode" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(parallelism = 4, filter = Some("""name = "Alice""""))
    )
    result.isSuccess shouldBe true
    result.get.rows should have length 1
    result.get.rows.head("name") shouldBe CellValue.Str("Alice")
  }

  // ── IS NULL / IS NOT NULL type-aware filter ────────────────────────────

  it should "filter IS NULL on INT64 column without IllegalArgumentException" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "id"   -> CellValue.I64(1L),
        "name" -> CellValue.Str("Alice")
      ),
      Map[String, CellValue](
        "id"   -> CellValue.I64(2L),
        "name" -> CellValue.Null
      ),
      Map[String, CellValue](
        "id"   -> CellValue.I64(3L),
        "name" -> CellValue.Str("Charlie")
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      ReadConfig(filter = Some("id IS NOT NULL"))
    )
    result.isSuccess shouldBe true
    result.get.rows should have length 3
  }

  it should "filter IS NULL on DOUBLE column without IllegalArgumentException" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "id"    -> CellValue.I64(1L),
        "score" -> CellValue.F64(9.5)
      ),
      Map[String, CellValue](
        "id"    -> CellValue.I64(2L),
        "score" -> CellValue.Null
      ),
      Map[String, CellValue](
        "id"    -> CellValue.I64(3L),
        "score" -> CellValue.F64(7.1)
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result =
      repo.readContent(
        ParquetFile(loc),
        ReadConfig(filter = Some("score IS NOT NULL"))
      )
    result.isSuccess shouldBe true
  }

  // ── Edge cases ─────────────────────────────────────────────────────────

  it should "fail to write empty data (no schema to infer)" taggedAs IntegrationTest in {
    val loc    = LocalPath(tempFile().getAbsolutePath)
    val result = repo.writeContent(loc, List.empty, None)
    result.isFailure shouldBe true
  }

  it should "write and read back INT32 (Int) values preserving type" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "id"    -> CellValue.I32(1),
        "count" -> CellValue.I32(100)
      ),
      Map[String, CellValue](
        "id"    -> CellValue.I32(2),
        "count" -> CellValue.I32(-50)
      ),
      Map[String, CellValue](
        "id"    -> CellValue.I32(3),
        "count" -> CellValue.I32(Int.MaxValue)
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 3
    rows.head("id") shouldBe CellValue.I32(1)
    rows.head("count") shouldBe CellValue.I32(100)
    rows.last("count") shouldBe CellValue.I32(Int.MaxValue)
  }

  it should "write and read back FLOAT (Float) values" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "x" -> CellValue.F32(1.5f),
        "y" -> CellValue.F32(-2.5f)
      ),
      Map[String, CellValue](
        "x" -> CellValue.F32(0.0f),
        "y" -> CellValue.F32(100.0f)
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 2
    rows.head("x") match
      case CellValue.F32(f) => f shouldBe 1.5f +- 0.001f
      case v                => fail(s"Expected CellValue.F32, got $v")
    rows.head("y") match
      case CellValue.F32(f) => f shouldBe -2.5f +- 0.001f
      case v                => fail(s"Expected CellValue.F32, got $v")
  }

  it should "write and read back BOOLEAN values" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "name"   -> CellValue.Str("Alice"),
        "active" -> CellValue.Bool(true)
      ),
      Map[String, CellValue](
        "name"   -> CellValue.Str("Bob"),
        "active" -> CellValue.Bool(false)
      ),
      Map[String, CellValue](
        "name"   -> CellValue.Str("Charlie"),
        "active" -> CellValue.Bool(true)
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 3
    rows.head("active") shouldBe CellValue.Bool(true)
    rows(1)("active") shouldBe CellValue.Bool(false)
    rows.last("active") shouldBe CellValue.Bool(true)
  }

  it should "read null field as CellValue.Null (key present) via sequential path" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "id"   -> CellValue.I64(1L),
        "note" -> CellValue.Str("present")
      ),
      Map[String, CellValue](
        "id"   -> CellValue.I64(2L),
        "note" -> CellValue.Null
      ),
      Map[String, CellValue](
        "id"   -> CellValue.I64(3L),
        "note" -> CellValue.Str("also present")
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 3
    rows.head.get("note") shouldBe Some(CellValue.Str("present"))
    rows(1).keys should contain("note")
    rows(1)("note") shouldBe CellValue.Null
    rows.last.get("note") shouldBe Some(CellValue.Str("also present"))
  }

  it should "write and read back DATE (LocalDate) values as LocalDate" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue](
        "id"  -> CellValue.I64(1L),
        "dob" -> CellValue.Date(java.time.LocalDate.of(1990, 6, 15))
      ),
      Map[String, CellValue](
        "id"  -> CellValue.I64(2L),
        "dob" -> CellValue.Date(java.time.LocalDate.of(2001, 12, 1))
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 2
    rows.head("dob") shouldBe CellValue.Date(
      java.time.LocalDate.of(1990, 6, 15)
    )
    rows(1)("dob") shouldBe CellValue.Date(java.time.LocalDate.of(2001, 12, 1))
  }

  it should "write and read back TIMESTAMP (Instant) values as Instant" taggedAs IntegrationTest in {
    val ts1  = java.time.Instant.parse("2024-01-01T08:00:00Z")
    val ts2  = java.time.Instant.parse("2024-06-15T23:59:59Z")
    val data = List(
      Map[String, CellValue](
        "event" -> CellValue.Str("login"),
        "ts"    -> CellValue.Ts(ts1)
      ),
      Map[String, CellValue](
        "event" -> CellValue.Str("logout"),
        "ts"    -> CellValue.Ts(ts2)
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    val rows = result.get.rows
    rows should have length 2
    rows.head("ts") shouldBe CellValue.Ts(ts1)
    rows(1)("ts") shouldBe CellValue.Ts(ts2)
  }

  it should "emit CellValue.Null for absent fields in parallel (low-level) read path" taggedAs IntegrationTest in {
    val manyRows = (1 to 10).map { i =>
      if i == 5 then
        Map[String, CellValue](
          "id"   -> CellValue.I64(i.toLong),
          "note" -> CellValue.Null
        )
      else
        Map[String, CellValue](
          "id"   -> CellValue.I64(i.toLong),
          "note" -> CellValue.Str(s"row$i")
        )
    }.toList
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, manyRows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig(parallelism = 4))
    result.isSuccess shouldBe true
    val nullRow = result.get.rows.find(_("id") == CellValue.I64(5L)).get
    nullRow.contains("note") shouldBe true
    nullRow("note") shouldBe CellValue.Null
  }

  // ── Stats ───────────────────────────────────────────────────────────────

  "ParquetRepository.readStats" should "return stats for all columns" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true

    val stats = result.get
    stats.totalRows shouldBe 3L
    stats.rowGroupCount shouldBe 1L

    val cols = stats.columns.map(_.name)
    cols should contain allOf ("id", "name", "score")
  }

  it should "have correct null count (0) when no nulls present" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true

    val idStats = result.get.columns.find(_.name == "id").get
    idStats.nullCount shouldBe 0L
  }

  it should "return min and max values for numeric columns" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true

    val idStats = result.get.columns.find(_.name == "id").get
    idStats.minValue shouldBe defined
    idStats.maxValue shouldBe defined
    idStats.minValue.get shouldBe "1"
    idStats.maxValue.get shouldBe "3"
  }

  it should "report numerically correct min/max across multiple row groups, not lexicographic" taggedAs IntegrationTest in {
    // Values 1-200: lexicographic max is "99", numeric max is "200"
    // Use a tiny rowGroupSize to force the writer to flush multiple row groups
    val data = (1 to 200).toList.map(i =>
      Map[String, CellValue](
        "id"    -> CellValue.I64(i.toLong),
        "label" -> CellValue.Str(s"item_$i")
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, data, None, WriteConfig(rowGroupSize = 1024L))
      .isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true

    val stats = result.get
    // Must have produced multiple row groups for this test to be meaningful
    stats.rowGroupCount should be > 1L

    val idStats = stats.columns.find(_.name == "id").get
    idStats.minValue.get shouldBe "1"
    // Lexicographic ordering would give "99"; numeric ordering gives "200"
    idStats.maxValue.get shouldBe "200"
  }

  it should "attribute stats to the correct column when multiple columns span multiple row groups" taggedAs IntegrationTest in {
    // Regression guard for the per-block column lookup: with several columns and
    // several row groups, a bug that mismatches a chunk's stats to the wrong
    // column would show up as cross-wired min/max/nullCount between columns.
    val data = (1 to 300).toList.map(i =>
      Map[String, CellValue](
        "id"    -> CellValue.I64(i.toLong),
        "score" -> CellValue.F64(i.toDouble / 2),
        "label" -> CellValue.Str(f"item_$i%03d")
      )
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, data, None, WriteConfig(rowGroupSize = 1024L))
      .isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true
    val stats = result.get
    stats.rowGroupCount should be > 1L

    val byName = stats.columns.map(c => c.name -> c).toMap
    byName("id").minValue.get shouldBe "1"
    byName("id").maxValue.get shouldBe "300"
    byName("score").minValue.get shouldBe "0.5"
    byName("score").maxValue.get shouldBe "150.0"
    byName("label").minValue.get shouldBe "item_001"
    byName("label").maxValue.get shouldBe "item_300"
    stats.columns.foreach(_.nullCount shouldBe 0L)
  }

  it should "return min/max for BINARY-encoded DECIMAL columns" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue]("amount" -> CellValue.Dec(BigDecimal("123.45"))),
      Map[String, CellValue]("amount" -> CellValue.Dec(BigDecimal("-9.99"))),
      Map[String, CellValue]("amount" -> CellValue.Dec(BigDecimal("1000.00")))
    )
    val loc    = LocalPath(tempFile().getAbsolutePath)
    val schema = io.github.yusukensanta.parqueteer.core.models.ParquetSchema(
      columns = List(
        io.github.yusukensanta.parqueteer.core.models.ColumnInfo(
          "amount",
          "DECIMAL(10,2)",
          isOptional = true,
          maxDefinitionLevel = 1,
          maxRepetitionLevel = 0,
          compressionType = "SNAPPY"
        )
      ),
      rowGroupCount = 1L,
      totalRowCount = 3L
    )
    repo.writeContent(loc, data, Some(schema)).isSuccess shouldBe true

    val result = repo.readStats(ParquetFile(loc))
    result.isSuccess shouldBe true
    val amountStats = result.get.columns.find(_.name == "amount").get
    amountStats.minValue shouldBe defined
    amountStats.maxValue shouldBe defined
    amountStats.minValue.get shouldBe "-9.99"
    amountStats.maxValue.get shouldBe "1000.00"
  }

  // ── validateFile row-group integrity (#151) ──────────────────────────────

  it should "report issue for a file that cannot be opened as Parquet" taggedAs IntegrationTest in {
    val f = tempFile()
    java.nio.file.Files.write(f.toPath, "not a parquet file".getBytes("UTF-8"))

    val result = repo.validateFile(ParquetFile(LocalPath(f.getAbsolutePath)))
    result.isSuccess shouldBe true
    result.get should not be empty
    result.get.head should include("cannot be opened")
  }

  it should "spot-check (deep=false default) a multi-row-group file with no issues" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 5)
      .map(i => Map[String, CellValue]("id" -> CellValue.I64(i.toLong)))
      .toList
    repo
      .writeContent(loc, rows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.validateFile(ParquetFile(loc))
    result.isSuccess shouldBe true
    result.get shouldBe empty
  }

  it should "deep-validate a multi-row-group file with no issues" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 5)
      .map(i => Map[String, CellValue]("id" -> CellValue.I64(i.toLong)))
      .toList
    repo
      .writeContent(loc, rows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.validateFile(ParquetFile(loc), deep = true)
    result.isSuccess shouldBe true
    result.get shouldBe empty
  }

  // Exercises the skipNextRowGroup path: with 4 row groups, spot-check reads
  // indices {0, 2, 3} and skips index 1. If skipNextRowGroup throws it must
  // be collected into issues (not escape as Failure).
  it should "spot-check a 4-row-group file collecting any skipNextRowGroup failure as an issue" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 4)
      .map(i => Map[String, CellValue]("id" -> CellValue.I64(i.toLong)))
      .toList
    repo
      .writeContent(loc, rows, None, WriteConfig(rowGroupSize = 1L))
      .isSuccess shouldBe true

    val result = repo.validateFile(ParquetFile(loc), deep = false)
    result.isSuccess shouldBe true
    result.get shouldBe empty
  }

  // ── writeContentStream sparse-column error (#153) ───────────────────────

  it should "give actionable error for column absent from schema in writeContentStream" taggedAs IntegrationTest in {
    val schema = ParquetSchema(
      columns = List(
        ColumnInfo("id", "INT64", isOptional = true, 1, 0, "UNCOMPRESSED")
      ),
      rowGroupCount = 0L,
      totalRowCount = 0L
    )
    val loc    = LocalPath(tempFile().getAbsolutePath)
    val result = repo.writeContentStream(loc, schema) { write =>
      write(
        Map(
          "id"          -> CellValue.I64(1L),
          "unknown_col" -> CellValue.Str("surprise")
        )
      )
    }
    result.isFailure shouldBe true
    result.failed.get.getMessage should include("unknown_col")
    result.failed.get.getMessage should include("schema")
  }

  // ── Filter parse error propagation ────────────────────────────────────

  it should "return Failure when filter expression fails schema-aware parsing" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo
      .writeContent(loc, sampleData, None)
      .get // sampleData has columns: id, name, score

    // "score > \"hello\"" causes parseWithSchema to return Left because '>'
    // requires a numeric value but "hello" is a String.
    // Before fix: Left is silently dropped via .toOption → noopFilter → Success with all 3 rows.
    // After fix: Left causes a throw inside Try { } → Failure propagates to the caller.
    val config = ReadConfig(filter = Some("""score > "hello""""))
    val result = repo.readContent(ParquetFile(loc), config)

    result.isFailure shouldBe true
    result.failed.get shouldBe a[ParqueteerError.FilterParseException]
    val ex =
      result.failed.get.asInstanceOf[ParqueteerError.FilterParseException]
    ex.expression shouldBe """score > "hello""""
    ex.getMessage should include("requires a numeric value")
  }

  it should "fail a read filtering on a column the file does not have" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).get // columns: id, name, score

    // parquet-mr reads a missing column as all-null: "scroe != 5" used to return every row.
    List(1, 2).foreach { parallelism =>
      withClue(s"parallelism=$parallelism") {
        val config = ReadConfig(filter = Some("scroe != 5"), parallelism = parallelism)
        val result = repo.readContent(ParquetFile(loc), config)
        result.isFailure shouldBe true
        result.failed.get shouldBe a[ParqueteerError.FilterParseException]
        result.failed.get.getMessage should include("column 'scroe' not found in schema")
      }
    }
  }

  it should "filter DATE, TIMESTAMP and string columns by range" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 5).toList.map { i =>
      Map(
        "id"   -> CellValue.I64(i.toLong),
        "day"  -> CellValue.Date(java.time.LocalDate.parse(s"2026-01-0$i")),
        "at"   -> CellValue.Ts(java.time.Instant.parse(s"2026-01-0${i}T12:00:00Z")),
        "name" -> CellValue.Str(s"n$i")
      )
    }
    repo.writeContent(loc, rows, None).get

    def ids(filter: String): List[Long] =
      repo
        .readContent(ParquetFile(loc), ReadConfig(filter = Some(filter)))
        .get
        .rows
        .map(_("id"))
        .collect { case CellValue.I64(l) => l }

    ids("""day >= "2026-01-04"""") shouldBe List(4L, 5L)
    ids("""day BETWEEN "2026-01-02" AND "2026-01-03"""") shouldBe List(2L, 3L)
    ids("""at < "2026-01-02T12:00:00Z"""") shouldBe List(1L)
    ids("""at BETWEEN "2026-01-02" AND "2026-01-04T12:00:00Z"""") shouldBe List(2L, 3L, 4L)
    ids("""name > "n3"""") shouldBe List(4L, 5L)

    val bad = repo.readContent(ParquetFile(loc), ReadConfig(filter = Some("""day >= "Jan 1"""")))
    bad.failed.get shouldBe a[ParqueteerError.FilterParseException]
    bad.failed.get.getMessage should include("yyyy-MM-dd")
  }

  it should "apply every ordered operator to STRING, DATE and TIMESTAMP columns, top-level and nested" taggedAs IntegrationTest in {
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    import org.apache.parquet.schema.Types as PTypes
    import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
    import org.apache.parquet.schema.Type.Repetition
    import org.apache.parquet.schema.LogicalTypeAnnotation
    import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
    import org.apache.parquet.example.data.simple.SimpleGroupFactory

    def prim(t: PrimitiveTypeName, ann: LogicalTypeAnnotation, name: String) =
      PTypes.primitive(t, Repetition.OPTIONAL).as(ann).named(name)
    val rangeSchema = PTypes
      .buildMessage()
      .addField(PTypes.primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED).named("id"))
      .addField(prim(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType(), "name"))
      .addField(prim(PrimitiveTypeName.INT32, LogicalTypeAnnotation.dateType(), "d"))
      .addField(
        prim(
          PrimitiveTypeName.INT64,
          LogicalTypeAnnotation.timestampType(true, TimeUnit.MILLIS),
          "ts_ms"
        )
      )
      .addField(
        prim(
          PrimitiveTypeName.INT64,
          LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS),
          "ts_us"
        )
      )
      .addField(
        PTypes
          .optionalGroup()
          .addField(prim(PrimitiveTypeName.INT32, LogicalTypeAnnotation.dateType(), "d"))
          .addField(
            prim(
              PrimitiveTypeName.INT64,
              LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS),
              "ts"
            )
          )
          .named("a")
      )
      .named("root")

    // One pre-1970 row, two rows a millisecond apart just after the epoch, one recent row.
    val instants = List(
      java.time.Instant.parse("1969-12-31T23:59:59.999Z"),
      java.time.Instant.parse("1970-01-01T00:00:00.001Z"),
      java.time.Instant.parse("1970-01-01T00:00:00.002Z"),
      java.time.Instant.parse("2026-01-01T00:00:00Z")
    )
    val days =
      List("1969-12-31", "1970-01-01", "1970-01-02", "2026-01-01").map(java.time.LocalDate.parse)
    val names                              = List("a", "b", "c", "d")
    def micros(i: java.time.Instant): Long = i.getEpochSecond * 1000000L + i.getNano / 1000

    val f       = tempFile()
    val factory = new SimpleGroupFactory(rangeSchema)
    val writer  = ExampleParquetWriter
      .builder(new org.apache.hadoop.fs.Path(f.getAbsolutePath))
      .withType(rangeSchema)
      .withConf(new org.apache.hadoop.conf.Configuration())
      .build()
    instants.indices.foreach { idx =>
      val g = factory.newGroup()
      g.add("id", (idx + 1).toLong)
      g.add("name", names(idx))
      g.add("d", days(idx).toEpochDay.toInt)
      g.add("ts_ms", instants(idx).toEpochMilli)
      g.add("ts_us", micros(instants(idx)))
      val a = g.addGroup("a")
      a.add("d", days(idx).toEpochDay.toInt)
      a.add("ts", micros(instants(idx)))
      writer.write(g)
    }
    writer.close()
    val loc = LocalPath(f.getAbsolutePath)

    def ids(filter: String): List[Long] =
      repo
        .readContent(ParquetFile(loc), ReadConfig(filter = Some(filter)))
        .get
        .rows
        .map(_("id"))
        .collect { case CellValue.I64(l) => l }

    val cases = List(
      // STRING, boundary equal to the literal
      """name > "b""""               -> List(3L, 4L),
      """name >= "b""""              -> List(2L, 3L, 4L),
      """name < "b""""               -> List(1L),
      """name <= "b""""              -> List(1L, 2L),
      """name BETWEEN "b" AND "c"""" -> List(2L, 3L),
      // DATE, boundary and pre-1970
      """d > "1970-01-01""""                        -> List(3L, 4L),
      """d >= "1970-01-01""""                       -> List(2L, 3L, 4L),
      """d < "1970-01-01""""                        -> List(1L),
      """d <= "1970-01-01""""                       -> List(1L, 2L),
      """d BETWEEN "1969-12-31" AND "1970-01-01"""" -> List(1L, 2L),
      // TIMESTAMP(MILLIS), boundary equal to the literal
      """ts_ms > "1970-01-01T00:00:00.001Z""""  -> List(3L, 4L),
      """ts_ms >= "1970-01-01T00:00:00.001Z"""" -> List(2L, 3L, 4L),
      """ts_ms < "1970-01-01T00:00:00.001Z""""  -> List(1L),
      """ts_ms <= "1970-01-01T00:00:00.001Z"""" -> List(1L, 2L),
      """ts_ms < "1970-01-01""""                -> List(1L),
      // TIMESTAMP(MILLIS), literal 1.5 ms: finer than the column's unit
      """ts_ms > "1970-01-01T00:00:00.0015Z""""  -> List(3L, 4L),
      """ts_ms >= "1970-01-01T00:00:00.0015Z"""" -> List(3L, 4L),
      """ts_ms < "1970-01-01T00:00:00.0015Z""""  -> List(1L, 2L),
      """ts_ms <= "1970-01-01T00:00:00.0015Z"""" -> List(1L, 2L),
      // TIMESTAMP(MILLIS), pre-1970 sub-unit literal (-0.5 ms)
      """ts_ms >= "1969-12-31T23:59:59.9995Z"""" -> List(2L, 3L, 4L),
      """ts_ms BETWEEN "1969-12-31T23:59:59.999Z" AND "1970-01-01T00:00:00.002Z"""" -> List(
        1L,
        2L,
        3L
      ),
      // TIMESTAMP(MICROS), boundary, sub-unit and pre-1970
      """ts_us > "1970-01-01T00:00:00.001Z""""                        -> List(3L, 4L),
      """ts_us >= "1970-01-01T00:00:00.001Z""""                       -> List(2L, 3L, 4L),
      """ts_us < "1970-01-01T00:00:00.001Z""""                        -> List(1L),
      """ts_us <= "1970-01-01T00:00:00.001Z""""                       -> List(1L, 2L),
      """ts_us >= "1970-01-01T00:00:00.0010005Z""""                   -> List(3L, 4L),
      """ts_us <= "1970-01-01T00:00:00.0010005Z""""                   -> List(1L, 2L),
      """ts_us BETWEEN "1969-12-31" AND "1970-01-01T00:00:00.002Z"""" -> List(1L, 2L, 3L),
      // Nested DATE and TIMESTAMP fields
      """a.ts >= "1970-01-01T00:00:00.001Z""""        -> List(2L, 3L, 4L),
      """a.ts < "1970-01-01""""                       -> List(1L),
      """a.d BETWEEN "1969-12-31" AND "1970-01-01"""" -> List(1L, 2L),
      """a.d > "1970-01-02""""                        -> List(4L)
    )
    cases.foreach { case (filter, expected) =>
      withClue(filter)(ids(filter) shouldBe expected)
    }
  }

  it should "treat a leaf under a null optional struct as null for nested IS NULL and IS NOT NULL" taggedAs IntegrationTest in {
    // parquet-mr's record filter sees a leaf whose definition level is below its maximum as
    // null, whether the leaf itself or an enclosing optional struct is the null level. So a
    // row whose whole address struct is null matches address.city IS NULL, and never IS NOT NULL.
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    import org.apache.parquet.schema.MessageTypeParser
    import org.apache.parquet.example.data.simple.SimpleGroupFactory

    val nestedSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 id;
        |  optional group address {
        |    optional binary city (STRING);
        |    optional int32 zip;
        |  }
        |}""".stripMargin
    )
    val f       = tempFile()
    val factory = new SimpleGroupFactory(nestedSchema)
    val writer  = ExampleParquetWriter
      .builder(new org.apache.hadoop.fs.Path(f.getAbsolutePath))
      .withType(nestedSchema)
      .withConf(new org.apache.hadoop.conf.Configuration())
      .build()
    // 1: both leaves set; 2: city null; 3: address struct null; 4: zip null
    val rows = List(
      (1L, Some((Some("Tokyo"), Some(100)))),
      (2L, Some((None, Some(200)))),
      (3L, None),
      (4L, Some((Some("Osaka"), None)))
    )
    rows.foreach { case (id, address) =>
      val g = factory.newGroup()
      g.add("id", id)
      address.foreach { case (city, zip) =>
        val a = g.addGroup("address")
        city.foreach(a.add("city", _))
        zip.foreach(a.add("zip", _))
      }
      writer.write(g)
    }
    writer.close()
    val loc = LocalPath(f.getAbsolutePath)

    def ids(filter: String, parallelism: Int): List[Long] =
      repo
        .readContent(ParquetFile(loc), ReadConfig(filter = Some(filter), parallelism = parallelism))
        .get
        .rows
        .map(_("id"))
        .collect { case CellValue.I64(l) => l }
        .sorted

    val cases = List(
      "address.city IS NULL"                               -> List(2L, 3L),
      "address.city IS NOT NULL"                           -> List(1L, 4L),
      "address.zip IS NULL"                                -> List(3L, 4L),
      "address.zip IS NOT NULL"                            -> List(1L, 2L),
      "address.city IS NULL AND address.zip IS NOT NULL"   -> List(2L),
      "address.city IS NULL AND address.zip IS NULL"       -> List(3L),
      "NOT address.city IS NULL"                           -> List(1L, 4L),
      """address.city IS NULL OR address.city = "Osaka"""" -> List(2L, 3L, 4L)
    )
    for
      parallelism        <- List(1, 4)
      (filter, expected) <- cases
    do withClue(s"$filter (parallelism $parallelism)")(ids(filter, parallelism) shouldBe expected)
  }

  // ── Cloud auth error mapping (#H3) ─────────────────────────────────────

  "HadoopParquetRepository" should "wrap S3 auth failure as CloudAuthException" in {
    // Unset AWS credentials by pointing to a non-existent profile
    val repo =
      new HadoopParquetRepository(profile = Some("__nonexistent_profile_xyz__"))
    val file   = ParquetFile(S3Location("test-bucket", "key.parquet", None))
    val result = repo.readFileInfo(file).map(_._1)
    result.isFailure shouldBe true
    // After our fix, the error should be a CloudAuthException
    result.failed.get shouldBe a[ParqueteerError.CloudAuthException]
    // Also verify the full error pipeline maps to CloudAuthError
    result.toParqueteerError shouldBe a[Left[?, ?]]
    result.toParqueteerError.swap.toOption.get shouldBe a[
      ParqueteerError.CloudAuthError
    ]
  }

  // ── TIMESTAMP_MICROS sequential decode (#154) ────────────────────────────

  it should "decode TIMESTAMP_MICROS as ISO-8601 Instant in sequential read" taggedAs IntegrationTest in {
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    import org.apache.parquet.schema.Types as PTypes
    import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
    import org.apache.parquet.schema.Type.Repetition
    import org.apache.parquet.schema.LogicalTypeAnnotation
    import org.apache.parquet.example.data.simple.SimpleGroupFactory

    val microsSchema = PTypes
      .buildMessage()
      .addField(
        PTypes
          .primitive(PrimitiveTypeName.INT64, Repetition.OPTIONAL)
          .as(
            LogicalTypeAnnotation
              .timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS)
          )
          .named("ts")
      )
      .named("root")

    val f       = tempFile()
    val conf    = new org.apache.hadoop.conf.Configuration()
    val factory = new SimpleGroupFactory(microsSchema)
    val writer  = ExampleParquetWriter
      .builder(new org.apache.hadoop.fs.Path(f.getAbsolutePath))
      .withType(microsSchema)
      .withConf(conf)
      .build()
    // 1716336000000000 microseconds = 2024-05-22T00:00:00Z
    val group = factory.newGroup()
    group.add("ts", 1716336000000000L)
    writer.write(group)
    writer.close()

    val loc    = LocalPath(f.getAbsolutePath)
    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head("ts") shouldBe CellValue.Ts(
      java.time.Instant.parse("2024-05-22T00:00:00Z")
    )
  }

  "HadoopParquetRepository.cacheStats" should "count footer cache hits and misses" taggedAs IntegrationTest in {
    val freshRepo = new HadoopParquetRepository()
    val loc       = LocalPath(tempFile().getAbsolutePath)
    freshRepo
      .writeContent(loc, List(Map("x" -> CellValue.I64(1L))), None)
      .get

    val before = freshRepo.cacheStats()
    before.footerHits shouldBe 0L
    before.footerMisses shouldBe 0L

    freshRepo.readContent(ParquetFile(loc), ReadConfig()).get
    val afterFirst = freshRepo.cacheStats()
    afterFirst.footerMisses shouldBe 1L
    afterFirst.footerHits shouldBe 0L

    freshRepo.readContent(ParquetFile(loc), ReadConfig()).get
    val afterSecond = freshRepo.cacheStats()
    afterSecond.footerHits shouldBe 1L
    afterSecond.footerMisses shouldBe 1L
  }

  "HadoopParquetRepository.deleteFile" should "invalidate the footer cache so a later write+read at the same path is not served stale metadata" taggedAs IntegrationTest in {
    val freshRepo = new HadoopParquetRepository()
    val loc       = LocalPath(tempFile().getAbsolutePath)

    freshRepo.writeContent(loc, List(Map("x" -> CellValue.I64(1L))), None).get
    freshRepo.readContent(ParquetFile(loc), ReadConfig()).get.rows should have size 1

    freshRepo.deleteFile(loc).get
    freshRepo
      .writeContent(
        loc,
        List(Map("x" -> CellValue.I64(1L)), Map("x" -> CellValue.I64(2L))),
        None
      )
      .get

    val result = freshRepo.readContent(ParquetFile(loc), ReadConfig()).get
    result.rows should have size 2
  }

  "HadoopParquetRepository.writeContent" should "infer schema from all rows (not just first 1000), so late-appearing columns are included" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    // Rows 1..1000 have only "id". Row 1001 introduces "extra".
    // Schema is inferred from all rows, so "extra" is in the schema and the write succeeds.
    val rows = (1 to 1000)
      .map(n => Map[String, CellValue]("id" -> CellValue.I64(n.toLong)))
      .toList
    val rowWithExtra = Map[String, CellValue](
      "id"    -> CellValue.I64(1001L),
      "extra" -> CellValue.Str("hello")
    )
    val allRows = rows :+ rowWithExtra
    val result  = repo.writeContent(loc, allRows, None)
    result.isSuccess shouldBe true
    val readBack = repo.readContent(ParquetFile(loc), ReadConfig()).get.rows
    readBack should have size 1001
    readBack.last.get("extra") shouldBe Some(CellValue.Str("hello"))
  }

  // ── logicalTypeName round-trip: DECIMAL / INT96 / FIXED_LEN_BYTE_ARRAY ──

  it should "readSchemaFields returns DECIMAL(p,s) for a BINARY-backed decimal column" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue]("price" -> CellValue.Dec(BigDecimal("9.99"))),
      Map[String, CellValue]("price" -> CellValue.Dec(BigDecimal("100.00")))
    )
    val schema = ParquetSchema(
      columns = List(
        ColumnInfo(
          "price",
          "DECIMAL(10,2)",
          isOptional = true,
          1,
          0,
          "UNCOMPRESSED"
        )
      ),
      rowGroupCount = 1L,
      totalRowCount = 2L
    )
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, data, Some(schema)).isSuccess shouldBe true

    val fields = repo.readSchemaFields(ParquetFile(loc)).get
    fields should have size 1
    fields.head.name shouldBe "price"
    fields.head.dataType shouldBe "DECIMAL(10,2)"
  }

  it should "readSchemaFields round-trips DECIMAL type so convert/merge schema stays intact" taggedAs IntegrationTest in {
    val data = List(
      Map[String, CellValue]("amount" -> CellValue.Dec(BigDecimal("1.50"))),
      Map[String, CellValue]("amount" -> CellValue.Dec(BigDecimal("-3.00")))
    )
    val schema = ParquetSchema(
      columns = List(
        ColumnInfo(
          "amount",
          "DECIMAL(18,4)",
          isOptional = true,
          1,
          0,
          "UNCOMPRESSED"
        )
      ),
      rowGroupCount = 1L,
      totalRowCount = 2L
    )
    val srcLoc = LocalPath(tempFile().getAbsolutePath)
    val dstLoc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(srcLoc, data, Some(schema)).isSuccess shouldBe true

    val fields = repo.readSchemaFields(ParquetFile(srcLoc)).get
    fields.head.dataType should startWith("DECIMAL(")

    // Mirror what convert does: build ColumnInfo from FieldSummary and re-write.
    val dstSchema = ParquetSchema(
      columns = fields.map(f =>
        ColumnInfo(
          f.name,
          f.dataType,
          f.isOptional,
          if f.isOptional then 1 else 0,
          0,
          "UNCOMPRESSED"
        )
      ),
      rowGroupCount = 1L,
      totalRowCount = 2L
    )
    // Parallel path uses low-level decoder which supports BINARY-backed DECIMAL.
    val rows = repo
      .readContent(ParquetFile(srcLoc), ReadConfig(parallelism = 4))
      .get
      .rows
    repo.writeContent(dstLoc, rows, Some(dstSchema)).isSuccess shouldBe true

    val result = repo
      .readContent(ParquetFile(dstLoc), ReadConfig(parallelism = 4))
      .get
      .rows
    result should have size 2
    result.map(_("amount")).toSet shouldBe Set(
      CellValue.Dec(BigDecimal("1.5000")),
      CellValue.Dec(BigDecimal("-3.0000"))
    )
  }

  it should "parallel readContent with maxRows smaller than result set returns exactly maxRows rows" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 20)
      .map(i => Map[String, CellValue]("n" -> CellValue.I64(i.toLong)))
      .toList
    repo.writeContent(loc, rows, None).isSuccess shouldBe true

    val result = repo
      .readContent(
        ParquetFile(loc),
        ReadConfig(parallelism = 4, maxRows = Some(7L))
      )
      .get
    result.rows should have size 7
  }

  // ── H-B: isPartial false-positive with filter + exact maxRows match ───────
  it should "isPartial = false when filter matches exactly maxRows records (no more exist)" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    // 3 rows, 2 match name="Alice" or name="Bob"
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      // maxRows = 2 and exactly 2 rows match the filter → should NOT be partial
      ReadConfig(
        maxRows = Some(2L),
        filter = Some("""name = "Alice" OR name = "Bob"""")
      )
    )
    result.isSuccess shouldBe true
    result.get.rows should have size 2
    result.get.isPartial shouldBe false
  }

  it should "isPartial = true when filter matches more than maxRows records" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    repo.writeContent(loc, sampleData, None).isSuccess shouldBe true

    val result = repo.readContent(
      ParquetFile(loc),
      // maxRows = 1 but 3 rows match (all rows) → should be partial
      ReadConfig(maxRows = Some(1L), filter = Some("id > 0"))
    )
    result.isSuccess shouldBe true
    result.get.rows should have size 1
    result.get.isPartial shouldBe true
  }

  // ── M-A: null nested column always emitted as Null in parallel path ───────
  it should "parallel readContent emits Null key for absent optional nested group column" taggedAs IntegrationTest in {
    // Write a file with a nested (STRUCT) column using raw Parquet schema.
    // The nested column is optional, so some rows can have it absent (repCount=0).
    // decodeGroup must emit the key with Null rather than omitting it entirely.
    import org.apache.parquet.schema.MessageTypeParser
    import org.apache.parquet.example.data.simple.SimpleGroupFactory
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    import org.apache.hadoop.fs.Path as HadoopPath
    import org.apache.hadoop.conf.Configuration

    val loc    = LocalPath(tempFile().getAbsolutePath)
    val schema = MessageTypeParser.parseMessageType(
      """message test {
        |  required int64 id;
        |  optional group info {
        |    optional binary name (STRING);
        |  }
        |}""".stripMargin
    )
    val conf    = new Configuration()
    val factory = new SimpleGroupFactory(schema)

    val writer = ExampleParquetWriter
      .builder(new HadoopPath(loc.path))
      .withType(schema)
      .withConf(conf)
      .build()

    // Row 1: id=1, info present
    val row1 = factory.newGroup()
    row1.append("id", 1L)
    val infoGroup = row1.addGroup("info")
    infoGroup.append("name", "Alice")
    writer.write(row1)

    // Row 2: id=2, info absent (repCount=0 for "info")
    val row2 = factory.newGroup()
    row2.append("id", 2L)
    writer.write(row2)

    writer.close()

    val result = repo
      .readContent(ParquetFile(loc), ReadConfig(parallelism = 4))
      .get
    result.rows should have size 2

    // Both rows must have the "info" key present (even if Null)
    result.rows.foreach { row =>
      row.keys should contain("id")
      row.keys should contain("info")
    }

    result.rows
      .find(_("id") == CellValue.I64(2L))
      .get("info") shouldBe CellValue.Null
  }

  // ── globStatus ──────────────────────────────────────────────────────────

  "ParquetRepository.globStatus" should "match multiple files by a wildcard pattern" taggedAs IntegrationTest in {
    val dir = Files.createTempDirectory("parqueteer_glob_it_")
    dir.toFile.deleteOnExit()
    val fileA = LocalPath(dir.resolve("a.parquet").toString)
    val fileB = LocalPath(dir.resolve("b.parquet").toString)
    repo.writeContent(fileA, sampleData, None, WriteConfig()).isSuccess shouldBe true
    repo.writeContent(fileB, sampleData, None, WriteConfig()).isSuccess shouldBe true

    val result = repo.globStatus(LocalPath(dir.resolve("*.parquet").toString))
    result.isSuccess shouldBe true
    result.get.map(_.path).sorted shouldBe List(fileA.path, fileB.path).sorted
  }

  it should "return an empty list when nothing matches" taggedAs IntegrationTest in {
    val dir = Files.createTempDirectory("parqueteer_glob_it_empty_")
    dir.toFile.deleteOnExit()
    val result = repo.globStatus(LocalPath(dir.resolve("*.parquet").toString))
    result.isSuccess shouldBe true
    result.get shouldBe empty
  }

  it should "not match directories, only files" taggedAs IntegrationTest in {
    val dir = Files.createTempDirectory("parqueteer_glob_it_dirs_")
    dir.toFile.deleteOnExit()
    val subDir = Files.createDirectory(dir.resolve("nested.parquet"))
    subDir.toFile.deleteOnExit()
    val file = LocalPath(dir.resolve("real.parquet").toString)
    repo.writeContent(file, sampleData, None, WriteConfig()).isSuccess shouldBe true

    val result = repo.globStatus(LocalPath(dir.resolve("*.parquet").toString))
    result.isSuccess shouldBe true
    result.get.map(_.path) shouldBe List(file.path)
  }

  // ── DECIMAL round-trip (regression) ───────────────────────────────────────
  //
  // ParquetSchemaBuilder previously declared every DECIMAL column as BINARY.
  // That's valid per the Parquet spec, but parquet4s's reader (which parqueteer
  // uses for read/streamContent) only supports DECIMAL backed by
  // INT32/INT64/FIXED_LEN_BYTE_ARRAY -- so a file parqueteer wrote with a
  // DECIMAL column could never be read back by parqueteer itself, failing
  // with "BINARY is unsupported as a decimal type". These write-then-read
  // each precision tier the physical-type choice now covers.

  "ParquetRepository" should "round-trip a DECIMAL column through the INT32 tier (precision <= 9)" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val data = List(Map("price" -> CellValue.Dec(BigDecimal("9.99"))))
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head("price") shouldBe CellValue.Dec(BigDecimal("9.99"))
  }

  it should "round-trip a DECIMAL column through the INT64 tier (precision 10-18)" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val data = List(
      Map(
        "amount" -> CellValue.Dec(BigDecimal("123456789012.3456"))
      )
    )
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head("amount") shouldBe CellValue.Dec(
      BigDecimal("123456789012.3456")
    )
  }

  it should "round-trip a DECIMAL column through the FIXED_LEN_BYTE_ARRAY tier (precision > 18)" taggedAs IntegrationTest in {
    val loc = LocalPath(tempFile().getAbsolutePath)
    // 20 integer digits + 2 scale digits = precision 22, past the INT64 ceiling.
    val data = List(
      Map(
        "total" -> CellValue.Dec(BigDecimal("12345678901234567890.12"))
      )
    )
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head("total") shouldBe CellValue.Dec(
      BigDecimal("12345678901234567890.12")
    )
  }

  it should "round-trip a negative DECIMAL value through the FIXED_LEN_BYTE_ARRAY tier" taggedAs IntegrationTest in {
    // Exercises sign-extension padding on the negative side, not just zero-padding.
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val data = List(
      Map(
        "total" -> CellValue.Dec(BigDecimal("-12345678901234567890.12"))
      )
    )
    repo.writeContent(loc, data, None).isSuccess shouldBe true

    val result = repo.readContent(ParquetFile(loc), ReadConfig())
    result.isSuccess shouldBe true
    result.get.rows.head("total") shouldBe CellValue.Dec(
      BigDecimal("-12345678901234567890.12")
    )
  }

  // ── Writer tuning ────────────────────────────────────────────────────────

  "ParquetRepository writer tuning" should "omit dictionary encodings when enableDictionary is false" taggedAs IntegrationTest in {
    // Repeated values so the writer would choose a dictionary if allowed.
    val rows = List.fill(200)(Map("name" -> CellValue.Str("same"), "id" -> CellValue.I64(1L)))
    def encodingsWith(dictionary: Boolean): Set[String] =
      val loc = LocalPath(tempFile().getAbsolutePath)
      repo
        .writeContent(loc, rows, None, WriteConfig(enableDictionary = dictionary))
        .isSuccess shouldBe true
      repo.readFileInfo(ParquetFile(loc)).map(_._1).get.columns.flatMap(_.encodings).toSet
    encodingsWith(dictionary = true).exists(_.contains("DICTIONARY")) shouldBe true
    encodingsWith(dictionary = false).exists(_.contains("DICTIONARY")) shouldBe false
  }

  it should "round-trip data written with a small page size" taggedAs IntegrationTest in {
    val loc  = LocalPath(tempFile().getAbsolutePath)
    val rows = (1 to 2000).map(i => Map("id" -> CellValue.I64(i.toLong))).toList
    repo.writeContent(loc, rows, None, WriteConfig(pageSize = 1024)).isSuccess shouldBe true
    repo.readContent(ParquetFile(loc), ReadConfig()).get.rows should have length 2000
  }

  "HadoopParquetRepository.createOutputStream" should "create a new local file, including missing parent directories" taggedAs IntegrationTest in {
    val dir = Files.createTempDirectory("parqueteer_out_")
    val out = dir.resolve("nested/out.csv")
    try
      val os = repo.createOutputStream(LocalPath(out.toString)).get
      try os.write("a\n".getBytes("UTF-8"))
      finally os.close()
      Files.readString(out) shouldBe "a\n"
    finally
      Files.deleteIfExists(out)
      Files.deleteIfExists(out.getParent)
      Files.deleteIfExists(dir)
  }

  it should "refuse to open an existing local file" taggedAs IntegrationTest in {
    val existing = Files.createTempFile("parqueteer_out_", ".csv")
    try
      Files.writeString(existing, "keep")
      val res = repo.createOutputStream(LocalPath(existing.toString))
      res.failed.get shouldBe a[java.nio.file.FileAlreadyExistsException]
      Files.readString(existing) shouldBe "keep"
    finally Files.deleteIfExists(existing)
  }
end ParquetRepositoryIntegrationTest
