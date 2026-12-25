package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.ParquetRepository
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.{Failure, Success, Try}
import java.io.ByteArrayInputStream
import java.time.Instant

class ParquetServiceTest extends AnyFlatSpec with Matchers:

  // ── Test Double ──────────────────────────────────────────────────────────
  private class FakeParquetRepository(
      contentResult: Try[FileContent] = Success(defaultContent),
      schemaResult: Try[ParquetSchema] = Success(defaultSchema),
      metadataResult: Try[FileMetadata] = Success(defaultMetadata),
      validateResult: Try[List[String]] = Success(List.empty),
      writeResult: Try[Unit] = Success(()),
      streamResult: Try[Unit] = Success(()),
      statsResult: Try[FileStats] = Success(defaultStats),
      schemaFieldsResult: Try[List[FieldSummary]] = Success(
        defaultSchemaFields
      ),
      deleteResult: Try[Unit] = Success(()),
      inferSchemaResult: Try[ParquetSchema] = Success(defaultSchema)
  ) extends ParquetRepository:

    override def readContent(
        file: ParquetFile,
        config: ReadConfig
    ): Try[FileContent] = contentResult

    override def readFileInfo(
        file: ParquetFile
    ): Try[(ParquetSchema, FileMetadata, List[RowGroupInfo])] =
      for
        s <- schemaResult
        m <- metadataResult
      yield (s, m, Nil)

    override def validateFile(
        file: ParquetFile,
        deep: Boolean = false
    ): Try[List[String]] =
      validateResult

    override def writeContent(
        location: StorageLocation,
        data: List[Map[String, CellValue]],
        schema: Option[ParquetSchema],
        config: WriteConfig = WriteConfig()
    ): Try[Unit] = writeResult

    override def streamContent(
        file: ParquetFile,
        config: ReadConfig
    )(process: Map[String, CellValue] => Unit): Try[Long] =
      streamResult.map { _ =>
        contentResult.get.rows.foreach(process)
        contentResult.get.rows.length.toLong
      }

    override def writeContentStream(
        location: StorageLocation,
        schema: ParquetSchema,
        config: WriteConfig
    )(feed: (Map[String, CellValue] => Unit) => Unit): Try[Long] =
      writeResult.map { _ =>
        var count = 0L
        feed(_ => count += 1)
        count
      }
    override def readStats(file: ParquetFile): Try[FileStats] = statsResult

    override def readSchemaFields(
        file: ParquetFile
    ): Try[List[FieldSummary]]                                    = schemaFieldsResult
    override def deleteFile(location: StorageLocation): Try[Unit] = deleteResult

    override def inferSchemaFromRows(
        rows: Iterator[Map[String, CellValue]]
    ): Try[ParquetSchema] =
      val _ = rows; inferSchemaResult

  end FakeParquetRepository

  // Every schema read waits until a second one is in progress.
  private def gatedSchemaRepo(): FakeParquetRepository =
    new FakeParquetRepository():
      private val bothReading = new java.util.concurrent.CyclicBarrier(2)
      override def readSchemaFields(file: ParquetFile): Try[List[FieldSummary]] =
        // Opens only when two schema reads are in progress at once.
        Try(bothReading.await(20, java.util.concurrent.TimeUnit.SECONDS)).flatMap(_ =>
          super.readSchemaFields(file)
        )

  // ── Shared fixtures ──────────────────────────────────────────────────────
  private val defaultContent = FileContent(
    rows = List(
      Map("id" -> CellValue.I64(1L), "name" -> CellValue.Str("Alice"))
    ),
    totalRows = 1L,
    isPartial = false
  )

  private val defaultSchema = ParquetSchema(
    columns = List(ColumnInfo("id", "INT64", isOptional = false, 1, 0, "SNAPPY")),
    rowGroupCount = 1L,
    totalRowCount = 1L
  )

  private val defaultMetadata = FileMetadata(
    fileSize = 512L,
    createdAt = Some(Instant.parse("2024-01-01T00:00:00Z")),
    modifiedAt = None,
    compressionRatio = None,
    version = "2.0",
    createdBy = Some("test")
  )

  private val defaultStats = FileStats(
    columns = List(ColumnStats("id", "INT64", 0L, Some("1"), Some("100"))),
    totalRows = 1L,
    rowGroupCount = 1L
  )

  private val defaultSchemaFields =
    List(FieldSummary("id", "INT64", isOptional = false))

  // ── readFile ─────────────────────────────────────────────────────────────
  "ParquetService.readFile" should "return Right with populated ParquetFile" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readFile("/tmp/test.parquet")

    result.isRight shouldBe true
    result.toOption.get.content shouldBe defined
    result.toOption.get.schema shouldBe defined
    result.toOption.get.metadata shouldBe defined
  }

  it should "propagate content rows" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readFile("/tmp/test.parquet")

    result.toOption.get.content.get.rows should have length 1
    result.toOption.get.content.get.rows.head("name") shouldBe CellValue.Str(
      "Alice"
    )
  }

  it should "return Left for invalid path" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readFile("ftp://unsupported/path")
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.InvalidLocation]
    result.left.toOption.get.exitCode shouldBe 10
  }

  // ── getFileInfo ───────────────────────────────────────────────────────────
  "ParquetService.getFileInfo" should "return Right with schema and metadata but no content" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.getFileInfo("/tmp/test.parquet")

    result.isRight shouldBe true
    result.toOption.get.content shouldBe empty
    result.toOption.get.schema shouldBe defined
    result.toOption.get.metadata shouldBe defined
  }

  // ── validateFile ──────────────────────────────────────────────────────────
  "ParquetService.validateFile" should "return Right(valid) when no issues found" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.validateFile("/tmp/test.parquet")

    result.isRight shouldBe true
    result.toOption.get.isValid shouldBe true
    result.toOption.get.issues shouldBe empty
  }

  it should "return Right(invalid) when issues exist" in {
    val service = new ParquetService(
      new FakeParquetRepository(validateResult = Success(List("corrupted row group")))
    )
    val result = service.validateFile("/tmp/test.parquet")

    result.isRight shouldBe true
    result.toOption.get.isValid shouldBe false
    result.toOption.get.issues should contain("corrupted row group")
  }

  it should "pass deep=true through to repository" in {
    var capturedDeep = false
    val repo         = new FakeParquetRepository():
      override def validateFile(
          file: ParquetFile,
          deep: Boolean = false
      ): scala.util.Try[List[String]] =
        capturedDeep = deep
        scala.util.Success(List.empty)
    new ParquetService(repo).validateFile("/tmp/test.parquet", deep = true)
    capturedDeep shouldBe true
  }

  // ── getStats ──────────────────────────────────────────────────────────────
  "ParquetService.getStats" should "return Right with correct totalRows on success" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.getStats("/tmp/test.parquet")

    result.isRight shouldBe true
    result.toOption.get.totalRows shouldBe defaultStats.totalRows
  }

  it should "return Left(IOError) when readStats fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(statsResult = Failure(new RuntimeException("stats unavailable")))
    )
    val result = service.getStats("/tmp/test.parquet")

    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("stats unavailable")
  }

  it should "use exception class name when IOError cause has null message" in {
    val nullMsgEx = new RuntimeException(null.asInstanceOf[String])
    val err       = ParqueteerError.IOError(nullMsgEx)
    err.userMessage should not include "null"
    err.userMessage should include("RuntimeException")
  }

  it should "return Left(InvalidFormat) for an unsupported path scheme" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.getStats("ftp://unsupported/path")

    result.isLeft shouldBe true
  }

  // ── Error propagation ────────────────────────────────────────────────────
  "ParquetService.readFile" should "propagate Left(IOError) when readContent fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(contentResult = Failure(new RuntimeException("disk error")))
    )
    val result = service.readFile("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("disk error")
  }

  it should "propagate Left(IOError) when readSchema fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(schemaResult = Failure(new RuntimeException("schema corrupt")))
    )
    val result = service.readFile("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("schema corrupt")
  }

  it should "propagate Left(IOError) when readMetadata fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(metadataResult = Failure(new RuntimeException("metadata missing")))
    )
    val result = service.readFile("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("metadata missing")
  }

  "ParquetService.getFileInfo" should "propagate Left when readSchema fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(schemaResult = Failure(new RuntimeException("no schema")))
    )
    val result = service.getFileInfo("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("no schema")
  }

  it should "propagate Left when readMetadata fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(metadataResult = Failure(new RuntimeException("no metadata")))
    )
    val result = service.getFileInfo("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("no metadata")
  }

  "ParquetService.validateFile" should "propagate Left when repository validateFile fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(validateResult = Failure(new RuntimeException("cannot open file")))
    )
    val result = service.validateFile("/tmp/test.parquet")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("cannot open file")
  }

  "ParquetService.writeFile" should "propagate Left when writeContent fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(writeResult = Failure(new RuntimeException("write denied")))
    )
    val result =
      service.writeFile(
        "/tmp/out.parquet",
        List(Map("id" -> CellValue.I64(1L)))
      )
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("write denied")
  }

  // ── readDataFile ──────────────────────────────────────────────────────────
  "ParquetService.readDataFile" should "parse JSON file into rows" in {
    import java.nio.file.Files
    val f = java.io.File.createTempFile("parqueteer_rdf", ".json")
    f.deleteOnExit()
    Files.writeString(f.toPath, """[{"id": 1, "name": "Alice"}]""")

    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readDataFile(f.getAbsolutePath, InputFormat.Json)

    result.isRight shouldBe true
    result.toOption.get should have length 1
    result.toOption.get.head("name") shouldBe CellValue.Str("Alice")
  }

  it should "parse CSV file into rows" in {
    import java.nio.file.Files
    val f = java.io.File.createTempFile("parqueteer_rdf", ".csv")
    f.deleteOnExit()
    Files.writeString(f.toPath, "id,name\n1,Alice\n")

    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readDataFile(f.getAbsolutePath, InputFormat.Csv)

    result.isRight shouldBe true
    result.toOption.get.head("name") shouldBe CellValue.Str("Alice")
  }

  // ── stdin / pipe support (#42) ────────────────────────────────────────────
  "ParquetService.readDataFile" should "read JSON from stdin when path is -" in {
    val json  = """[{"id": 1, "name": "Alice"}]""".getBytes("UTF-8")
    val stdin = new ByteArrayInputStream(json)

    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readDataFile("-", InputFormat.Json, stdin)

    result.isRight shouldBe true
    result.toOption.get should have length 1
    result.toOption.get.head("name") shouldBe CellValue.Str("Alice")
  }

  it should "read CSV from stdin when path is -" in {
    val csv   = "id,name\n1,Alice\n2,Bob\n".getBytes("UTF-8")
    val stdin = new ByteArrayInputStream(csv)

    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readDataFile("-", InputFormat.Csv, stdin)

    result.isRight shouldBe true
    result.toOption.get should have length 2
    result.toOption.get.head("name") shouldBe CellValue.Str("Alice")
  }

  it should "close the InputStream after reading from stdin" in {
    var closed = false
    val stdin  = new ByteArrayInputStream("""[{"id":1}]""".getBytes("UTF-8")):
      override def close(): Unit =
        closed = true; super.close()
    val service = new ParquetService(new FakeParquetRepository())
    service.readDataFile("-", InputFormat.Json, stdin)
    closed shouldBe true
  }

  "ParquetService.readFile" should "return Left for stdin path (-)" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readFile("-")
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("stdin")
  }

  "ParquetService.parseJsonContent" should "parse JSON array" in {
    val rows = DataFileReader.parseJsonContent("""[{"x": 1}]""")
    rows should have length 1
    rows.head("x") shouldBe CellValue.I64(1L)
  }

  it should "preserve Long precision for large integers" in {
    val largeId = 9876543210L
    val rows    = DataFileReader.parseJsonContent(s"""[{"id": $largeId}]""")
    rows.head("id") shouldBe CellValue.I64(largeId)
  }

  it should "keep Double for fractional numbers" in {
    val rows = DataFileReader.parseJsonContent("""[{"score": 9.5}]""")
    rows.head("score") shouldBe CellValue.F64(9.5)
  }

  it should "infer date string in JSON as LocalDate" in {
    val rows =
      DataFileReader.parseJsonContent("""[{"name": "Alice", "dob": "1990-06-15"}]""")
    rows.head("dob") shouldBe CellValue.Date(
      java.time.LocalDate.of(1990, 6, 15)
    )
  }

  it should "infer timestamp string in JSON as Instant" in {
    val rows =
      DataFileReader.parseJsonContent(
        """[{"event": "login", "ts": "2024-01-01T08:00:00Z"}]"""
      )
    rows.head("ts") shouldBe a[CellValue.Ts]
  }

  it should "keep JSON boolean strings as CellValue.Str (JSON booleans are already typed)" in {
    val rows =
      DataFileReader.parseJsonContent("""[{"note": "true", "active": true}]""")
    rows.head("note") shouldBe CellValue.Str("true")
    rows.head("active") shouldBe CellValue.Bool(true)
  }

  it should "preserve 1.0 as Double, not coerce to Long" in {
    val rows = DataFileReader.parseJsonContent("""[{"x": 1.0}]""")
    rows.head("x") shouldBe CellValue.F64(1.0)
    rows.head("x") shouldBe a[CellValue.F64]
  }

  it should "preserve 0.0 as Double" in {
    val rows = DataFileReader.parseJsonContent("""[{"x": 0.0}]""")
    rows.head("x") shouldBe a[CellValue.F64]
  }

  it should "still keep whole numbers without decimal point as Long" in {
    val rows = DataFileReader.parseJsonContent("""[{"n": 42}]""")
    rows.head("n") shouldBe CellValue.I64(42L)
    rows.head("n") shouldBe a[CellValue.I64]
  }

  it should "map integers exceeding Long.MaxValue to Dec (BigDecimal fallback)" in {
    // 9223372036854775808 = Long.MaxValue + 1; no decimal point → toBigDecimal → Dec
    val rows = DataFileReader.parseJsonContent("""[{"n": 9223372036854775808}]""")
    rows.head("n") shouldBe a[CellValue.Dec]
  }

  it should "parse integer-valued scientific notation (1e10) as I64 not F64" in {
    val rows = DataFileReader.parseJsonContent("""[{"n": 1e10}]""")
    rows.head("n") shouldBe CellValue.I64(10000000000L)
  }

  it should "preserve 1.0 as Double (small integer with decimal — no precision risk)" in {
    val rows = DataFileReader.parseJsonContent("""[{"x": 1.0}]""")
    rows.head("x") shouldBe a[CellValue.F64]
  }

  it should "coerce large integer written with decimal point to I64 (avoids F64 precision loss)" in {
    // 10000000000000001 > 2^53; written with decimal in JSON → previously lost the trailing 1
    val rows = DataFileReader.parseJsonContent("""[{"id": 1.0000000000000001e16}]""")
    rows.head("id") shouldBe CellValue.I64(10000000000000001L)
  }

  it should "coerce huge decimal-point integer > Long.MaxValue to Dec" in {
    // 1e20 > Long.MaxValue — must use Dec, not lose precision in F64
    val rows = DataFileReader.parseJsonContent("""[{"n": 1.0e20}]""")
    rows.head("n") shouldBe CellValue.Dec(
      scala.math.BigDecimal("100000000000000000000")
    )
  }

  it should "coerce large fractional number to Dec instead of F64 (avoids integer-part precision loss)" in {
    // 12345678901234567.8 — integer part > 2^53; F64 would silently truncate the integer part.
    val rows = DataFileReader.parseJsonContent("""[{"price": 12345678901234567.8}]""")
    rows.head("price") shouldBe CellValue.Dec(
      scala.math.BigDecimal("12345678901234567.8")
    )
  }

  it should "still use F64 for small fractional numbers (integer part fits in F64)" in {
    val rows = DataFileReader.parseJsonContent("""[{"ratio": 1.5}]""")
    rows.head("ratio") shouldBe CellValue.F64(1.5)
  }

  it should "keep scientific-notation dot-float (1.5e2) as F64 to preserve floating-point intent and avoid I64/F64 mixed-column crash" in {
    // 1.5e2 has a decimal point → floating-point user intent → stays F64(150.0).
    // Converting to I64 would crash ParquetWriteOps when the same column also has
    // a plain fraction like 1.5 (schema widens to DOUBLE but I64 can't be written to DOUBLE).
    val rows = DataFileReader.parseJsonContent("""[{"n": 1.5e2}]""")
    rows.head("n") shouldBe CellValue.F64(150.0)
  }

  it should "coerce 1.0e3 (whole mantissa dot-scientific) to I64 to match plain integer columns" in {
    // Mantissa "1.0" is whole → treat as I64(1000) so [1.0e3, 1000] stays consistent.
    val rows = DataFileReader.parseJsonContent("""[{"n": 1.0e3}]""")
    rows.head("n") shouldBe CellValue.I64(1000L)
  }

  it should "coerce 1.0e2 (whole mantissa) consistently with plain integer 150 to avoid I64/F64 mismatch crash" in {
    val rows = DataFileReader.parseJsonContent("""[{"n": 1.0e2}, {"n": 150}]""")
    rows.head("n") shouldBe CellValue.I64(100L)
    rows(1)("n") shouldBe CellValue.I64(150L)
  }

  it should "coerce 1.0e0 to I64 (whole-mantissa branch) — write layer handles resulting I64+F64 mix via DOUBLE coercion" in {
    // 1.0 (no exponent) → F64; 1.0e0 (exponent, whole mantissa) → I64. The asymmetry
    // is a known limitation; ParquetWriteOps coerces I64→Double when the field is DOUBLE
    // so a mixed column [1.0, 1.0e0] does not crash at write time.
    val rows = DataFileReader.parseJsonContent("""[{"n": 1.0}, {"n": 1.0e0}]""")
    rows.head("n") shouldBe CellValue.F64(1.0)
    rows(1)("n") shouldBe CellValue.I64(1L)
  }

  it should "coerce integer scientific-notation without a dot (1e2) to I64" in {
    // No decimal point → integer intent → non-dot branch tries toLong first.
    val rows = DataFileReader.parseJsonContent("""[{"n": 1e2}]""")
    rows.head("n") shouldBe CellValue.I64(100L)
  }

  it should "throw for non-array JSON" in {
    an[IllegalArgumentException] should be thrownBy
      DataFileReader.parseJsonContent("""{"not": "array"}""")
  }

  "ParquetService.parseNdjsonContent" should "parse NDJSON lines into rows" in {
    val ndjson = """{"id": 1, "name": "Alice"}
{"id": 2, "name": "Bob"}"""
    val rows   = DataFileReader.parseNdjsonContent(ndjson)
    rows should have length 2
    rows.head("id") shouldBe CellValue.I64(1L)
    rows.head("name") shouldBe CellValue.Str("Alice")
    rows(1)("id") shouldBe CellValue.I64(2L)
  }

  it should "skip blank lines" in {
    val ndjson = """{"x": 1}

{"x": 2}
"""
    val rows   = DataFileReader.parseNdjsonContent(ndjson)
    rows should have length 2
  }

  it should "preserve 1.0 as Double (same logic as parseJsonContent)" in {
    val rows = DataFileReader.parseNdjsonContent("""{"v": 1.0}""")
    rows.head("v") shouldBe a[CellValue.F64]
  }

  it should "throw for a non-object NDJSON line" in {
    an[IllegalArgumentException] should be thrownBy
      DataFileReader.parseNdjsonContent("""[1, 2, 3]""")
  }

  it should "be reachable via readFromStdin with --input-format ndjson" in {
    val stdin = new java.io.ByteArrayInputStream(
      """{"x": 42}""".getBytes("UTF-8")
    )
    val rows = DataFileReader.readFromStdin(InputFormat.NDJson, stdin).get
    rows.head("x") shouldBe CellValue.I64(42L)
  }

  "ParquetService.parseCsvContent" should "parse CSV string with type inference" in {
    val rows = DataFileReader.parseCsvContent("a,b\n1,2\n3,4\n")
    rows should have length 2
    rows.head("a") shouldBe CellValue.I64(1L)
    rows.head("b") shouldBe CellValue.I64(2L)
  }

  it should "return empty list for empty input" in {
    DataFileReader.parseCsvContent("") shouldBe empty
  }

  it should "infer date strings as LocalDate" in {
    val rows =
      DataFileReader.parseCsvContent("name,dob\nAlice,1990-06-15\nBob,2001-12-01\n")
    rows.head("dob") shouldBe CellValue.Date(
      java.time.LocalDate.of(1990, 6, 15)
    )
    rows(1)("dob") shouldBe CellValue.Date(java.time.LocalDate.of(2001, 12, 1))
  }

  it should "infer timestamp strings as Instant" in {
    val rows =
      DataFileReader.parseCsvContent(
        "event,ts\nlogin,2024-01-01T08:00:00Z\nlogout,2024-01-01T09:30:00Z\n"
      )
    rows.head("ts") shouldBe a[CellValue.Ts]
  }

  it should "infer boolean strings as Boolean" in {
    val rows = DataFileReader.parseCsvContent("name,active\nAlice,true\nBob,false\n")
    rows.head("active") shouldBe CellValue.Bool(true)
    rows(1)("active") shouldBe CellValue.Bool(false)
  }

  it should "preserve leading-zero strings as String" in {
    val rows = DataFileReader.parseCsvContent("code\n007\n042\n")
    rows.head("code") shouldBe CellValue.Str("007")
    rows(1)("code") shouldBe CellValue.Str("042")
  }

  it should "parse CSV with quoted fields containing newlines" in {
    val csv =
      "name,bio\n\"Alice\",\"Line one\nLine two\"\n\"Bob\",\"Single line\"\n"
    val result = DataFileReader.parseCsvContent(csv)
    result should have length 2
    result.head("name") shouldBe CellValue.Str("Alice")
    result.head("bio") shouldBe CellValue.Str("Line one\nLine two")
    result(1)("name") shouldBe CellValue.Str("Bob")
  }

  // ── streamRead ────────────────────────────────────────────────────────────
  "ParquetService.streamRead" should "stream all rows via callback" in {
    val service   = new ParquetService(new FakeParquetRepository())
    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result =
      service.streamRead("/tmp/test.parquet", ReadConfig())(collected += _)
    result.isRight shouldBe true
    result.toOption.get shouldBe 1L
    collected should have length 1
    collected.head("name") shouldBe CellValue.Str("Alice")
  }

  it should "return Left for invalid path" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  =
      service.streamRead("ftp://unsupported/path", ReadConfig())(_ => ())
    result.isLeft shouldBe true
  }

  it should "return Left for stdin path" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.streamRead("-", ReadConfig())(_ => ())
    result.isLeft shouldBe true
  }

  it should "propagate Left(IOError) when streamContent fails" in {
    val service = new ParquetService(
      new FakeParquetRepository(streamResult = Failure(new RuntimeException("stream error")))
    )
    val result = service.streamRead("/tmp/test.parquet", ReadConfig())(_ => ())
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("stream error")
  }

  it should "return Left(FilterParseError) for syntactically invalid filter" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.streamRead(
      "/tmp/test.parquet",
      ReadConfig(filter = Some("age >"))
    )(_ => ())
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.FilterParseError]
    result.left.toOption.get.userMessage should include("age >")
  }

  it should "not invoke callback when filter parse fails" in {
    val service         = new ParquetService(new FakeParquetRepository())
    var callbackInvoked = false
    val result          = service.streamRead(
      "/tmp/test.parquet",
      ReadConfig(filter = Some("age >"))
    )(_ => callbackInvoked = true)
    result.isLeft shouldBe true
    callbackInvoked shouldBe false
  }

  it should "return Right and invoke callback when filter is valid" in {
    val service   = new ParquetService(new FakeParquetRepository())
    val collected =
      scala.collection.mutable.ListBuffer[Map[String, CellValue]]()
    val result = service.streamRead(
      "/tmp/test.parquet",
      ReadConfig(filter = Some("id = 1"))
    )(collected += _)
    result.isRight shouldBe true
  }

  it should "return Left(IOError) typed correctly for repository failure" in {
    val service = new ParquetService(
      new FakeParquetRepository(streamResult = Failure(new java.io.IOException("disk read error")))
    )
    val result = service.streamRead("/tmp/test.parquet", ReadConfig())(_ => ())
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.IOError]
    result.left.toOption.get
      .asInstanceOf[ParqueteerError.IOError]
      .cause
      .getMessage shouldBe "disk read error"
  }

  // ── mergeFiles error cause ────────────────────────────────────────────────
  "ParquetService.mergeFiles" should "preserve error cause when streamContent fails" in {
    val originalCause =
      new java.io.IOException("disk read failed: sector error")
    val repo    = new FakeParquetRepository(streamResult = Failure(originalCause))
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isLeft shouldBe true
    val err = result.left.toOption.get
    err shouldBe a[ParqueteerError.IOError]
    err.asInstanceOf[ParqueteerError.IOError].cause shouldBe originalCause
  }

  // ── executeConvert service-layer paths ────────────────────────────────────
  // (executeConvert in CliApp is private; these tests cover the service methods
  //  it delegates to, which represent the core conversion logic.)

  "parquet→json conversion (service layer)" should "readFile returns rows for formatting" in {
    val service = new ParquetService(new FakeParquetRepository())
    val result  = service.readFile("/tmp/test.parquet", ReadConfig())
    result.isRight shouldBe true
    result.toOption.get.content.isDefined shouldBe true
    val rows = result.toOption.get.content.get.rows
    rows should not be empty
    rows.head.get("name") shouldBe Some(CellValue.Str("Alice"))
  }

  it should "output valid JSON via OutputFormatter" in {
    import io.github.yusukensanta.parqueteer.core.formatters.OutputFormatter
    val service    = new ParquetService(new FakeParquetRepository())
    val fileResult = service.readFile("/tmp/test.parquet", ReadConfig())
    fileResult.isRight shouldBe true
    val content = fileResult.toOption.get.content.get
    val json    =
      OutputFormatter(OutputFormat.JSON, useColors = false)
        .formatContent(content, None)
    json should include("rows")
    json should include("Alice")
  }

  it should "output valid NDJSON via OutputFormatter" in {
    import io.github.yusukensanta.parqueteer.core.formatters.OutputFormatter
    val service = new ParquetService(new FakeParquetRepository())
    val content = service
      .readFile("/tmp/test.parquet", ReadConfig())
      .toOption
      .get
      .content
      .get
    val ndjson =
      OutputFormatter(OutputFormat.NDJSON, useColors = false)
        .formatContent(content, None)
    ndjson.trim should not be empty
    ndjson should include("Alice")
    ndjson.split("\n").filter(_.nonEmpty).foreach(_ should startWith("{"))
  }

  it should "output valid CSV via OutputFormatter" in {
    import io.github.yusukensanta.parqueteer.core.formatters.OutputFormatter
    val service = new ParquetService(new FakeParquetRepository())
    val content = service
      .readFile("/tmp/test.parquet", ReadConfig())
      .toOption
      .get
      .content
      .get
    val csv =
      OutputFormatter(OutputFormat.CSV, useColors = false)
        .formatContent(content, None)
    csv should include("name")
    csv should include("Alice")
  }

  "parquet→parquet conversion (service layer)" should "writeFile succeeds for data from readFile" in {
    val service = new ParquetService(new FakeParquetRepository())
    val rows    = service
      .readFile("/tmp/test.parquet", ReadConfig())
      .toOption
      .get
      .content
      .get
      .rows
    val writeResult =
      service.writeFile("/tmp/out.parquet", rows, WriteConfig())
    writeResult.isRight shouldBe true
  }

  "json→parquet conversion (service layer)" should "readDataFile parses JSON and writeFile accepts it" in {
    val service = new ParquetService(new FakeParquetRepository())
    val rows    = service
      .readDataFile(
        "-",
        InputFormat.Json,
        new ByteArrayInputStream("""[{"id":1}]""".getBytes)
      )
      .toOption
      .get
    rows should have length 1
    val writeResult = service.writeFile("/tmp/out.parquet", rows, WriteConfig())
    writeResult.isRight shouldBe true
  }

  it should "wrap IllegalArgumentException from streamContent as ParseError(data), not IOError" in {
    val illegalArg = new IllegalArgumentException("bad column type")
    val repo       = new FakeParquetRepository(streamResult = Failure(illegalArg))
    val service    = new ParquetService(repo)
    val result     = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isLeft shouldBe true
    val err = result.left.toOption.get
    err shouldBe a[ParqueteerError.ParseError]
    err.userMessage should include("bad column type")
  }

  it should "return original merge error even when partial-output delete fails" in {
    val mergeError = new RuntimeException("stream read failed")
    val repo       = new FakeParquetRepository(
      streamResult = Failure(mergeError),
      deleteResult = Failure(new RuntimeException("delete also failed"))
    )
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/a.parquet", "/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )

    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should not include "delete also failed"
  }

  // ── mergeFiles fail-fast on stream error ─────────────────────────────────
  "ParquetService.mergeFiles" should "stop iterating files immediately on first stream error" in {
    var filesAttempted = 0
    val repo           = new FakeParquetRepository:
      override def streamContent(file: ParquetFile, config: ReadConfig)(
          process: Map[String, CellValue] => Unit
      ): scala.util.Try[Long] =
        filesAttempted += 1
        if filesAttempted == 1 then
          scala.util.Failure(
            new RuntimeException("simulated read error on file 1")
          )
        else scala.util.Success(0L)
    val svc    = new ParquetService(repo)
    val result = svc.mergeFiles(
      List("a.parquet", "b.parquet", "c.parquet"),
      "out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result shouldBe a[Left[?, ?]]
    filesAttempted shouldBe 1
  }

  // ── mergeFiles concurrent fetch (fileParallelism > 1) ────────────────────

  it should "keep output row order matching input path order, even when a later file's fetch finishes first" in {
    val rowsByPath = Map(
      "a.parquet" -> (30L, CellValue.I64(1L)),
      "b.parquet" -> (0L, CellValue.I64(2L)),
      "c.parquet" -> (10L, CellValue.I64(3L))
    )
    val repo = new FakeParquetRepository():
      override def streamContent(file: ParquetFile, config: ReadConfig)(
          process: Map[String, CellValue] => Unit
      ): Try[Long] =
        val (delayMs, id) = rowsByPath(file.location.path.split("/").last)
        if delayMs > 0 then Thread.sleep(delayMs)
        process(Map("id" -> id))
        Success(1L)
    val captured      = scala.collection.mutable.ArrayBuffer.empty[Map[String, CellValue]]
    val capturingRepo = new FakeParquetRepository():
      val inner: ParquetRepository = repo
      override def streamContent(file: ParquetFile, config: ReadConfig)(
          process: Map[String, CellValue] => Unit
      ): Try[Long] = inner.streamContent(file, config)(process)
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(feed: (Map[String, CellValue] => Unit) => Unit): Try[Long] =
        feed(row => captured.synchronized(captured += row))
        Success(captured.size.toLong)
    val service = new ParquetService(capturingRepo)
    val result  = service.mergeFiles(
      List("a.parquet", "b.parquet", "c.parquet"),
      "out.parquet",
      WriteConfig(),
      SchemaMode.Strict,
      fileParallelism = 3
    )
    result.isRight shouldBe true
    captured.map(_("id")).toList shouldBe List(
      CellValue.I64(1L),
      CellValue.I64(2L),
      CellValue.I64(3L)
    )
  }

  it should "fail the merge if any file errors, even when files are fetched concurrently" in {
    val repo = new FakeParquetRepository():
      override def streamContent(file: ParquetFile, config: ReadConfig)(
          process: Map[String, CellValue] => Unit
      ): Try[Long] =
        if file.location.path.endsWith("b.parquet") then
          Failure(new RuntimeException("simulated read error on file b"))
        else
          process(Map("id" -> CellValue.I64(1L))); Success(1L)
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("a.parquet", "b.parquet", "c.parquet"),
      "out.parquet",
      WriteConfig(),
      SchemaMode.Strict,
      fileParallelism = 3
    )
    result.isLeft shouldBe true
  }

  it should "read the input schemas concurrently, up to fileParallelism" in {
    val service = new ParquetService(gatedSchemaRepo())
    service.mergeFiles(
      List("/a.parquet", "/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict,
      fileParallelism = 2
    ) shouldBe Right(2L)
  }

  it should "report the first unreadable schema in input order, whichever fails first" in {
    val cFailed = new java.util.concurrent.CountDownLatch(1)
    val repo    = new FakeParquetRepository():
      override def readSchemaFields(file: ParquetFile): Try[List[FieldSummary]] =
        file.location.path match
          case "/b.parquet" =>
            cFailed.await(20, java.util.concurrent.TimeUnit.SECONDS)
            Failure(new java.io.FileNotFoundException("/b.parquet"))
          case "/c.parquet" =>
            cFailed.countDown()
            Failure(new java.io.FileNotFoundException("/c.parquet"))
          case _ => super.readSchemaFields(file)
    def merge(fileParallelism: Int) = new ParquetService(repo).mergeFiles(
      List("/a.parquet", "/b.parquet", "/c.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict,
      fileParallelism = fileParallelism
    )
    val concurrent = merge(3)
    concurrent.left.map(_.userMessage).left.getOrElse("") should include("/b.parquet")
    concurrent.left.map(_.userMessage) shouldBe merge(1).left.map(_.userMessage)
  }

  // ── mergeFiles union required-flag correctness ───────────────────────────
  it should "mark a column optional in union merge when it first appears in a later file" in {
    // file 1 has only column 'a'; file 2 adds column 'b' (REQUIRED in its own schema).
    // 'b' must be optional in the merged schema because file 1 lacks it.
    var callIndex = 0
    val repo      = new FakeParquetRepository(
      schemaFieldsResult = Success(Nil) // unused; overridden below
    ):
      override def readSchemaFields(
          file: ParquetFile
      ): scala.util.Try[List[FieldSummary]] =
        val result =
          if callIndex == 0 then Success(List(FieldSummary("a", "INT64", isOptional = false)))
          else
            Success(
              List(
                FieldSummary("a", "INT64", isOptional = false),
                FieldSummary("b", "INT64", isOptional = false)
              )
            )
        callIndex += 1
        result
    var capturedSchema: Option[ParquetSchema] = None
    val capturingRepo                         = new FakeParquetRepository(
      schemaFieldsResult = Success(Nil)
    ):
      val inner: ParquetRepository = repo
      override def readSchemaFields(
          file: ParquetFile
      ): scala.util.Try[List[FieldSummary]] = inner.readSchemaFields(file)
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(
          feed: (Map[String, CellValue] => Unit) => Unit
      ): scala.util.Try[Long] =
        capturedSchema = Some(schema)
        Success(0L)
    val service = new ParquetService(capturingRepo)
    val result  = service.mergeFiles(
      List("/a.parquet", "/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Union
    )
    result.isRight shouldBe true
    val bCol = capturedSchema.get.columns.find(_.name == "b")
    bCol shouldBe defined
    bCol.get.isOptional shouldBe true
  }

  // ── mergeFiles logical-type annotation preservation ──────────────────────
  it should "preserve DATE type through schema merge (not degrade to INT32)" in {
    var capturedSchema: Option[ParquetSchema] = None
    val repo                                  = new FakeParquetRepository(
      schemaFieldsResult = Success(List(FieldSummary("dob", "DATE", isOptional = true)))
    ):
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(
          feed: (Map[String, CellValue] => Unit) => Unit
      ): scala.util.Try[Long] =
        capturedSchema = Some(schema)
        super.writeContentStream(location, schema, config)(feed)
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isRight shouldBe true
    capturedSchema.get.columns
      .find(_.name == "dob")
      .get
      .dataType shouldBe "DATE"
  }

  it should "preserve STRING type through schema merge (not degrade to BINARY)" in {
    var capturedSchema: Option[ParquetSchema] = None
    val repo                                  = new FakeParquetRepository(
      schemaFieldsResult = Success(List(FieldSummary("name", "STRING", isOptional = true)))
    ):
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(
          feed: (Map[String, CellValue] => Unit) => Unit
      ): scala.util.Try[Long] =
        capturedSchema = Some(schema)
        super.writeContentStream(location, schema, config)(feed)
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isRight shouldBe true
    capturedSchema.get.columns
      .find(_.name == "name")
      .get
      .dataType shouldBe "STRING"
  }

  it should "reject merge when files contain MAP columns" in {
    val repo = new FakeParquetRepository(
      schemaFieldsResult = Success(
        List(
          FieldSummary("id", "INT64", isOptional = false),
          FieldSummary("nested", "MAP<key_value:STRUCT<key:BINARY,value:INT32>>", isOptional = true)
        )
      )
    )
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isLeft shouldBe true
    result.swap.getOrElse(fail("expected Left")).userMessage should include("nested")
    result.swap.getOrElse(fail("expected Left")).userMessage should include("MAP")
  }

  // ── mergeFiles compression propagation ───────────────────────────────────
  // ColumnInfo.compressionType is read-path metadata; write compression comes from WriteConfig.
  // The merge schema uses "" for compressionType (not the WriteConfig codec) to avoid coupling.
  it should "set compressionType to empty string in merge schema (WriteConfig drives actual codec)" in {
    var capturedConfig: Option[WriteConfig] = None
    val repo                                = new FakeParquetRepository(
      schemaFieldsResult = Success(List(FieldSummary("id", "INT64", isOptional = false)))
    ):
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(
          feed: (Map[String, CellValue] => Unit) => Unit
      ): scala.util.Try[Long] =
        capturedConfig = Some(config)
        super.writeContentStream(location, schema, config)(feed)
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/tmp/out.parquet",
      WriteConfig(compressionType = CompressionType.Gzip),
      SchemaMode.Strict
    )
    result.isRight shouldBe true
    // Codec comes from WriteConfig, not ColumnInfo
    capturedConfig shouldBe defined
    capturedConfig.get.compressionType shouldBe CompressionType.Gzip
  }

  // ── C1: output-already-exists must not delete pre-existing file ───────────
  "ParquetService.mergeFiles" should "return OutputExists and NOT delete when output already exists" in {
    var deleteWasCalled = false
    val alreadyExists   =
      new ParqueteerError.OutputExistsException("/out.parquet", null)
    val repo = new FakeParquetRepository(
      writeResult = Failure(alreadyExists),
      deleteResult = Failure(new RuntimeException("should not be called"))
    ):
      override def deleteFile(location: StorageLocation): Try[Unit] =
        deleteWasCalled = true
        Failure(new RuntimeException("should not be called"))
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/tmp/a.parquet", "/tmp/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.OutputExists]
    result.left.toOption.get.userMessage should include("already exists")
    deleteWasCalled shouldBe false
  }

  "ParquetService.convertParquetFile" should "return OutputExists and NOT delete when output already exists" in {
    var deleteWasCalled = false
    val alreadyExists   =
      new ParqueteerError.OutputExistsException("/out.parquet", null)
    val repo = new FakeParquetRepository(
      writeResult = Failure(alreadyExists)
    ):
      override def deleteFile(location: StorageLocation): Try[Unit] =
        deleteWasCalled = true
        Success(())
    val service = new ParquetService(repo)
    val result  = service.convertParquetFile(
      "/tmp/in.parquet",
      "/out.parquet",
      ConversionConfig()
    )
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.OutputExists]
    result.left.toOption.get.userMessage should include("already exists")
    deleteWasCalled shouldBe false
  }

  // ── M-D: duplicate column names in union merge ────────────────────────────
  it should "return an error for union merge when a file has duplicate column names" in {
    val repo = new FakeParquetRepository(
      schemaFieldsResult = Success(Nil)
    ):
      override def readSchemaFields(
          file: ParquetFile
      ): scala.util.Try[List[FieldSummary]] =
        Success(
          List(
            FieldSummary("id", "INT64", isOptional = false),
            FieldSummary("id", "INT64", isOptional = false) // duplicate
          )
        )
    val service = new ParquetService(repo)
    val result  = service.mergeFiles(
      List("/a.parquet", "/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Union
    )
    result.isLeft shouldBe true
    result.left.toOption.get shouldBe a[ParqueteerError.SchemaMismatch]
    result.left.toOption.get.exitCode shouldBe 4
    result.left.toOption.get.userMessage should include(
      "duplicate column names"
    )
    result.left.toOption.get.userMessage should include("id")
  }

  // ── resolveGlob ─────────────────────────────────────────────────────────

  "resolveGlob" should "pass a non-glob path through unchanged" in {
    val service = new ParquetService(new FakeParquetRepository())
    service.resolveGlob("/data/file.parquet") shouldBe Right(List("/data/file.parquet"))
  }

  it should "expand a glob path via the repository and sort the results" in {
    val repo = new FakeParquetRepository():
      override def globStatus(location: StorageLocation): Try[List[StorageLocation]] =
        Success(List(LocalPath("/data/b.parquet"), LocalPath("/data/a.parquet")))
    val service = new ParquetService(repo)
    service.resolveGlob("/data/*.parquet") shouldBe
      Right(List("/data/a.parquet", "/data/b.parquet"))
  }

  it should "return NoGlobMatch when the glob matches nothing" in {
    val repo = new FakeParquetRepository():
      override def globStatus(location: StorageLocation): Try[List[StorageLocation]] =
        Success(List.empty)
    val service = new ParquetService(repo)
    service.resolveGlob("/data/*.parquet") shouldBe
      Left(ParqueteerError.NoGlobMatch("/data/*.parquet"))
  }

  private def globbing(matches: StorageLocation*): ParquetService =
    new ParquetService(
      new FakeParquetRepository():
        override def globStatus(location: StorageLocation): Try[List[StorageLocation]] =
          Success(matches.toList)
    )

  it should "skip Parquet summary files, on local and cloud paths" in {
    globbing(
      LocalPath("/data/_common_metadata"),
      LocalPath("/data/_metadata"),
      LocalPath("/data/_metadata.parquet"),
      LocalPath("/data/_x.parquet"),
      LocalPath("/data/my_metadata"),
      LocalPath("/data/p0.parquet")
    ).resolveGlob("/data/*") shouldBe Right(
      List("/data/_metadata.parquet", "/data/_x.parquet", "/data/my_metadata", "/data/p0.parquet")
    )
    val cloud = List("s3a://b/d", "gs://b/d", "abfss://c@a.dfs.core.windows.net/d")
    cloud.foreach { dir =>
      val files = List("_metadata", "_common_metadata", "p0.parquet").map(name =>
        StorageLocationParser.parse(s"$dir/$name").toOption.get
      )
      globbing(files*).resolveGlob(s"$dir/*") shouldBe Right(List(files.last.path))
    }
  }

  it should "return NoGlobMatch when the glob matches only summary files" in {
    globbing(LocalPath("/data/_common_metadata"), LocalPath("/data/_metadata"))
      .resolveGlob("/data/_*") shouldBe Left(ParqueteerError.NoGlobMatch("/data/_*"))
  }

  it should "keep a summary file that is named without a glob" in {
    globbing().resolveGlob("/data/_metadata") shouldBe Right(List("/data/_metadata"))
  }

  it should "propagate a malformed path as InvalidFormat before touching the repository" in {
    val service = new ParquetService(new FakeParquetRepository())
    service.resolveGlob("ftp://*.parquet").isLeft shouldBe true
  }

  // ── M-C: merge schema compressionType is empty (not from WriteConfig) ─────
  it should "set compressionType to empty string in merge schema (not coupling to WriteConfig)" in {
    val repo = new FakeParquetRepository(
      schemaFieldsResult = Success(
        List(FieldSummary("id", "INT64", isOptional = false))
      )
    )
    var capturedSchema: Option[ParquetSchema] = None
    val capturingRepo                         = new FakeParquetRepository(
      schemaFieldsResult = Success(Nil)
    ):
      override def readSchemaFields(
          file: ParquetFile
      ): scala.util.Try[List[FieldSummary]] = repo.readSchemaFields(file)
      override def writeContentStream(
          location: StorageLocation,
          schema: ParquetSchema,
          config: WriteConfig
      )(
          feed: (Map[String, CellValue] => Unit) => Unit
      ): scala.util.Try[Long] =
        capturedSchema = Some(schema)
        Success(0L)
    val service = new ParquetService(capturingRepo)
    service.mergeFiles(
      List("/a.parquet", "/b.parquet"),
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    capturedSchema shouldBe defined
    capturedSchema.get.columns.foreach { col =>
      col.compressionType shouldBe ""
    }
  }

  // ── checkSchemaCompatibility ────────────────────────────────────────────

  "checkSchemaCompatibility" should "succeed when all matched files share the same schema (Strict)" in {
    val repo = new FakeParquetRepository(
      schemaFieldsResult = Success(List(FieldSummary("id", "INT64", isOptional = false)))
    )
    val service = new ParquetService(repo)
    service.checkSchemaCompatibility(
      List("/a.parquet", "/b.parquet"),
      SchemaMode.Strict
    ) shouldBe Right(())
  }

  it should "report a Union-mode type conflict without mislabeling the format as 'merge'" in {
    var call = 0
    val repo = new FakeParquetRepository():
      override def readSchemaFields(file: ParquetFile): Try[List[FieldSummary]] =
        call += 1
        Success(
          if call == 1 then List(FieldSummary("id", "INT64", isOptional = false))
          else List(FieldSummary("id", "STRING", isOptional = false))
        )
    val service = new ParquetService(repo)
    val result  =
      service.checkSchemaCompatibility(List("/a.parquet", "/b.parquet"), SchemaMode.Union)
    result.isLeft shouldBe true
    val err = result.left.toOption.get
    err shouldBe a[ParqueteerError.SchemaMismatch]
    // This call arrives via `read`/`convert --schema-mode union`, not `merge` —
    // the error must not carry the hardcoded "merge" format label from a
    // shared mergeSchemas helper (regression guard for the fix wave).
    err.userMessage should not startWith """Unsupported format: "merge""""
  }

  // ── streamReadMulti ─────────────────────────────────────────────────────

  "streamReadMulti" should "concatenate rows from every matched file in order" in {
    val repo    = new FakeParquetRepository()
    val service = new ParquetService(repo)
    val seen    = scala.collection.mutable.ListBuffer.empty[Map[String, CellValue]]
    val result  = service.streamReadMulti(
      List("/a.parquet", "/b.parquet"),
      ReadConfig(),
      SchemaMode.Strict
    )(row => seen += row)
    result shouldBe Right(
      2L
    ) // FakeParquetRepository's streamContent replays defaultContent.rows (1 row) per file
    seen should have length 2
  }

  it should "read the schemas for its check concurrently, up to fileParallelism" in {
    val service = new ParquetService(gatedSchemaRepo())
    service.streamReadMulti(
      List("/a.parquet", "/b.parquet"),
      ReadConfig(),
      SchemaMode.Strict,
      fileParallelism = 2
    )(_ => ()) shouldBe Right(2L)
  }

  it should "stop early once the running --limit is exhausted across files" in {
    val repo    = new FakeParquetRepository()
    val service = new ParquetService(repo)
    var count   = 0
    val result  = service.streamReadMulti(
      List("/a.parquet", "/b.parquet"),
      ReadConfig(maxRows = Some(1L)),
      SchemaMode.Strict
    )(_ => count += 1)
    result shouldBe Right(1L)
    count shouldBe 1
  }

  it should "fail fast under Strict mode when matched files' schemas differ" in {
    var call = 0
    val repo = new FakeParquetRepository():
      override def readSchemaFields(file: ParquetFile): Try[List[FieldSummary]] =
        call += 1
        Success(
          if call == 1 then List(FieldSummary("id", "INT64", isOptional = false))
          else List(FieldSummary("id", "STRING", isOptional = false))
        )
    val service = new ParquetService(repo)
    val result  =
      service.streamReadMulti(List("/a.parquet", "/b.parquet"), ReadConfig(), SchemaMode.Strict)(
        _ => ()
      )
    result.isLeft shouldBe true
  }

  // ── writeMultiRawToParquet ──────────────────────────────────────────────

  "writeMultiRawToParquet" should "concatenate rows from multiple JSON inputs into one parquet write" in {
    def tempJsonFile(json: String): String =
      val f = java.nio.file.Files.createTempFile("parqueteer_write_multi_", ".json")
      java.nio.file.Files.writeString(f, json)
      f.toFile.deleteOnExit()
      f.toString
    val fileA   = tempJsonFile("""[{"id": 1}]""")
    val fileB   = tempJsonFile("""[{"id": 2}]""")
    val repo    = new FakeParquetRepository()
    val service = new ParquetService(repo)
    val result  =
      service.writeMultiRawToParquet(
        List(fileA, fileB),
        InputFormat.Json,
        "/out.parquet",
        WriteConfig(),
        SchemaMode.Strict
      )
    result shouldBe Right(2L)
  }

  it should "fail fast under Strict mode when JSON inputs' inferred schemas differ" in {
    def tempJsonFile(json: String): String =
      val f = java.nio.file.Files.createTempFile("parqueteer_write_multi_mismatch_", ".json")
      java.nio.file.Files.writeString(f, json)
      f.toFile.deleteOnExit()
      f.toString
    val fileA = tempJsonFile("""[{"id": 1}]""")
    val fileB = tempJsonFile("""[{"id": 2}]""")
    var call  = 0
    val repo  = new FakeParquetRepository():
      override def inferSchemaFromRows(
          rows: Iterator[Map[String, CellValue]]
      ): Try[ParquetSchema] =
        call += 1
        Success(
          if call == 1 then defaultSchema
          else
            defaultSchema.copy(columns =
              List(ColumnInfo("id", "STRING", isOptional = false, 1, 0, "SNAPPY"))
            )
        )
    val service = new ParquetService(repo)
    val result  = service.writeMultiRawToParquet(
      List(fileA, fileB),
      InputFormat.Json,
      "/out.parquet",
      WriteConfig(),
      SchemaMode.Strict
    )
    result.isLeft shouldBe true
  }
end ParquetServiceTest
