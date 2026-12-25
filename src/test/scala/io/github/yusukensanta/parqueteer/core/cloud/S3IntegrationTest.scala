package io.github.yusukensanta.parqueteer.core.cloud

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.{HadoopParquetRepository, OutputCommit}
import org.scalatest.{BeforeAndAfterAll, Tag}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import io.github.yusukensanta.parqueteer.cli.CliTestAccess
import io.github.yusukensanta.parqueteer.core.formatters.RowStreamWriter
import io.github.yusukensanta.parqueteer.core.services.ParquetService
import software.amazon.awssdk.services.s3.model.{
  CreateBucketRequest,
  DeleteBucketRequest,
  DeleteObjectRequest,
  GetObjectRequest,
  ListObjectsV2Request,
  PutObjectRequest
}
import software.amazon.awssdk.core.sync.RequestBody
import java.net.URI
import scala.jdk.CollectionConverters.*
import scala.util.Try

object S3IntegrationTest extends Tag("S3IntegrationTest")

/**
 * Runs against a local S3-compatible server (RustFS).
 *
 * Required env vars: AWS_ENDPOINT_URL — e.g. http://localhost:9000
 * AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
 *
 * All tests are skipped when these vars are absent.
 */
class S3IntegrationTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val endpoint   = sys.env.get("AWS_ENDPOINT_URL")
  private val accessKey  = sys.env.getOrElse("AWS_ACCESS_KEY_ID", "")
  private val secretKey  = sys.env.getOrElse("AWS_SECRET_ACCESS_KEY", "")
  private val testBucket = "parqueteer-test"
  private val repo       = new HadoopParquetRepository()

  private lazy val s3Client: S3Client = S3Client
    .builder()
    .endpointOverride(URI.create(endpoint.get))
    .region(Region.US_EAST_1)
    .forcePathStyle(true)
    .credentialsProvider(
      StaticCredentialsProvider.create(
        AwsBasicCredentials.create(accessKey, secretKey)
      )
    )
    .build()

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

  override def beforeAll(): Unit =
    if endpoint.isDefined then
      Try(
        s3Client.createBucket(
          CreateBucketRequest.builder().bucket(testBucket).build()
        )
      )

  override def afterAll(): Unit =
    if endpoint.isDefined then
      Try {
        val objects = s3Client
          .listObjectsV2(
            ListObjectsV2Request.builder().bucket(testBucket).build()
          )
          .contents()
          .asScala
        objects.foreach { obj =>
          s3Client.deleteObject(
            DeleteObjectRequest
              .builder()
              .bucket(testBucket)
              .key(obj.key())
              .build()
          )
        }
        s3Client.deleteBucket(
          DeleteBucketRequest.builder().bucket(testBucket).build()
        )
      }

  private def assumeS3Available(): Unit =
    assume(
      endpoint.isDefined,
      "Skipped: AWS_ENDPOINT_URL not set — start RustFS and set env vars to run S3 integration tests"
    )

  // ── Write + Read roundtrip ───────────────────────────────────────────────

  private def assertSuccess[A](result: scala.util.Try[A], label: String): A =
    result.fold(
      e => fail(s"$label failed: ${e.getClass.getName}: ${e.getMessage}", e),
      identity
    )

  "ParquetRepository" should "write a parquet file to S3 and read it back" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/test.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val content =
      assertSuccess(repo.readContent(ParquetFile(loc), ReadConfig()), "read")
    content.rows should have length 3
    content.totalRows shouldBe 3L
  }

  it should "read correct column values from S3" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/cols.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val content =
      assertSuccess(repo.readContent(ParquetFile(loc), ReadConfig()), "read")
    content.rows.head.keys should contain allOf ("id", "name", "score")
    val names = content.rows.flatMap(_.get("name"))
    names should contain(CellValue.Str("Alice"))
  }

  // ── Column projection ───────────────────────────────────────────────────

  it should "project specific columns when reading from S3" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/proj.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val config  = ReadConfig(columns = Some(List("id", "name")))
    val content =
      assertSuccess(repo.readContent(ParquetFile(loc), config), "read")
    content.rows.head.keys should contain allOf ("id", "name")
    content.rows.head.keys should not contain "score"
  }

  // ── Schema read ─────────────────────────────────────────────────────────

  it should "read schema from an S3 parquet file" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/schema.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val schema = assertSuccess(repo.readFileInfo(ParquetFile(loc)).map(_._1), "readSchema")
    schema.columns.map(_.name) should contain allOf ("id", "name", "score")
    schema.totalRowCount shouldBe 3L
  }

  // ── Metadata / info ─────────────────────────────────────────────────────

  it should "read metadata with non-zero file size from S3" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/meta.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val meta =
      assertSuccess(repo.readFileInfo(ParquetFile(loc)).map(_._2), "readMetadata")
    meta.fileSize should be > 0L
  }

  // ── Validate ────────────────────────────────────────────────────────────

  it should "validate a well-formed parquet file on S3 with no issues" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/validate.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val issues =
      assertSuccess(repo.validateFile(ParquetFile(loc)), "validateFile")
    issues shouldBe empty
  }

  // ── Row limit ───────────────────────────────────────────────────────────

  it should "respect maxRows when reading from S3" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val loc = S3Location(testBucket, "roundtrip/limit.parquet")
    assertSuccess(repo.writeContent(loc, sampleData, None), "write")

    val content = assertSuccess(
      repo.readContent(ParquetFile(loc), ReadConfig(maxRows = Some(2L))),
      "read"
    )
    content.rows should have length 2
    content.isPartial shouldBe true
  }

  // ── Text output to S3 ───────────────────────────────────────────────────

  private def keyExists(key: String): Boolean =
    s3Client
      .listObjectsV2(ListObjectsV2Request.builder().bucket(testBucket).prefix(key).build())
      .contents()
      .asScala
      .exists(_.key() == key)

  private def readObject(key: String): String =
    s3Client
      .getObjectAsBytes(GetObjectRequest.builder().bucket(testBucket).key(key).build())
      .asUtf8String()

  // Streams every row of `input` as CSV into `os`, as the convert command does.
  private def csvFrom(service: ParquetService, input: String)(
      os: java.io.OutputStream
  ): Either[ParqueteerError, Long] =
    val ps     = new java.io.PrintStream(os, false, "UTF-8")
    val writer = RowStreamWriter(OutputFormat.CSV, ps)
    writer.begin()
    val result = service.streamRead(input, ReadConfig())(writer.writeRow)
    writer.end()
    ps.flush()
    result

  "ParquetService.writeTextOutput" should "stream text converted from an S3 parquet file to an S3 object" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val input = S3Location(testBucket, "text/input.parquet")
    assertSuccess(repo.writeContent(input, sampleData, None), "write")
    val service = new ParquetService(repo)

    val outKey = "text/out.csv"
    val result = service.writeTextOutput(s"s3://$testBucket/$outKey")(csvFrom(service, input.path))
    result shouldBe Right(3L)
    val lines = readObject(outKey).linesIterator.toList
    lines.head.split(",").toSet shouldBe Set("id", "name", "score")
    lines.tail should have length 3
    lines.mkString("\n") should include("Alice")
  }

  it should "refuse an existing S3 output and leave it untouched" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val service = new ParquetService(repo)
    val outPath = s"s3://$testBucket/text/existing.csv"
    service.writeTextOutput(outPath) { os =>
      os.write("original\n".getBytes("UTF-8")); Right(1L)
    } shouldBe Right(1L)

    var called = false
    val second = service.writeTextOutput(outPath) { os =>
      called = true; os.write("replaced\n".getBytes("UTF-8")); Right(1L)
    }
    second.left.toOption.get shouldBe a[ParqueteerError.OutputExists]
    called shouldBe false
    readObject("text/existing.csv") shouldBe "original\n"
  }

  it should "delete the partial S3 object when the write fails" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val service = new ParquetService(repo)
    val outKey  = "text/failed.csv"
    val err     = ParqueteerError.IOError(new java.io.IOException("read failed midway"))
    val result  = service.writeTextOutput(s"s3://$testBucket/$outKey") { os =>
      os.write(("partial row\n" * 1000).getBytes("UTF-8")); Left(err)
    }
    result shouldBe Left(err)
    keyExists(outKey) shouldBe false
  }

  "convert" should "write parquet from S3 to a CSV object on S3 through the CLI path" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val input = S3Location(testBucket, "cli/input.parquet")
    assertSuccess(repo.writeContent(input, sampleData, None), "write")
    val service = new ParquetService(repo)
    val outPath = s"s3://$testBucket/cli/out.csv"

    CliTestAccess.convert(service, s"s3://$testBucket/cli/input.parquet", outPath) shouldBe Right(
      ()
    )
    val written = readObject("cli/out.csv")
    written.linesIterator.toList should have length 4
    written should include("Charlie")

    val again = CliTestAccess.convert(service, s"s3://$testBucket/cli/input.parquet", outPath)
    again.left.toOption.get shouldBe a[ParqueteerError.OutputExists]
    readObject("cli/out.csv") shouldBe written

    CliTestAccess
      .convert(service, s"s3://$testBucket/cli/missing.parquet", s"s3://$testBucket/cli/failed.csv")
      .isLeft shouldBe true
    keyExists("cli/failed.csv") shouldBe false
  }

  "A dry run to S3" should "exit like the real run and create nothing" taggedAs S3IntegrationTest in {
    assumeS3Available()

    val service = new ParquetService(repo)
    val csvs    = List("1", "2").map { n =>
      val f = java.nio.file.Files.createTempFile("parqueteer_dry_run_s3_", ".csv")
      f.toFile.deleteOnExit()
      java.nio.file.Files.writeString(f, s"id\n$n\n").toString
    }
    val parquets = List("a", "b").map { n =>
      val loc = S3Location(testBucket, s"dry-run-in/$n.parquet")
      assertSuccess(repo.writeContent(loc, sampleData, None), "write")
      loc.path
    }
    def codes(dryRun: Boolean): Set[Int] = CliTestAccess
      .writeCommandCodes(
        service,
        csvs,
        parquets,
        name => s"s3://$testBucket/dry-run-out/$name",
        dryRun
      )
      .values
      .toSet
    def outputs = s3Client
      .listObjectsV2(
        ListObjectsV2Request.builder().bucket(testBucket).prefix("dry-run-out/").build()
      )
      .contents()
      .asScala
      .map(o => (o.key(), o.eTag(), o.lastModified()))
      .toList

    codes(dryRun = true) shouldBe Set(0)
    outputs shouldBe empty
    codes(dryRun = false) shouldBe Set(0)
    val written = outputs
    written should have length 7
    codes(dryRun = true) shouldBe Set(8)
    codes(dryRun = false) shouldBe Set(8)
    outputs shouldBe written
  }

  // ── Another writer creates the output while this run is writing (#652) ──

  private val theirs = "written by someone else"

  private def putTheirs(key: String): Unit =
    val _ = s3Client.putObject(
      PutObjectRequest.builder().bucket(testBucket).key(key).build(),
      RequestBody.fromString(theirs)
    )

  "A parquet write that loses the race for its S3 key" should "return OutputExists and keep the other object (merge)" taggedAs S3IntegrationTest in {
    assumeS3Available()
    val a = S3Location(testBucket, "race/a.parquet")
    val b = S3Location(testBucket, "race/b.parquet")
    assertSuccess(repo.writeContent(a, sampleData, None), "write a")
    assertSuccess(repo.writeContent(b, sampleData, None), "write b")
    val outKey = "race/merged.parquet"
    val out    = S3Location(testBucket, outKey)

    val result = new ParquetService(repo).mergeFiles(
      List(a.path, b.path),
      out.path,
      WriteConfig(),
      SchemaMode.Strict,
      // Runs after the existence check, once the output is open.
      onProgress = (i, _, _) => if i == 1 then putTheirs(outKey)
    )
    result shouldBe Left(ParqueteerError.OutputExists(out.path))
    readObject(outKey) shouldBe theirs
  }

  it should "keep the other object when the write itself fails" taggedAs S3IntegrationTest in {
    assumeS3Available()
    val outKey = "race/failed.parquet"
    val out    = S3Location(testBucket, outKey)
    val schema = assertSuccess(repo.inferSchemaFromRows(sampleData.iterator), "infer")

    val result = repo.writeContentStream(out, schema, WriteConfig()) { write =>
      sampleData.foreach(write)
      putTheirs(outKey)
      throw new java.io.IOException("read failed midway")
    }
    result.failed.get.getMessage shouldBe "read failed midway"
    readObject(outKey) shouldBe theirs
  }

  it should "leave no object behind when the write fails" taggedAs S3IntegrationTest in {
    assumeS3Available()
    val outKey = "race/partial.parquet"
    val schema = assertSuccess(repo.inferSchemaFromRows(sampleData.iterator), "infer")
    repo
      .writeContentStream(S3Location(testBucket, outKey), schema, WriteConfig()) { write =>
        sampleData.foreach(write)
        throw new java.io.IOException("read failed midway")
      }
      .isFailure shouldBe true
    keyExists(outKey) shouldBe false
  }

  "PARQUETEER_S3_CONDITIONAL_CREATE=false" should "restore the unconditional upload" taggedAs S3IntegrationTest in {
    assumeS3Available()
    val outKey  = "race/unconditional.txt"
    val out     = S3Location(testBucket, outKey)
    val manager = new S3CredentialManager():
      override def env(name: String): Option[String] =
        if name == S3CredentialManager.ConditionalCreateVar then Some("false") else super.env(name)
    val conf = manager.configureHadoop(out).get
    // The other tests' file system for this bucket is cached, with conditional creates on.
    conf.setBoolean("fs.s3a.impl.disable.cache", true)
    val stream = OutputCommit.createNew(out, conf)
    stream.write("mine".getBytes("UTF-8"))
    putTheirs(outKey)
    stream.close()
    readObject(outKey) shouldBe "mine"
  }

  "A text write that loses the race for its S3 key" should "return OutputExists and keep the other object" taggedAs S3IntegrationTest in {
    assumeS3Available()
    val outKey  = "race/out.csv"
    val outPath = S3Location(testBucket, outKey).path
    val result  = new ParquetService(repo).writeTextOutput(outPath) { os =>
      os.write("mine\n".getBytes("UTF-8"))
      putTheirs(outKey)
      Right(1L)
    }
    result shouldBe Left(ParqueteerError.OutputExists(outPath))
    readObject(outKey) shouldBe theirs
  }
end S3IntegrationTest
