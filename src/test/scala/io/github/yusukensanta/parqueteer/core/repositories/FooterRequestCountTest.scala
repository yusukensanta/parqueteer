package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{
  FSDataInputStream,
  FileStatus,
  FileSystem,
  Path as HadoopPath,
  RawLocalFileSystem
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.net.URI
import java.nio.file.{Files, Path, Paths, StandardCopyOption}

/**
 * Serves s3a://footer-requests/<path> from the local file /<path> and counts the
 * getFileStatus and open calls it receives (not the ones it makes itself).
 */
class RequestCountingFileSystem extends RawLocalFileSystem:
  var stats: Int           = 0
  var opens: Int           = 0
  private var isOpening    = false
  override def getUri: URI = RequestCountingFileSystem.uri

  override def getFileStatus(f: HadoopPath): FileStatus =
    if !isOpening then stats += 1
    super.getFileStatus(f)

  override def open(f: HadoopPath, bufferSize: Int): FSDataInputStream =
    opens += 1
    isOpening = true
    try super.open(f, bufferSize)
    finally isOpening = false

object RequestCountingFileSystem:
  val bucket   = "footer-requests"
  val uri: URI = URI.create(s"s3a://$bucket")

class FooterRequestCountTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  // The repository builds its own Configuration, which names the real S3A class.
  // Hadoop looks in its FileSystem cache first, so an instance put there under
  // the same scheme and bucket is the one the repository gets.
  private lazy val fs: RequestCountingFileSystem =
    val conf = new Configuration()
    conf.set("fs.s3a.impl", classOf[RequestCountingFileSystem].getName)
    FileSystem.get(RequestCountingFileSystem.uri, conf).asInstanceOf[RequestCountingFileSystem]

  override def afterAll(): Unit = fs.close()

  private val local = new HadoopParquetRepository()

  private def written(rows: Map[String, CellValue]*): Path =
    val f = Files.createTempFile("parqueteer_requests_", ".parquet")
    Files.delete(f)
    f.toFile.deleteOnExit()
    local.writeContent(LocalPath(f.toString), rows.toList, None).get
    f

  private def remote(f: Path): ParquetFile =
    ParquetFile(S3Location(RequestCountingFileSystem.bucket, f.toString.stripPrefix("/")))

  /** The (getFileStatus, open) calls made by `run`. */
  private def requests(run: => Unit): (Int, Int) =
    fs.stats = 0
    fs.opens = 0
    run
    (fs.stats, fs.opens)

  private def metadataRequests(options: MetadataOptions): (Int, Int) =
    val file = remote(written(Map("id" -> CellValue.I64(1L))))
    requests(new HadoopParquetRepository().readDetailedMetadata(file, options).get)

  "readDetailedMetadata" should "make one stat and one open" in {
    metadataRequests(MetadataOptions()) shouldBe (1, 1)
  }

  it should "make no further request for the extended fields" in {
    metadataRequests(MetadataOptions(extended = true)) shouldBe (1, 1)
  }

  it should "reuse the known file status when it opens the file for its page index" in {
    // One open for the footer, one for the reader of the index.
    metadataRequests(MetadataOptions(index = true)) shouldBe (1, 2)
  }

  "readFileInfo" should "make one stat and one open, and none for a cached footer" in {
    val repo = new HadoopParquetRepository()
    val file = remote(written(Map("id" -> CellValue.I64(1L))))
    requests(repo.readFileInfo(file).get) shouldBe (1, 1)
    requests(repo.readStats(file).get) shouldBe (0, 0)
  }

  "an extended report" should "describe one version of a file replaced after its footer was cached" in {
    val repo = new HadoopParquetRepository()
    val path = written(Map("a" -> CellValue.I64(1L)))
    val file = ParquetFile(LocalPath(path.toString))
    repo.readFileInfo(file).get

    val newer = written(Map("a" -> CellValue.I64(1L), "b" -> CellValue.I64(2L)))
    Files.move(newer, Paths.get(path.toString), StandardCopyOption.REPLACE_EXISTING)

    val report = repo.readDetailedMetadata(file, MetadataOptions(extended = true)).get
    report.file.fileSize shouldBe Files.size(path)
    report.columns.map(_.path) shouldBe List("a", "b")
    report.extended.get.columnOrders should have size 2
    // Later reads see the newer footer too.
    repo.readFileInfo(file).get._1.columns.map(_.name) shouldBe List("a", "b")
  }
end FooterRequestCountTest
