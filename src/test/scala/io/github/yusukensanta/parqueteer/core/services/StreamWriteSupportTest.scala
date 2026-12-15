package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.cli.CliTestSupport
import io.github.yusukensanta.parqueteer.core.models.*
import java.io.{ByteArrayOutputStream, IOException, OutputStream}
import scala.util.{Failure, Success, Try}

class StreamWriteSupportTest extends CliTestSupport:

  private val support = new StreamWriteSupport(new FakeParquetRepository())

  "StreamWriteSupport.projectRow" should "reorder fields and fill missing ones with Null" in {
    val names = Array("b", "a", "c")
    val index = names.zipWithIndex.toMap
    val row   = Map[String, CellValue]("a" -> CellValue.I64(1L), "b" -> CellValue.Str("x"))
    val out   = support.projectRow(row, names, index)
    out.keys.toList shouldBe List("b", "a", "c")
    out("c") shouldBe CellValue.Null
  }

  it should "drop fields that are not in the target order" in {
    val names = Array("a")
    val out   = support.projectRow(
      Map("a" -> CellValue.I64(1L), "extra" -> CellValue.I64(2L)),
      names,
      names.zipWithIndex.toMap
    )
    out.keys.toList shouldBe List("a")
  }

  "StreamWriteSupport.buildExplicitSchema" should "mark optional fields with definition level 1" in {
    val schema = support.buildExplicitSchema(
      List(
        FieldSummary("id", "INT64", isOptional = false),
        FieldSummary("name", "STRING", isOptional = true)
      ),
      "SNAPPY"
    )
    schema.columns.map(c => (c.name, c.isOptional, c.maxDefinitionLevel)) shouldBe
      List(("id", false, 0), ("name", true, 1))
    schema.columns.map(_.compressionType).distinct shouldBe List("SNAPPY")
  }

  "StreamWriteSupport.abortOnReadError" should "throw on a failed read and be a no-op on success" in {
    noException should be thrownBy support.abortOnReadError(Success(1L))
    an[RuntimeException] should be thrownBy support.abortOnReadError(
      Failure(new java.io.IOException("boom"))
    )
  }

  "StreamWriteSupport.handleStreamWriteResult" should "pass a successful count through" in {
    support.handleStreamWriteResult(LocalPath("/tmp/out.parquet"), Success(5L)) shouldBe Right(5L)
  }

  it should "map an already-exists failure to OutputExists without deleting" in {
    val out = LocalPath("/tmp/out.parquet")
    val res = support.handleStreamWriteResult(
      out,
      Failure(new java.nio.file.FileAlreadyExistsException("/tmp/out.parquet"))
    )
    res shouldBe Left(ParqueteerError.OutputExists(out.path))
  }
// ── writeNewOutput ─────────────────────────────────────────────────────

  /** Records what writeNewOutput asks of the repository: streams opened and paths deleted. */
  private class RecordingRepository(
      exists: Boolean = false,
      open: () => Try[OutputStream] = () => Success(new ByteArrayOutputStream())
  ) extends FakeParquetRepository():
    var opened: Int                                                    = 0
    var deleted: List[String]                                          = Nil
    var stream: Option[OutputStream]                                   = None
    override def outputExists(location: StorageLocation): Try[Boolean] = Success(exists)

    override def createOutputStream(location: StorageLocation): Try[OutputStream] =
      opened += 1
      val s = open()
      stream = s.toOption
      s

    override def deleteFile(location: StorageLocation): Try[Unit] =
      deleted = deleted :+ location.path
      Success(())
  end RecordingRepository

  private class TrackingStream(failOnClose: Boolean = false) extends ByteArrayOutputStream:
    var closed = false

    override def close(): Unit =
      closed = true
      if failOnClose then throw new IOException("upload failed")

  private val cloudOut = S3Location("bucket", "out.csv")

  "StreamWriteSupport.writeNewOutput" should "write, close the stream and return the count" in {
    val stream = new TrackingStream()
    val repo   = new RecordingRepository(open = () => Success(stream))
    val res    = new StreamWriteSupport(repo).writeNewOutput(cloudOut) { os =>
      os.write("a,b\n".getBytes("UTF-8")); Right(1L)
    }
    res shouldBe Right(1L)
    stream.toString("UTF-8") shouldBe "a,b\n"
    stream.closed shouldBe true
    repo.deleted shouldBe Nil
  }

  it should "refuse an existing output without opening or deleting it" in {
    val repo = new RecordingRepository(exists = true)
    val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
    res shouldBe Left(ParqueteerError.OutputExists(cloudOut.path))
    repo.opened shouldBe 0
    repo.deleted shouldBe Nil
  }

  it should "map an already-exists failure from the stream open to OutputExists without deleting" in {
    val repo = new RecordingRepository(open =
      () => Failure(new org.apache.hadoop.fs.FileAlreadyExistsException(cloudOut.path))
    )
    val res = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
    res shouldBe Left(ParqueteerError.OutputExists(cloudOut.path))
    repo.deleted shouldBe Nil
  }

  it should "delete the partial output when the write returns an error" in {
    val stream = new TrackingStream()
    val repo   = new RecordingRepository(open = () => Success(stream))
    val err    = ParqueteerError.IOError(new IOException("read failed"))
    val res    = new StreamWriteSupport(repo).writeNewOutput(cloudOut) { os =>
      os.write(1); Left(err)
    }
    res shouldBe Left(err)
    stream.closed shouldBe true
    repo.deleted shouldBe List(cloudOut.path)
  }

  it should "delete the partial output and report an error when the write throws" in {
    val repo = new RecordingRepository()
    val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut) { _ =>
      throw new IOException("boom")
    }
    res.isLeft shouldBe true
    res.left.toOption.get.userMessage should include("boom")
    repo.deleted shouldBe List(cloudOut.path)
  }

  it should "delete the output and report an error when closing (uploading) the stream fails" in {
    val repo = new RecordingRepository(open = () => Success(new TrackingStream(failOnClose = true)))
    val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(3L))
    res.isLeft shouldBe true
    res.left.toOption.get.userMessage should include("upload failed")
    repo.deleted shouldBe List(cloudOut.path)
  }

  it should "report a failure to open the stream without deleting anything" in {
    val repo = new RecordingRepository(open = () => Failure(new IOException("no bucket")))
    val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
    res.isLeft shouldBe true
    res.left.toOption.get.userMessage should include("no bucket")
    repo.deleted shouldBe Nil
  }
end StreamWriteSupportTest
