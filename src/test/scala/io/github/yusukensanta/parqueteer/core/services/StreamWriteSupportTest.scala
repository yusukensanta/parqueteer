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
    support.handleStreamWriteResult(Success(5L)) shouldBe Right(5L)
  }

  it should "map the repository's OutputExistsException to OutputExists" in {
    support.handleStreamWriteResult(
      Failure(new ParqueteerError.OutputExistsException("/tmp/out.parquet", null))
    ) shouldBe Left(ParqueteerError.OutputExists("/tmp/out.parquet"))
  }

  it should "leave cleanup to the repository and not mistake other errors for a conflict" in {
    val repo    = new RecordingRepository()
    val message = "value 'already exists' cannot be written"
    val res     = new StreamWriteSupport(repo).handleStreamWriteResult(
      Failure(new IOException(message))
    )
    res.left.toOption.get shouldBe a[ParqueteerError.IOError]
    repo.deleted shouldBe Nil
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

  /** A stream that supports Hadoop's abort, as S3A's (via FSDataOutputStream) does. */
  private class AbortableStream(capable: Boolean = true, abortFails: Boolean = false)
      extends TrackingStream()
      with org.apache.hadoop.fs.Abortable
      with org.apache.hadoop.fs.StreamCapabilities:
    var aborted = false

    override def hasCapability(capability: String): Boolean =
      capable && capability == org.apache.hadoop.fs.StreamCapabilities.ABORTABLE_STREAM

    override def abort(): org.apache.hadoop.fs.Abortable.AbortableResult =
      if abortFails then throw new UnsupportedOperationException("abort")
      aborted = true
      new org.apache.hadoop.fs.Abortable.AbortableResult:
        def alreadyClosed(): Boolean           = false
        def anyCleanupException(): IOException = null
  end AbortableStream

  private class ConflictOnCloseStream(conflict: Throwable) extends TrackingStream():

    override def close(): Unit =
      closed = true
      throw conflict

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

  it should "map an already-exists failure from the stream open to OutputExists without deleting" in
    List(
      new org.apache.hadoop.fs.FileAlreadyExistsException(cloudOut.path),
      new java.nio.file.FileAlreadyExistsException(cloudOut.path)
    ).foreach { exists =>
      val repo = new RecordingRepository(open = () => Failure(exists))
      val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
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

  it should "delete the partial output when the write dies with a fatal error" in {
    val stream = new TrackingStream()
    val repo   = new RecordingRepository(open = () => Success(stream))
    an[OutOfMemoryError] should be thrownBy
      new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => throw new OutOfMemoryError("test"))
    stream.closed shouldBe true
    repo.deleted shouldBe List(cloudOut.path)
  }

  it should "keep whatever is at the path when an object store upload fails" in
    List(cloudOut, GCSLocation("bucket", "out.csv")).foreach { out =>
      val repo =
        new RecordingRepository(open = () => Success(new TrackingStream(failOnClose = true)))
      val res = new StreamWriteSupport(repo).writeNewOutput(out)(_ => Right(3L))
      withClue(out.path) {
        res.left.toOption.get shouldBe a[ParqueteerError.IOError]
        res.left.toOption.get.userMessage should (include("upload failed") and
          include("may or may not exist"))
        repo.deleted shouldBe Nil
      }
    }

  it should "delete the partial file when closing a local or ABFS file fails" in
    List(LocalPath("/tmp/out.csv"), AzureLocation("account", "container", "out.csv")).foreach {
      out =>
        val repo =
          new RecordingRepository(open = () => Success(new TrackingStream(failOnClose = true)))
        val res = new StreamWriteSupport(repo).writeNewOutput(out)(_ => Right(3L))
        withClue(out.path) {
          res.left.toOption.get.userMessage should (include("upload failed") and
            not include "may or may not exist")
          repo.deleted shouldBe List(out.path)
        }
    }

  it should "not delete an ABFS path whose file is no longer the one it created" in
    List(
      new java.io.FileNotFoundException("PathNotFound, 404"),
      new IOException("close", new IOException("InvalidFlushPosition, 400"))
    ).foreach { gone =>
      val out  = AzureLocation("account", "container", "out.csv")
      val repo = new RecordingRepository(open = () => Success(new ConflictOnCloseStream(gone)))
      val res  = new StreamWriteSupport(repo).writeNewOutput(out)(_ => Right(3L))
      withClue(gone.toString) {
        res.left.toOption.get shouldBe a[ParqueteerError.IOError]
        repo.deleted shouldBe Nil
      }
    }

  it should "name the opt-out when an S3 store rejects the conditional upload" in {
    val variable = "PARQUETEER_S3_CONDITIONAL_CREATE=false"

    def message(failure: Throwable): String =
      val repo = new RecordingRepository(open = () => Success(new ConflictOnCloseStream(failure)))
      new StreamWriteSupport(repo)
        .writeNewOutput(cloudOut)(_ => Right(1L))
        .left
        .toOption
        .get
        .userMessage

    message(
      new IOException("NotImplemented: A header you provided implies functionality")
    ) should include(variable)
    message(new IOException("Service: S3, Status Code: 501")) should include(variable)
    message(new IOException("Service: S3, Status Code: 500")) should not include variable
  }

  private val commitConflicts: List[Throwable] = List(
    new org.apache.hadoop.fs.FileAlreadyExistsException("s3a://bucket/out.csv"),
    new org.apache.hadoop.fs.s3a.RemoteFileChangedException(
      "s3a://bucket/out.csv",
      "upload",
      "PreconditionFailed"
    ),
    new IOException("upload failed", new java.io.IOException("412 Precondition Failed")),
    new IOException("Status Code: 409, Request ID: 1:ConditionalRequestConflict")
  )

  it should "return OutputExists without deleting when another writer wins the race at commit" in
    commitConflicts.foreach { conflict =>
      val repo = new RecordingRepository(open = () => Success(new ConflictOnCloseStream(conflict)))
      val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
      withClue(conflict.toString) {
        res shouldBe Left(ParqueteerError.OutputExists(cloudOut.path))
        repo.deleted shouldBe Nil
      }
    }

  it should "abort an abortable stream on a write failure instead of committing and deleting it" in {
    val stream = new AbortableStream()
    val repo   = new RecordingRepository(open = () => Success(stream))
    val err    = ParqueteerError.IOError(new IOException("read failed"))
    val res    = new StreamWriteSupport(repo).writeNewOutput(cloudOut) { os =>
      os.write(1); Left(err)
    }
    res shouldBe Left(err)
    stream.aborted shouldBe true
    stream.closed shouldBe false
    repo.deleted shouldBe Nil
  }

  it should "abort an abortable stream when the write throws" in {
    val stream = new AbortableStream()
    val repo   = new RecordingRepository(open = () => Success(stream))
    val res    =
      new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => throw new IOException("boom"))
    res.isLeft shouldBe true
    stream.aborted shouldBe true
    stream.closed shouldBe false
    repo.deleted shouldBe Nil
  }

  it should "fall back to close and delete when the stream cannot abort" in {
    val stream = new AbortableStream(capable = false)
    val repo   = new RecordingRepository(open = () => Success(stream))
    val err    = ParqueteerError.IOError(new IOException("read failed"))
    new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Left(err)) shouldBe Left(err)
    stream.aborted shouldBe false
    stream.closed shouldBe true
    repo.deleted shouldBe List(cloudOut.path)
  }

  it should "neither publish nor delete when the abort itself fails" in {
    val stream = new AbortableStream(abortFails = true)
    val repo   = new RecordingRepository(open = () => Success(stream))
    val err    = ParqueteerError.IOError(new IOException("read failed"))
    new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Left(err)) shouldBe Left(err)
    stream.closed shouldBe false
    repo.deleted shouldBe Nil
  }

  it should "keep the object when the fallback close of a failed write fails" in {
    val repo = new RecordingRepository(open = () => Success(new TrackingStream(failOnClose = true)))
    val err  = ParqueteerError.IOError(new IOException("read failed"))
    new StreamWriteSupport(repo).writeNewOutput(GCSLocation("bucket", "out.csv"))(_ =>
      Left(err)
    ) shouldBe Left(err)
    repo.deleted shouldBe Nil
  }

  it should "not delete when the fallback close of a failed write hits a commit conflict" in {
    val stream = new ConflictOnCloseStream(
      new org.apache.hadoop.fs.FileAlreadyExistsException("s3a://bucket/out.csv")
    )
    val repo = new RecordingRepository(open = () => Success(stream))
    val err  = ParqueteerError.IOError(new IOException("read failed"))
    new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Left(err)) shouldBe Left(err)
    repo.deleted shouldBe Nil
  }

  it should "report a failure to open the stream without deleting anything" in {
    val repo = new RecordingRepository(open = () => Failure(new IOException("no bucket")))
    val res  = new StreamWriteSupport(repo).writeNewOutput(cloudOut)(_ => Right(1L))
    res.isLeft shouldBe true
    res.left.toOption.get.userMessage should include("no bucket")
    repo.deleted shouldBe Nil
  }
end StreamWriteSupportTest
