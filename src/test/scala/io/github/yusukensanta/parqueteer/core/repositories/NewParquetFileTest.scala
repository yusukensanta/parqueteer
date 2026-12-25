package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.*
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayOutputStream, FileNotFoundException, IOException, OutputStream}
import java.net.{SocketException, URI}
import java.nio.file.Files
import scala.util.{Success, Try}

/**
 * An object store in memory: an object appears when its stream is closed, and
 * the close fails if another writer has created the key by then.
 */
class FakeStore:
  var objects: Map[String, String]    = Map.empty // key -> content (ISO-8859-1)
  var published: Int                  = 0
  var aborted: Int                    = 0
  var abortable: Boolean              = true
  var closeFailure: Option[Throwable] = None
  var publishBeforeFailure: Boolean   = false     // closeFailure is only a lost response
  var writeFailureAt: Option[Int]     = None      // fail once this many bytes were written
  var conflict: String => Throwable   = new FileAlreadyExistsException(_)

  class Upload(key: String) extends OutputStream with Abortable with StreamCapabilities:
    private val buffer = new ByteArrayOutputStream()
    private var done   = false

    override def write(b: Int): Unit =
      if writeFailureAt.exists(buffer.size >= _) then
        throw new IOException("part 1 already exists on the backend")
      buffer.write(b)

    override def close(): Unit =
      if !done then
        done = true
        if !publishBeforeFailure then closeFailure.foreach(throw _)
        if objects.contains(key) then throw conflict(key)
        objects += key -> buffer.toString("ISO-8859-1")
        published += 1
        closeFailure.foreach(throw _)

    override def hasCapability(capability: String): Boolean =
      abortable && capability == StreamCapabilities.ABORTABLE_STREAM

    override def abort(): Abortable.AbortableResult =
      done = true
      aborted += 1
      new Abortable.AbortableResult:
        def alreadyClosed(): Boolean           = false
        def anyCleanupException(): IOException = null
  end Upload
end FakeStore

object FakeStoreFileSystem:
  @volatile var store: FakeStore = new FakeStore

/** Hadoop creates it by class name, so it finds its store in the companion. */
class FakeStoreFileSystem extends FileSystem:
  private val store = FakeStoreFileSystem.store

  override def getUri: URI = URI.create("s3a://bucket")

  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable
  ): FSDataOutputStream =
    if !overwrite && store.objects.contains(f.toString) then
      throw new FileAlreadyExistsException(f.toString)
    new FSDataOutputStream(new store.Upload(f.toString), null)

  private def unused: Nothing = throw new UnsupportedOperationException
  override def open(f: Path, bufferSize: Int): FSDataInputStream = unused

  override def append(f: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream =
    unused
  override def rename(src: Path, dst: Path): Boolean              = unused
  override def delete(f: Path, recursive: Boolean): Boolean       = unused
  override def listStatus(f: Path): Array[FileStatus]             = unused
  override def setWorkingDirectory(dir: Path): Unit               = ()
  override def getWorkingDirectory: Path                          = new Path("s3a://bucket/")
  override def mkdirs(f: Path, permission: FsPermission): Boolean = unused
  override def getFileStatus(f: Path): FileStatus                 = unused
end FakeStoreFileSystem

class NewParquetFileTest extends AnyFlatSpec with Matchers:

  private val location = S3Location("bucket", "out.parquet")
  private val outKey   = location.path

  private val schema: MessageType =
    MessageTypeParser.parseMessageType("message m { required int64 id; }")
  private val factory = new SimpleGroupFactory(schema)

  /** Runs one write against `store`; returns its result and how often it deleted the output. */
  private def run(store: FakeStore)(rows: (Group => Unit) => Unit): (Try[Unit], Int) =
    FakeStoreFileSystem.store = store
    val conf = new Configuration()
    conf.set("fs.s3a.impl", classOf[FakeStoreFileSystem].getName)
    conf.setBoolean("fs.s3a.impl.disable.cache", true)
    var deletes = 0
    val result  = Try(
      NewParquetFile.write(location, schema, conf, WriteConfig()) {
        deletes += 1
        store.objects -= outKey
        Success(())
      }(rows)
    )
    (result, deletes)
  end run

  private def writeOne(write: Group => Unit): Unit =
    write(factory.newGroup().append("id", 1L))

  "NewParquetFile.write" should "publish a complete parquet file once" in {
    val store             = new FakeStore
    val (result, deletes) = run(store)(writeOne)
    result shouldBe Success(())
    store.objects(outKey) should (startWith("PAR1") and endWith("PAR1"))
    (store.published, store.aborted, deletes) shouldBe (1, 0, 0)
  }

  it should "refuse an object that exists when the file is opened" in {
    val store = new FakeStore
    store.objects += outKey -> "theirs"
    var called            = false
    val (result, deletes) = run(store)(_ => called = true)
    result.failed.get shouldBe a[ParqueteerError.OutputExistsException]
    called shouldBe false
    deletes shouldBe 0
    store.objects(outKey) shouldBe "theirs"
  }

  it should "report OutputExists and keep the object another writer created meanwhile" in
    List[String => Throwable](
      new FileAlreadyExistsException(_),
      new org.apache.hadoop.fs.s3a.RemoteFileChangedException(_, "PUT", "PreconditionFailed"),
      _ => new IOException("upload failed", new IOException("412 Precondition Failed"))
    ).foreach { conflict =>
      val store = new FakeStore
      store.conflict = conflict
      val (result, deletes) = run(store) { write =>
        writeOne(write)
        store.objects += outKey -> "theirs"
      }
      result.failed.get shouldBe a[ParqueteerError.OutputExistsException]
      deletes shouldBe 0
      store.objects(outKey) shouldBe "theirs"
    }

  it should "abort a failed write without publishing or deleting anything" in {
    val store             = new FakeStore
    val boom              = new IOException("input already exists") // not a conflict
    val (result, deletes) = run(store) { write =>
      writeOne(write)
      throw boom
    }
    result.failed.get shouldBe boom
    (store.published, store.aborted, deletes) shouldBe (0, 1, 0)
  }

  it should "delete the partial object when the stream cannot be aborted" in {
    val store = new FakeStore
    store.abortable = false
    val boom              = new IOException("input already exists")
    val (result, deletes) = run(store) { write =>
      writeOne(write)
      throw boom
    }
    result.failed.get shouldBe boom
    deletes shouldBe 1
    store.objects shouldBe empty
  }

  it should "keep another writer's object when a failed write cannot be aborted" in {
    val store = new FakeStore
    store.abortable = false
    val boom              = new IOException("boom")
    val (result, deletes) = run(store) { write =>
      writeOne(write)
      store.objects += outKey -> "theirs"
      throw boom
    }
    result.failed.get shouldBe boom
    deletes shouldBe 0
    store.objects(outKey) shouldBe "theirs"
  }

  it should "not publish a file whose last bytes failed, nor call that a conflict" in {
    val store = new FakeStore
    store.writeFailureAt = Some(10) // the row group and footer are written on close
    val (result, deletes) = run(store)(writeOne)
    result.failed.get.getMessage should include("on the backend")
    (store.published, store.aborted, deletes) shouldBe (0, 1, 0)
  }

  // What S3A throws for a final request that got 501, 403, 500 or no answer.
  private val uploadFailures: List[Throwable] = List(
    new IOException("NotImplemented (Service: S3, Status Code: 501)"),
    new java.nio.file.AccessDeniedException(outKey, null, "Status Code: 403"),
    new IOException("InternalError (Service: S3, Status Code: 500)"),
    new IOException("connection reset"),
    new SocketException("reset")
  )

  it should "keep another writer's object when the upload fails for any other reason" in
    uploadFailures.foreach { failure =>
      val store = new FakeStore
      store.closeFailure = Some(failure)
      val (result, deletes) = run(store) { write =>
        writeOne(write)
        store.objects += outKey -> "theirs"
      }
      withClue(failure.toString) {
        result.failed.get.getMessage should include("may or may not exist")
        deletes shouldBe 0
        store.objects(outKey) shouldBe "theirs"
      }
    }

  it should "keep its own complete object when only the response to the upload was lost" in {
    val store = new FakeStore
    store.publishBeforeFailure = true
    // S3A's retry of CompleteMultipartUpload finds no such upload.
    store.closeFailure =
      Some(new FileNotFoundException("NoSuchUpload (Service: S3, Status Code: 404)"))
    val (result, deletes) = run(store)(writeOne)
    val error             = result.toParqueteerError.left.toOption.get
    error shouldBe a[ParqueteerError.IOError]
    error.userMessage should (include("may or may not exist") and include(outKey) and
      include("NoSuchUpload"))
    deletes shouldBe 0
    store.objects(outKey) should endWith("PAR1")
  }

  "HadoopParquetRepository" should "remove its own partial file after a failed local write" in {
    val dir = Files.createTempDirectory("parqueteer_partial_")
    dir.toFile.deleteOnExit()
    val out    = dir.resolve("out.parquet")
    val fields = ParquetSchema(List(ColumnInfo("id", "INT64", false, 0, 0, "")), 1L, 0L)
    val result = new HadoopParquetRepository()
      .writeContentStream(LocalPath(out.toString), fields, WriteConfig()) { write =>
        write(Map("id" -> CellValue.I64(1L)))
        throw new IOException("boom")
      }
    result.failed.get.getMessage shouldBe "boom"
    Files.exists(out) shouldBe false
  }
end NewParquetFileTest
