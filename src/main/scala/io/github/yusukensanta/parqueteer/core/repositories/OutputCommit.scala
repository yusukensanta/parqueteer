package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{ParqueteerError, StorageLocation}
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Abortable, FSDataOutputStream, Path as HadoopPath, StreamCapabilities}
import org.apache.hadoop.fs.Options.CreateFileOptionKeys.FS_OPTION_CREATE_CONDITIONAL_OVERWRITE
import java.io.{IOException, OutputStream}
import scala.util.{Failure, Success, Try}

/**
 * Creating, committing and discarding a new output, shared by text and parquet
 * writes. Object stores publish an output only when its stream is closed, and
 * that is also when they find out that another writer created the same key
 * after the existence check. So these steps are kept apart: only a failure to
 * open or to commit can mean "the output already exists", and an output that
 * belongs to another writer is never deleted.
 */
private[core] object OutputCommit:
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  /**
   * Creates a new file through Hadoop, never overwriting. S3A's plain
   * `create(path, overwrite = false)` only looks for the key when it opens the
   * stream and then uploads unconditionally, which would replace an object
   * created in between; its conditional create makes the upload itself fail
   * (If-None-Match). GCS and ABFS put the condition on their own requests.
   */
  def createNew(location: StorageLocation, conf: Configuration): FSDataOutputStream =
    val path = new HadoopPath(location.path)
    val fs   = path.getFileSystem(conf)
    if fs.hasPathCapability(path, FS_OPTION_CREATE_CONDITIONAL_OVERWRITE) then
      val builder = fs.createFile(path)
      builder.overwrite(false)
      builder.recursive()
      builder.must(FS_OPTION_CREATE_CONDITIONAL_OVERWRITE, true)
      builder.build()
    else fs.create(path, false)

  /** The result of opening a new output, with an already-exists failure made explicit. */
  def opened[A](location: StorageLocation, result: Try[A]): Try[A] =
    result.recoverWith {
      case ex if isAlreadyExists(ex) => Failure(outputExists(location, ex))
    }

  /**
   * Closes a completely written `stream`, which publishes the output. A
   * conflict fails with OutputExistsException and deletes nothing; any other
   * failure deletes what this run may have left.
   */
  def commit(location: StorageLocation, stream: OutputStream)(delete: => Try[Unit]): Try[Unit] =
    Try(stream.close()).recoverWith {
      case ex if isCommitConflict(ex) => Failure(outputExists(location, ex))
      case ex                         =>
        deletePartial(location, delete)
        Failure(ex)
    }

  /**
   * Drops the output of a failed write. A stream that supports it (S3A) is
   * aborted: the upload is cancelled and no object appears. Any other stream
   * is closed, which publishes the partial output on an object store, and that
   * is deleted, unless the close shows that another writer owns the output.
   */
  def discard(location: StorageLocation, stream: OutputStream)(delete: => Try[Unit]): Unit =
    if !abortUpload(stream) then
      Try(stream.close()) match
        case Failure(ex) if isCommitConflict(ex) => ()
        case _                                   => deletePartial(location, delete)

  private def outputExists(location: StorageLocation, cause: Throwable) =
    new ParqueteerError.OutputExistsException(location.path, cause)

  private def deletePartial(location: StorageLocation, delete: => Try[Unit]): Unit =
    delete match
      case Failure(delErr) =>
        logger.warn(
          s"Failed to delete partial output at ${location.path}: ${CredentialRedactor
              .redact(delErr.getMessage)}. Partial file may remain."
        )
      case Success(_) => ()

  // FSDataOutputStream implements Abortable but throws unless the stream it
  // wraps supports abort, which it advertises through ABORTABLE_STREAM.
  private def abortUpload(stream: OutputStream): Boolean =
    stream match
      case a: Abortable =>
        val capable = a match
          case c: StreamCapabilities => c.hasCapability(StreamCapabilities.ABORTABLE_STREAM)
          case _                     => true
        capable && Try(a.abort()).isSuccess
      case _ => false

  private val MaxCauseDepth = 10

  // AWS SDK ("Status Code: 412", "pre-conditions you specified did not hold"),
  // S3A ("PreconditionFailed") and GCS ("conditionNotMet") wordings, and S3's
  // 409 for two conditional writes of one key at the same time.
  private val PreconditionFailure =
    "(?i)status code: 412|\\b412 precondition|pre-?conditions? ?(failed|you specified)|conditionnotmet|conditionalrequestconflict".r

  // True when committing a new output failed because something now exists at
  // its path: the typed already-exists errors, S3A's conditional-create
  // RemoteFileChangedException, or an HTTP 412 precondition failure (S3
  // If-None-Match, GCS generation match) anywhere in the cause chain. Used
  // only for the final close, so it never reclassifies a read or write error.
  private def isCommitConflict(ex: Throwable): Boolean =
    Iterator
      .iterate(ex)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauseDepth)
      .exists {
        case _: org.apache.hadoop.fs.s3a.RemoteFileChangedException => true
        case e if isAlreadyExists(e)                                => true
        case io: IOException                                        =>
          Option(io.getMessage).exists(m => PreconditionFailure.findFirstIn(m).isDefined)
        case _ => false
      }

  // The message fallback covers writers that surface the refusal as a plain
  // IOException (e.g. some Hadoop FileSystem implementations) rather than one
  // of the typed FileAlreadyExistsExceptions.
  private def isAlreadyExists(ex: Throwable): Boolean =
    ex match
      case _: org.apache.hadoop.fs.FileAlreadyExistsException => true
      case _: java.nio.file.FileAlreadyExistsException        => true
      case io: IOException => Option(io.getMessage).exists(_.contains("already exists"))
      case _               => false
end OutputCommit
