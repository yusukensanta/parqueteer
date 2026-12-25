package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.cloud.S3CredentialManager
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Abortable, FSDataOutputStream, Path as HadoopPath, StreamCapabilities}
import org.apache.hadoop.fs.Options.CreateFileOptionKeys.FS_OPTION_CREATE_CONDITIONAL_OVERWRITE
import java.io.{FileNotFoundException, IOException, OutputStream}
import java.nio.file.AccessDeniedException
import scala.util.{Failure, Success, Try}
import scala.util.matching.Regex

/**
 * Creating, committing and discarding a new output, shared by text and parquet
 * writes. Object stores publish an output only when its stream is closed, and
 * that is also when they find out that another writer created the same key
 * after the existence check. So these steps are kept apart: only a failure to
 * open or to commit can mean "the output already exists", and an output that
 * may belong to another writer is never deleted.
 *
 * Whose file is at the path after a failed close depends on the store:
 *   - S3 (S3A) and GCS: the object appears, whole, with the final request. If
 *     that fails there is no partial output, and an object at the path is
 *     either another writer's or this run's complete one whose response was
 *     lost. It is kept.
 *   - Local files and ABFS: opening the stream creates the file and fails if
 *     one exists, so the file is this run's, and incomplete. It is deleted,
 *     unless ABFS reports that it is gone or was changed by someone else.
 */
private[core] object OutputCommit:
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  /**
   * Creates a new file through Hadoop, never overwriting. S3A's plain
   * `create(path, overwrite = false)` only looks for the key when it opens the
   * stream and then uploads unconditionally, which would replace an object
   * created in between; its conditional create makes the upload itself fail
   * (If-None-Match), unless the user turned it off for a store that lacks it.
   * GCS and ABFS put the condition on their own requests.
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
   * conflict fails with OutputExistsException and deletes nothing. After any
   * other failure this run's incomplete file is deleted where the store leaves
   * one (see above); otherwise nothing is, and the error says that the output
   * may or may not exist.
   */
  def commit(location: StorageLocation, stream: OutputStream)(delete: => Try[Unit]): Try[Unit] =
    Try(stream.close()).recoverWith {
      case ex if isCommitConflict(ex)        => Failure(outputExists(location, ex))
      case ex if leavesOwnFile(location, ex) =>
        deletePartial(location, delete)
        Failure(ex)
      case ex => Failure(uncertainOutput(location, ex))
    }

  /**
   * Drops the output of a failed write. A stream that supports it (S3A) is
   * aborted: the upload is cancelled and no object appears. Any other stream
   * is closed, which publishes the partial output on GCS, and that is deleted.
   * If the close fails too, the rules for a failed commit apply.
   */
  def discard(location: StorageLocation, stream: OutputStream)(delete: => Try[Unit]): Unit =
    abortable(stream) match
      case Some(upload) =>
        // Not closed after a failed abort: that could publish the partial output.
        Try(upload.abort()).failed.foreach(ex => warnKept(location, "cancel the upload to", ex))
      case None =>
        Try(stream.close()) match
          case Success(_)                                 => deletePartial(location, delete)
          case Failure(ex) if isCommitConflict(ex)        => ()
          case Failure(ex) if leavesOwnFile(location, ex) => deletePartial(location, delete)
          case Failure(ex) => warnKept(location, "close the partial output at", ex)

  private def leavesOwnFile(location: StorageLocation, closeFailure: Throwable): Boolean =
    location match
      case _: LocalPath                   => true
      case _: AzureLocation               => !isNoLongerOurs(closeFailure)
      case _: S3Location | _: GCSLocation => false

  /**
   * A failed commit whose outcome is unknown. A new exception, because the
   * original's type would mislead: S3A reports a retried
   * CompleteMultipartUpload as FileNotFoundException. AccessDeniedException is
   * kept, so that it is still reported as a credentials problem.
   */
  private def uncertainOutput(location: StorageLocation, cause: Throwable): IOException =
    val reason = Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName)
    val hint   =
      if location.isInstanceOf[S3Location] && rejectsCondition(cause) then
        "\nIf this store does not support conditional writes (If-None-Match), set " +
          s"${S3CredentialManager.ConditionalCreateVar}=false. A file that another writer " +
          "creates at the same path during a write is then replaced."
      else ""
    val message = s"the upload could not be completed: $reason\n" +
      "The output may or may not exist at that path; nothing there was deleted. " +
      s"Check it before you retry.$hint"
    cause match
      case _: AccessDeniedException =>
        val denied = new AccessDeniedException(location.path, null, message)
        denied.initCause(cause)
        denied
      case _ => new IOException(s"${location.path}: $message", cause)
  end uncertainOutput

  private def warnKept(location: StorageLocation, action: String, ex: Throwable): Unit =
    val reason = Option(ex.getMessage).getOrElse(ex.getClass.getSimpleName)
    logger.warn(
      s"Failed to $action ${location.path}: ${CredentialRedactor.redact(reason)}. " +
        "Nothing was deleted there; check the path."
    )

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
  private def abortable(stream: OutputStream): Option[Abortable] =
    stream match
      case a: Abortable =>
        val capable = a match
          case c: StreamCapabilities => c.hasCapability(StreamCapabilities.ABORTABLE_STREAM)
          case _                     => true
        Option.when(capable)(a)
      case _ => None

  private val MaxCauseDepth = 10

  // AWS SDK ("Status Code: 412", "pre-conditions you specified did not hold"),
  // S3A ("PreconditionFailed") and GCS ("conditionNotMet") wordings, and S3's
  // 409 for two conditional writes of one key at the same time.
  private val PreconditionFailure =
    "(?i)status code: 412|\\b412 precondition|pre-?conditions? ?(failed|you specified)|conditionnotmet|conditionalrequestconflict".r

  // ABFS: the created file was deleted (404), or its length or type is no
  // longer what this run's appends left.
  private val ChangedFile = "InvalidFlushPosition|InvalidAppendOperation".r

  // S3's answer to a header the store does not implement: HTTP 501, code NotImplemented.
  private val NotImplemented = "(?i)status code: 501|NotImplemented|If-None-Match".r

  private def causes(ex: Throwable): Iterator[Throwable] =
    Iterator.iterate(ex)(_.getCause).takeWhile(_ != null).take(MaxCauseDepth)

  private def mentions(ex: Throwable, pattern: Regex): Boolean =
    Option(ex.getMessage).exists(m => pattern.findFirstIn(m).isDefined)

  // True when committing a new output failed because something now exists at
  // its path: the typed already-exists errors, S3A's conditional-create
  // RemoteFileChangedException, or an HTTP 412 precondition failure (S3
  // If-None-Match, GCS generation match) anywhere in the cause chain. Used
  // only for the final close, so it never reclassifies a read or write error.
  private def isCommitConflict(ex: Throwable): Boolean =
    causes(ex).exists {
      case _: org.apache.hadoop.fs.s3a.RemoteFileChangedException => true
      case e if isAlreadyExists(e)                                => true
      case io: IOException => mentions(io, PreconditionFailure)
      case _               => false
    }

  private def isNoLongerOurs(ex: Throwable): Boolean =
    causes(ex).exists(e => e.isInstanceOf[FileNotFoundException] || mentions(e, ChangedFile))

  private def rejectsCondition(ex: Throwable): Boolean =
    causes(ex).exists(mentions(_, NotImplemented))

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
