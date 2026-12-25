package io.github.yusukensanta.parqueteer.fuzz

import io.github.yusukensanta.parqueteer.core.models.{LocalPath, MetadataOptions, ParquetFile}
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import org.apache.parquet.ParquetRuntimeException
import org.apache.parquet.format.{InvalidParquetMetadataException, Util}
import org.apache.parquet.format.converter.ParquetMetadataConverter
import shaded.parquet.org.apache.thrift.protocol.{TCompactProtocol, TList, TProtocolUtil}
import shaded.parquet.org.apache.thrift.transport.TIOStreamTransport
import java.io.{ByteArrayInputStream, IOException}
import java.nio.file.{Files, Path}
import java.util.concurrent.{ExecutionException, FutureTask, TimeUnit, TimeoutException}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Reads its input as a parquet file, the way `metadata --extended --pages --index` does. */
object ParquetFileFuzzer:

  def fuzzerInitialize(): Unit = ParquetMetadataFuzzing.warmUp()

  def fuzzerTestOneInput(data: Array[Byte]): Unit = ParquetMetadataFuzzing.readMetadata(data)

/**
 * Reads its input as the thrift footer of an otherwise valid file. Mutations of a
 * whole file mostly fail on the magic number or the footer length; these always
 * reach the thrift parser.
 */
object ParquetFooterFuzzer:

  def fuzzerInitialize(): Unit = ParquetMetadataFuzzing.warmUp()

  def fuzzerTestOneInput(data: Array[Byte]): Unit =
    ParquetMetadataFuzzing.readMetadata(ParquetSamples.withFooter(data))

private[fuzz] object ParquetMetadataFuzzing:

  // Shared, because a new one loads the Hadoop configuration files again. Its footer
  // cache is bounded, and each input has its own file name, so none gets another's footer.
  private val repository = new HadoopParquetRepository()

  private val options = MetadataOptions(extended = true, index = true, pages = true)

  /**
   * Loads the Hadoop and parquet classes before the first input. Jazzer calls
   * `fuzzerInitialize` outside the per-input time limit, which loading and
   * instrumenting them can exceed. The samples can hang too, so it has a limit of
   * its own, short enough for ClusterFuzzLite to reproduce the failure within 30 s.
   */
  def warmUp(): Unit =
    TimeLimit.run(WarmUpTimeLimit)(
      ParquetSamples.files.foreach((_, parquet) => withFile(parquet)(read))
    )

  private val WarmUpTimeLimit = 20.seconds

  def readMetadata(parquet: Array[Byte]): Unit =
    if !OversizedLists.in(parquet) then
      withFile(parquet)(file => TimeLimit.run(InputTimeLimit)(read(file)))

  private val InputTimeLimit = 10.seconds

  private def withFile(parquet: Array[Byte])(body: Path => Unit): Unit =
    val file = Files.createTempFile("parqueteer_fuzz_", ".parquet")
    try
      Files.write(file, parquet)
      body(file)
    finally Files.deleteIfExists(file): Unit

  private def read(file: Path): Unit =
    // The Try lets OutOfMemoryError and StackOverflowError through.
    repository.readDetailedMetadata(ParquetFile(LocalPath(file.toString)), options) match
      case Failure(e) if !isRejection(e) => throw e
      case _                             => ()

  /** An error raised on purpose for a broken file, or a defect that is already known. */
  private[fuzz] def isRejection(e: Throwable): Boolean = e match
    case _: IOException | _: ParquetRuntimeException | _: InvalidParquetMetadataException => true
    case e: RuntimeException => isKnownDefect(e)
    case _                   => false

  private def isKnownDefect(e: RuntimeException): Boolean =
    val frames = e.getStackTrace.toList
    // parquet-java checks few of the fields its thrift classes and footer converter
    // rely on, so a missing one ends in a NullPointerException, ClassCastException or
    // similar from many places. The CLI reports those as a normal error (exit 1).
    // Errors (stack overflow, out of memory) from the same code still fail the run, and
    // so does an exception thrown by parqueteer code that the parser calls.
    val inParquetJavaParser = frames.takeWhile(!_.getClassName.startsWith(Parqueteer)).exists { f =>
      f.getClassName == classOf[Util].getName ||
      f.getClassName == classOf[ParquetMetadataConverter].getName
    }
    // A page header whose type-specific header (data_page_header and so on) is absent.
    // Remove this case once PageInspector rejects such a header itself.
    val missingPageTypeHeader = e.isInstanceOf[NullPointerException] && frames.headOption.exists {
      f => f.getClassName == PageInspectorClass && f.getMethodName == "describe"
    }
    // A decimal column chunk whose minimum or maximum is an empty byte string.
    val emptyDecimalStatistic = e.isInstanceOf[NumberFormatException] &&
      e.getMessage == "Zero length BigInteger" &&
      frames.exists(_.getClassName.startsWith(StatsComputerClass))
    inParquetJavaParser || missingPageTypeHeader || emptyDecimalStatistic

  private val Parqueteer = "io.github.yusukensanta.parqueteer."

  // Both are private to their package.
  private val PageInspectorClass = Parqueteer + "core.repositories.PageInspector$"
  private val StatsComputerClass = Parqueteer + "core.repositories.StatsComputer$"
end ParquetMetadataFuzzing

/**
 * Fails an input that takes too long, with the stack of the code that is stuck.
 *
 * libFuzzer has a limit of its own, but ClusterFuzzLite does not report the timeouts
 * it finds. This one is an ordinary failure to both.
 */
private[fuzz] object TimeLimit:

  final class Exceeded(limit: FiniteDuration, stack: Array[StackTraceElement])
      extends Error(s"input still running after $limit"):
    setStackTrace(stack)

  /** Runs `body` on another thread and rethrows what it throws. */
  def run(limit: FiniteDuration)(body: => Unit): Unit =
    val task   = new FutureTask[Unit](() => body)
    val thread = new Thread(task, "fuzz-input")
    thread.setDaemon(true)
    thread.start()
    try task.get(limit.toMillis, TimeUnit.MILLISECONDS)
    catch
      case e: ExecutionException => throw e.getCause
      case _: TimeoutException   => throw new Exceeded(limit, thread.getStackTrace)
end TimeLimit

/**
 * Finds lists that declare more elements than there are bytes left to read.
 *
 * The thrift classes in parquet-format-structures allocate an ArrayList of the
 * declared size before they read the first element, so a few bytes are enough to
 * exhaust the heap (a bug in parquet-java, not in parqueteer). The targets skip
 * such input: it would end every run with the same OutOfMemoryError.
 */
private[fuzz] object OversizedLists:

  // TType.STRUCT, which is not public.
  private val StructType: Byte = 12

  final private class Found extends RuntimeException(null, null, false, false)

  final private class Scanner(in: ByteArrayInputStream)
      extends TCompactProtocol(new TIOStreamTransport(in)):

    override def readListBegin(): TList =
      val list = super.readListBegin()
      if list.size > in.available then throw new Found
      list

  def in(parquet: Array[Byte]): Boolean =
    val end         = parquet.length - ParquetSamples.TailBytes
    val footerStart = if end < 0 then -1L else end.toLong - ParquetSamples.footerLength(parquet)
    if footerStart < 0 || footerStart > end then false
    else
      startsAt(parquet, footerStart) || indexOffsets(parquet, footerStart.toInt).exists(
        startsAt(parquet, _)
      )

  private def startsAt(parquet: Array[Byte], offset: Long): Boolean =
    offset >= 0 && offset < parquet.length && {
      val in = new ByteArrayInputStream(parquet, offset.toInt, parquet.length - offset.toInt)
      // Malformed thrift is what the targets are for, so any other failure is "not found".
      try
        TProtocolUtil.skip(new Scanner(in), StructType)
        false
      catch
        case _: Found     => true
        case _: Exception => false
    }

  /** Column and offset indexes hold lists too, and are read from offsets in the footer. */
  private def indexOffsets(parquet: Array[Byte], footerStart: Int): List[Long] =
    Try {
      val in =
        new ByteArrayInputStream(parquet, footerStart, parquet.length - footerStart)
      for
        group  <- Util.readFileMetaData(in).getRow_groups.asScala.toList
        chunk  <- group.getColumns.asScala.toList
        offset <- List(chunk.getColumn_index_offset, chunk.getOffset_index_offset)
      yield offset
    }.getOrElse(Nil)
end OversizedLists
