package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{CellValue, ReadConfig}
import io.github.yusukensanta.parqueteer.core.util.{DaemonThreadFactory, RowLimiter}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.filter2.predicate.SchemaCompatibilityValidator
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ParquetMetadata}
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.schema.MessageType
import org.slf4j.LoggerFactory
import scala.concurrent.{Await, ExecutionContext, Future}
import java.util.concurrent.{ExecutorService, Executors, TimeoutException}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*
import scala.util.Using

private[repositories] object ParallelRowGroupReader:

  private val logger = LoggerFactory.getLogger(getClass)

  private type Row = Map[String, CellValue]

  /**
   * Decodes one row group: page store, file schema, requested schema, record filter, and the most rows to keep. Tests
   * pass their own to count the rows decoded.
   */
  private[repositories] type Decode =
    (PageReadStore, MessageType, MessageType, FilterCompat.Filter, Long) => List[Row]

  /**
   * Reads row groups concurrently and returns their rows in file order, cut to `config.maxRows`.
   *
   * With a `recordFilter`, each worker applies it while decoding its row group, the same record-level filter
   * parquet-mr's sequential reader applies, so the rows and their order match the sequential path. The second value
   * is true when a filtered read found more matching rows past the limit; it is always false without a filter, where
   * the caller derives truncation from the footer's row count. `filterColumns` are the top-level columns the filter
   * tests; those not in `config.columns` are read for it and left out of the rows.
   */
  def read(
      path: HadoopPath,
      conf: Configuration,
      config: ReadConfig,
      fileSchema: MessageType,
      blocks: List[BlockMetaData],
      footerMeta: ParquetMetadata,
      recordFilter: Option[FilterCompat.Filter] = None,
      decode: Decode = ParquetRecordDecoder.decodePageStore(_, _, _, _, _),
      filterColumns: Set[String] = Set.empty
  ): (List[Row], Boolean) =
    val (requestedSchema, filterOnly) =
      ParquetSchemaBuilder.readSchema(fileSchema, config.columns, filterColumns)
    val requestedNames =
      requestedSchema.getColumns.asScala.map(_.getPath.mkString(".")).toSet

    recordFilter match
      case None =>
        val caps             = blocksWithinLimit(blocks.map(_.getRowCount), config.maxRows)
        val selectedBlocks   = caps.map((index, _) => blocks(index) -> index)
        val capOf            = caps.toMap
        val nullRowsAllotted = new AtomicLong(
          config.maxRows.getOrElse(Long.MaxValue)
        )
        val rows = runInOrder(config, selectedBlocks, stopAfter = None) { (block, index) =>
          readBlock(
            path,
            conf,
            footerMeta,
            block,
            index,
            fileSchema,
            requestedSchema,
            requestedNames,
            Some(nullRowsAllotted),
            FilterCompat.NOOP,
            capOf(index),
            decode
          )
        }
        (RowLimiter.limitList(rows, config.maxRows), false)

      case Some(filter) =>
        // Validate the predicate against the file schema and drop row groups
        // whose statistics rule out a match: the STATISTICS level of
        // parquet-mr's RowGroupFilter, which its sequential reader applies by
        // default, so a type mismatch raises the same error on both paths.
        val indexed    = blocks.zipWithIndex
        val candidates = filter match
          case p: FilterCompat.FilterPredicateCompat =>
            val predicate = p.getFilterPredicate
            SchemaCompatibilityValidator.validate(predicate, fileSchema)
            indexed.filterNot((b, _) => StatisticsFilter.canDrop(predicate, b.getColumns))
          case _ => indexed
        // Matching rows per row group are unknown up front, so every candidate
        // is scheduled; once the rows read so far (in file order) exceed the
        // limit, the rest are skipped. One row past the limit is what tells a
        // truncated result from an exact fit, as the sequential peek does.
        // A row group alone may hold every row needed, so each decodes at
        // most that many matches.
        val stopAfter = config.maxRows.map(l => if l == Long.MaxValue then l else l + 1)
        val rows      = runInOrder(config, candidates, stopAfter) { (block, index) =>
          readBlock(
            path,
            conf,
            footerMeta,
            block,
            index,
            fileSchema,
            requestedSchema,
            requestedNames,
            None,
            filter,
            stopAfter.getOrElse(Long.MaxValue),
            decode
          )
        }
        val hasMore =
          config.maxRows.exists(limit => limit < Int.MaxValue && rows.sizeIs > limit.toInt)
        val limited = RowLimiter.limitList(rows, config.maxRows)
        val kept    =
          if filterOnly.isEmpty then limited
          else limited.map(ParquetRecordDecoder.rowColumns(requestedSchema, filterOnly).project)
        (kept, hasMore)
    end match
  end read

  /**
   * The row groups an unfiltered read of at most `maxRows` rows needs, by index, each with the number of rows still
   * missing when it starts: the most that row group has to decode. Row counts come from the footer.
   */
  private[repositories] def blocksWithinLimit(
      rowCounts: List[Long],
      maxRows: Option[Long]
  ): List[(Int, Long)] =
    maxRows match
      case None        => rowCounts.indices.map(_ -> Long.MaxValue).toList
      case Some(limit) =>
        val out       = List.newBuilder[(Int, Long)]
        var remaining = limit
        val it        = rowCounts.iterator.zipWithIndex
        while remaining > 0 && it.hasNext do
          val (count, index) = it.next()
          out += index -> remaining
          remaining -= count.max(0L).min(remaining)
        out.result()

  // Runs `readOne` for every block on a pool of `config.parallelism` threads
  // and concatenates the results in block order. With `stopAfter`, blocks
  // not yet started are skipped once the rows gathered so far, in order,
  // reach that count.
  private def runInOrder(
      config: ReadConfig,
      blocks: List[(BlockMetaData, Int)],
      stopAfter: Option[Long]
  )(readOne: (BlockMetaData, Int) => List[Row]): List[Row] =
    val pool = Executors.newFixedThreadPool(
      config.parallelism.max(1),
      new DaemonThreadFactory("parqueteer-parallel-read")
    )
    try
      given ExecutionContext = ExecutionContext.fromExecutor(pool)
      val stopped            = new AtomicBoolean(false)
      val futures            = blocks.map { (block, index) =>
        Future(if stopped.get then Nil else readOne(block, index))
      }
      val deadline = config.readTimeout.fromNow
      val out      = List.newBuilder[Row]
      var gathered = 0L
      val it       = futures.iterator
      while it.hasNext && !stopped.get do
        val rows =
          try
            Await.result(it.next(), deadline.timeLeft.max(scala.concurrent.duration.Duration.Zero))
          catch case _: TimeoutException => timedOut(pool, config)
        out ++= rows
        gathered += rows.size
        if stopAfter.exists(gathered >= _) then
          stopped.set(true)
          // Blocks already in flight are no longer needed.
          pool.shutdownNow()
      out.result()
    finally pool.shutdown()
    end try
  end runInOrder

  private def timedOut(pool: ExecutorService, config: ReadConfig): Nothing =
    // Cancel in-flight block reads immediately instead of letting them run to
    // completion in the background, burning I/O for a result nobody will use
    // — shutdown() (in the finally above) only stops queued-but-not-yet-started
    // tasks.
    pool.shutdownNow()
    throw new RuntimeException(
      s"parallel read timed out after ${config.readTimeout} — " +
        "retry with --parallelism 1, or check network connectivity"
    )

  private def readBlock(
      path: HadoopPath,
      conf: Configuration,
      footerMeta: ParquetMetadata,
      block: BlockMetaData,
      blockIndex: Int,
      fileSchema: MessageType,
      requestedSchema: MessageType,
      requestedNames: Set[String],
      nullRowsAllotted: Option[AtomicLong],
      recordFilter: FilterCompat.Filter,
      maxRows: Long,
      decode: Decode
  ): List[Row] =
    val colChunks      = block.getColumns.asScala.toList
    val relevantChunks =
      if requestedNames.isEmpty then colChunks
      else colChunks.filter(c => requestedNames.contains(c.getPath.toDotString))
    nullRowsAllotted match
      // Fabricated rows have no values to test a filter against, so a
      // filtered read leaves this case to parquet-mr, as the sequential
      // reader does.
      case Some(allotted) if relevantChunks.isEmpty =>
        logger.warn(
          s"Row group (${block.getRowCount} rows) has no chunks matching " +
            s"requested columns $requestedNames — fabricating null rows for schema evolution."
        )
        val nullRow = requestedSchema.getColumns.asScala
          .map(col => col.getPath.mkString(".") -> CellValue.Null)
          .toMap
        val rowCount = block.getRowCount
        if rowCount > Int.MaxValue then
          throw new IllegalStateException(
            s"Row group has $rowCount rows — exceeds Int.MaxValue; use sequential read (--parallelism 1)"
          )
        val prev =
          allotted.getAndUpdate(r => r - rowCount.min(r))
        val rowsToFabricate = rowCount.min(prev).toInt
        List.fill(rowsToFabricate)(nullRow)
      case _ =>
        // Passing the already-parsed footer avoids ParquetFileReader re-reading
        // and re-parsing it from `path` — on cloud storage that's 2 extra round
        // trips per row group, which can dominate the parallelism win.
        Using.resource(
          new ParquetFileReader(conf, path, footerMeta, ParquetReadOptions.builder().build())
        ) { reader =>
          // A reader built from a footer keeps every row group of that footer
          // (a range in the read options only applies when the reader parses
          // the footer itself), so the row group is picked by its index.
          val pageStore = reader.readRowGroup(blockIndex)
          if pageStore == null then List.empty[Row]
          else
            decode(
              pageStore,
              fileSchema,
              requestedSchema,
              recordFilter,
              maxRows
            )
        }
    end match
  end readBlock
end ParallelRowGroupReader
