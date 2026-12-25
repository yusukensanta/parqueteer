package com.github.mjakubowski84.parquet4s

import org.apache.parquet.filter2.compat.FilterCompat

/**
 * Turns a parquet4s [[Filter]] into the parquet-mr filter that parquet4s's own reader passes to parquet-mr.
 *
 * `Filter.toFilterCompat` is `protected[parquet4s]`; parqueteer reads with parquet-mr directly, sequentially and
 * in parallel, and needs the same predicate, so this lives in package parquet4s only to reach that member.
 */
object FilterCompatBridge:

  def toFilterCompat(filter: Filter, options: ParquetReader.Options): FilterCompat.Filter =
    filter.toFilterCompat(ValueCodecConfiguration(options))
