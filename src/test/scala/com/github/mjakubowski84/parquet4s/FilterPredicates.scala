package com.github.mjakubowski84.parquet4s

import org.apache.parquet.filter2.predicate.FilterPredicate

/** Test-only access to the Parquet predicate a parquet4s [[Filter]] builds; toPredicate is package-private. */
object FilterPredicates:
  def of(filter: Filter): FilterPredicate = filter.toPredicate(ValueCodecConfiguration.Default)
