package io.github.yusukensanta.parqueteer.core.models

import scala.collection.immutable.{SeqMap, VectorMap}

/**
 * The column names of a file's rows, in output order, with an index for constant-time lookup.
 *
 * Build it once per file and make every row from it: a row is then only an array of values, which costs less to
 * create than a ListMap or VectorMap at any width, and a lookup by name doesn't scan the columns.
 *
 * A name given twice (parquet allows it) is one column: it keeps its first position and takes its last value, as
 * adding the pairs to a map one by one does.
 */
final class RowColumns(private val names: Array[String]):

  // Name -> where its value is in a row's array.
  private val slots =
    val m = new java.util.HashMap[String, Integer](names.length * 2)
    names.indices.foreach(i => m.put(names(i), i))
    m

  // The slot of each distinct column, in output order.
  private val order: Array[Int] = names.distinct.map(slots.get(_).intValue)

  /** A row holding `values(i)` for the i-th name. It keeps the array, so the caller must not change it afterwards. */
  def row(values: Array[CellValue]): Map[String, CellValue] =
    require(values.length == names.length, s"${values.length} values for ${names.length} columns")
    new RowColumns.Row(this, values)

  /** `source` with exactly these columns, in this order: Null where it has none, other columns dropped. */
  def project(source: Map[String, CellValue]): Map[String, CellValue] =
    row(names.map(source.getOrElse(_, CellValue.Null)))

object RowColumns:

  /**
   * Makes rows from input that repeats its column names on every row (JSON, LTSV). Rows in succession with the same
   * names share one RowColumns. Not thread-safe.
   */
  final class Reusing:
    private var last = new RowColumns(Array.empty)

    def row(names: Array[String], values: Array[CellValue]): Map[String, CellValue] =
      if !names.sameElements(last.names) then last = new RowColumns(names)
      last.row(values)

  final private class Row(columns: RowColumns, values: Array[CellValue])
      extends SeqMap[String, CellValue]:

    def get(key: String): Option[CellValue] =
      val slot = columns.slots.get(key)
      if slot == null then None else Some(values(slot))

    def iterator: Iterator[(String, CellValue)] =
      columns.order.iterator.map(slot => columns.names(slot) -> values(slot))

    override def size: Int      = columns.order.length
    override def knownSize: Int = size

    // A changed row no longer has the shared columns.
    def removed(key: String): SeqMap[String, CellValue] = VectorMap.from(this).removed(key)

    def updated[V >: CellValue](key: String, value: V): SeqMap[String, V] =
      VectorMap.from[String, V](this).updated(key, value)
end RowColumns
