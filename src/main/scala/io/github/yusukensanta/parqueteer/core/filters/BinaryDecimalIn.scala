package io.github.yusukensanta.parqueteer.core.filters

import org.apache.parquet.filter2.predicate.{Statistics, UserDefinedPredicate}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import java.math.BigInteger
import java.util.TreeSet
import scala.jdk.CollectionConverters.*

/**
 * parquet-mr predicate for `col IN ( ... )` on a DECIMAL column stored as BINARY or FIXED_LEN_BYTE_ARRAY. Values are
 * compared as numbers, because a writer may pad them and equal numbers can then differ in bytes. NULL never matches.
 *
 * Combine it with a not-null test: under NOT ( ... ) nulls match, but [[inverseCanDrop]] sees only the minimum and
 * maximum, which say nothing about nulls.
 */
final private[filters] class BinaryDecimalIn(literals: Iterable[Binary])
    extends UserDefinedPredicate[Binary]
    with Serializable:

  import BinaryDecimalIn.*

  private val numbers: TreeSet[BigInteger] = new TreeSet(literals.map(number).toSeq.asJava)

  override def acceptsNullValue(): Boolean = false

  override def keep(value: Binary): Boolean = value != null && numbers.contains(number(value))

  /** No literal lies between the minimum and the maximum. */
  override def canDrop(statistics: Statistics[Binary]): Boolean =
    range(statistics).exists { (min, max) =>
      val next = numbers.ceiling(min)
      next == null || next.compareTo(max) > 0
    }

  /** Every value is the same number, and it is in the list. */
  override def inverseCanDrop(statistics: Statistics[Binary]): Boolean =
    range(statistics).exists((min, max) => min == max && numbers.contains(min))

  override def toString: String = numbers.asScala.mkString("in(", ", ", ")")

  override def equals(other: Any): Boolean = other match
    case o: BinaryDecimalIn => o.numbers == numbers
    case _                  => false

  override def hashCode: Int = numbers.hashCode
end BinaryDecimalIn

private[filters] object BinaryDecimalIn:

  // The order Parquet gives a DECIMAL column's bytes: big-endian two's complement numbers.
  private val numericOrder = Types
    .required(PrimitiveTypeName.BINARY)
    .as(LogicalTypeAnnotation.decimalType(0, 1))
    .named("decimal")
    .comparator[Binary]()

  // Copies the value, whose buffer parquet-mr may reuse. Parquet's numeric order reads no bytes as zero.
  private def number(value: Binary): BigInteger =
    val bytes = value.getBytesUnsafe
    if bytes.isEmpty then BigInteger.ZERO else new BigInteger(bytes)

  // None when the statistics are not in numeric order, so that they bound nothing.
  private def range(s: Statistics[Binary]): Option[(BigInteger, BigInteger)] =
    Option
      .when(s.getComparator eq numericOrder)((number(s.getMin), number(s.getMax)))
      .filter((min, max) => min.compareTo(max) <= 0)
end BinaryDecimalIn
