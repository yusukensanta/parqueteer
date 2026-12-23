package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.{Col, Filter, ValueCodecConfiguration}
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate}
import org.apache.parquet.filter2.predicate.Operators.{
  BinaryColumn,
  Column,
  DoubleColumn,
  FloatColumn,
  IntColumn,
  LongColumn,
  SupportsLtGt
}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, PrimitiveType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import java.math.{BigDecimal, BigInteger, RoundingMode}

/**
 * Builds predicates that compare a numeric column with an exact decimal literal. Parquet needs a predicate
 * typed as the column is stored, so the literal is converted to that type, and one the type cannot hold
 * (25.5 on an integer column, 1e30 on an INT32) becomes the equivalent comparison with a value it can.
 */
private[filters] trait NumericColumn:

  /** op is one of =, !=, >, >=, <, <=. Only != keeps nulls, as in Parquet's own notEq. */
  def compare(op: String, literal: BigDecimal): Filter

  /** Matches a value equal to any literal; one the column cannot hold is dropped. */
  def in(literals: List[BigDecimal]): Filter

  final def between(low: BigDecimal, high: BigDecimal): Filter =
    compare(">=", low) && compare("<=", high)

private[filters] object NumericColumn:

  // A literal is written out to the column's scale and length, which a crafted footer can set to
  // billions of digits. Real decimals stay far below this.
  private val MaxDecimalWidth = 1000

  /**
   * None for a column that does not hold numbers, or an error for a DECIMAL too wide to compare with. path is the
   * column's dotted path.
   */
  def of(path: String, column: PrimitiveType): Either[String, Option[NumericColumn]] =
    column.getLogicalTypeAnnotation match
      case d: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
          if d.getScale > MaxDecimalWidth || column.getTypeLength > MaxDecimalWidth =>
        Left(s"Filter parse error: DECIMAL column '$path' is too wide to filter on")
      case _ => Right(typed(path, column))

  private def typed(path: String, column: PrimitiveType): Option[NumericColumn] =
    val decimalScale = column.getLogicalTypeAnnotation match
      case d: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation => Some(d.getScale)
      case _                                                     => None
    val unsigned = column.getLogicalTypeAnnotation match
      case i: LogicalTypeAnnotation.IntLogicalTypeAnnotation => !i.isSigned
      case _                                                 => false
    val scale = decimalScale.getOrElse(0)

    column.getPrimitiveTypeName match
      case PrimitiveTypeName.INT32 =>
        val ops = new Ops[Integer, IntColumn](FilterApi.intColumn(path)):
          protected def anyOf(vs: Set[Integer]): Filter = Col(path).in(vs.map(_.intValue))
        Some(IntegralColumn(ops, _.intValue, scale, Some(IntRange.ofBits(32, unsigned))))
      case PrimitiveTypeName.INT64 =>
        val ops = new Ops[java.lang.Long, LongColumn](FilterApi.longColumn(path)):
          protected def anyOf(vs: Set[java.lang.Long]): Filter = Col(path).in(vs.map(_.longValue))
        Some(IntegralColumn(ops, _.longValue, scale, Some(IntRange.ofBits(64, unsigned))))
      case PrimitiveTypeName.FLOAT =>
        val ops = new Ops[java.lang.Float, FloatColumn](FilterApi.floatColumn(path)):
          protected def anyOf(vs: Set[java.lang.Float]): Filter = Col(path).in(vs.map(_.floatValue))
        Some(FloatingColumn(ops, _.floatValue, 0.0f, -0.0f, _.isInfinite))
      case PrimitiveTypeName.DOUBLE =>
        val ops = new Ops[java.lang.Double, DoubleColumn](FilterApi.doubleColumn(path)):
          protected def anyOf(vs: Set[java.lang.Double]): Filter =
            Col(path).in(vs.map(_.doubleValue))
        Some(FloatingColumn(ops, _.doubleValue, 0.0, -0.0, _.isInfinite))
      case PrimitiveTypeName.BINARY if decimalScale.isDefined =>
        Some(IntegralColumn(BinaryDecimalOps(path), signedBytes(_, 0), scale, None))
      case PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY if decimalScale.isDefined =>
        val length = column.getTypeLength
        val range  = IntRange.ofBits(length * 8, unsigned = false)
        Some(IntegralColumn(BinaryDecimalOps(path), signedBytes(_, length), scale, Some(range)))
      case _ => None
  end typed

  // Big-endian two's complement, sign-extended to at least minLength bytes.
  private def signedBytes(v: BigInteger, minLength: Int): Binary =
    val bytes = v.toByteArray
    val sign  = (if v.signum < 0 then -1 else 0).toByte
    Binary.fromConstantByteArray(Array.fill(minLength - bytes.length)(sign) ++ bytes)

  private case class IntRange(min: BigInteger, max: BigInteger):
    def contains(v: BigInteger): Boolean = v.compareTo(min) >= 0 && v.compareTo(max) <= 0

  private object IntRange:

    def ofBits(bits: Int, unsigned: Boolean): IntRange =
      val one = BigInteger.ONE
      if unsigned then IntRange(BigInteger.ZERO, one.shiftLeft(bits).subtract(one))
      else IntRange(one.shiftLeft(bits - 1).negate, one.shiftLeft(bits - 1).subtract(one))

  /** The six comparisons with a stored value, and the filters no row and every row (nulls included) match. */
  abstract private class Ops[T <: Comparable[T], C <: Column[T] & SupportsLtGt](
      protected val column: C
  ):

    /** Rows equal to any of vs, which is not empty. */
    protected def anyOf(vs: Set[T]): Filter

    protected def filter(predicate: => FilterPredicate): Filter = new Filter:
      def toPredicate(vcc: ValueCodecConfiguration): FilterPredicate = predicate

    private def noValue: T = null.asInstanceOf[T]

    protected def isNull: FilterPredicate  = FilterApi.eq(column, noValue)
    protected def notNull: FilterPredicate = FilterApi.notEq(column, noValue)

    def never: Filter  = filter(FilterApi.and(isNull, notNull))
    def always: Filter = filter(FilterApi.or(isNull, notNull))

    // Without the null test, NOT ( IN ) loses nulls: parquet-mr drops a row group whose dictionary is
    // all in the list, nulls or not.
    final def in(vs: Set[T]): Filter =
      if vs.isEmpty then never else filter(notNull) && anyOf(vs)

    def equal(v: T): Filter    = filter(FilterApi.eq(column, v))
    def notEqual(v: T): Filter = filter(FilterApi.notEq(column, v))

    def ordered(op: String, v: T): Filter = filter(op match
      case ">"  => FilterApi.gt(column, v)
      case ">=" => FilterApi.gtEq(column, v)
      case "<"  => FilterApi.lt(column, v)
      case _    => FilterApi.ltEq(column, v))
  end Ops

  // parquet4s cannot rewrite Parquet's own In predicate, so anyOf uses parquet4s's where it has one.
  //
  // A writer may pad a BINARY decimal, so equal numbers can differ in bytes, and Parquet's dictionary and
  // bloom filters test eq by bytes. Ordered comparisons use the column's numeric order instead. The null
  // tests keep NOT consistent with the other types: NOT ( = ) keeps nulls, NOT ( != ) drops them.
  private class BinaryDecimalOps(path: String)
      extends Ops[Binary, BinaryColumn](
        FilterApi.binaryColumn(path)
      ):

    // Halved at each step, so a long list does not nest deeply.
    protected def anyOf(vs: Set[Binary]): Filter =
      if vs.size == 1 then equal(vs.head)
      else
        val (a, b) = vs.splitAt(vs.size / 2)
        anyOf(a) || anyOf(b)

    override def equal(v: Binary): Filter = filter(
      FilterApi.and(notNull, FilterApi.and(FilterApi.gtEq(column, v), FilterApi.ltEq(column, v)))
    )

    override def notEqual(v: Binary): Filter = filter(
      FilterApi.or(isNull, FilterApi.or(FilterApi.lt(column, v), FilterApi.gt(column, v)))
    )

  // Integers, and decimals stored as an unscaled integer: value * 10^scale.
  private class IntegralColumn[T <: Comparable[T]](
      ops: Ops[T, ?],
      encode: BigInteger => T,
      scale: Int,
      range: Option[IntRange]
  ) extends NumericColumn:

    def compare(op: String, literal: BigDecimal): Filter =
      val scaled = literal.scaleByPowerOfTen(scale)
      val floor  = scaled.setScale(0, RoundingMode.FLOOR)
      val exact  = floor.compareTo(scaled) == 0
      val v      = floor.toBigInteger
      val above  = range.map(_.max).filter(v.compareTo(_) > 0)
      val below  = range.map(_.min).filter(v.compareTo(_) < 0)
      val holds  = exact && above.isEmpty && below.isEmpty
      op match
        case "="                 => if holds then ops.equal(encode(v)) else ops.never
        case "!="                => if holds then ops.notEqual(encode(v)) else ops.always
        case _ if above.nonEmpty =>
          ops.ordered(if op.startsWith(">") then ">" else "<=", encode(above.get))
        case _ if below.nonEmpty =>
          ops.ordered(if op.startsWith(">") then ">=" else "<", encode(below.get))
        case _ if exact => ops.ordered(op, encode(v))
        // The literal is strictly between v and v + 1.
        case _ => ops.ordered(if op.startsWith(">") then ">" else "<=", encode(v))

    def in(literals: List[BigDecimal]): Filter =
      ops.in(literals.flatMap { literal =>
        val scaled = literal.scaleByPowerOfTen(scale)
        val v      = scaled.setScale(0, RoundingMode.FLOOR)
        Option.when(v.compareTo(scaled) == 0 && range.forall(_.contains(v.toBigInteger)))(
          encode(v.toBigInteger)
        )
      }.toSet)
  end IntegralColumn

  // Compares with the nearest value of the column's type, so = 0.1 finds a stored 0.1f. A literal beyond
  // the type's range rounds to an infinity, which only an infinity in the column (or NaN, which Parquet
  // sorts above every number) is past. Parquet sorts -0.0 below 0.0, so a zero literal stands for both.
  private class FloatingColumn[T <: Comparable[T]](
      ops: Ops[T, ?],
      nearest: BigDecimal => T,
      zero: T,
      negativeZero: T,
      isInfinite: T => Boolean
  ) extends NumericColumn:

    def compare(op: String, literal: BigDecimal): Filter =
      val v        = nearest(literal)
      val overflow = isInfinite(v)
      op match
        case "=" if isZero(v)  => ops.equal(negativeZero) || ops.equal(zero)
        case "!=" if isZero(v) => ops.notEqual(negativeZero) && ops.notEqual(zero)
        case _ if isZero(v)    =>
          ops.ordered(op, if op == ">=" || op == "<" then negativeZero else zero)
        case "="           => if overflow then ops.never else ops.equal(v)
        case "!="          => if overflow then ops.always else ops.notEqual(v)
        case _ if overflow =>
          val past = if literal.signum > 0 then ">=" else ">"
          val rest = if literal.signum > 0 then "<" else "<="
          ops.ordered(if op.startsWith(">") then past else rest, v)
        case _ => ops.ordered(op, v)

    def in(literals: List[BigDecimal]): Filter =
      val (zeros, others) = literals.map(nearest).filterNot(isInfinite).partition(isZero)
      val rest            = ops.in(others.toSet)
      if zeros.isEmpty then rest else rest || compare("=", BigDecimal.ZERO)

    private def isZero(v: T): Boolean = v.compareTo(zero) == 0 || v.compareTo(negativeZero) == 0
  end FloatingColumn

end NumericColumn
