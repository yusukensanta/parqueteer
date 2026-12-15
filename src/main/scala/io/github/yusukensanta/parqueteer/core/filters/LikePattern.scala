package io.github.yusukensanta.parqueteer.core.filters

import org.apache.parquet.filter2.predicate.{Statistics, UserDefinedPredicate}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.PrimitiveComparator

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * A compiled SQL LIKE pattern: `%` matches any run of characters, `_` exactly one Unicode code point, and every
 * other character itself, case-sensitively. With an escape character, the escape followed by `%`, `_` or itself
 * stands for that character.
 *
 * @param program
 *   one entry per pattern element: a code point (>= 0), [[LikePattern.AnyRun]] or [[LikePattern.AnyOne]]
 */
final class LikePattern private (
    val source: String,
    val escape: Option[String],
    program: Array[Int]
) extends Serializable:

  /** The literal code points before the first wildcard. */
  val literalPrefix: String =
    val lits = program.takeWhile(_ >= 0)
    new String(lits, 0, lits.length)

  /** True when the pattern is its literal prefix followed by one or more `%` and nothing else. */
  val isPrefixThenAnyRun: Boolean =
    val rest = program.dropWhile(_ >= 0)
    rest.nonEmpty && rest.forall(_ == LikePattern.AnyRun)

  /**
   * Whether s matches the whole pattern. Greedy matching that, on a mismatch, retries only from the most recent `%`:
   * O(length of s × length of pattern) at worst, with no exponential backtracking.
   */
  def matches(s: String): Boolean =
    val text    = s.codePoints().toArray
    var t       = 0
    var p       = 0
    var starP   = -1
    var starT   = 0
    var decided = false
    while !decided && t < text.length do
      if p < program.length && (program(p) == LikePattern.AnyOne || program(p) == text(t)) then
        t += 1; p += 1
      else if p < program.length && program(p) == LikePattern.AnyRun then
        starP = p; starT = t; p += 1
      else if starP >= 0 then
        starT += 1; t = starT; p = starP + 1
      else decided = true
    if decided then false
    else
      while p < program.length && program(p) == LikePattern.AnyRun do p += 1
      p == program.length

  override def toString: String =
    escape.fold(s"\"$source\"")(e => s"\"$source\" escape \"$e\"")

end LikePattern

object LikePattern:

  private[filters] val AnyRun = -1
  private[filters] val AnyOne = -2

  /** Compiles pattern; the error message names the problem but not the column, which the caller adds. */
  def compile(pattern: String, escape: Option[String]): Either[String, LikePattern] =
    val escapeCp: Either[String, Option[Int]] = escape match
      case None                                                       => Right(None)
      case Some(e) if e.isEmpty || e.codePointCount(0, e.length) != 1 =>
        Left(s"ESCAPE takes exactly one character, got \"$e\"")
      case Some(e) if e == "%" || e == "_" =>
        Left(s"ESCAPE character cannot be the wildcard '$e'")
      case Some(e) => Right(Some(e.codePointAt(0)))
    escapeCp.flatMap { esc =>
      val cps = pattern.codePoints().toArray
      val out = Array.newBuilder[Int]
      var i   = 0
      var err = Option.empty[String]
      while err.isEmpty && i < cps.length do
        val cp = cps(i)
        if esc.contains(cp) then
          if i + 1 >= cps.length then
            err = Some(s"pattern ends with the escape character '${escape.get}'")
          else
            val next = cps(i + 1)
            if next == '%' || next == '_' || next == cp then
              out += next; i += 2
            else
              err = Some(
                s"escape character '${escape.get}' must be followed by %, _ or itself"
              )
        else
          out += (if cp == '%' then AnyRun else if cp == '_' then AnyOne else cp)
          i += 1
      err.toLeft {
        // Consecutive % are one %.
        val raw     = out.result()
        val program = raw.zipWithIndex.collect {
          case (op, j) if !(op == AnyRun && j > 0 && raw(j - 1) == AnyRun) => op
        }
        new LikePattern(pattern, escape, program)
      }
    }
  end compile

  /**
   * The least byte string greater, in unsigned lexicographic order, than every byte string that starts with prefix:
   * prefix with its trailing 0xFF bytes removed and its last byte incremented. None when there is no such bound
   * (prefix is empty or all 0xFF).
   */
  private[filters] def prefixUpperBound(prefix: Array[Byte]): Option[Array[Byte]] =
    val last = prefix.lastIndexWhere(_ != 0xff.toByte)
    if last < 0 then None
    else
      val bound = Arrays.copyOf(prefix, last + 1)
      bound(last) = (bound(last) + 1).toByte
      Some(bound)

end LikePattern

/**
 * parquet-mr record-level predicate for `col LIKE pattern` (negated = false) or `col NOT LIKE pattern` (negated =
 * true) on a BINARY column, decoding each value as UTF-8. NULL matches neither.
 *
 * Row-group and page pruning uses the pattern's literal prefix P, only when the statistics order values as unsigned
 * bytes (Parquet's order for BINARY strings). Every value matching the pattern starts with the UTF-8 bytes of P, and
 * the byte strings starting with P are exactly those in [P, prefixUpperBound(P)), so:
 *   - LIKE drops a group when max < P or min >= the upper bound: no value in [min, max] starts with P.
 *   - NOT LIKE (pattern P% only) drops a group when min and max both start with P: then every value between them
 *     does, so every value matches LIKE.
 * Statistics may be truncated, but a truncated min is still <= every value and a truncated max >= every value, which
 * is all both rules use. A prefix holding U+FFFD or an unpaired surrogate disables pruning: invalid UTF-8 decodes to
 * U+FFFD, so such a value can match without its bytes starting with P's bytes.
 */
final class LikePredicate(val pattern: LikePattern, val negated: Boolean)
    extends UserDefinedPredicate[Binary]
    with Serializable:

  private val prefix: Option[Array[Byte]] =
    val p          = pattern.literalPrefix
    val wellFormed =
      !p.contains('\uFFFD') && p.codePoints().noneMatch(cp => cp >= 0xd800 && cp <= 0xdfff)
    Option.when(wellFormed)(p.getBytes(StandardCharsets.UTF_8))

  private val upperBound: Option[Array[Byte]] = prefix.flatMap(LikePattern.prefixUpperBound)

  override def acceptsNullValue(): Boolean = false

  override def keep(value: Binary): Boolean =
    value != null && pattern.matches(value.toStringUsingUTF8) != negated

  override def canDrop(statistics: Statistics[Binary]): Boolean =
    if negated then everyValueMatches(statistics) else noValueMatches(statistics)

  // Under NOT ( ... ) parquet-mr keeps nulls (acceptsNullValue is false), and these statistics
  // do not say whether a group has any, so no group can be dropped.
  override def inverseCanDrop(statistics: Statistics[Binary]): Boolean = false

  private def unsignedOrder(s: Statistics[Binary]): Boolean =
    s.getComparator eq PrimitiveComparator.UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR

  private def startsWith(value: Array[Byte], p: Array[Byte]): Boolean =
    value.length >= p.length && Arrays.equals(value, 0, p.length, p, 0, p.length)

  private def noValueMatches(s: Statistics[Binary]): Boolean =
    prefix match
      case Some(p) if p.nonEmpty && unsignedOrder(s) =>
        val min = s.getMin.getBytes
        val max = s.getMax.getBytes
        Arrays.compareUnsigned(max, p) < 0 ||
        upperBound.exists(u => Arrays.compareUnsigned(min, u) >= 0)
      case _ => false

  private def everyValueMatches(s: Statistics[Binary]): Boolean =
    prefix match
      case Some(p) if pattern.isPrefixThenAnyRun && unsignedOrder(s) =>
        startsWith(s.getMin.getBytes, p) && startsWith(s.getMax.getBytes, p)
      case _ => false

  override def toString: String = (if negated then "notlike(" else "like(") + pattern + ")"

  override def equals(other: Any): Boolean = other match
    case o: LikePredicate => o.negated == negated && o.pattern.toString == pattern.toString
    case _                => false

  override def hashCode: Int = (negated, pattern.toString).hashCode
end LikePredicate
