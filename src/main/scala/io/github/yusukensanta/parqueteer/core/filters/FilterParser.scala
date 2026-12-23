package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.{Col, ColumnPath, Filter, ValueCodecConfiguration}
import io.github.yusukensanta.parqueteer.core.models.{CellValue, ParqueteerError}
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import java.nio.charset.StandardCharsets
import java.time.{DateTimeException, Instant, LocalDate, LocalDateTime, OffsetDateTime, ZoneOffset}
import scala.jdk.CollectionConverters.*
import scala.util.Try
import java.util.Locale

type FilterValue          = Long | Double | String | Boolean
private type NumericValue = Long | Double

object FilterParser:

  /**
   * Deepest parenthesis nesting a filter may use. The parser is recursive descent, so without a
   * bound a crafted expression like "((((...))))" exhausts the thread stack; 64 is far beyond any
   * hand-written filter and keeps the recursion a few hundred frames deep.
   */
  val MaxNestingDepth: Int = 64

  private[filters] val logger =
    org.slf4j.LoggerFactory.getLogger(getClass)

  // Per-(col, op) dedup set: emit each DECIMAL-column advisory at most once per JVM.
  private[filters] val warnedDecimalFilters =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  def parse(
      filterExpr: String
  ): Either[ParqueteerError.FilterParseError, Filter] =
    new FilterParserImpl(None).parse(filterExpr) match
      case Right(f)  => Right(f)
      case Left(msg) => Left(ParqueteerError.FilterParseError(filterExpr, msg))

  def parseWithSchema(
      filterExpr: String,
      schema: MessageType
  ): Either[ParqueteerError.FilterParseError, Filter] =
    new FilterParserImpl(Some(schema)).parse(filterExpr) match
      case Right(f)  => Right(f)
      case Left(msg) => Left(ParqueteerError.FilterParseError(filterExpr, msg))

  /** As parseWithSchema, with the top-level columns the filter reads. */
  def parseWithColumns(
      filterExpr: String,
      schema: MessageType
  ): Either[ParqueteerError.FilterParseError, (Filter, Set[String])] =
    val parser = new FilterParserImpl(Some(schema))
    parser
      .parse(filterExpr)
      .map(_ -> parser.topLevelColumns)
      .left
      .map(ParqueteerError.FilterParseError(filterExpr, _))

end FilterParser

private class FilterParserImpl(schema: Option[MessageType]):

  // ── Tokens ────────────────────────────────────────────────────────────────

  private enum Token:
    case Kw(name: String)
    case Id(name: String)
    case Str(value: String)
    case Lng(value: scala.Long)
    case Dbl(value: scala.Double)
    case Op(sym: String)
    case LParen, RParen, Comma, Dot, Eof

  private val keywords =
    Set("AND", "OR", "NOT", "BETWEEN", "IN", "IS", "NULL", "TRUE", "FALSE")

  // How an error message names a token: as the user wrote it, never the enum's toString.
  // A string literal is shown in double quotes, sanitized because it may hold control
  // characters; the end of input is not a token the user wrote, so it is not quoted.
  private def describe(t: Token): String = t match
    case Token.Kw(name)   => s"'$name'"
    case Token.Id(name)   => s"'${CellValue.sanitizeInline(name)}'"
    case Token.Str(value) => s"\"${CellValue.sanitizeInline(value)}\""
    case Token.Lng(value) => s"'$value'"
    case Token.Dbl(value) => s"'$value'"
    case Token.Op(sym)    => s"'$sym'"
    case Token.LParen     => "'('"
    case Token.RParen     => "')'"
    case Token.Comma      => "','"
    case Token.Dot        => "'.'"
    case Token.Eof        => "end of input"

  private def tokenize(input: String): Either[String, Vector[Token]] = Try {
    val buf = scala.collection.mutable.ListBuffer.empty[Token]
    var i   = 0
    val n   = input.length

    def skipWS(): Unit = while i < n && input(i).isWhitespace do i += 1

    skipWS()
    while i < n do
      input(i) match
        case '(' => buf += Token.LParen; i += 1
        case ')' => buf += Token.RParen; i += 1
        case ',' => buf += Token.Comma; i += 1
        case '.' => buf += Token.Dot; i += 1
        case '"' =>
          val start = i
          i += 1
          val sb = new StringBuilder
          while i < n && input(i) != '"' do
            if input(i) == '\\' && i + 1 < n then
              input(i + 1) match
                case '"'  => sb.append('"'); i += 2
                case '\\' => sb.append('\\'); i += 2
                case 't'  => sb.append('\t'); i += 2
                case 'n'  => sb.append('\n'); i += 2
                case 'r'  => sb.append('\r'); i += 2
                case c    =>
                  throw new IllegalArgumentException(
                    s"Unknown escape '\\$c' at position $i in filter string — supported: \\\", \\\\, \\t, \\n, \\r"
                  )
            else
              sb.append(input(i)); i += 1
          if i >= n then
            throw new IllegalArgumentException(
              s"Unterminated string literal starting at position $start in filter expression"
            )
          i += 1
          buf += Token.Str(sb.toString)
        case '!' if i + 1 < n && input(i + 1) == '=' =>
          buf += Token.Op("!="); i += 2
        case '>' if i + 1 < n && input(i + 1) == '=' =>
          buf += Token.Op(">="); i += 2
        case '<' if i + 1 < n && input(i + 1) == '=' =>
          buf += Token.Op("<="); i += 2
        case '>'                         => buf += Token.Op(">"); i += 1
        case '<'                         => buf += Token.Op("<"); i += 1
        case '='                         => buf += Token.Op("="); i += 1
        case c if c.isLetter || c == '_' =>
          val start = i
          while i < n && (input(i).isLetterOrDigit || input(i) == '_') do i += 1
          val word = input.substring(start, i)
          if keywords.contains(word.toUpperCase(Locale.ROOT)) then
            buf += Token.Kw(word.toUpperCase(Locale.ROOT))
          else buf += Token.Id(word)
        case c
            if c.isDigit || (c == '-' && i + 1 < n && input(i + 1).isDigit &&
              buf.lastOption.forall {
                case _: Token.Op | _: Token.Kw | Token.LParen | Token.Comma =>
                  true
                case _ => false
              }) =>
          val start = i
          if c == '-' then i += 1
          while i < n && input(i).isDigit do i += 1
          if i < n && input(i) == '.' && i + 1 < n && input(i + 1).isDigit then
            i += 1
            while i < n && input(i).isDigit do i += 1
            if i < n && (input(i) == 'e' || input(i) == 'E') then
              i += 1
              if i < n && (input(i) == '+' || input(i) == '-') then i += 1
              while i < n && input(i).isDigit do i += 1
            buf += Token.Dbl(input.substring(start, i).toDouble)
          else
            val raw = input.substring(start, i)
            val l   =
              try raw.toLong
              catch
                case _: NumberFormatException =>
                  throw new IllegalArgumentException(
                    s"numeric literal '$raw' is out of Long range; add a decimal point to use Double (e.g. ${raw}.0)"
                  )
            buf += Token.Lng(l)
        case c =>
          throw new IllegalArgumentException(
            s"unexpected character '${c}' at position $i — use AND/OR (not &/|), or check for smart quotes"
          )
      end match
      skipWS()
    end while
    buf += Token.Eof
    buf.toVector
  }.toEither.left.map(_.getMessage)

  // ── Parser state ──────────────────────────────────────────────────────────

  private var tokens: Vector[Token] = Vector.empty
  private var pos: Int              = 0
  private var depth: Int            = 0

  private def peek: Token = if pos < tokens.length then tokens(pos) else Token.Eof

  private def advance(): Token =
    val t = peek; pos += 1; t

  // ── Entry point ───────────────────────────────────────────────────────────

  def parse(input: String): Either[String, Filter] =
    if input.trim.isEmpty then Left("Filter parse error: empty input")
    else
      tokenize(input) match
        case Left(err)   => Left(s"Filter parse error: $err")
        case Right(toks) =>
          tokens = toks; pos = 0; depth = 0
          parseExpression().flatMap { f =>
            if peek == Token.Eof then Right(f)
            else Left(s"Filter parse error: unexpected token after expression")
          }

  // ── Grammar ───────────────────────────────────────────────────────────────

  private def parseExpression(): Either[String, Filter] = parseOr()

  private def parseOr(): Either[String, Filter] =
    var result = parseAnd()
    while peek == Token.Kw("OR") && result.isRight do
      advance()
      result = for
        l <- result
        r <- parseAnd()
      yield l || r
    result

  private def parseAnd(): Either[String, Filter] =
    var result = parseNot()
    while peek == Token.Kw("AND") && result.isRight do
      advance()
      result = for
        l <- result
        r <- parseNot()
      yield l && r
    result

  private def parseNot(): Either[String, Filter] =
    if peek == Token.Kw("NOT") then
      advance(); parsePrimary().map(!_)
    else parsePrimary()

  private def parsePrimary(): Either[String, Filter] =
    peek match
      // Each '(' is the only place the grammar recurses, so bounding it here
      // bounds the whole parser's stack use.
      case Token.LParen if depth >= FilterParser.MaxNestingDepth =>
        Left(
          s"Filter parse error: parentheses nested more than ${FilterParser.MaxNestingDepth} levels deep"
        )
      case Token.LParen =>
        advance()
        depth += 1
        val inner = parseExpression()
        depth -= 1
        inner.flatMap { f =>
          if peek == Token.RParen then
            advance(); Right(f)
          else Left("Filter parse error: missing closing ')'")
        }
      case Token.Id(_) => parseAtom()
      case other       => Left(s"Filter parse error: unexpected ${describe(other)}")

  private def parseAtom(): Either[String, Filter] =
    parseColumnName().flatMap(requireColumn).flatMap { col =>
      peek match
        case Token.Kw("BETWEEN")                       => parseBetween(col)
        case Token.Kw("IN")                            => parseIn(col)
        case Token.Kw("IS")                            => parseIsNull(col)
        case Token.Id(w) if w.equalsIgnoreCase("LIKE") =>
          advance()
          parseLike(col, negated = false)
        case Token.Kw("NOT") =>
          advance()
          peek match
            case Token.Id(w) if w.equalsIgnoreCase("LIKE") =>
              advance()
              parseLike(col, negated = true)
            case other =>
              Left(s"Filter parse error: expected LIKE after '$col NOT', got ${describe(other)}")
        case Token.Op(op) =>
          advance()
          parseValue().flatMap(v => buildComparison(col, op, v))
        case other =>
          Left(
            s"Filter parse error: expected operator after column '$col', got ${describe(other)}"
          )
    }

  // Every operator resolves its column here, once. parquet-mr reads a column the file does
  // not have as all-null, so without this check a misspelt column would silently match no
  // row ("agee > 5") or every row ("agee != 5"). Without a schema nothing is checked.
  private def requireColumn(col: String): Either[String, String] =
    schema match
      case Some(s) if resolveField(s, col).isEmpty =>
        Left(s"Filter parse error: column '$col' not found in schema")
      case _ =>
        columns += col
        Right(col)

  private val columns = scala.collection.mutable.Set.empty[String]

  /** The top-level columns named so far; for a struct leaf (addr.city), the struct. */
  def topLevelColumns: Set[String] = columns.map(_.takeWhile(_ != '.')).toSet

  private def parseColumnName(): Either[String, String] =
    peek match
      case Token.Id(name) =>
        advance()
        val buf                 = scala.collection.mutable.ListBuffer(name)
        var err: Option[String] = None
        while peek == Token.Dot && err.isEmpty do
          advance()
          peek match
            case Token.Id(n) => advance(); buf += n
            case other       =>
              err = Some(
                s"Filter parse error: expected identifier after '.', got ${describe(other)}"
              )
        err.toLeft(buf.mkString("."))
      case other =>
        Left(s"Filter parse error: expected column name, got ${describe(other)}")

  private def parseValue(): Either[String, FilterValue] =
    peek match
      case Token.Str(s)      => advance(); Right(s)
      case Token.Kw("TRUE")  => advance(); Right(true)
      case Token.Kw("FALSE") => advance(); Right(false)
      case Token.Lng(l)      => advance(); Right(l)
      case Token.Dbl(d)      => advance(); Right(d)
      case other             => Left(s"Filter parse error: expected value, got ${describe(other)}")

  private def parseBetweenBound(): Either[String, NumericValue | String] =
    peek match
      case Token.Lng(l) => advance(); Right(l)
      case Token.Dbl(d) => advance(); Right(d)
      case Token.Str(s) => advance(); Right(s)
      case other        =>
        Left(s"Filter parse error: expected numeric or string value, got ${describe(other)}")

  private def parseBetween(col: String): Either[String, Filter] =
    advance() // consume BETWEEN
    for
      low <- parseBetweenBound()
      _   <-
        if peek == Token.Kw("AND") then Right(advance())
        else Left(s"Filter parse error: expected AND in BETWEEN, got ${describe(peek)}")
      high <- parseBetweenBound()
      f    <- (low, high) match
        case (l: String, h: String)             => buildOrderedBetween(col, l, h)
        case (l: NumericValue, h: NumericValue) => buildBetween(col, l, h)
        case _                                  =>
          Left(
            s"Filter parse error: BETWEEN bounds on column '$col' must both be numbers or both be strings"
          )
    yield f

  private def parseIn(col: String): Either[String, Filter] =
    advance() // consume IN
    if peek != Token.LParen then
      Left(s"Filter parse error: expected '(' after IN, got ${describe(peek)}")
    else
      advance()
      val vals                = scala.collection.mutable.ListBuffer.empty[FilterValue]
      var err: Option[String] = None
      parseValue() match
        case Left(e)  => err = Some(e)
        case Right(v) => vals += v
      while err.isEmpty && peek == Token.Comma do
        advance()
        parseValue() match
          case Left(e)  => err = Some(e)
          case Right(v) => vals += v
      err match
        case Some(e) => Left(e)
        case None    =>
          if peek != Token.RParen then
            Left(
              s"Filter parse error: expected ')' after IN list, got ${describe(peek)}"
            )
          else
            advance(); buildIn(col, vals.toList)

  private def parseIsNull(col: String): Either[String, Filter] =
    advance() // consume IS
    val hasNot = peek == Token.Kw("NOT")
    val isNull = if hasNot then
      advance(); false
    else true
    if peek == Token.Kw("NULL") then
      advance()
      // When schema is available, reject a group column at parse time rather than
      // defaulting to BINARY and throwing a cryptic Parquet type-mismatch error at read
      // time. parseAtom has already rejected a column the schema does not have.
      schema.flatMap(resolveField(_, col)) match
        case Some(f) if !f.isPrimitive =>
          // A group has no column chunk of its own, so no Parquet predicate can test it.
          // Its leaves can be tested: a leaf under a null optional group reads as null.
          // The leaf name comes from the file's footer, so it is sanitized for the terminal.
          val hint = firstStructLeaf(f)
            .map(CellValue.sanitizeInline)
            .fold("")(leaf => s"; test one of its leaf fields instead, e.g. '$col.$leaf IS NULL'")
          Left(s"Filter parse error: IS NULL on group column '$col' is not supported$hint")
        case _ => Right(buildIsNullFilter(col, isNull))
    else
      val after = if hasNot then "IS NOT" else "IS"
      Left(s"Filter parse error: expected NULL after $after, got ${describe(peek)}")
  end parseIsNull

  // LIKE and ESCAPE are matched as identifiers, not reserved keywords, so a column named
  // "like" or "escape" stays usable; they only have this meaning right after a column
  // (LIKE) or a LIKE pattern (ESCAPE).
  private def parseLike(col: String, negated: Boolean): Either[String, Filter] =
    val op = if negated then "NOT LIKE" else "LIKE"
    peek match
      case Token.Str(pattern) =>
        advance()
        val escape: Either[String, Option[String]] = peek match
          case Token.Id(w) if w.equalsIgnoreCase("ESCAPE") =>
            advance()
            peek match
              case Token.Str(e) => advance(); Right(Some(e))
              case other        =>
                Left(
                  s"Filter parse error: ESCAPE in $op on column '$col' takes a double-quoted character, got ${describe(other)}"
                )
          case _ => Right(None)
        for
          e <- escape
          p <- LikePattern
            .compile(pattern, e)
            .left
            .map(msg => s"Filter parse error: $op on column '$col': $msg")
          _ <- checkLikeColumn(col, op)
        yield buildLikeFilter(col, p, negated)
      case other =>
        Left(
          s"Filter parse error: $op on column '$col' takes a double-quoted string pattern, got ${describe(other)}"
        )
  end parseLike

  // LIKE needs a string column: BINARY that is unannotated or annotated STRING, ENUM or JSON.
  // Without a schema the column is assumed to be one; parseAtom has already rejected a
  // column the schema does not have.
  private def checkLikeColumn(col: String, op: String): Either[String, Unit] =
    schema.flatMap(resolveField(_, col)) match
      case None                      => Right(())
      case Some(f) if !f.isPrimitive =>
        Left(s"Filter parse error: $op on group column '$col' is not supported")
      case Some(f) =>
        val p        = f.asPrimitiveType()
        val ann      = Option(p.getLogicalTypeAnnotation)
        val isString = p.getPrimitiveTypeName == PrimitiveTypeName.BINARY && ann.forall {
          case _: LogicalTypeAnnotation.StringLogicalTypeAnnotation => true
          case _: LogicalTypeAnnotation.EnumLogicalTypeAnnotation   => true
          case _: LogicalTypeAnnotation.JsonLogicalTypeAnnotation   => true
          case _                                                    => false
        }
        if isString then Right(())
        else
          val kind = ann.fold(p.getPrimitiveTypeName.toString)(a =>
            s"${p.getPrimitiveTypeName} ${CellValue.sanitizeInline(a.toString)}"
          )
          Left(s"Filter parse error: $op requires a string column; '$col' is $kind")
  end checkLikeColumn

  // The non-null test is part of the predicate so that NOT ( ... LIKE ... ) inverts it into
  // "IS NULL OR NOT LIKE", as NOT does for other comparisons, consistently at the record,
  // statistics and dictionary levels.
  private def buildLikeFilter(col: String, pattern: LikePattern, negated: Boolean): Filter =
    new Filter:
      def toPredicate(vcc: ValueCodecConfiguration): FilterPredicate =
        val c = FilterApi.binaryColumn(col)
        FilterApi.and(
          FilterApi.notEq(c, null.asInstanceOf[Binary]),
          FilterApi.userDefined(c, new LikePredicate(pattern, negated))
        )

  // ── Filter construction ───────────────────────────────────────────────────

  private def buildComparison(
      col: String,
      op: String,
      v: FilterValue
  ): Either[String, Filter] =
    val c = Col(col)

    // Equality / inequality work for all value types — strings, numbers, bools. A string
    // on a DATE or TIMESTAMP column converts like an ordered literal (see orderedLiteral).
    def equality(eq: Boolean): Either[String, Filter] = v match
      case s: String if temporalColumn(col) =>
        orderedLiteral(col, if eq then "=" else "!=", s).map(equalityFilter(col, eq, _))
      case s: String => Right(if eq then c === s else c !== s)
      case l: Long   =>
        warnIfDecimalColumn(col, if eq then "=" else "!=", l)
        Right(if eq then c === l else c !== l)
      case d: Double  => Right(if eq then c === d else c !== d)
      case b: Boolean => Right(if eq then c === b else c !== b)

    // Ordered comparisons take numbers, or strings, which compare by the column's type
    // (see orderedLiteral); a boolean produces an error naming the operator and value type.
    def numericOnly(
        opName: String,
        onLong: Long => Filter,
        onDouble: Double => Filter
    ): Either[String, Filter] = v match
      case l: Long =>
        warnIfDecimalColumn(col, opName, l)
        Right(onLong(l))
      case d: Double => Right(onDouble(d))
      case s: String => orderedLiteral(col, opName, s).map(orderedFilter(c, opName, _))
      case _         =>
        Left(
          s"Operator '$opName' requires a numeric value, got: ${v.getClass.getSimpleName} '$v'"
        )

    op match
      case "="  => equality(eq = true)
      case "!=" => equality(eq = false)
      case ">"  => numericOnly(">", c > _, c > _)
      case ">=" => numericOnly(">=", c >= _, c >= _)
      case "<"  => numericOnly("<", c < _, c < _)
      case "<=" => numericOnly("<=", c <= _, c <= _)
      case _    => Left(s"Unknown operator: $op")

  end buildComparison

  private def buildBetween(
      col: String,
      low: NumericValue,
      high: NumericValue
  ): Either[String, Filter] =
    val c = Col(col)
    (low, high) match
      case (l: Long, h: Long) if l > h =>
        Left(
          s"Filter parse error: BETWEEN range is empty ($l > $h). Write 'col BETWEEN $h AND $l' for the [$h, $l] range."
        )
      case (l: Double, h: Double) if l > h =>
        Left(
          s"Filter parse error: BETWEEN range is empty ($l > $h)."
        )
      case (l: Long, h: Double) if BigDecimal(l) > BigDecimal(h) =>
        Left(
          s"Filter parse error: BETWEEN range is empty ($l > $h)."
        )
      case (l: Double, h: Long) if BigDecimal(l) > BigDecimal(h) =>
        Left(
          s"Filter parse error: BETWEEN range is empty ($l > $h)."
        )
      case (l: Long, h: Long)     => Right((c >= l) && (c <= h))
      case (l: Double, h: Double) => Right((c >= l) && (c <= h))
      case (l: Long, h: Double)   =>
        // Use BigDecimal comparison: l.toDouble.toLong != l has a false negative for
        // Long.MaxValue because JVM d2l clamps the out-of-range double back to Long.MaxValue.
        if BigDecimal(l) != BigDecimal(l.toDouble) then
          Left(
            s"Filter parse error: integer bound $l cannot be represented exactly as a Double — use consistent literal types (e.g. ${l.toDouble} AND $h)"
          )
        else Right((c >= l.toDouble) && (c <= h))
      case (l: Double, h: Long) =>
        if BigDecimal(h) != BigDecimal(h.toDouble) then
          Left(
            s"Filter parse error: integer bound $h cannot be represented exactly as a Double — use consistent literal types (e.g. $l AND ${h.toDouble})"
          )
        else Right((c >= l) && (c <= h.toDouble))
    end match

  end buildBetween

  // ── Ordered comparisons with string literals ───────────────────────────────

  // A string literal converted to the value an ordered comparison on this column compares.
  private enum OrderedLiteral:
    // Compared as Parquet orders BINARY values: unsigned bytes of the UTF-8 encoding.
    case Text(s: String)
    // DATE: days since the epoch.
    case Day(epochDay: Int)
    // INT64 TIMESTAMP in the column's unit, rounded down. exact is false when the literal
    // has precision finer than the unit, so the true value lies strictly between floor and floor + 1.
    case Time(floor: Long, exact: Boolean)

  private val TemporalFormats =
    "ISO-8601, e.g. 2026-01-31, 2026-01-31T12:00:00 or 2026-01-31T12:00:00Z"

  // Decides from the schema how a string literal compares against col. Without a schema
  // the literal compares as a string.
  private def orderedLiteral(
      col: String,
      opName: String,
      s: String
  ): Either[String, OrderedLiteral] =
    val field = schema.flatMap(resolveField(_, col)).filter(_.isPrimitive).map(_.asPrimitiveType())
    field match
      case None    => Right(OrderedLiteral.Text(s))
      case Some(p) =>
        Option(p.getLogicalTypeAnnotation) match
          case Some(_: LogicalTypeAnnotation.DateLogicalTypeAnnotation) =>
            parseDate(col, s)
          case Some(ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)
              if p.getPrimitiveTypeName == PrimitiveTypeName.INT64 =>
            parseTimestamp(col, s, ts)
          case Some(_: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) =>
            Left(
              s"Filter parse error: operator '$opName' on DECIMAL column '$col' does not support a string value \"$s\"; use a number"
            )
          case _ =>
            p.getPrimitiveTypeName match
              case PrimitiveTypeName.BINARY | PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY =>
                Right(OrderedLiteral.Text(s))
              case PrimitiveTypeName.INT96 =>
                Left(
                  s"Filter parse error: operator '$opName' is not supported on INT96 timestamp column '$col': its encoding does not sort by time"
                )
              case other =>
                Left(
                  s"Filter parse error: operator '$opName' on column '$col' ($other) requires a numeric value, got String \"$s\""
                )
    end match
  end orderedLiteral

  private def parseDate(col: String, s: String): Either[String, OrderedLiteral] =
    Try(LocalDate.parse(s).toEpochDay).toOption.filter(_.isValidInt) match
      case Some(day) => Right(OrderedLiteral.Day(day.toInt))
      case None      =>
        Left(
          s"Filter parse error: cannot read \"$s\" as a date for DATE column '$col'; expected ISO-8601 yyyy-MM-dd, e.g. 2026-01-31"
        )

  // An offset makes the literal an instant; without one it is a wall-clock time, and a bare
  // date is midnight. A UTC-adjusted column reads a wall-clock literal as UTC; a local
  // (not UTC-adjusted) column stores wall-clock time, so an offset there is ambiguous.
  private def parseTimestamp(
      col: String,
      s: String,
      ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
  ): Either[String, OrderedLiteral] =
    val parsed: Option[Either[Instant, LocalDateTime]] =
      Try(Left(OffsetDateTime.parse(s).toInstant))
        .orElse(Try(Right(LocalDateTime.parse(s))))
        .orElse(Try(Right(LocalDate.parse(s).atStartOfDay)))
        .toOption
    val instant: Either[String, Instant] = parsed match
      case None =>
        Left(
          s"Filter parse error: cannot read \"$s\" as a timestamp for TIMESTAMP column '$col'; expected $TemporalFormats"
        )
      case Some(Left(_)) if !ts.isAdjustedToUTC =>
        Left(
          s"Filter parse error: TIMESTAMP column '$col' stores local time without a time zone; write \"$s\" without an offset"
        )
      case Some(Left(i))    => Right(i)
      case Some(Right(ldt)) => Right(ldt.toInstant(ZoneOffset.UTC))
    instant.flatMap { i =>
      val (perSecond, nanosPerUnit) = ts.getUnit match
        case LogicalTypeAnnotation.TimeUnit.MILLIS => (1000L, 1000000L)
        case LogicalTypeAnnotation.TimeUnit.MICROS => (1000000L, 1000L)
        case LogicalTypeAnnotation.TimeUnit.NANOS  => (1000000000L, 1L)
      try
        val floor =
          Math.addExact(Math.multiplyExact(i.getEpochSecond, perSecond), i.getNano / nanosPerUnit)
        Right(OrderedLiteral.Time(floor, i.getNano % nanosPerUnit == 0))
      catch
        case _: ArithmeticException | _: DateTimeException =>
          Left(
            s"Filter parse error: \"$s\" is out of range for TIMESTAMP(${ts.getUnit}) column '$col'"
          )
    }
  end parseTimestamp

  private def orderedFilter(c: ColumnPath, opName: String, lit: OrderedLiteral): Filter =
    lit match
      case OrderedLiteral.Text(s) =>
        opName match
          case ">"  => c > s
          case ">=" => c >= s
          case "<"  => c < s
          case _    => c <= s
      case OrderedLiteral.Day(d) =>
        opName match
          case ">"  => c > d
          case ">=" => c >= d
          case "<"  => c < d
          case _    => c <= d
      case OrderedLiteral.Time(v, exact) =>
        // With a literal L strictly between v and v + 1: x >= L and x > L both mean x > v,
        // x <= L and x < L both mean x <= v.
        val effective =
          if exact then opName else if opName.startsWith(">") then ">" else "<="
        effective match
          case ">"  => c > v
          case ">=" => c >= v
          case "<"  => c < v
          case _    => c <= v

  // True when col is a DATE or INT64 TIMESTAMP column, whose string literals orderedLiteral
  // converts to the stored value; other columns keep comparing a string as BINARY.
  private def temporalColumn(col: String): Boolean =
    schema
      .flatMap(resolveField(_, col))
      .filter(_.isPrimitive)
      .map(_.asPrimitiveType())
      .exists { p =>
        p.getLogicalTypeAnnotation match
          case _: LogicalTypeAnnotation.DateLogicalTypeAnnotation      => true
          case _: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation =>
            p.getPrimitiveTypeName == PrimitiveTypeName.INT64
          case _ => false
      }

  private def equalityFilter(col: String, eq: Boolean, lit: OrderedLiteral): Filter =
    val c = Col(col)
    lit match
      case OrderedLiteral.Text(s)       => if eq then c === s else c !== s
      case OrderedLiteral.Day(d)        => if eq then c === d else c !== d
      case OrderedLiteral.Time(v, true) => if eq then c === v else c !== v
      // No stored value equals a literal finer than the column's unit.
      case OrderedLiteral.Time(_, false) => if eq then neverMatches(col) else alwaysMatches(col)

  // Typed predicates true for no row and for every row (nulls included, as notEq keeps them).
  private def neverMatches(col: String): Filter =
    buildIsNullFilter(col, isNull = true) && buildIsNullFilter(col, isNull = false)

  private def alwaysMatches(col: String): Filter =
    buildIsNullFilter(col, isNull = true) || buildIsNullFilter(col, isNull = false)

  private def compareLiterals(a: OrderedLiteral, b: OrderedLiteral): Int =
    (a, b) match
      case (OrderedLiteral.Text(x), OrderedLiteral.Text(y)) =>
        java.util.Arrays.compareUnsigned(
          x.getBytes(StandardCharsets.UTF_8),
          y.getBytes(StandardCharsets.UTF_8)
        )
      case (OrderedLiteral.Day(x), OrderedLiteral.Day(y))           => x.compare(y)
      case (OrderedLiteral.Time(x, ex), OrderedLiteral.Time(y, ey)) =>
        val byFloor = x.compare(y)
        if byFloor != 0 then byFloor else (if ex then 0 else 1).compare(if ey then 0 else 1)
      case _ => 0 // both bounds of one column always convert to the same case

  private def buildOrderedBetween(
      col: String,
      low: String,
      high: String
  ): Either[String, Filter] =
    for
      l <- orderedLiteral(col, "BETWEEN", low)
      h <- orderedLiteral(col, "BETWEEN", high)
      f <-
        if compareLiterals(l, h) > 0 then
          Left(
            s"Filter parse error: BETWEEN range is empty (\"$low\" > \"$high\"). Write 'col BETWEEN \"$high\" AND \"$low\"' for that range."
          )
        else
          val c = Col(col)
          Right(orderedFilter(c, ">=", l) && orderedFilter(c, "<=", h))
    yield f

  private def buildIn(
      col: String,
      values: List[FilterValue]
  ): Either[String, Filter] =
    val c        = Col(col)
    val strings  = values.collect { case s: String => s }
    val longs    = values.collect { case l: Long => l }
    val doubles  = values.collect { case d: Double => d }
    val booleans = values.collect { case b: Boolean => b }

    if strings.length == values.length && strings.nonEmpty && temporalColumn(col) then
      buildTemporalIn(col, strings)
    else if strings.length == values.length then Right(c.in(strings))
    else if longs.length == values.length then
      warnIfDecimalColumnForIn(col)
      Right(c.in(longs))
    else if doubles.length == values.length then Right(c.in(doubles))
    else if booleans.length == values.length then
      Right(booleans.distinct.map(b => c === b).reduce(_ || _))
    else if longs.length + doubles.length == values.length then
      val imprecise = longs.filter(l => BigDecimal(l) != BigDecimal(l.toDouble))
      if imprecise.nonEmpty then
        Left(
          s"Filter parse error: IN list value(s) ${imprecise.mkString(", ")} cannot be represented exactly as Double — use consistent literal types"
        )
      else
        val asDoubles = values.collect {
          case l: Long   => l.toDouble
          case d: Double => d
        }
        Right(c.in(asDoubles))
    else
      Left(
        "IN list must contain values of the same type (all strings, all numbers, or all booleans)"
      )

  end buildIn

  // IN on a DATE or TIMESTAMP column: each literal converts as in an ordered comparison.
  // A timestamp literal finer than the column's unit can match no value and is dropped.
  private def buildTemporalIn(col: String, strings: List[String]): Either[String, Filter] =
    val c = Col(col)
    strings
      .foldLeft[Either[String, List[OrderedLiteral]]](Right(Nil)) { (acc, s) =>
        acc.flatMap(ls => orderedLiteral(col, "IN", s).map(_ :: ls))
      }
      .map { lits =>
        val days  = lits.collect { case OrderedLiteral.Day(d) => d }
        val times = lits.collect { case OrderedLiteral.Time(v, true) => v }
        if days.nonEmpty then c.in(days)
        else if times.nonEmpty then c.in(times)
        else neverMatches(col)
      }

  private def buildIsNullFilter(col: String, isNull: Boolean): Filter =
    new Filter:

      def toPredicate(vcc: ValueCodecConfiguration): FilterPredicate =
        // Build a typed null-comparison predicate. The column factory and the
        // boxed null literal must match the physical Parquet type, so we
        // resolve the type from the schema (defaulting to BINARY) and dispatch.
        def nullEq[C <: org.apache.parquet.filter2.predicate.Operators.Column[
          T
        ] & org.apache.parquet.filter2.predicate.Operators.SupportsEqNotEq, T <: Comparable[
          T
        ]](colRef: C, nullLit: T): FilterPredicate =
          if isNull then FilterApi.eq(colRef, nullLit)
          else FilterApi.notEq(colRef, nullLit)

        schema
          .flatMap(s => resolveColumnType(s, col))
          .getOrElse(PrimitiveTypeName.BINARY) match
          case PrimitiveTypeName.INT32 =>
            nullEq(
              FilterApi.intColumn(col),
              null.asInstanceOf[java.lang.Integer]
            )
          case PrimitiveTypeName.INT64 =>
            nullEq(FilterApi.longColumn(col), null.asInstanceOf[java.lang.Long])
          case PrimitiveTypeName.FLOAT =>
            nullEq(
              FilterApi.floatColumn(col),
              null.asInstanceOf[java.lang.Float]
            )
          case PrimitiveTypeName.DOUBLE =>
            nullEq(
              FilterApi.doubleColumn(col),
              null.asInstanceOf[java.lang.Double]
            )
          case PrimitiveTypeName.BOOLEAN =>
            nullEq(
              FilterApi.booleanColumn(col),
              null.asInstanceOf[java.lang.Boolean]
            )
          case _ =>
            nullEq(FilterApi.binaryColumn(col), null.asInstanceOf[Binary])
      end toPredicate

  // Shared traversal: walk dotted column path through the schema, returning the leaf Type.
  // Returns None if any path segment is missing or if a non-terminal segment is a primitive.
  private def resolveField(
      messageType: MessageType,
      column: String
  ): Option[org.apache.parquet.schema.Type] =
    val parts                                           = column.split("\\.")
    var current: Option[org.apache.parquet.schema.Type] = None
    var idx                                             = 0
    var ok                                              = true
    while idx < parts.length && ok do
      val group: org.apache.parquet.schema.GroupType = current match
        case Some(f) if !f.isPrimitive => f.asGroupType()
        case Some(_)                   =>
          // A non-terminal segment resolved to a primitive — path is invalid.
          current = None
          ok = false
          null
        case None => messageType.asGroupType()
      if ok then
        current = group.getFields.asScala.find(_.getName == parts(idx))
        ok = current.isDefined
      idx += 1
    current

  // The dotted path, relative to t, of the first primitive reached through its first
  // fields, or None when that walk crosses a repeated field (a LIST or MAP), which
  // Parquet filter predicates cannot test.
  private def firstStructLeaf(t: org.apache.parquet.schema.Type): Option[String] =
    t.asGroupType().getFields.asScala.headOption.flatMap { child =>
      if child.isRepetition(org.apache.parquet.schema.Type.Repetition.REPEATED) then None
      else if child.isPrimitive then Some(child.getName)
      else firstStructLeaf(child).map(rest => s"${child.getName}.$rest")
    }

  private def resolveColumnType(
      messageType: MessageType,
      column: String
  ): Option[PrimitiveTypeName] =
    resolveField(messageType, column).collect {
      case f if f.isPrimitive => f.asPrimitiveType().getPrimitiveTypeName
    }

  private def resolveLogicalAnnotation(
      messageType: MessageType,
      column: String
  ): Option[LogicalTypeAnnotation] =
    resolveField(messageType, column).flatMap(f => Option(f.getLogicalTypeAnnotation))

  // Emit a deduplicated warning (once per col+op per JVM) when a Long literal is applied
  // to a DECIMAL column. The literal is treated as the unscaled integer, not the decimal value.
  // The dedup key is consumed only when a warning actually fires, so schema-less parse() calls
  // (schema=None) do not pre-empt the advisory for later parseWithSchema() calls.
  private def warnIfDecimalColumn(col: String, opName: String, l: Long): Unit =
    schema.foreach { s =>
      if resolveLogicalAnnotation(s, col).exists {
          case _: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation => true
          case _                                                     => false
        } && FilterParser.warnedDecimalFilters.add(s"$col:$opName")
      then
        FilterParser.logger.warn(
          s"[parqueteer] filter '$col $opName $l' applies the literal as an unscaled DECIMAL " +
            s"integer — effective comparison is against the unscaled value, not the decimal " +
            s"representation. Use a quoted string (e.g. '$col $opName \"${BigDecimal(l)}\"') " +
            s"to filter by decimal value."
        )
    }

  private def warnIfDecimalColumnForIn(col: String): Unit =
    schema.foreach { s =>
      if resolveLogicalAnnotation(s, col).exists {
          case _: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation => true
          case _                                                     => false
        } && FilterParser.warnedDecimalFilters.add(s"$col:IN")
      then
        FilterParser.logger.warn(
          s"[parqueteer] IN filter on '$col' applies Long literals as unscaled DECIMAL " +
            s"integers — effective comparisons are against unscaled values, not decimal " +
            s"representations. Use quoted string literals for decimal values."
        )
    }
end FilterParserImpl
