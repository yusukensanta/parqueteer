package io.github.yusukensanta.parqueteer.core.models

/** Column-level schema with aggregate row group and row count metadata. */
case class ParquetSchema(
    columns: List[ColumnInfo],
    rowGroupCount: Long,
    totalRowCount: Long
)

case class ColumnInfo(
    name: String,
    dataType: String,
    isOptional: Boolean,
    maxDefinitionLevel: Int,
    maxRepetitionLevel: Int,
    compressionType: String,
    encodings: List[String] = Nil,
    physicalType: String = "",
    typeLength: Option[Int] = None,
    logicalType: Option[LogicalTypeDetail] = None,
    convertedType: Option[String] = None,
    groups: List[GroupInfo] = Nil,
    fieldId: Option[Int] = None
)

/**
 * A group (struct / LIST / MAP wrapper) on the path from the schema root to a
 * leaf column. LIST and MAP are annotations on the group, not on the leaf, so
 * this is the only place they surface in a leaf-per-row view.
 */
case class GroupInfo(
    name: String,
    repetition: String,
    logicalType: Option[LogicalTypeDetail] = None,
    convertedType: Option[String] = None,
    fieldId: Option[Int] = None
):

  /** `tags=LIST` for an annotated group, `None` for a plain struct group. */
  def annotation: Option[String] = logicalType.map(lt => s"$name=${lt.render}")

/**
 * A column's logical type annotation with all of its parameters, e.g.
 * `TIMESTAMP` with `unit=MICROS`, `isAdjustedToUTC=true`. Parameter values are
 * rendered as strings; `true`/`false` and integers are emitted as native JSON
 * booleans/numbers by the JSON output.
 */
case class LogicalTypeDetail(name: String, params: List[(String, String)] = Nil):

  def render: String =
    if params.isEmpty then name
    else s"$name(${params.map { case (k, v) => s"$k=$v" }.mkString(", ")})"

case class FieldSummary(name: String, dataType: String, isOptional: Boolean):
  def isNested: Boolean = NestedType.isNested(dataType)

/**
 * Canonical prefixes for nested (group) column type names, e.g.
 * `STRUCT<a:INT32,b:BINARY>`. The single source of truth for both producing
 * these names and recognising them, so the two can't drift apart.
 */
object NestedType:
  val Struct = "STRUCT"
  val Map    = "MAP"
  val List   = "LIST"
  // A group parqueteer can read but not write (a repeated field outside a
  // LIST, a legacy 2-level list, or a STRUCT/LIST holding a MAP).
  val Group = "GROUP"

  private val prefixes = scala.List(Struct, Map, List, Group)

  def isNested(dataType: String): Boolean = prefixes.exists(dataType.startsWith)

  /** True for primitive types and for STRUCT/LIST types (MAP and GROUP can't be written). */
  def isWritable(dataType: String): Boolean =
    !dataType.startsWith(Map) && !dataType.startsWith(Group)

  def struct(fields: String): String = s"$Struct<$fields>"

  /**
   * Parses a write-schema type: a primitive type name (passed through
   * as-is), `STRUCT<name:TYPE,...>` or `LIST<TYPE>`, nested to any depth.
   * Keywords are case-insensitive. A field name containing `,` `:` `<`
   * `>` or a backtick, or with surrounding spaces, is written in backticks
   * (a literal backtick doubled), as [[TypeExpr.render]] does.
   */
  def parse(dataType: String): Either[String, TypeExpr] =
    val p = new TypeExprParser(dataType)
    try
      val t = p.parseType()
      p.skipSpaces()
      if p.atEnd then Right(t) else Left(p.error("unexpected text"))
    catch case e: TypeExprParser.Failure => Left(e.getMessage)

end NestedType

/** A write-schema column type, parsed from or rendered to a `dataType` string. */
enum TypeExpr:
  case Primitive(name: String)
  case Struct(fields: scala.List[(String, TypeExpr)])
  case ListOf(element: TypeExpr)

  def render: String = this match
    case Primitive(name) => name
    case Struct(fields)  =>
      fields.map((n, t) => s"${TypeExpr.quoteName(n)}:${t.render}").mkString("STRUCT<", ",", ">")
    case ListOf(element) => s"LIST<${element.render}>"

object TypeExpr:
  private val special = Set(',', ':', '<', '>', '`')

  def quoteName(name: String): String =
    if name.isEmpty || name.exists(special) || name.trim != name then
      "`" + name.replace("`", "``") + "`"
    else name

final private class TypeExprParser(text: String):
  private var pos = 0

  def atEnd: Boolean = pos >= text.length

  def error(msg: String): String =
    s"invalid type '$text': $msg at position ${pos + 1}"

  private def fail(msg: String): Nothing = throw new TypeExprParser.Failure(error(msg))

  def skipSpaces(): Unit =
    while !atEnd && text.charAt(pos).isWhitespace do pos += 1

  private def keyword(kw: String): Boolean =
    val end = pos + kw.length
    if end <= text.length && text.substring(pos, end).equalsIgnoreCase(kw) then
      var after = end
      while after < text.length && text.charAt(after).isWhitespace do after += 1
      if after < text.length && text.charAt(after) == '<' then
        pos = after + 1
        true
      else false
    else false

  private def expect(c: Char): Unit =
    skipSpaces()
    if atEnd || text.charAt(pos) != c then fail(s"expected '$c'")
    pos += 1

  def parseType(): TypeExpr =
    skipSpaces()
    if keyword(NestedType.Struct) then
      val fields = scala.collection.mutable.ListBuffer(parseField())
      skipSpaces()
      while !atEnd && text.charAt(pos) == ',' do
        pos += 1
        fields += parseField()
        skipSpaces()
      expect('>')
      val names = fields.map(_._1)
      names.diff(names.distinct).headOption.foreach(d => fail(s"duplicate field name '$d'"))
      TypeExpr.Struct(fields.toList)
    else if keyword(NestedType.List) then
      val element = parseType()
      expect('>')
      TypeExpr.ListOf(element)
    else parsePrimitive()

  private def parseField(): (String, TypeExpr) =
    skipSpaces()
    val quoted = !atEnd && text.charAt(pos) == '`'
    val name   =
      if quoted then
        val sb = new StringBuilder
        pos += 1
        var closed = false
        while !closed do
          if atEnd then fail("unterminated `quoted` field name")
          val c = text.charAt(pos)
          if c == '`' then
            if pos + 1 < text.length && text.charAt(pos + 1) == '`' then
              sb += '`'; pos += 2
            else
              closed = true; pos += 1
          else
            sb += c; pos += 1
        sb.result()
      else
        val start = pos
        while !atEnd && !":,<>".contains(text.charAt(pos)) do pos += 1
        text.substring(start, pos).trim
    if name.isEmpty && !quoted then fail("expected a field name")
    expect(':')
    name -> parseType()

  // A primitive name runs to the next ',' or '>' outside parentheses, so
  // DECIMAL(10,2) stays one token. Angle brackets are tracked too, so an
  // unsupported nested type (MAP<...>) stays one token and is rejected by
  // the schema builder with its own message.
  private def parsePrimitive(): TypeExpr =
    val start = pos
    var depth = 0
    while !atEnd && !(depth == 0 && (text.charAt(pos) == ',' || text.charAt(pos) == '>')) do
      text.charAt(pos) match
        case '(' | '<' => depth += 1
        case ')' | '>' => depth -= 1
        case _         =>
      pos += 1
    val name = text.substring(start, pos).trim
    if name.isEmpty then fail("expected a type")
    TypeExpr.Primitive(name)

end TypeExprParser

private object TypeExprParser:
  final class Failure(msg: String) extends RuntimeException(msg, null, false, false)

enum SchemaMode:
  case Strict, Union

object SchemaMode:

  def fromString(s: String): Option[SchemaMode] =
    values.find(_.toString.equalsIgnoreCase(s))

case class ColumnChange(
    name: String,
    fromType: String,
    toType: String,
    fromOptional: Boolean,
    toOptional: Boolean
)

/** Result of comparing two Parquet schemas: added, removed, changed, and unchanged columns. */
case class SchemaDiff(
    added: List[ColumnInfo],
    removed: List[ColumnInfo],
    changed: List[ColumnChange],
    unchanged: List[String]
):
  def identical: Boolean = added.isEmpty && removed.isEmpty && changed.isEmpty
