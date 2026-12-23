package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.parquet.schema.{
  GroupType,
  LogicalTypeAnnotation,
  MessageType,
  PrimitiveType,
  Type,
  Types
}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import scala.jdk.CollectionConverters.*
import java.util.Locale

private[repositories] object ParquetSchemaBuilder:
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  def projectSchema(
      fileSchema: MessageType,
      columns: List[String]
  ): MessageType =
    val columnSet   = columns.toSet
    val schemaNames = fileSchema.getFields.asScala.map(_.getName).toSet
    val fields      = fileSchema.getFields.asScala
      .filter(f => columnSet.contains(f.getName))
      .toList
    if fields.isEmpty then
      val available = schemaNames.mkString(", ")
      throw new IllegalArgumentException(
        s"None of the requested columns exist in the file: ${columns
            .mkString(", ")}. Available columns: $available"
      )
    val unmatched = columns.filterNot(schemaNames.contains)
    if unmatched.nonEmpty then
      logger.warn(
        "--columns requested {} which do not exist in the file and will be silently dropped; available columns: {}",
        unmatched.mkString(", "),
        schemaNames.mkString(", ")
      )
    new MessageType("root", fields.asJava)

  /**
   * What a read of `columns` (None or empty: all) with a filter on `filterColumns` has to read: a filter tests null
   * for a column the reader does not read, so one left out of `columns` is read too. The second value names those
   * extra columns, to drop from the decoded rows.
   */
  def readSchema(
      fileSchema: MessageType,
      columns: Option[List[String]],
      filterColumns: Set[String]
  ): (MessageType, Set[String]) =
    columns.filter(_.nonEmpty) match
      case None       => (fileSchema, Set.empty)
      case Some(cols) =>
        val projected = projectSchema(fileSchema, cols)
        val extra     = fileSchema.getFields.asScala.toList
          .filter(f => filterColumns.contains(f.getName) && !projected.containsField(f.getName))
        if extra.isEmpty then (projected, Set.empty)
        else
          val fields = projected.getFields.asScala.toList ++ extra
          (new MessageType("root", fields.asJava), extra.map(_.getName).toSet)

  def buildMessageType(schema: ParquetSchema): MessageType =
    val builder = Types.buildMessage()
    schema.columns.foreach { col =>
      val repetition =
        if col.isOptional then Type.Repetition.OPTIONAL
        else Type.Repetition.REQUIRED
      val upper = col.dataType.trim.toUpperCase(Locale.ROOT)
      if upper.startsWith(NestedType.Struct) || upper.startsWith(NestedType.List) then
        val expr = NestedType
          .parse(col.dataType)
          .fold(err => throw new IllegalArgumentException(s"Column '${col.name}': $err"), identity)
        builder.addField(typeFromExpr(col.name, expr, repetition))
      else
        val (primitive, annotation, length) = mapDeclaredType(col.dataType)
        builder.addField(
          makeField(col.name, primitive, repetition, annotation, length)
        )
    }
    builder.named("root")

  // Nested fields and list elements are always OPTIONAL: a JSON object may
  // omit a key and an array may hold null, and the type syntax has no way to
  // declare them required.
  private def typeFromExpr(name: String, expr: TypeExpr, repetition: Type.Repetition): Type =
    expr match
      case TypeExpr.Primitive(dataType) =>
        val (primitive, annotation, length) = mapDeclaredType(dataType)
        makeField(name, primitive, repetition, annotation, length)
      case TypeExpr.Struct(fields) =>
        fields
          .foldLeft(Types.buildGroup(repetition)) { case (group, (fieldName, fieldType)) =>
            group.addField(typeFromExpr(fieldName, fieldType, Type.Repetition.OPTIONAL))
          }
          .named(name)
      case TypeExpr.ListOf(element) =>
        listOf(name, typeFromExpr("element", element, Type.Repetition.OPTIONAL), repetition)

  // The standard 3-level LIST layout from the Parquet spec, which Spark,
  // DuckDB, Arrow and parquet-java all read:
  //   <repetition> group <name> (LIST) { repeated group list { optional <element> } }
  private def listOf(name: String, element: Type, repetition: Type.Repetition): Type =
    Types
      .buildGroup(repetition)
      .as(LogicalTypeAnnotation.listType())
      .addField(Types.repeatedGroup().addField(element).named("list"))
      .named(name)

  /**
   * The element type of a standard 3-level LIST group (outer group, one
   * repeated group with exactly one field), or None for any other layout,
   * including the legacy 2-level forms the spec's backward-compatibility
   * rules treat specially (a repeated group named `array` or `<name>_tuple`).
   */
  private[repositories] def standardListElement(list: GroupType): Option[Type] =
    if list.getFieldCount != 1 then None
    else
      val repeated = list.getType(0)
      if repeated.isPrimitive || !repeated.isRepetition(Type.Repetition.REPEATED) then None
      else
        val group = repeated.asGroupType
        if group.getFieldCount != 1 || group.getName == "array" ||
          group.getName == s"${list.getName}_tuple"
        then None
        else Some(group.getType(0))

  /**
   * The element type of a LIST group under the Parquet spec's
   * backward-compatibility rules, or None if the group isn't a list layout:
   *   - a repeated primitive is itself the element (2-level list);
   *   - a repeated group with more than one field is itself the element (a struct);
   *   - a repeated group whose one field is itself repeated is the element,
   *     a struct holding that field as a list (see implicitListElement);
   *   - a repeated group with one field named `array` or `<name>_tuple` is
   *     itself the element (a struct);
   *   - otherwise the repeated group's one field is the element (3-level).
   * The element is the repeated field itself exactly when
   * `element eq list.getType(0)`.
   */
  private[repositories] def listElement(list: GroupType): Option[Type] =
    if list.getFieldCount != 1 then None
    else
      val repeated = list.getType(0)
      if !repeated.isRepetition(Type.Repetition.REPEATED) then None
      else if repeated.isPrimitive then Some(repeated)
      else
        val group = repeated.asGroupType
        if group.getFieldCount > 1 || implicitListElement(group).isDefined ||
          group.getName == "array" || group.getName == s"${list.getName}_tuple"
        then Some(repeated)
        else if group.getFieldCount == 1 then Some(group.getType(0))
        else None

  /**
   * For an unannotated group whose only field is repeated (spec rule 3's
   * element, e.g. `repeated group b { repeated int32 c; }`), that field. The
   * group is a struct and the field, a repeated field outside a LIST, is a
   * list of its values: `{"c": [1, 2]}`.
   */
  private def implicitListElement(group: GroupType): Option[Type] =
    Option.when(
      group.getLogicalTypeAnnotation == null && group.getFieldCount == 1 &&
        group.getType(0).isRepetition(Type.Repetition.REPEATED)
    )(group.getType(0))

  /**
   * True when a top-level group holds a repeated field at any depth (a LIST's
   * repeated layer, or a repeated field nested in a record), MAPs aside.
   * parquet4s keeps only the last value of a repeated field nested in a
   * record and skips some list layouts, so such a schema is read with the
   * Group API (ParquetRecordDecoder.decodeGroup), as the parallel reader does.
   */
  private[repositories] def needsGroupDecoding(schema: MessageType): Boolean =
    def holdsRepeated(g: GroupType): Boolean =
      !g.getLogicalTypeAnnotation.isInstanceOf[LogicalTypeAnnotation.MapLogicalTypeAnnotation] &&
        g.getFields.asScala.exists(f =>
          f.isRepetition(Type.Repetition.REPEATED) || (!f.isPrimitive && holdsRepeated(
            f.asGroupType
          ))
        )
    schema.getFields.asScala.exists(f =>
      !f.isPrimitive && !f.isRepetition(Type.Repetition.REPEATED) && holdsRepeated(f.asGroupType)
    )

  /** True for a LIST-annotated group with a layout [[listElement]] understands. */
  private[repositories] def isListGroup(group: GroupType): Boolean =
    group.getLogicalTypeAnnotation.isInstanceOf[LogicalTypeAnnotation.ListLogicalTypeAnnotation] &&
      listElement(group).isDefined

  /** True for a group parqueteer reads as a STRUCT: no annotation, not repeated. */
  private[repositories] def isPlainStruct(group: GroupType): Boolean =
    group.getLogicalTypeAnnotation == null && !group.isRepetition(Type.Repetition.REPEATED) &&
      group.getFieldCount > 0

  /**
   * The write-schema type of a field read from a file, if parqueteer can
   * write it back: a primitive, a STRUCT of writable fields, or a standard
   * LIST of a writable element; a repeated field nested in a STRUCT is a LIST
   * of its values. None for MAPs, a repeated top-level field and other
   * group layouts. Nested requiredness is not kept (see
   * typeFromExpr).
   */
  private[repositories] def writableTypeOf(t: Type): Option[TypeExpr] =
    if t.isRepetition(Type.Repetition.REPEATED) then None else writableShapeOf(t)

  // A field of a record: a repeated one (outside a LIST) is a list of its
  // values, written back as a standard LIST.
  private def writableFieldOf(t: Type): Option[TypeExpr] =
    if t.isRepetition(Type.Repetition.REPEATED) then writableShapeOf(t).map(TypeExpr.ListOf(_))
    else writableShapeOf(t)

  // As writableTypeOf, without the repetition check.
  private def writableShapeOf(t: Type): Option[TypeExpr] =
    if t.isPrimitive then
      val p = t.asPrimitiveType
      Some(
        TypeExpr.Primitive(
          FooterReader.logicalTypeName(p.getPrimitiveTypeName, p.getLogicalTypeAnnotation)
        )
      )
    else
      val group = t.asGroupType
      group.getLogicalTypeAnnotation match
        case _: LogicalTypeAnnotation.ListLogicalTypeAnnotation =>
          listElement(group)
            .flatMap(e => if e eq group.getType(0) then writableShapeOf(e) else writableTypeOf(e))
            .map(TypeExpr.ListOf(_))
        case null if group.getFieldCount > 0 =>
          val fields =
            group.getFields.asScala.toList.map(f => writableFieldOf(f).map(f.getName -> _))
          Option.when(fields.forall(_.isDefined))(TypeExpr.Struct(fields.flatten))
        case _ => None

  // Helper to infer schema from data
  private[repositories] val MaxDecimalPrecision = 38

  // Largest DECIMAL precision that fits (with sign) in a signed 4-byte / 8-byte
  // integer: 2^31-1 ~= 2.1e9 (10 digits, but the top one isn't always usable,
  // so 9 is the safe ceiling) and 2^63-1 ~= 9.22e18 (19 digits, same reasoning
  // caps it at 18). Matches the well-known Spark/Arrow DECIMAL byte-width
  // convention.
  private[repositories] val MaxInt32DecimalPrecision = 9
  private[repositories] val MaxInt64DecimalPrecision = 18

  // Physical Parquet type to declare for a DECIMAL column of the given
  // precision, and (for FIXED_LEN_BYTE_ARRAY only) the byte length to declare
  // alongside it. This is NOT an arbitrary choice: parquet4s's reader
  // (ParquetRecordConverter.createConverter, which parqueteer's own
  // read/streamContent path uses) only supports DECIMAL backed by INT32,
  // INT64, or FIXED_LEN_BYTE_ARRAY -- plain BINARY throws
  // ParquetDecodingException("BINARY is unsupported as a decimal type") at
  // read time despite being spec-valid. Writing BINARY-backed DECIMAL here
  // would produce a file parqueteer itself could never read back.
  private[repositories] def decimalPhysicalType(
      precision: Int
  ): (PrimitiveTypeName, Option[Int]) =
    if precision <= MaxInt32DecimalPrecision then (PrimitiveTypeName.INT32, None)
    else if precision <= MaxInt64DecimalPrecision then (PrimitiveTypeName.INT64, None)
    else (PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, Some(fixedLenByteArrayLength(precision)))

  // Smallest byte width that can hold a signed two's-complement unscaled
  // value up to (10^precision - 1) in magnitude: the smallest L such that
  // 2^(8L-1) >= 10^precision. Computed with BigInteger rather than
  // math.log/math.pow to avoid floating-point rounding tipping a boundary
  // the wrong way -- an undersized field here would silently truncate data.
  private[repositories] def fixedLenByteArrayLength(precision: Int): Int =
    val bound  = java.math.BigInteger.TEN.pow(precision)
    var length = 1
    while java.math.BigInteger.ONE.shiftLeft(8 * length - 1).compareTo(bound) < 0
    do length += 1
    length

  def inferSchemaFromData(data: List[Map[String, CellValue]]): MessageType =
    inferSchemaFromRows(data.iterator)

  // Same fold as inferSchemaFromData, generalized to an Iterator so two-pass
  // streaming writers can infer a schema without ever materializing a List.
  def inferSchemaFromRows(rows: Iterator[Map[String, CellValue]]): MessageType =
    // Single pass: fold each column's non-null values into an Inferred type.
    // seenKeys tracks all keys (including null-only columns) for schema output.
    val seenKeys  = scala.collection.mutable.LinkedHashSet.empty[String]
    val typeByKey = scala.collection.mutable.HashMap.empty[String, Inferred]
    val warned    = scala.collection.mutable.Set.empty[String]
    var sawAnyRow = false
    rows.foreach { row =>
      sawAnyRow = true
      row.foreach { case (k, v) =>
        seenKeys.add(k)
        inferValue(v, k, warned).foreach { t =>
          typeByKey.updateWith(k) {
            case Some(prev) => Some(mergeInferred(prev, t, k, warned))
            case None       => Some(t)
          }
        }
      }
    }
    if !sawAnyRow then throw new IllegalArgumentException("Cannot infer schema from empty data")

    val builder = Types.buildMessage()
    seenKeys.toList.foreach { key =>
      builder.addField(materialize(key, key, typeByKey.get(key), warned))
    }
    builder.named("root")
  end inferSchemaFromRows

  /**
   * The type inferred for one column, struct field or list element from its
   * non-null values. A struct field or list element seen only as null (or a
   * list seen only empty) is None and becomes STRING, like a null-only column.
   */
  private enum Inferred:
    case Prim(rank: TypeRank, maxScale: Int, maxIntDigits: Int)
    case Obj(fields: scala.collection.immutable.VectorMap[String, Option[Inferred]])
    case Seq(element: Option[Inferred])

  private def kindName(t: Inferred): String = t match
    case Inferred.Prim(rank, _, _) => rank.toString.toUpperCase(Locale.ROOT)
    case Inferred.Obj(_)           => "object"
    case Inferred.Seq(_)           => "array"

  private def inferValue(
      v: CellValue,
      path: String,
      warned: scala.collection.mutable.Set[String]
  ): Option[Inferred] = v match
    case CellValue.Null           => None
    case CellValue.Struct(fields) =>
      Some(Inferred.Obj(fields.map((k, x) => k -> inferValue(x, s"$path.$k", warned))))
    case CellValue.Arr(items) =>
      val elementPath = s"$path[]"
      Some(Inferred.Seq(items.foldLeft(Option.empty[Inferred]) { (acc, x) =>
        mergeOption(acc, inferValue(x, elementPath, warned), elementPath, warned)
      }))
    case CellValue.Dec(bd) =>
      Some(Inferred.Prim(TypeRank.Decimal, bd.scale.max(0), (bd.precision - bd.scale).max(1)))
    case other => Some(Inferred.Prim(typeRankForValue(other), 0, 0))

  private def mergeOption(
      a: Option[Inferred],
      b: Option[Inferred],
      path: String,
      warned: scala.collection.mutable.Set[String]
  ): Option[Inferred] =
    (a, b) match
      case (Some(x), Some(y)) => Some(mergeInferred(x, y, path, warned))
      case _                  => a.orElse(b)

  /**
   * Widens two inferred types. Scalars widen as before (numeric widening,
   * otherwise STRING). Objects union their fields and arrays widen their
   * element. An object or array meeting a different kind (a scalar, or an
   * array meeting an object) widens the whole column to STRING, and its
   * nested values are written as JSON text.
   */
  private def mergeInferred(
      a: Inferred,
      b: Inferred,
      path: String,
      warned: scala.collection.mutable.Set[String]
  ): Inferred =
    (a, b) match
      case (Inferred.Prim(ra, sa, ia), Inferred.Prim(rb, sb, ib)) =>
        val widened = widenTypeRanks(ra, rb)
        if widened == TypeRank.String && ra != TypeRank.String && warned.add(path)
        then
          logger.warn(
            "column '{}' has mixed types ({} and {}) — falling back to STRING",
            path,
            ra,
            rb
          )
        Inferred.Prim(widened, sa.max(sb), ia.max(ib))
      case (Inferred.Obj(fa), Inferred.Obj(fb)) =>
        Inferred.Obj(fb.foldLeft(fa) { case (acc, (k, t)) =>
          acc.updated(k, mergeOption(acc.getOrElse(k, None), t, s"$path.$k", warned))
        })
      case (Inferred.Seq(ea), Inferred.Seq(eb)) =>
        Inferred.Seq(mergeOption(ea, eb, s"$path[]", warned))
      case (Inferred.Prim(TypeRank.String, _, _), _) => a
      case _                                         =>
        if warned.add(path) then
          logger.warn(
            "column '{}' mixes {} and {} values — falling back to STRING; " +
              "objects and arrays in it are written as JSON text",
            path,
            kindName(a),
            kindName(b)
          )
        Inferred.Prim(TypeRank.String, 0, 0)

  private def materialize(
      name: String,
      path: String,
      inferred: Option[Inferred],
      warned: scala.collection.mutable.Set[String]
  ): Type =
    inferred match
      case None                                             => primitiveOf(name, TypeRank.String)
      case Some(Inferred.Prim(TypeRank.Decimal, scale, ip)) =>
        val precision = (scale + ip).min(MaxDecimalPrecision).max(1)
        if scale + ip > MaxDecimalPrecision then
          throw new IllegalArgumentException(
            s"Column '$path' requires precision ${scale + ip} " +
              s"but Parquet DECIMAL max is $MaxDecimalPrecision. " +
              s"Reduce scale/integer-part size or split into multiple columns."
          )
        val (physical, flbaLength) = decimalPhysicalType(precision)
        makeField(
          name,
          physical,
          Type.Repetition.OPTIONAL,
          Some(LogicalTypeAnnotation.decimalType(scale.min(precision - 1).max(0), precision)),
          flbaLength
        )
      case Some(Inferred.Prim(rank, _, _)) => primitiveOf(name, rank)
      case Some(Inferred.Obj(fields))      =>
        // Parquet has no empty groups: a column only ever seen as {} is
        // written as the JSON text "{}".
        if fields.isEmpty then
          if warned.add(path) then
            logger.warn(
              "column '{}' only holds empty objects — writing it as STRING (JSON text)",
              path
            )
          primitiveOf(name, TypeRank.String)
        else
          fields
            .foldLeft(Types.buildGroup(Type.Repetition.OPTIONAL)) { case (group, (k, t)) =>
              group.addField(materialize(k, s"$path.$k", t, warned))
            }
            .named(name)
      case Some(Inferred.Seq(element)) =>
        listOf(
          name,
          materialize("element", s"$path[]", element, warned),
          Type.Repetition.OPTIONAL
        )

  private def primitiveOf(name: String, rank: TypeRank): Type =
    val (p, a) = rankToParquetType(rank)
    makeField(name, p, Type.Repetition.OPTIONAL, a, None)

  // ── private helpers ───────────────────────────────────────────────────────

  /**
   * Build a Parquet primitive field with an optional logical type annotation
   * and, for FIXED_LEN_BYTE_ARRAY fields, an optional declared byte length.
   */
  private def makeField(
      name: String,
      primitive: PrimitiveTypeName,
      repetition: Type.Repetition,
      annotation: Option[LogicalTypeAnnotation],
      length: Option[Int]
  ): PrimitiveType =
    val base0 = Types.primitive(primitive, repetition)
    val base  = length.fold(base0)(base0.length)
    annotation.foldLeft(base)(_.as(_)).named(name)

  private val decimalPattern = """^DECIMAL\((\d+),\s*(\d+)\)$""".r

  private def mapDeclaredType(
      dataType: String
  ): (PrimitiveTypeName, Option[LogicalTypeAnnotation], Option[Int]) =
    dataType.toUpperCase(Locale.ROOT) match
      case "INT32" | "INT"                  => (PrimitiveTypeName.INT32, None, None)
      case "INT64" | "LONG"                 => (PrimitiveTypeName.INT64, None, None)
      case "DOUBLE"                         => (PrimitiveTypeName.DOUBLE, None, None)
      case "FLOAT"                          => (PrimitiveTypeName.FLOAT, None, None)
      case "BOOLEAN"                        => (PrimitiveTypeName.BOOLEAN, None, None)
      case "DATE"                           => (PrimitiveTypeName.INT32, Some(dateAnnotation), None)
      case "TIMESTAMP" | "TIMESTAMP_MILLIS" =>
        (PrimitiveTypeName.INT64, Some(timestampMillisAnnotation), None)
      case "TIMESTAMP_MICROS" =>
        (PrimitiveTypeName.INT64, Some(timestampMicrosAnnotation), None)
      case "TIMESTAMP_NANOS" =>
        (PrimitiveTypeName.INT64, Some(timestampNanosAnnotation), None)
      case "STRING"                     => (PrimitiveTypeName.BINARY, Some(stringAnnotation), None)
      case "BINARY"                     => (PrimitiveTypeName.BINARY, None, None)
      case "INT96" | "TIMESTAMP(INT96)" =>
        throw new IllegalArgumentException(
          "INT96 is deprecated in the Parquet spec and not supported for writing. " +
            "Use TIMESTAMP or TIMESTAMP_MILLIS instead."
        )
      case "FIXED_LEN_BYTE_ARRAY" =>
        throw new IllegalArgumentException(
          "FIXED_LEN_BYTE_ARRAY requires a byte length and is not supported via the schema config. " +
            "Use BINARY for variable-length byte fields."
        )
      case t if t.startsWith("DECIMAL") =>
        t match
          case decimalPattern(pStr, sStr) =>
            val precision = pStr.toInt
            val scale     = sStr.trim.toInt
            if precision < 1 || precision > MaxDecimalPrecision then
              throw new IllegalArgumentException(
                s"Invalid DECIMAL precision $precision in '$t': must be in [1, $MaxDecimalPrecision]."
              )
            if scale < 0 || scale > precision then
              throw new IllegalArgumentException(
                s"Invalid DECIMAL scale $scale in '$t': must be in [0, precision] = [0, $precision]."
              )
            val (physical, flbaLength) = decimalPhysicalType(precision)
            (
              physical,
              Some(LogicalTypeAnnotation.decimalType(scale, precision)),
              flbaLength
            )
          case _ =>
            throw new IllegalArgumentException(
              s"Invalid DECIMAL syntax '$t'. Use DECIMAL(precision,scale) e.g. DECIMAL(10,2)"
            )
      case t if NestedType.isNested(t) =>
        throw new IllegalArgumentException(
          s"Nested type '$dataType' is not supported for writing: only STRUCT<...> and LIST<...> " +
            "are (not MAP, or a group layout other than a struct or a standard 3-level list)."
        )
      case other =>
        throw new IllegalArgumentException(
          s"Unknown dataType '$other'. Supported: INT32, INT64, DOUBLE, FLOAT, BOOLEAN, DATE, TIMESTAMP, DECIMAL(p,s), STRING, BINARY"
        )

  private def dateAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.dateType()

  private def timestampMillisAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.timestampType(
      true,
      LogicalTypeAnnotation.TimeUnit.MILLIS
    )

  private def timestampMicrosAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.timestampType(
      true,
      LogicalTypeAnnotation.TimeUnit.MICROS
    )

  private def timestampNanosAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.timestampType(
      true,
      LogicalTypeAnnotation.TimeUnit.NANOS
    )

  // Used only to keep rankToParquetType exhaustive; callers handle TypeRank.Decimal
  // inline (with per-column scale/precision) before invoking rankToParquetType.
  // decimalType(scale=18, precision=38) — args are (scale, precision).
  private def decimalAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.decimalType(18, 38)

  private def stringAnnotation: LogicalTypeAnnotation =
    LogicalTypeAnnotation.stringType()

  /** Inferred CellValue type for schema-from-data. */
  private enum TypeRank:
    case Int, Long, Float, Double, Decimal, Boolean, Date, Timestamp, String

  private val integerRanks: Set[TypeRank] = Set(TypeRank.Int, TypeRank.Long)
  private val floatRanks: Set[TypeRank]   = Set(TypeRank.Float, TypeRank.Double)

  private val numericRanks: Set[TypeRank] =
    integerRanks | floatRanks | Set(TypeRank.Decimal)

  private def typeRankForValue(v: CellValue): TypeRank = v match
    case CellValue.I32(_)  => TypeRank.Int
    case CellValue.I64(_)  => TypeRank.Long
    case CellValue.F32(_)  => TypeRank.Float
    case CellValue.F64(_)  => TypeRank.Double
    case CellValue.Dec(_)  => TypeRank.Decimal
    case CellValue.Bool(_) => TypeRank.Boolean
    case CellValue.Date(_) => TypeRank.Date
    case CellValue.Ts(_)   => TypeRank.Timestamp
    case _                 => TypeRank.String

  /**
   * Widen two numeric ranks losslessly. Decimal beats all other numeric types
   * to avoid silent precision loss. Integer+float cross-family produces Double
   * — Float cannot represent the full Long range.
   */
  private def widenTypeRanks(a: TypeRank, b: TypeRank): TypeRank =
    if a == b then a
    else if a == TypeRank.Decimal && numericRanks(b) then TypeRank.Decimal
    else if b == TypeRank.Decimal && numericRanks(a) then TypeRank.Decimal
    else if integerRanks(a) && integerRanks(b) then
      if a == TypeRank.Long || b == TypeRank.Long then TypeRank.Long
      else TypeRank.Int
    else if floatRanks(a) && floatRanks(b) then
      if a == TypeRank.Double || b == TypeRank.Double then TypeRank.Double
      else TypeRank.Float
    else if numericRanks(a) && numericRanks(b) then TypeRank.Double
    else TypeRank.String

  private def rankToParquetType(
      rank: TypeRank
  ): (PrimitiveTypeName, Option[LogicalTypeAnnotation]) = rank match
    case TypeRank.Int       => (PrimitiveTypeName.INT32, None)
    case TypeRank.Long      => (PrimitiveTypeName.INT64, None)
    case TypeRank.Float     => (PrimitiveTypeName.FLOAT, None)
    case TypeRank.Double    => (PrimitiveTypeName.DOUBLE, None)
    case TypeRank.Decimal   => (PrimitiveTypeName.BINARY, Some(decimalAnnotation))
    case TypeRank.Boolean   => (PrimitiveTypeName.BOOLEAN, None)
    case TypeRank.Date      => (PrimitiveTypeName.INT32, Some(dateAnnotation))
    case TypeRank.Timestamp =>
      (PrimitiveTypeName.INT64, Some(timestampMillisAnnotation))
    case TypeRank.String => (PrimitiveTypeName.BINARY, Some(stringAnnotation))
end ParquetSchemaBuilder
