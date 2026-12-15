package io.github.yusukensanta.parqueteer.core.repositories

import com.github.mjakubowski84.parquet4s.{
  BinaryValue,
  BooleanValue,
  DateTimeValue,
  DecimalValue,
  DoubleValue,
  FloatValue,
  IntValue,
  ListParquetRecord,
  LongValue,
  NullValue,
  RowParquetRecord,
  Value
}
import io.github.yusukensanta.parqueteer.core.models.CellValue
import org.apache.parquet.schema.{
  GroupType,
  LogicalTypeAnnotation,
  MessageType,
  PrimitiveType,
  Type
}
import java.time.temporal.ChronoUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import scala.jdk.CollectionConverters.*

private[repositories] object ParquetRecordDecoder:

  private val logger =
    org.slf4j.LoggerFactory.getLogger(getClass)

  private val warnedVariants =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private def epochPlusSafe(l: Long, unit: ChronoUnit): CellValue =
    try CellValue.Ts(java.time.Instant.EPOCH.plus(l, unit))
    catch
      case _: ArithmeticException | _: java.time.DateTimeException =>
        logger.warn(
          s"Timestamp value $l $unit overflows Instant range — falling back to raw INT64"
        )
        CellValue.I64(l)

  def decodeValue(value: Value): CellValue = value match
    case NullValue                 => CellValue.Null
    case BooleanValue(b)           => CellValue.Bool(b)
    case IntValue(i)               => CellValue.I32(i)
    case LongValue(l)              => CellValue.I64(l)
    case FloatValue(f)             => CellValue.F32(f)
    case DoubleValue(d)            => CellValue.F64(d)
    case BinaryValue(bin)          => CellValue.Str(bin.toStringUsingUTF8)
    case DateTimeValue(l, _)       => CellValue.I64(l)
    case DecimalValue(bigInt, fmt) =>
      CellValue.Dec(
        scala.math.BigDecimal(new java.math.BigDecimal(bigInt, fmt.scale))
      )
    // A repeated primitive field (no LIST annotation) arrives as a ListParquetRecord.
    // Take the first element to match the parallel decodeGroup path behaviour.
    // Warning is emitted from convertRecordToMap (which has column context); here just extract.
    case list: ListParquetRecord =>
      list.headOption.fold[CellValue](CellValue.Null)(decodeValue)
    case other =>
      val cls = other.getClass.getName
      if warnedVariants.add(cls) then
        logger.warn(
          s"Unknown parquet4s Value variant $cls — falling back to toString. " +
            "Upgrade parqueteer to add explicit support."
        )
      CellValue.Str(other.toString)

  def convertRecordToMap(record: RowParquetRecord): Map[String, CellValue] =
    record.iterator
      .map {
        case (col, list: ListParquetRecord) =>
          val sz = list.size
          if sz > 1 && warnedVariants.add(s"ListParquetRecord.multivalue:$col")
          then
            logger.warn(
              s"Column '$col': repeated primitive field arrived as ListParquetRecord with $sz " +
                "values — only the first element is returned. Repeated primitive fields are " +
                "not yet fully supported."
            )
          col -> list.headOption.fold[CellValue](CellValue.Null)(decodeValue)
        case (col, value) => col -> decodeValue(value)
      }
      .to(scala.collection.immutable.ListMap)

  /**
   * Pre-compute which BINARY columns carry raw bytes (no string annotation).
   * Call once per file/schema and pass to convertRecordToMapWithSchema to
   * avoid rebuilding this Set for every row.
   */
  def rawBinaryFieldsFor(schema: MessageType): Set[String] =
    schema.getFields.asScala.collect {
      case f
          if f.isPrimitive &&
            f.asPrimitiveType().getPrimitiveTypeName ==
            PrimitiveTypeName.BINARY &&
            !(Option(f.asPrimitiveType().getLogicalTypeAnnotation) match
              case Some(
                    _: LogicalTypeAnnotation.StringLogicalTypeAnnotation |
                    _: LogicalTypeAnnotation.EnumLogicalTypeAnnotation |
                    _: LogicalTypeAnnotation.JsonLogicalTypeAnnotation
                  ) =>
                true
              case _ => false
            ) =>
        f.getName
    }.toSet

  def int96FieldsFor(schema: MessageType): Set[String] =
    schema.getFields.asScala.collect {
      case f
          if f.isPrimitive &&
            f.asPrimitiveType().getPrimitiveTypeName == PrimitiveTypeName.INT96 =>
        f.getName
    }.toSet

  // 12-byte Spark/Hive INT96 layout: bytes 0-7 = nanos of day (int64 LE), bytes 8-11 = Julian
  // day (int32 LE). Julian day 2440588 = 1970-01-01. Shared by both sequential and parallel paths.
  private[repositories] def decodeInt96Binary(bytes: Array[Byte]): CellValue =
    val buf =
      java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    val nanosOfDay = buf.getLong(0)
    val julianDay  = buf.getInt(8).toLong - 2440588L
    val totalNanos =
      try
        Some(
          Math.addExact(
            Math.multiplyExact(julianDay, 86400_000_000_000L),
            nanosOfDay
          )
        )
      catch
        case _: ArithmeticException =>
          logger.warn(
            s"INT96 Julian-day arithmetic overflow (julianDay=$julianDay, nanosOfDay=$nanosOfDay) — emitting Null"
          )
          None
    totalNanos.fold[CellValue](CellValue.Null)(
      epochPlusSafe(_, ChronoUnit.NANOS)
    )

  // Schema-aware variant: unannotated BINARY fields decoded as Bytes; INT96 fields decoded
  // directly from raw bytes (parquet4s delivers INT96 as BinaryValue, not DateTimeValue).
  def convertRecordToMapWithSchema(
      record: RowParquetRecord,
      rawBinaryFields: Set[String],
      int96Fields: Set[String] = Set.empty,
      nestedFields: Map[String, GroupType] = Map.empty
  ): Map[String, CellValue] =
    record.iterator
      .map { case (key, value) =>
        val cell = value match
          case _ if nestedFields.contains(key) => decodeNested(value, nestedFields(key))
          case list: ListParquetRecord         =>
            val sz = list.size
            if sz > 1 && warnedVariants.add(s"ListParquetRecord.multivalue:$key")
            then
              logger.warn(
                s"Column '$key': repeated primitive field arrived as ListParquetRecord with $sz " +
                  "values — only the first element is returned. Repeated primitive fields are " +
                  "not yet fully supported."
              )
            list.headOption.fold[CellValue](CellValue.Null)(decodeValue)
          case _ if int96Fields.contains(key) =>
            value match
              case BinaryValue(bin) => decodeInt96Binary(bin.getBytes)
              case _                => decodeValue(value)
          case _ if rawBinaryFields.contains(key) =>
            value match
              case BinaryValue(bin) =>
                CellValue.Bytes(scala.collection.immutable.ArraySeq.unsafeWrapArray(bin.getBytes))
              case _ => decodeValue(value)
          case _ => decodeValue(value)
        key -> cell
      }
      .to(scala.collection.immutable.ListMap)

  def convertRecordToMapWithSchema(
      record: RowParquetRecord,
      schema: MessageType
  ): Map[String, CellValue] =
    convertRecordToMapWithSchema(
      record,
      rawBinaryFieldsFor(schema),
      int96FieldsFor(schema)
    )

  /**
   * Builds a per-file row decoder: the raw-binary/INT96 field sets and the
   * temporal transformer are computed once from `schema`, then reused for
   * every record. Shared by the sequential read and streaming read paths so
   * they can't decode the same file differently.
   */
  def rowDecoderFor(schema: MessageType): RowParquetRecord => Map[String, CellValue] =
    val rawBinaryFields     = rawBinaryFieldsFor(schema)
    val int96Fields         = int96FieldsFor(schema)
    val temporalTransformer = buildTemporalTransformer(schema)
    val nestedFields        = nestedFieldsFor(schema)
    record =>
      applyTemporalTransformer(
        convertRecordToMapWithSchema(record, rawBinaryFields, int96Fields, nestedFields),
        temporalTransformer
      )

  /**
   * Top-level STRUCT and standard LIST fields, which decode to
   * CellValue.Struct / CellValue.Arr. Other groups (MAP, legacy layouts) keep
   * their previous lossy decoding.
   */
  private def nestedFieldsFor(schema: MessageType): Map[String, GroupType] =
    schema.getFields.asScala.collect {
      case f if !f.isPrimitive && isDecodableGroup(f.asGroupType) => f.getName -> f.asGroupType
    }.toMap

  private def isListGroup(g: GroupType): Boolean = ParquetSchemaBuilder.isListGroup(g)

  private def isDecodableGroup(g: GroupType): Boolean =
    isListGroup(g) || ParquetSchemaBuilder.isPlainStruct(g)

  // A struct group to decode: a plain struct, or a legacy list's repeated
  // group that is itself the element (repeated, but one value per element).
  private def isStructGroup(g: GroupType, asElement: Boolean): Boolean =
    if asElement then g.getLogicalTypeAnnotation == null && g.getFieldCount > 0
    else ParquetSchemaBuilder.isPlainStruct(g)

  /** Decodes a primitive parquet4s value with its column's logical type. */
  private def decodePrimitive(value: Value, pt: PrimitiveType): CellValue =
    (pt.getPrimitiveTypeName, value) match
      case (PrimitiveTypeName.INT96, BinaryValue(bin)) => decodeInt96Binary(bin.getBytes)
      // Same rule as rawBinaryFieldsFor for top-level columns.
      case (PrimitiveTypeName.BINARY, BinaryValue(bin))
          if !isTextAnnotation(pt.getLogicalTypeAnnotation) =>
        CellValue.Bytes(scala.collection.immutable.ArraySeq.unsafeWrapArray(bin.getBytes))
      case _ =>
        val cell = decodeValue(value)
        temporalTransformerFor(pt).fold(cell)(_(cell))

  private def isTextAnnotation(annotation: LogicalTypeAnnotation): Boolean =
    annotation match
      case _: LogicalTypeAnnotation.StringLogicalTypeAnnotation |
          _: LogicalTypeAnnotation.EnumLogicalTypeAnnotation |
          _: LogicalTypeAnnotation.JsonLogicalTypeAnnotation =>
        true
      case _ => false

  /**
   * Decodes a parquet4s value of a STRUCT or standard LIST field (to any
   * depth) into CellValue.Struct / CellValue.Arr, decoding leaves by their
   * logical type like top-level columns. A group of another kind nested
   * inside (e.g. a MAP) decodes to Null with a one-time warning.
   */
  private[repositories] def decodeNested(
      value: Value,
      fieldType: Type,
      asElement: Boolean = false
  ): CellValue =
    value match
      case NullValue                  => CellValue.Null
      case _ if fieldType.isPrimitive => decodePrimitive(value, fieldType.asPrimitiveType)
      case _                          =>
        val group = fieldType.asGroupType
        (value, ParquetSchemaBuilder.listElement(group)) match
          case (list: ListParquetRecord, Some(elementType)) if isListGroup(group) =>
            val legacy = elementType eq group.getType(0)
            CellValue.Arr(list.iterator.map(decodeNested(_, elementType, legacy)).toVector)
          // A legacy list element whose one field is repeated (spec rule 3): a
          // struct holding that field's values as a list. Read with
          // withImplicitListsAnnotated, so the values arrive as a list.
          case (list: ListParquetRecord, _)
              if asElement && ParquetSchemaBuilder.implicitListElement(group).isDefined =>
            val inner = ParquetSchemaBuilder.implicitListElement(group).get
            CellValue.Struct(
              scala.collection.immutable.VectorMap(
                inner.getName -> CellValue.Arr(
                  list.iterator.map(decodeNested(_, inner, asElement = true)).toVector
                )
              )
            )
          case (record: RowParquetRecord, _) if isStructGroup(group, asElement) =>
            val byName = record.iterator.toMap
            CellValue.Struct(
              scala.collection.immutable.VectorMap.from(
                group.getFields.asScala.map { f =>
                  f.getName -> byName
                    .get(f.getName)
                    .fold[CellValue](CellValue.Null)(
                      decodeNested(_, f)
                    )
                }
              )
            )
          case _ =>
            warnUndecodable(group.getName)
            CellValue.Null
        end match

  private def warnUndecodable(name: String): Unit =
    if warnedVariants.add(s"nested:$name") then
      logger.warn(
        s"Column '$name' is a nested group type parqueteer can't decode (a MAP, or a " +
          "non-standard LIST layout) — emitting Null."
      )

  /**
   * Pre-compute a per-column transformer from the schema. Call once per file
   * and pass to applyTemporalTransformer for each row to avoid O(N×K) map
   * rebuilds (K = temporal column count, N = row count).
   */
  def buildTemporalTransformer(
      schema: MessageType
  ): Map[String, CellValue => CellValue] =
    schema.getFields.asScala
      .filter(_.isPrimitive)
      .flatMap(field => temporalTransformerFor(field.asPrimitiveType()).map(field.getName -> _))
      .toMap

  private def temporalTransformerFor(pt: PrimitiveType): Option[CellValue => CellValue] =
    Option(pt.getLogicalTypeAnnotation).flatMap {
      case _: LogicalTypeAnnotation.DateLogicalTypeAnnotation =>
        Some {
          case CellValue.I32(i) => CellValue.Date(java.time.LocalDate.ofEpochDay(i.toLong))
          case other            => other
        }
      case ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation =>
        ts.getUnit match
          case LogicalTypeAnnotation.TimeUnit.MILLIS =>
            Some {
              case CellValue.I64(l) => CellValue.Ts(java.time.Instant.ofEpochMilli(l))
              case other            => other
            }
          case LogicalTypeAnnotation.TimeUnit.MICROS =>
            Some {
              case CellValue.I64(l) => epochPlusSafe(l, ChronoUnit.MICROS)
              case other            => other
            }
          case LogicalTypeAnnotation.TimeUnit.NANOS =>
            Some {
              case CellValue.I64(l) => epochPlusSafe(l, ChronoUnit.NANOS)
              case other            => other
            }
      case _ => None
    }

  def applyTemporalTransformer(
      row: Map[String, CellValue],
      transformer: Map[String, CellValue => CellValue]
  ): Map[String, CellValue] =
    if transformer.isEmpty then row
    else row.map { case (k, v) => k -> transformer.get(k).fold(v)(_(v)) }

  def decodePageStore(
      pageStore: PageReadStore,
      fileSchema: MessageType,
      requestedSchema: MessageType,
      recordFilter: FilterCompat.Filter = FilterCompat.NOOP
  ): List[Map[String, CellValue]] =
    val columnIO =
      new ColumnIOFactory().getColumnIO(requestedSchema, fileSchema)
    val converter = new GroupRecordConverter(requestedSchema)
    // With a filter, read() returns null for each record the filter rejects.
    val recordReader = columnIO.getRecordReader(pageStore, converter, recordFilter)
    val rowCount     = pageStore.getRowCount
    val result       = List.newBuilder[Map[String, CellValue]]
    var i            = 0L
    while i < rowCount do
      val group = recordReader.read()
      if group != null then result += decodeGroup(group, requestedSchema)
      i += 1
    result.result()

  /**
   * Decodes value `r` of field `i` of a Group-API record by its schema type:
   * primitives by their logical type, STRUCT and standard LIST groups (to any
   * depth) into CellValue.Struct / CellValue.Arr. Matches decodeNested, the
   * parquet4s path, so sequential and parallel reads agree.
   */
  private def decodeGroupField(group: Group, i: Int, r: Int, fieldType: Type): CellValue =
    if fieldType.isPrimitive then decodePrimitiveAt(group, i, r, fieldType.asPrimitiveType)
    else
      val groupType = fieldType.asGroupType
      val inner     = group.getGroup(i, r)
      ParquetSchemaBuilder.listElement(groupType) match
        case Some(elementType) if isListGroup(groupType) =>
          val count = inner.getFieldRepetitionCount(0)
          if elementType eq groupType.getType(0) then
            // Legacy list: each value of the repeated field is one element.
            CellValue.Arr(
              Vector.tabulate(count)(j => decodeRepeatedValue(inner, 0, j, elementType))
            )
          else
            CellValue.Arr(Vector.tabulate(count) { j =>
              val wrapper = inner.getGroup(0, j)
              if wrapper.getFieldRepetitionCount(0) == 0 then CellValue.Null
              else decodeGroupField(wrapper, 0, 0, elementType)
            })
        case _ if ParquetSchemaBuilder.isPlainStruct(groupType) => decodeStruct(inner, groupType)
        case _                                                  =>
          warnUndecodable(groupType.getName)
          CellValue.Null
      end match

  // Value `r` of a repeated field that is a legacy list's element: a
  // primitive, a list, or a struct (a struct whose one field is repeated
  // holds that field's values as a list).
  private def decodeRepeatedValue(group: Group, i: Int, r: Int, elementType: Type): CellValue =
    if elementType.isPrimitive then decodePrimitiveAt(group, i, r, elementType.asPrimitiveType)
    else
      val g     = group.getGroup(i, r)
      val gType = elementType.asGroupType
      ParquetSchemaBuilder.implicitListElement(gType) match
        case Some(inner) =>
          CellValue.Struct(
            scala.collection.immutable.VectorMap(
              inner.getName -> CellValue.Arr(
                Vector.tabulate(g.getFieldRepetitionCount(0))(j =>
                  decodeRepeatedValue(g, 0, j, inner)
                )
              )
            )
          )
        case None if isListGroup(gType) => decodeGroupField(group, i, r, elementType)
        case None                       => decodeStruct(g, gType)

  private def decodeStruct(inner: Group, groupType: GroupType): CellValue =
    CellValue.Struct(
      scala.collection.immutable.VectorMap.from(
        groupType.getFields.asScala.zipWithIndex.map { (f, k) =>
          f.getName -> (
            if inner.getFieldRepetitionCount(k) == 0 then CellValue.Null
            else decodeGroupField(inner, k, 0, f)
          )
        }
      )
    )

  private def decodePrimitiveAt(group: Group, i: Int, r: Int, fieldType: PrimitiveType): CellValue =
    val logicalType = Option(fieldType.getLogicalTypeAnnotation)
    (fieldType.getPrimitiveTypeName, logicalType) match
      case (
            PrimitiveTypeName.INT32,
            Some(dec: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
          ) =>
        CellValue.Dec(
          scala.math.BigDecimal(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(group.getInteger(i, r).toLong),
              dec.getScale
            )
          )
        )
      case (
            PrimitiveTypeName.INT64,
            Some(dec: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
          ) =>
        CellValue.Dec(
          scala.math.BigDecimal(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(group.getLong(i, r)),
              dec.getScale
            )
          )
        )
      case (
            PrimitiveTypeName.INT32,
            Some(_: LogicalTypeAnnotation.DateLogicalTypeAnnotation)
          ) =>
        CellValue.Date(
          java.time.LocalDate.ofEpochDay(group.getInteger(i, r).toLong)
        )
      case (
            PrimitiveTypeName.INT64,
            Some(ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)
          ) if ts.getUnit == LogicalTypeAnnotation.TimeUnit.MILLIS =>
        CellValue.Ts(java.time.Instant.ofEpochMilli(group.getLong(i, r)))
      case (
            PrimitiveTypeName.INT64,
            Some(ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)
          ) if ts.getUnit == LogicalTypeAnnotation.TimeUnit.MICROS =>
        epochPlusSafe(group.getLong(i, r), ChronoUnit.MICROS)
      case (
            PrimitiveTypeName.INT64,
            Some(ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)
          ) if ts.getUnit == LogicalTypeAnnotation.TimeUnit.NANOS =>
        epochPlusSafe(group.getLong(i, r), ChronoUnit.NANOS)
      case (PrimitiveTypeName.INT32, _) =>
        CellValue.I32(group.getInteger(i, r))
      case (PrimitiveTypeName.INT64, _) =>
        CellValue.I64(group.getLong(i, r))
      case (PrimitiveTypeName.FLOAT, _) =>
        CellValue.F32(group.getFloat(i, r))
      case (PrimitiveTypeName.DOUBLE, _) =>
        CellValue.F64(group.getDouble(i, r))
      case (PrimitiveTypeName.BOOLEAN, _) =>
        CellValue.Bool(group.getBoolean(i, r))
      case (
            PrimitiveTypeName.BINARY,
            Some(dec: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
          ) =>
        CellValue.Dec(
          scala.math.BigDecimal(
            new java.math.BigDecimal(
              new java.math.BigInteger(group.getBinary(i, r).getBytes),
              dec.getScale
            )
          )
        )
      case (
            PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
            Some(dec: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
          ) =>
        CellValue.Dec(
          scala.math.BigDecimal(
            new java.math.BigDecimal(
              new java.math.BigInteger(group.getBinary(i, r).getBytes),
              dec.getScale
            )
          )
        )
      // Only STRING/ENUM/JSON-annotated BINARY is valid UTF-8 text; raw BINARY
      // must be returned as Bytes to avoid corrupting non-UTF-8 data on round-trip.
      case (
            PrimitiveTypeName.BINARY,
            Some(
              _: LogicalTypeAnnotation.StringLogicalTypeAnnotation |
              _: LogicalTypeAnnotation.EnumLogicalTypeAnnotation |
              _: LogicalTypeAnnotation.JsonLogicalTypeAnnotation
            )
          ) =>
        CellValue.Str(group.getBinary(i, r).toStringUsingUTF8)
      case (PrimitiveTypeName.BINARY, _) =>
        CellValue.Bytes(
          scala.collection.immutable.ArraySeq.unsafeWrapArray(group.getBinary(i, r).getBytes)
        )
      case (PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, _) =>
        CellValue.Bytes(
          scala.collection.immutable.ArraySeq.unsafeWrapArray(group.getBinary(i, r).getBytes)
        )
      case (PrimitiveTypeName.INT96, _) =>
        decodeInt96Binary(group.getInt96(i, r).getBytes)
      case _ => CellValue.Str(group.getValueToString(i, r))
    end match

  end decodePrimitiveAt

  def decodeGroup(
      group: Group,
      schema: MessageType
  ): Map[String, CellValue] =
    val builder =
      scala.collection.immutable.ListMap.newBuilder[String, CellValue]
    var i = 0
    while i < schema.getFieldCount do
      val fieldType = schema.getType(i)
      val name      = fieldType.getName
      val repCount  = group.getFieldRepetitionCount(i)
      val value     =
        if repCount == 0 then CellValue.Null
        else if fieldType.isPrimitive then
          if repCount > 1 && warnedVariants.add(s"repeated:$name") then
            logger.warn(
              s"Column '$name' has $repCount repeated values — only the first is returned. " +
                "Repeated primitive fields are not yet fully supported."
            )
          decodePrimitiveAt(group, i, 0, fieldType.asPrimitiveType)
        else
          try decodeGroupField(group, i, 0, fieldType)
          catch
            case ex: Exception =>
              if warnedVariants.add(s"group-layout:$name") then
                logger.warn(
                  s"Column '$name' has a group layout parqueteer can't decode — emitting Null. Cause: ${ex.getMessage}"
                )
              CellValue.Null
      builder += name -> value
      i += 1
    end while
    builder.result()
  end decodeGroup
end ParquetRecordDecoder
