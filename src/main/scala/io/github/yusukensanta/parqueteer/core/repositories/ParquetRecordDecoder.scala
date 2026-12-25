package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{CellValue, RowColumns}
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

  // 12-byte Spark/Hive INT96 layout: bytes 0-7 = nanos of day (int64 LE), bytes 8-11 = Julian
  // day (int32 LE). Julian day 2440588 = 1970-01-01.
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

  private def isListGroup(g: GroupType): Boolean = ParquetSchemaBuilder.isListGroup(g)

  private def warnUndecodable(name: String): Unit =
    if warnedVariants.add(s"nested:$name") then logger.warn(undecodableMessage(name))

  // The column name comes from the file's footer: sanitized before it reaches a terminal.
  private[repositories] def undecodableMessage(name: String): String =
    s"Column '${CellValue.sanitizeInline(name)}' is a nested group type parqueteer can't decode " +
      "(a MAP, or a non-standard LIST layout) — emitting Null."

  // As undecodableMessage.
  private[repositories] def repeatedMessage(name: String, count: Int): String =
    s"Column '${CellValue.sanitizeInline(name)}' has $count repeated values — only the first is " +
      "returned. Repeated primitive fields are not yet fully supported."

  // As undecodableMessage; the cause can quote footer strings too.
  private[repositories] def groupLayoutMessage(name: String, cause: String): String =
    s"Column '${CellValue.sanitizeInline(name)}' has a group layout parqueteer can't decode — " +
      s"emitting Null. Cause: ${CellValue.sanitizeInline(String.valueOf(cause))}"

  /**
   * Decodes the rows of one row group that pass `recordFilter`, in order, stopping after `maxRows` of them.
   */
  def decodePageStore(
      pageStore: PageReadStore,
      fileSchema: MessageType,
      requestedSchema: MessageType,
      recordFilter: FilterCompat.Filter = FilterCompat.NOOP,
      maxRows: Long = Long.MaxValue
  ): List[Map[String, CellValue]] =
    val columnIO =
      new ColumnIOFactory().getColumnIO(requestedSchema, fileSchema)
    val converter = new GroupRecordConverter(requestedSchema)
    // With a filter, read() returns null for each record the filter rejects.
    val recordReader = columnIO.getRecordReader(pageStore, converter, recordFilter)
    val decodeRow    = rowDecoder(requestedSchema)
    val rowCount     = pageStore.getRowCount
    val result       = List.newBuilder[Map[String, CellValue]]
    var i            = 0L
    var kept         = 0L
    // Stop once `maxRows` rows are kept: a caller with a limit needs no more
    // of this row group, and decoding the rest would only be thrown away.
    while i < rowCount && kept < maxRows do
      val group = recordReader.read()
      if group != null then
        result += decodeRow(group)
        kept += 1
      i += 1
    result.result()

  /**
   * Decodes value `r` of field `i` of a Group-API record by its schema type:
   * primitives by their logical type, STRUCT and standard LIST groups (to any
   * depth) into CellValue.Struct / CellValue.Arr. Any other group (a MAP) is
   * Null, with a one-time warning.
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

  // Value `r` of a repeated field: a legacy list's element or a repeated
  // field in a record. A primitive, a list, or a struct.
  private def decodeRepeatedValue(group: Group, i: Int, r: Int, elementType: Type): CellValue =
    if elementType.isPrimitive then decodePrimitiveAt(group, i, r, elementType.asPrimitiveType)
    else if isListGroup(elementType.asGroupType) then decodeGroupField(group, i, r, elementType)
    else decodeStruct(group.getGroup(i, r), elementType.asGroupType)

  // A record's fields; a repeated field (outside a LIST) is a list of its
  // values, as pyarrow reads it.
  private def decodeStruct(inner: Group, groupType: GroupType): CellValue =
    CellValue.Struct(
      scala.collection.immutable.VectorMap.from(
        groupType.getFields.asScala.zipWithIndex.map { (f, k) =>
          val count = inner.getFieldRepetitionCount(k)
          f.getName -> (
            if f.isRepetition(Type.Repetition.REPEATED) then
              CellValue.Arr(Vector.tabulate(count)(j => decodeRepeatedValue(inner, k, j, f)))
            else if count == 0 then CellValue.Null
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

  /**
   * Decodes the records of one read, sequential or parallel. The rows share their column index, so get one decoder per
   * read, not one per record.
   */
  def rowDecoder(schema: MessageType): Group => Map[String, CellValue] =
    val columns = rowColumns(schema)
    group => columns.row(decodeFields(group, schema))

  /** The columns of rows read with `schema`, without those in `except`. */
  def rowColumns(schema: MessageType, except: Set[String] = Set.empty): RowColumns =
    new RowColumns(schema.getFields.asScala.map(_.getName).filterNot(except).toArray)

  private def decodeFields(group: Group, schema: MessageType): Array[CellValue] =
    val values = new Array[CellValue](schema.getFieldCount)
    var i      = 0
    while i < values.length do
      val fieldType = schema.getType(i)
      val name      = fieldType.getName
      val repCount  = group.getFieldRepetitionCount(i)
      values(i) =
        if repCount == 0 then CellValue.Null
        else if fieldType.isPrimitive then
          if repCount > 1 && warnedVariants.add(s"repeated:$name") then
            logger.warn(repeatedMessage(name, repCount))
          decodePrimitiveAt(group, i, 0, fieldType.asPrimitiveType)
        else
          try decodeGroupField(group, i, 0, fieldType)
          catch
            case ex: Exception =>
              if warnedVariants.add(s"group-layout:$name") then
                logger.warn(groupLayoutMessage(name, ex.getMessage))
              CellValue.Null
      i += 1
    end while
    values
  end decodeFields
end ParquetRecordDecoder
