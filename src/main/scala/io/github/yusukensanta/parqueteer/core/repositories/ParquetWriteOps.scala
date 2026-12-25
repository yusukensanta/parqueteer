package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.{CellValue, CompressionType, ParqueteerError}
import io.github.yusukensanta.parqueteer.core.util.SafeLogger
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{
  GroupType,
  LogicalTypeAnnotation,
  MessageType,
  PrimitiveType,
  Type
}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import scala.jdk.CollectionConverters.*
import org.apache.parquet.example.data.Group
import java.util.Locale

private[repositories] object ParquetWriteOps:
  private val logger = SafeLogger(getClass)

  private val decimalCoercionWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private val longToDoubleWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private val intToFloatWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private val longToFloatWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private val doubleToFloatWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  private val binaryMismatchWarnedCols =
    io.github.yusukensanta.parqueteer.core.util.BoundedWarnSet()

  // Parquet DECIMAL precision is bounded to [1, MaxDecimalPrecision]. Precompute
  // 10^p for each p so the per-row BINARY DECIMAL precision guard avoids
  // repeated allocation.  Array size is derived from the shared constant so the
  // guard and the schema builder stay in sync if the ceiling ever changes.
  private val decimalMaxUnscaled: Array[java.math.BigInteger] =
    Array.tabulate(ParquetSchemaBuilder.MaxDecimalPrecision + 1)(
      java.math.BigInteger.TEN.pow
    )

  /**
   * Converts a parsed input value to the representation its target column
   * needs when the two differ. That happens when the write schema is given
   * explicitly (`--schema`) instead of being inferred from these same values,
   * and when inference widens a column (e.g. INT64 + DECIMAL → DECIMAL).
   * Well-defined conversions are applied (INT64→INT32 in range, numbers →
   * DECIMAL, ISO text → DATE/TIMESTAMP, DATE → TIMESTAMP at UTC midnight,
   * numeric/boolean text → number/boolean); anything else fails with a
   * message naming the column instead of a ClassCastException deep inside
   * the parquet writer. BINARY/STRING columns accept any value (written as
   * its display text, as before).
   */
  private[repositories] def coerceForField(
      key: String,
      value: CellValue,
      field: PrimitiveType
  ): CellValue =
    import CellValue.*
    def mismatch: Nothing =
      throw new IllegalArgumentException(
        s"Column '$key': cannot write ${value.getClass.getSimpleName.toLowerCase(Locale.ROOT)} value " +
          s"'${value.display}' to a ${FooterReader.logicalTypeName(field.getPrimitiveTypeName, field.getLogicalTypeAnnotation)} column"
      )
    def parsed[A](text: String)(f: String => A): A =
      scala.util.Try(f(text.trim)).getOrElse(mismatch)

    Option(field.getLogicalTypeAnnotation) match
      case Some(_: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) =>
        value match
          case Dec(_)                              => value
          case I32(i)                              => Dec(BigDecimal(i))
          case I64(l)                              => Dec(BigDecimal(l))
          case F64(d) if !d.isNaN && !d.isInfinite => Dec(BigDecimal(d))
          case F32(f) if !f.isNaN && !f.isInfinite => Dec(BigDecimal(f.toString))
          case Str(text)                           => Dec(parsed(text)(BigDecimal(_)))
          case _                                   => mismatch
      case Some(_: LogicalTypeAnnotation.DateLogicalTypeAnnotation) =>
        value match
          case Date(_)   => value
          case Str(text) => Date(parsed(text)(java.time.LocalDate.parse))
          case _         => mismatch
      case Some(_: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) =>
        value match
          case Ts(_)     => value
          case Date(d)   => Ts(d.atStartOfDay(java.time.ZoneOffset.UTC).toInstant)
          case Str(text) => Ts(parsed(text)(java.time.Instant.parse))
          case _         => mismatch
      case _ =>
        field.getPrimitiveTypeName match
          case PrimitiveTypeName.BINARY | PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY => value
          case PrimitiveTypeName.INT32                                           =>
            value match
              case I32(_)                 => value
              case I64(l) if l.isValidInt => I32(l.toInt)
              case Str(text)              => I32(parsed(text)(_.toInt))
              case _                      => mismatch
          case PrimitiveTypeName.INT64 =>
            value match
              case I32(_) | I64(_) | Ts(_) => value
              case Str(text)               => I64(parsed(text)(_.toLong))
              case _                       => mismatch
          case PrimitiveTypeName.DOUBLE | PrimitiveTypeName.FLOAT =>
            value match
              case I32(_) | I64(_) | F64(_) | F32(_) | Dec(_) => value
              case Str(text)                                  => F64(parsed(text)(_.toDouble))
              case _                                          => mismatch
          case PrimitiveTypeName.BOOLEAN =>
            value match
              case Bool(_)   => value
              case Str(text) =>
                text.trim.toLowerCase(Locale.ROOT) match
                  case "true"  => Bool(true)
                  case "false" => Bool(false)
                  case _       => mismatch
              case _ => mismatch
          case _ => value
    end match

  end coerceForField

  def writeRowToGroup(
      group: Group,
      row: Map[String, CellValue],
      schema: MessageType
  ): Unit = writeFields(group, row, schema, "")

  // Writes one row, or one STRUCT value's fields, into `group`. `prefix` is
  // the dotted path of the enclosing struct ("" at the top level), so errors
  // name the nested field ("address.city").
  private def writeFields(
      group: Group,
      row: Map[String, CellValue],
      schema: GroupType,
      prefix: String
  ): Unit =
    // A REQUIRED column with no value would otherwise surface as an opaque
    // writer error; name the column instead.
    schema.getFields.asScala.foreach { f =>
      if f.getRepetition == Repetition.REQUIRED &&
        row.get(f.getName).forall(_ == CellValue.Null)
      then
        throw new ParqueteerError.RowSchemaMismatchException(
          s"Column '${prefix + f.getName}' is required (non-nullable) in the write schema but a row has no value for it"
        )
    }
    row.foreach { case (name, rawValue) =>
      if rawValue != CellValue.Null then
        val key        = prefix + name
        val fieldIndex =
          try schema.getFieldIndex(name)
          catch
            case _: org.apache.parquet.io.InvalidRecordException =>
              throw new ParqueteerError.RowSchemaMismatchException(
                s"Column '$key' in input row is not in the write schema (inferred from the input, or given with --schema). All rows must use the schema's columns."
              )
        writeValue(group, fieldIndex, key, rawValue, schema.getType(fieldIndex))
    }

  /** Writes a non-null value into field `fieldIndex` of `group`. */
  private def writeValue(
      group: Group,
      fieldIndex: Int,
      key: String,
      rawValue: CellValue,
      fieldType: Type
  ): Unit =
    if fieldType.isPrimitive then
      writePrimitive(group, fieldIndex, key, rawValue, fieldType.asPrimitiveType())
    else
      val groupType   = fieldType.asGroupType()
      val listElement =
        Option.when(
          groupType.getLogicalTypeAnnotation.isInstanceOf[
            LogicalTypeAnnotation.ListLogicalTypeAnnotation
          ]
        )(ParquetSchemaBuilder.standardListElement(groupType))
      (listElement, rawValue) match
        case (Some(Some(elementType)), CellValue.Arr(items)) =>
          val list = group.addGroup(fieldIndex)
          items.foreach { item =>
            // Every element gets its repeated wrapper; a null element is a
            // wrapper with no value, so nulls keep their position.
            val wrapper = list.addGroup(0)
            if item != CellValue.Null then writeValue(wrapper, 0, s"$key[]", item, elementType)
            else if elementType.isRepetition(Repetition.REQUIRED) then
              throw new ParqueteerError.RowSchemaMismatchException(
                s"Column '$key' has a null list element but its elements are required"
              )
          }
        case (None, CellValue.Struct(fields)) if ParquetSchemaBuilder.isPlainStruct(groupType) =>
          writeFields(group.addGroup(fieldIndex), fields, groupType, s"$key.")
        case _ =>
          val kind =
            if listElement.isDefined then "LIST"
            else if ParquetSchemaBuilder.isPlainStruct(groupType) then "STRUCT"
            else "nested"
          throw new IllegalArgumentException(
            s"Column '$key': cannot write ${rawValue.getClass.getSimpleName.toLowerCase(Locale.ROOT)} value " +
              s"'${rawValue.display}' to a $kind column"
          )
    end if
  end writeValue

  private def writePrimitive(
      group: Group,
      fieldIndex: Int,
      key: String,
      rawValue: CellValue,
      fieldType: PrimitiveType
  ): Unit =
    val value         = coerceForField(key, rawValue, fieldType)
    val isBinaryField =
      fieldType.getPrimitiveTypeName == PrimitiveTypeName.BINARY
    value match
      case CellValue.Str(s)   => group.add(fieldIndex, s)
      case CellValue.Null     => ()
      case CellValue.Bytes(b) =>
        group.add(fieldIndex, Binary.fromConstantByteArray(b.toArray))
      case CellValue.Dec(bd) =>
        Option(fieldType.getLogicalTypeAnnotation) match
          case Some(
                dec: LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
              ) =>
            val scale  = dec.getScale
            val scaled =
              bd.setScale(scale, scala.math.BigDecimal.RoundingMode.HALF_UP)
            val unscaled  = scaled.underlying().unscaledValue()
            val precision = dec.getPrecision
            if precision >= decimalMaxUnscaled.length then
              throw new IllegalArgumentException(
                s"Column '$key': DECIMAL precision $precision exceeds the maximum " +
                  s"supported (${decimalMaxUnscaled.length - 1}). " +
                  "This Parquet file was written with a non-standard schema."
              )
            val maxUnscaled = decimalMaxUnscaled(precision)
            if unscaled.abs().compareTo(maxUnscaled) >= 0 then
              throw new IllegalArgumentException(
                s"Column '$key': DECIMAL value $bd (unscaled $unscaled) exceeds " +
                  s"declared precision $precision — value may have been rounded out of range. " +
                  s"Use a wider DECIMAL(p,s) type."
              )
            fieldType.getPrimitiveTypeName match
              case PrimitiveTypeName.INT32 =>
                try group.add(fieldIndex, unscaled.intValueExact())
                catch
                  case _: ArithmeticException =>
                    throw new IllegalArgumentException(
                      s"Column '$key': DECIMAL value $bd (unscaled $unscaled at scale $scale) " +
                        "overflows INT32 range. Use DECIMAL(p,s) with p≤9, or widen the schema type."
                    )
              case PrimitiveTypeName.INT64 =>
                try group.add(fieldIndex, unscaled.longValueExact())
                catch
                  case _: ArithmeticException =>
                    throw new IllegalArgumentException(
                      s"Column '$key': DECIMAL value $bd (unscaled $unscaled at scale $scale) " +
                        "overflows INT64 range. Use DECIMAL(p,s) with p≤18, or widen the schema type."
                    )
              case PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY =>
                // BigInteger.toByteArray() produces the minimal
                // big-endian two's-complement representation, which is
                // almost always shorter than the field's declared fixed
                // length (ParquetSchemaBuilder sizes that length to the
                // column's full DECIMAL precision, not this specific
                // value) — sign-extend on the left to pad it out exactly.
                val declaredLength = fieldType.getTypeLength
                val raw            = unscaled.toByteArray
                if raw.length > declaredLength then
                  throw new IllegalArgumentException(
                    s"Column '$key': DECIMAL value $bd (unscaled $unscaled) needs " +
                      s"${raw.length} bytes but the field's declared FIXED_LEN_BYTE_ARRAY " +
                      s"length is $declaredLength. This Parquet file was written with a " +
                      "non-standard schema."
                  )
                val padded =
                  if raw.length == declaredLength then raw
                  else
                    val signByte: Byte =
                      if unscaled.signum < 0 then 0xff.toByte else 0x00.toByte
                    val out = Array.fill[Byte](declaredLength)(signByte)
                    System.arraycopy(
                      raw,
                      0,
                      out,
                      declaredLength - raw.length,
                      raw.length
                    )
                    out
                group.add(fieldIndex, Binary.fromConstantByteArray(padded))
              case _ =>
                group.add(
                  fieldIndex,
                  Binary.fromConstantByteArray(unscaled.toByteArray)
                )
            end match
          case _ =>
            if decimalCoercionWarnedCols.add(key) then
              logger.warn(
                s"Writing DECIMAL to non-DECIMAL column '$key' as DOUBLE — precision may be lost " +
                  "for values with more than 15 significant digits."
              )
            group.add(fieldIndex, bd.toDouble)
      // A nested value in a STRING column (inference widened a column that
      // mixes objects/arrays with scalars) is written as its JSON text; the
      // inference already warned about the widening.
      case CellValue.Struct(_) | CellValue.Arr(_) if isBinaryField =>
        group.add(fieldIndex, value.display)
      case _ if isBinaryField =>
        if binaryMismatchWarnedCols.add(key) then
          logger.warn(
            s"Coercing ${value.getClass.getSimpleName} to string for BINARY column '$key' — schema type mismatch."
          )
        group.add(fieldIndex, value.display)
      case CellValue.I32(i) =>
        fieldType.getPrimitiveTypeName match
          case PrimitiveTypeName.DOUBLE => group.add(fieldIndex, i.toDouble)
          case PrimitiveTypeName.FLOAT  =>
            // Int values outside (-2^24, 2^24) cannot be represented exactly as Float (23-bit mantissa).
            if (i > 16777216 || i < -16777216) &&
              intToFloatWarnedCols.add(key)
            then
              logger.warn(
                s"Column '$key': Int value $i exceeds Float precision range (|value| > 2^24) — " +
                  "coercing to FLOAT loses precision. Consider using DOUBLE schema for this column."
              )
            group.add(fieldIndex, i.toFloat)
          case PrimitiveTypeName.INT64 => group.add(fieldIndex, i.toLong)
          case _                       => group.add(fieldIndex, i)
      case CellValue.I64(l) =>
        fieldType.getPrimitiveTypeName match
          case PrimitiveTypeName.DOUBLE =>
            // Long values outside (-2^53, 2^53) cannot be represented exactly as Double.
            if (l > 9007199254740992L || l < -9007199254740992L) &&
              longToDoubleWarnedCols.add(key)
            then
              logger.warn(
                s"Column '$key': Long value $l exceeds Double precision range (|value| > 2^53) — " +
                  "coercing to DOUBLE loses precision. Schema widening produced DOUBLE from a " +
                  "mixed integer/float column; consider using consistent numeric types."
              )
            group.add(fieldIndex, l.toDouble)
          case PrimitiveTypeName.FLOAT =>
            // Long values outside (-2^24, 2^24) cannot be represented exactly as Float (23-bit mantissa).
            if (l > 16777216L || l < -16777216L) &&
              longToFloatWarnedCols.add(key)
            then
              logger.warn(
                s"Column '$key': Long value $l exceeds Float precision range (|value| > 2^24) — " +
                  "coercing to FLOAT loses precision. Consider using DOUBLE schema for this column."
              )
            group.add(fieldIndex, l.toFloat)
          case _ => group.add(fieldIndex, l)
      case CellValue.F64(d) =>
        if fieldType.getPrimitiveTypeName == PrimitiveTypeName.FLOAT then
          // Double values outside ±Float.MaxValue overflow to ±Infinity; NaN stays NaN.
          if (d.isNaN || d > Float.MaxValue.toDouble || d < -Float.MaxValue.toDouble) &&
            doubleToFloatWarnedCols.add(key)
          then
            logger.warn(
              s"Column '$key': Double value $d cannot be faithfully cast to Float — " +
                "coercing to FLOAT produces NaN or ±Infinity. Consider using DOUBLE schema for this column."
            )
          group.add(fieldIndex, d.toFloat)
        else group.add(fieldIndex, d)
      case CellValue.F32(f) =>
        if fieldType.getPrimitiveTypeName == PrimitiveTypeName.DOUBLE then
          group.add(fieldIndex, f.toDouble)
        else group.add(fieldIndex, f)
      case CellValue.Bool(b)                      => group.add(fieldIndex, b)
      case CellValue.Struct(_) | CellValue.Arr(_) =>
        throw new IllegalArgumentException(
          s"Column '$key': cannot write ${value.getClass.getSimpleName.toLowerCase(Locale.ROOT)} value " +
            s"'${value.display}' to a ${FooterReader.logicalTypeName(fieldType.getPrimitiveTypeName, fieldType.getLogicalTypeAnnotation)} column"
        )
      case CellValue.Date(d) =>
        val fieldName = key
        val asInt     =
          try Math.toIntExact(d.toEpochDay)
          catch
            case _: ArithmeticException =>
              throw new IllegalArgumentException(
                s"Date value '$d' for column '$fieldName' overflows INT32 epoch-day range (~year 5,881,580 max)"
              )
        group.add(fieldIndex, asInt)
      case CellValue.Ts(i) =>
        val timeUnit = Option(fieldType.getLogicalTypeAnnotation).collect {
          case ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation =>
            ts.getUnit
        }
        val fieldName = key
        val encoded   = timeUnit match
          case Some(LogicalTypeAnnotation.TimeUnit.MICROS) =>
            try
              Math.addExact(
                Math.multiplyExact(i.getEpochSecond, 1_000_000L),
                i.getNano / 1000L
              )
            catch
              case _: ArithmeticException =>
                throw new IllegalArgumentException(
                  s"Timestamp value '$i' for column '$fieldName' overflows INT64 microsecond range"
                )
          case Some(LogicalTypeAnnotation.TimeUnit.NANOS) =>
            try
              Math.addExact(
                Math.multiplyExact(i.getEpochSecond, 1_000_000_000L),
                i.getNano.toLong
              )
            catch
              case _: ArithmeticException =>
                throw new IllegalArgumentException(
                  s"Timestamp value '$i' for column '$fieldName' overflows INT64 nanosecond range"
                )
          case _ => i.toEpochMilli
        group.add(fieldIndex, encoded)
    end match

  end writePrimitive

  def convertCompressionType(
      compressionType: CompressionType
  ): CompressionCodecName =
    compressionType match
      case CompressionType.Uncompressed => CompressionCodecName.UNCOMPRESSED
      case CompressionType.Snappy       => CompressionCodecName.SNAPPY
      case CompressionType.Gzip         => CompressionCodecName.GZIP
      case CompressionType.Lzo          => CompressionCodecName.LZO
      case CompressionType.Brotli       => CompressionCodecName.BROTLI
      case CompressionType.Lz4          => CompressionCodecName.LZ4
      case CompressionType.Zstd         => CompressionCodecName.ZSTD
end ParquetWriteOps
