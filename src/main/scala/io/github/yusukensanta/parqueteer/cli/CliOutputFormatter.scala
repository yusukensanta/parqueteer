package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.{
  CellValue,
  ColumnInfo,
  FileStats,
  ParquetFile,
  RowGroupInfo,
  SchemaDiff
}
import io.circe.Json
import io.circe.syntax.*
import io.github.yusukensanta.parqueteer.core.formatters.JSONFormatter.given

private[cli] object CliOutputFormatter:

  def formatInfoJson(file: ParquetFile, verbose: Boolean = false): String =
    file.metadata.fold(Json.obj().spaces2) { m =>
      val base = Json.obj(
        "fileSize"        -> Json.fromLong(m.fileSize),
        "compressionType" -> m.compressionType
          .fold(Json.Null)(Json.fromString),
        "rows"             -> file.schema.fold(Json.Null)(s => Json.fromLong(s.totalRowCount)),
        "rowGroups"        -> file.schema.fold(Json.Null)(s => Json.fromLong(s.rowGroupCount)),
        "columns"          -> file.schema.fold(Json.Null)(s => Json.fromInt(s.columns.size)),
        "createdAt"        -> m.createdAt.fold(Json.Null)(t => Json.fromString(t.toString)),
        "modifiedAt"       -> m.modifiedAt.fold(Json.Null)(t => Json.fromString(t.toString)),
        "compressionRatio" -> m.compressionRatio
          .fold(Json.Null)(Json.fromDoubleOrNull),
        "avgRowGroupSizeBytes" -> m.avgRowGroupSizeBytes
          .fold(Json.Null)(Json.fromLong),
        "version"   -> Json.fromString(m.version),
        "createdBy" -> m.createdBy.fold(Json.Null)(Json.fromString)
      )
      if verbose && file.rowGroups.nonEmpty then
        base
          .deepMerge(
            Json.obj(
              "rowGroupDetails" -> Json.fromValues(
                file.rowGroups.map { rg =>
                  Json.obj(
                    "index"             -> Json.fromInt(rg.index),
                    "rowCount"          -> Json.fromLong(rg.rowCount),
                    "compressedBytes"   -> Json.fromLong(rg.compressedBytes),
                    "uncompressedBytes" -> Json.fromLong(rg.uncompressedBytes)
                  )
                }
              )
            )
          )
          .spaces2
      else base.spaces2
    }

  def formatRowGroupsTable(rowGroups: List[RowGroupInfo]): String =
    val header =
      f"${"#"}%5s ${"Rows"}%12s ${"Compressed"}%14s ${"Uncompressed"}%14s"
    val sep  = "-" * header.length
    val rows = rowGroups.map { rg =>
      f"${rg.index}%5d ${rg.rowCount}%12d ${formatBytesForDisplay(rg.compressedBytes)}%14s ${formatBytesForDisplay(rg.uncompressedBytes)}%14s"
    }
    (header :: sep :: rows).mkString("\n")

  // Additive to the compact `dataType`: physical type, structured logical type
  // annotation and legacy converted type. `dataType` is left untouched because
  // schema contracts are written and read in that form.
  private def physicalAndLogicalFields(c: ColumnInfo): List[(String, Json)] =
    List(
      "physicalType"       -> Json.fromString(c.physicalType),
      "typeLength"         -> c.typeLength.fold(Json.Null)(Json.fromInt),
      "logicalType"        -> c.logicalType.fold(Json.Null)(_.asJson),
      "convertedType"      -> c.convertedType.fold(Json.Null)(Json.fromString),
      "groups"             -> c.groups.asJson,
      "fieldId"            -> c.fieldId.fold(Json.Null)(Json.fromInt),
      "maxDefinitionLevel" -> Json.fromInt(c.maxDefinitionLevel),
      "maxRepetitionLevel" -> Json.fromInt(c.maxRepetitionLevel)
    )

  def formatSchemaJson(file: ParquetFile): String =
    file.schema.fold(Json.obj().spaces2) { s =>
      Json
        .obj(
          "totalRowCount" -> Json.fromLong(s.totalRowCount),
          "rowGroupCount" -> Json.fromLong(s.rowGroupCount),
          "columns"       -> Json.fromValues(s.columns.map { c =>
            Json.fromFields(
              List(
                "name"      -> Json.fromString(c.name),
                "dataType"  -> Json.fromString(c.dataType),
                "optional"  -> Json.fromBoolean(c.isOptional),
                "encodings" -> Json.fromValues(c.encodings.map(Json.fromString))
              ) ++ physicalAndLogicalFields(c)
            )
          })
        )
        .spaces2
    }

  def formatStatsTable(stats: FileStats): String =
    val sb = new StringBuilder
    sb.append(
      s"Stats: ${stats.totalRows} rows, ${stats.rowGroupCount} row groups\n\n"
    )
    val header =
      f"${"Column"}%-30s ${"Type"}%-18s ${"Nulls"}%10s ${"Null%"}%7s ${"Min"}%-20s ${"Max"}%-20s"
    sb.append(header + "\n")
    sb.append("-" * header.length + "\n")
    stats.columns.foreach { col =>
      val nulls   = if col.nullCount < 0 then "n/a" else col.nullCount.toString
      val nullPct =
        if col.nullCount < 0 || stats.totalRows == 0 then "n/a"
        else f"${col.nullCount.toDouble / stats.totalRows * 100}%.1f%%"
      // Names and min/max statistics come from the file footer.
      val min  = col.minValue.fold("n/a")(CellValue.sanitizeInline)
      val max  = col.maxValue.fold("n/a")(CellValue.sanitizeInline)
      val name = CellValue.sanitizeInline(col.name)
      val tpe  = CellValue.sanitizeInline(col.dataType)
      sb.append(
        f"${name}%-30s ${tpe}%-18s ${nulls}%10s ${nullPct}%7s ${min}%-20s ${max}%-20s\n"
      )
    }
    sb.toString.stripTrailing()

  def formatStatsJson(stats: FileStats): String =
    Json
      .obj(
        "totalRows"     -> Json.fromLong(stats.totalRows),
        "rowGroupCount" -> Json.fromLong(stats.rowGroupCount),
        "columns"       -> Json.fromValues(stats.columns.map { col =>
          val nullPct =
            if col.nullCount < 0 || stats.totalRows == 0 then Json.Null
            else
              Json.fromDoubleOrNull(
                col.nullCount.toDouble / stats.totalRows * 100
              )
          Json.obj(
            "name"      -> Json.fromString(col.name),
            "dataType"  -> Json.fromString(col.dataType),
            "nullCount" -> (if col.nullCount < 0 then Json.Null
                            else Json.fromLong(col.nullCount)),
            "nullPercent" -> nullPct,
            "minValue"    -> col.minValue.fold(Json.Null)(Json.fromString),
            "maxValue"    -> col.maxValue.fold(Json.Null)(Json.fromString)
          )
        })
      )
      .spaces2

  def formatSchemaDiffTable(
      file1: String,
      file2: String,
      diff: SchemaDiff
  ): String =
    val sb = new StringBuilder
    sb.append(s"Schema diff: $file1 → $file2\n")

    if diff.identical then sb.append("Schemas are identical.")
    else
      diff.removed.foreach { c =>
        val opt = if c.isOptional then "optional" else "required"
        sb.append(s"- ${CellValue.sanitizeInline(c.name)} (${c.dataType}, $opt)\n")
      }
      diff.added.foreach { c =>
        val opt = if c.isOptional then "optional" else "required"
        sb.append(s"+ ${CellValue.sanitizeInline(c.name)} (${c.dataType}, $opt)\n")
      }
      diff.changed.foreach { c =>
        val fromOpt = if c.fromOptional then "optional" else "required"
        val toOpt   = if c.toOptional then "optional" else "required"
        if c.fromType != c.toType && c.fromOptional != c.toOptional then
          sb.append(
            s"~ ${CellValue.sanitizeInline(c.name)}: ${c.fromType} $fromOpt → ${c.toType} $toOpt\n"
          )
        else if c.fromType != c.toType then
          sb.append(s"~ ${CellValue.sanitizeInline(c.name)}: ${c.fromType} → ${c.toType}\n")
        else sb.append(s"~ ${CellValue.sanitizeInline(c.name)}: $fromOpt → $toOpt\n")
      }
      if diff.unchanged.nonEmpty then
        sb.append(s"= ${diff.unchanged.map(CellValue.sanitizeInline).mkString(", ")}")

    // Column names come from the files' footers; strip terminal control codes.
    CellValue.sanitizeTerminal(sb.toString.stripTrailing())

  end formatSchemaDiffTable

  def formatSchemaDiffJson(diff: SchemaDiff): String =
    def colJson(c: ColumnInfo) =
      Json.obj(
        "name"     -> Json.fromString(c.name),
        "type"     -> Json.fromString(c.dataType),
        "optional" -> Json.fromBoolean(c.isOptional)
      )

    Json
      .obj(
        "identical" -> Json.fromBoolean(diff.identical),
        "added"     -> Json.fromValues(diff.added.map(colJson)),
        "removed"   -> Json.fromValues(diff.removed.map(colJson)),
        "changed"   -> Json.fromValues(diff.changed.map { c =>
          Json.obj(
            "name"          -> Json.fromString(c.name),
            "from_type"     -> Json.fromString(c.fromType),
            "to_type"       -> Json.fromString(c.toType),
            "from_optional" -> Json.fromBoolean(c.fromOptional),
            "to_optional"   -> Json.fromBoolean(c.toOptional)
          )
        }),
        "unchanged" -> Json.fromValues(diff.unchanged.map(Json.fromString))
      )
      .spaces2

  def formatCountJson(count: Long): String =
    Json.obj("count" -> Json.fromLong(count)).spaces2

  def formatBytesForDisplay(bytes: Long): String =
    io.github.yusukensanta.parqueteer.core.util.ByteFormatter.format(bytes)
end CliOutputFormatter
