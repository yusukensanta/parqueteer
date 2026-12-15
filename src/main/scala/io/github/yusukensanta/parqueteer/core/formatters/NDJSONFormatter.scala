package io.github.yusukensanta.parqueteer.core.formatters

import io.github.yusukensanta.parqueteer.core.models.{FileContent, FileMetadata, ParquetSchema}
import io.circe.Json

class NDJSONFormatter extends OutputFormatter:

  override def formatContent(
      content: FileContent,
      schema: Option[ParquetSchema]
  ): String =
    content.rows.map(row => JsonEncoder.encodeRow(row).noSpaces + "\n").mkString

  override def formatSchema(schema: ParquetSchema): String =
    schema.columns.map { col =>
      Json
        .obj(
          "name"        -> Json.fromString(col.name),
          "type"        -> Json.fromString(col.dataType),
          "optional"    -> Json.fromBoolean(col.isOptional),
          "compression" -> Json.fromString(col.compressionType)
        )
        .noSpaces + "\n"
    }.mkString

  override def formatMetadata(metadata: FileMetadata): String =
    import io.circe.syntax.*
    import io.github.yusukensanta.parqueteer.core.formatters.JSONFormatter.given
    metadata.asJson.noSpaces
