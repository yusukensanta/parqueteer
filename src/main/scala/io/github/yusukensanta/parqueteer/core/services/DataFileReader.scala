package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.{CellValue, InputFormat, RowColumns}
import io.github.yusukensanta.parqueteer.core.parsers.{CsvParser, LTSVParser, TypeInferrer}
import io.github.yusukensanta.parqueteer.core.util.RowLimiter
import scala.util.{Failure, Try, Using}

private[services] object DataFileReader:

  def readJsonFile(path: String): Try[List[Map[String, CellValue]]] = Try {
    parseJsonContent(
      java.nio.file.Files.readString(
        java.nio.file.Paths.get(path),
        java.nio.charset.StandardCharsets.UTF_8
      )
    )
  }

  /**
   * Dispatches to the streaming reader for a line-oriented format. JSON arrays
   * aren't streamable (see InputFormat.isStreamable) and are rejected here.
   */
  def withRows[A](format: InputFormat, path: String, maxRows: Option[Long])(
      f: Iterator[Map[String, CellValue]] => A
  ): Try[A] =
    format match
      case InputFormat.NDJson => withNdjsonRows(path, maxRows)(f)
      case InputFormat.Csv    => withCsvRows(path, maxRows)(f)
      case InputFormat.Ltsv   => withLtsvRows(path, maxRows)(f)
      case InputFormat.Json   =>
        Failure(
          new IllegalArgumentException("JSON array input cannot be streamed row by row")
        )

  def readNdjsonFile(
      path: String,
      maxRows: Option[Long]
  ): Try[List[Map[String, CellValue]]] =
    withNdjsonRows(path, maxRows)(_.toList)

  def readCsvFile(
      path: String,
      maxRows: Option[Long] = None
  ): Try[List[Map[String, CellValue]]] =
    withCsvRows(path, maxRows)(_.toList)

  def readLtsvFile(
      path: String,
      maxRows: Option[Long]
  ): Try[List[Map[String, CellValue]]] =
    withLtsvRows(path, maxRows)(_.toList)

  // ── Streaming (two-pass write) helpers ──────────────────────────────────
  //
  // Each opens its source fresh and hands the caller a row Iterator scoped to
  // the callback — used twice per two-pass write (once to infer a schema,
  // once to stream rows into the writer) so both passes see identical rows
  // under identical maxRows limiting.

  def withNdjsonRows[A](path: String, maxRows: Option[Long])(
      f: Iterator[Map[String, CellValue]] => A
  ): Try[A] =
    Using(scala.io.Source.fromFile(path, "UTF-8")) { source =>
      // Limit parsed rows, not raw lines: blank lines are skipped by the parser
      // and must not count against maxRows. The iterator is lazy, so lines past
      // the limit are never read or parsed.
      f(RowLimiter.limitIterator(parseNdjsonLinesIterator(source.getLines()), maxRows))
    }

  def withLtsvRows[A](path: String, maxRows: Option[Long])(
      f: Iterator[Map[String, CellValue]] => A
  ): Try[A] =
    Using(scala.io.Source.fromFile(path, "UTF-8")) { source =>
      // Limit parsed rows, not raw lines (see withNdjsonRows).
      f(RowLimiter.limitIterator(LTSVParser.parseLines(source.getLines()), maxRows))
    }

  def withCsvRows[A](path: String, maxRows: Option[Long])(
      f: Iterator[Map[String, CellValue]] => A
  ): Try[A] =
    Using(scala.io.Source.fromFile(path, "UTF-8")) { source =>
      val records = CsvParser.parseRecords(source.reader())
      val rows    = CsvParser.rowsToMaps(records)
      val limited = RowLimiter.limitIterator(rows, maxRows)
      f(limited)
    }

  def readFromStdin(
      inputFormat: InputFormat,
      stdin: java.io.InputStream = System.in
  ): Try[List[Map[String, CellValue]]] = Try {
    val content =
      Using.resource(
        scala.io.Source.fromInputStream(stdin)(using scala.io.Codec.UTF8)
      )(_.mkString)
    inputFormat match
      case InputFormat.Json   => parseJsonContent(content)
      case InputFormat.NDJson => parseNdjsonContent(content)
      case InputFormat.Csv    => parseCsvContent(content)
      case InputFormat.Ltsv   => parseLtsvContent(content)
  }

  def parseLtsvContent(
      content: String
  ): List[Map[String, CellValue]] =
    LTSVParser.parse(content)

  /**
   * Deepest object/array nesting a JSON input value may have. Bounds the
   * recursion here and in schema inference, writing and reading, so a
   * pathological input fails with a clear error instead of a stack overflow.
   */
  val MaxNestingDepth = 64

  private[services] def coerceJsonValue(j: io.circe.Json): CellValue = coerceJsonValue(j, 0)

  private def coerceJsonValue(j: io.circe.Json, depth: Int): CellValue =
    if j.isString then
      TypeInferrer
        .inferJsonString(j.asString.get)
    else if j.isNumber then
      val n   = j.asNumber.get
      val raw = j.noSpaces
      if raw.contains('.') then
        n.toBigDecimal
          .map { bd =>
            val isWhole        = bd.underlying.stripTrailingZeros.scale <= 0
            val tooLargeForF64 = bd.abs > BigDecimal(9007199254740992L)
            if isWhole && tooLargeForF64 then
              n.toLong
                .map(CellValue.I64.apply)
                .getOrElse(CellValue.Dec(bd.setScale(0)))
            else if !isWhole && tooLargeForF64 then CellValue.Dec(bd)
            else if isWhole && (raw.contains('e') || raw.contains('E')) then
              val eIdx            = raw.indexWhere(c => c == 'e' || c == 'E')
              val mantissa        = raw.take(eIdx)
              val dotIdx          = mantissa.indexOf('.')
              val mantissaIsWhole =
                dotIdx < 0 || mantissa.drop(dotIdx + 1).forall(_ == '0')
              if mantissaIsWhole then
                n.toLong
                  .map(CellValue.I64.apply)
                  .getOrElse(CellValue.F64(n.toDouble))
              else CellValue.F64(n.toDouble)
            else CellValue.F64(n.toDouble)
          }
          .getOrElse(CellValue.F64(n.toDouble))
      else
        n.toLong
          .map(CellValue.I64.apply)
          .orElse(n.toBigDecimal.map(CellValue.Dec.apply))
          .getOrElse(CellValue.F64(n.toDouble))
    else if j.isBoolean then CellValue.Bool(j.asBoolean.get)
    else if j.isNull then CellValue.Null
    else if depth >= MaxNestingDepth then
      throw new IllegalArgumentException(
        s"JSON objects/arrays are nested more than $MaxNestingDepth levels deep"
      )
    else
      j.asObject match
        case Some(obj) =>
          CellValue.Struct(
            scala.collection.immutable.VectorMap.from(
              obj.toIterable.map((k, v) => k -> coerceJsonValue(v, depth + 1))
            )
          )
        case None =>
          CellValue.Arr(j.asArray.getOrElse(Vector.empty).map(coerceJsonValue(_, depth + 1)))

  def parseJsonContent(
      content: String
  ): List[Map[String, CellValue]] =
    import io.circe.parser.*
    parse(content) match
      case Left(error) =>
        throw new IllegalArgumentException(
          s"Failed to parse JSON: ${error.getMessage}"
        )
      case Right(json) =>
        json.asArray match
          case Some(array) =>
            val rows = new RowColumns.Reusing
            array.toList.map { elem =>
              jsonObjectToRow(
                rows,
                elem,
                s"Each element of the JSON array must be an object, got: ${truncate(elem.noSpaces)}"
              )
            }
          case None =>
            throw new IllegalArgumentException(
              "JSON input must be an array of objects"
            )

  def parseNdjsonContent(
      content: String
  ): List[Map[String, CellValue]] =
    parseNdjsonLinesIterator(content.linesIterator).toList

  private def parseNdjsonLinesIterator(
      lines: Iterator[String]
  ): Iterator[Map[String, CellValue]] =
    import io.circe.parser.*
    val rows = new RowColumns.Reusing
    lines
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { line =>
        parse(line) match
          case Left(error) =>
            throw new IllegalArgumentException(
              s"Failed to parse NDJSON line: ${error.getMessage}"
            )
          case Right(json) =>
            jsonObjectToRow(
              rows,
              json,
              s"Each NDJSON line must be a JSON object, got: ${truncate(json.noSpaces)}"
            )
      }

  private def jsonObjectToRow(
      rows: RowColumns.Reusing,
      json: io.circe.Json,
      notAnObjectMessage: => String
  ): Map[String, CellValue] =
    val obj = json.asObject.getOrElse(throw new IllegalArgumentException(notAnObjectMessage))
    rows.row(obj.keys.toArray, obj.values.iterator.map(coerceJsonValue).toArray)

  def parseCsvContent(
      content: String
  ): List[Map[String, CellValue]] =
    CsvParser.parse(content)

  private val ErrorPreviewMaxLen = 80

  private def truncate(s: String): String =
    if s.length <= ErrorPreviewMaxLen then s
    else s.take(ErrorPreviewMaxLen) + "…"
end DataFileReader
