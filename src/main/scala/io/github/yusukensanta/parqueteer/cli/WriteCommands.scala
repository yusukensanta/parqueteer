package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.services.ParquetService
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.util.{FileExtension, RowBudget}
import CommandSupport.*
import DryRunReport.{detail, field}
import StreamingOutput.*
import java.util.Locale

/** Handlers for the commands that produce a file: write, convert, merge. */
private[cli] object WriteCommands:

  // The one place CLI writer flags become a WriteConfig, so write, convert
  // and merge can't drift on defaults.
  private[cli] def writeConfigFor(
      compression: CompressionType,
      rowGroupSize: Option[Long],
      writer: WriterOptions
  ): WriteConfig =
    val defaults = WriteConfig()
    WriteConfig(
      compressionType = compression,
      rowGroupSize = rowGroupSize.getOrElse(WriteConfig.DefaultRowGroupSize),
      pageSize = writer.pageSize.getOrElse(defaults.pageSize),
      enableDictionary = writer.dictionary
    )

  // CLI spelling of a codec in dry-run output (e.g. "snappy", "uncompressed").
  private def codec(compression: CompressionType): String =
    compression.toString.toLowerCase(Locale.ROOT)

  // Loads `--schema` before any input is read, so a missing or malformed
  // contract fails fast — dry runs included.
  private[cli] def loadWriteSchema(
      service: ParquetService,
      schemaFile: Option[String]
  ): Either[ParqueteerError, Option[List[FieldSummary]]] =
    schemaFile match
      case None       => Right(None)
      case Some(path) => service.readWriteSchemaContract(path).map(Some(_))

  private def schemaSource(schemaFile: Option[String], fields: Option[List[FieldSummary]]) =
    field(
      "Schema",
      (schemaFile, fields) match
        case (Some(path), Some(fs)) => s"$path (${fs.size} columns)"
        case _                      => "inferred from input"
    )

  // --schema describes a parquet *output* built from text rows; a parquet
  // input already carries its schema, so the flag would be silently ignored.
  private def schemaNotApplicable(inputPath: String): ParqueteerError =
    ParqueteerError.UnsupportedOperation(
      "--schema",
      s"$inputPath is parquet; --schema only applies when converting json/ndjson/csv/ltsv to parquet"
    )

  /** How `convert` gets from its input format to its output format. */
  private enum ConversionRoute:
    case ParquetToParquet
    case ParquetToText(format: OutputFormat)
    case RawToParquet(format: InputFormat)

  // The one place a format pair is accepted or refused, for real and dry
  // runs, followed by the check of the output's directory. `unsupported` ends
  // the error message for a refused pair.
  private def conversionRoute(
      inputPath: String,
      outputPath: String,
      unsupported: String
  ): Either[ParqueteerError, ConversionRoute] =
    val inputExt  = FileExtension.of(inputPath)
    val outputExt = FileExtension.of(outputPath)
    val route     = (inputExt, outputExt) match
      case ("parquet", "parquet") => Right(ConversionRoute.ParquetToParquet)
      case ("parquet", "json")    => Right(ConversionRoute.ParquetToText(OutputFormat.JSON))
      case ("parquet", "ndjson")  => Right(ConversionRoute.ParquetToText(OutputFormat.NDJSON))
      case ("parquet", "csv")     => Right(ConversionRoute.ParquetToText(OutputFormat.CSV))
      case (InputFormat.FromName(format), "parquet") => Right(ConversionRoute.RawToParquet(format))
      case _                                         =>
        Left(
          ParqueteerError.InvalidFormat(
            inputPath,
            s"Unsupported conversion: $inputExt → $outputExt$unsupported"
          )
        )
    route.flatMap(r => checkOutputWritable(outputPath).map(_ => r))
  end conversionRoute

  private def singleRoute(inputPath: String, outputPath: String) =
    conversionRoute(
      inputPath,
      outputPath,
      ". Supported: parquet→parquet, parquet→json, parquet→ndjson, parquet→csv, json→parquet, ndjson→parquet, csv→parquet, ltsv→parquet"
    )

  private def multiRoute(inputPaths: List[String], outputPath: String) =
    conversionRoute(inputPaths.head, outputPath, " for multiple matched files.")

  // The checks StreamingOutput.withSafeTextOutput makes before it creates the
  // output, in the same order.
  private def checkTextOutput(
      service: ParquetService,
      outputPath: String
  ): Either[ParqueteerError, Unit] =
    if StorageLocationParser.hasCloudScheme(outputPath) then service.checkTextOutput(outputPath)
    else
      checkOutputWritable(outputPath).flatMap { _ =>
        if java.nio.file.Files.exists(java.nio.file.Paths.get(outputPath)) then
          Left(ParqueteerError.OutputExists(outputPath))
        else Right(())
      }

  private[cli] def executeWrite(
      service: ParquetService,
      cmd: WriteCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{inputPath, outputPath, inputFormat, compression, rowGroupSize, dryRun, schemaFile}
    val writeConfig = writeConfigFor(compression, rowGroupSize, cmd.writer)
    checkOutputWritable(outputPath).flatMap(_ => loadWriteSchema(service, schemaFile)) match
      case Left(err) =>
        reportError("Failed to write file", globalOptions)(err)
      case Right(fields) =>
        if dryRun then
          service.checkStreamWriteDataFile(
            inputPath,
            inputFormat,
            outputPath,
            writeConfig,
            explicitFields = fields
          ) match
            case Left(error) =>
              reportError("Failed to write file", globalOptions)(error)
            case Right(firstRow) =>
              val columns = fields
                .map(_.map(_.name))
                .getOrElse(firstRow.map(_.keys.toList).getOrElse(Nil))
              DryRunReport(
                s"write $outputPath",
                List(
                  field("Input", s"$inputPath (${inputFormat.name})"),
                  schemaSource(schemaFile, fields),
                  field("Columns", columns.mkString(", ")),
                  field("Compression", codec(compression))
                )
              ).print()
        else
          service.streamWriteDataFile(
            inputPath,
            inputFormat,
            outputPath,
            writeConfig,
            explicitFields = fields
          ) match
            case Right(_) =>
              if !globalOptions.quiet then println(s"Successfully wrote data to $outputPath")
              0
            case Left(error) =>
              reportError("Failed to write file", globalOptions)(error)
    end match

  end executeWrite

  private[cli] def executeWriteMulti(
      service: ParquetService,
      inputPaths: List[String],
      cmd: WriteCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{outputPath, inputFormat, compression, rowGroupSize, schemaMode, dryRun, schemaFile}
    val writeConfig = writeConfigFor(compression, rowGroupSize, cmd.writer)
    checkOutputWritable(outputPath).flatMap(_ => loadWriteSchema(service, schemaFile)) match
      case Left(err)     => reportError("Failed to write file", globalOptions)(err)
      case Right(fields) =>
        if dryRun then
          service.checkMultiRawToParquet(
            inputPaths,
            inputFormat,
            outputPath,
            writeConfig,
            schemaMode,
            fields
          ) match
            case Left(error) => reportError("Failed to write file", globalOptions)(error)
            case Right(_)    =>
              DryRunReport(
                s"write $outputPath",
                field("Inputs", s"${inputPaths.size} files matched") ::
                  inputPaths.map(p => detail(s"  - $p")) :::
                  List(
                    schemaSource(schemaFile, fields),
                    field("Schema mode", schemaMode),
                    field("Compression", codec(compression))
                  )
              ).print()
        else
          val onProgress: (Int, Int, String) => Unit = (i, n, path) =>
            if !globalOptions.quiet then System.err.println(s"[$i/$n] Writing: $path")
          service.writeMultiRawToParquet(
            inputPaths,
            inputFormat,
            outputPath,
            writeConfig,
            schemaMode,
            onProgress,
            explicitFields = fields
          ) match
            case Right(count) =>
              if !globalOptions.quiet then
                println(s"Successfully wrote ${inputPaths.size} files ($count rows) → $outputPath")
              0
            case Left(error) => reportError("Failed to write file", globalOptions)(error)
    end match

  end executeWriteMulti

  private[cli] def executeConvert(
      service: ParquetService,
      cmd: ConvertCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{inputPath, outputPath, compression, maxRows, dryRun, schemaFile}
    val conversionConfig = ConversionConfig(
      writeConfig = writeConfigFor(compression, None, cmd.writer),
      maxRows = maxRows
    )
    val fieldsOrError =
      if schemaFile.isDefined && FileExtension.of(inputPath) == "parquet" then
        Left(schemaNotApplicable(inputPath))
      else loadWriteSchema(service, schemaFile)

    fieldsOrError match
      case Left(error)   => reportError("Failed to convert file", globalOptions)(error)
      case Right(fields) =>
        if dryRun then
          runConvertDryRun(
            service,
            inputPath,
            outputPath,
            conversionConfig,
            globalOptions,
            schemaFile,
            fields
          )
        else
          performConvert(service, inputPath, outputPath, conversionConfig, fields) match
            case Right(_) =>
              if !globalOptions.quiet then
                println(s"Successfully converted $inputPath to $outputPath")
              0
            case Left(error) =>
              reportError("Failed to convert file", globalOptions)(error)

  end executeConvert

  private[cli] def runConvertDryRun(
      service: ParquetService,
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig,
      globalOptions: GlobalOptions,
      schemaFile: Option[String] = None,
      fields: Option[List[FieldSummary]] = None
  ): Int =
    val compression = conversionConfig.writeConfig.compressionType
    val inputExt    = FileExtension.of(inputPath)
    val checked     = checkConvert(service, inputPath, outputPath, conversionConfig, fields)
    // Only a parquet input has a footer to report on.
    val footer =
      if inputExt == "parquet" then
        checked.flatMap(_ => service.getFileInfo(inputPath)).map(Some(_))
      else checked.map(_ => None)
    footer match
      case Left(error) =>
        reportError("Failed to convert file", globalOptions)(error)
      case Right(Some(file)) =>
        val sizeLine = file.metadata.toList.map(m =>
          field("File size", CliOutputFormatter.formatBytesForDisplay(m.fileSize))
        )
        val schemaLines = file.schema.toList.flatMap { s =>
          List(field("Rows", s.totalRowCount), field("Columns", s.columns.size)) ++
            s.columns.headOption.map(c =>
              field(
                "Compression",
                s"${c.compressionType.toLowerCase(Locale.ROOT)} → ${codec(compression)}"
              )
            )
        }
        DryRunReport(
          s"convert $inputPath → $outputPath",
          field("Input", inputPath) :: sizeLine ::: schemaLines
        ).print()
      case Right(None) =>
        DryRunReport(
          s"convert $inputPath → $outputPath",
          List(
            field("Input format", inputExt),
            schemaSource(schemaFile, fields),
            field("Compression", s"${codec(compression)} (output)")
          )
        ).print()
    end match

  end runConvertDryRun

  // The checks of performConvert, in the same order, without writing.
  private def checkConvert(
      service: ParquetService,
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig,
      fields: Option[List[FieldSummary]]
  ): Either[ParqueteerError, Unit] =
    singleRoute(inputPath, outputPath).flatMap {
      case ConversionRoute.ParquetToText(_) =>
        for
          _ <- checkTextOutput(service, outputPath)
          // Opens the input as the conversion does, for the same error.
          _ <- service.streamRead(inputPath, ReadConfig(maxRows = Some(1L)))(_ => ())
        yield ()
      case ConversionRoute.ParquetToParquet =>
        service.checkConvertParquetFile(inputPath, outputPath, conversionConfig)
      case ConversionRoute.RawToParquet(format) =>
        service
          .checkStreamWriteDataFile(
            inputPath,
            format,
            outputPath,
            conversionConfig.writeConfig,
            conversionConfig.maxRows,
            fields
          )
          .map(_ => ())
    }

  private[cli] def performConvert(
      service: ParquetService,
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig,
      explicitFields: Option[List[FieldSummary]] = None
  ): Either[ParqueteerError, Unit] =
    if explicitFields.isDefined && FileExtension.of(inputPath) == "parquet" then
      Left(schemaNotApplicable(inputPath))
    else
      singleRoute(inputPath, outputPath).flatMap {
        case ConversionRoute.ParquetToText(format) =>
          convertParquetStreamed(service, inputPath, outputPath, format, conversionConfig)
        case ConversionRoute.ParquetToParquet =>
          service
            .convertParquetFile(inputPath, outputPath, conversionConfig)
            .map(_ => ())
        case ConversionRoute.RawToParquet(format) =>
          service
            .streamWriteDataFile(
              inputPath,
              format,
              outputPath,
              conversionConfig.writeConfig,
              conversionConfig.maxRows,
              explicitFields
            )
            .map(_ => ())
      }

  end performConvert

  private[cli] def convertParquetStreamed(
      service: ParquetService,
      inputPath: String,
      outputPath: String,
      outFormat: OutputFormat,
      conversionConfig: ConversionConfig
  ): Either[ParqueteerError, Unit] =
    withSafeTextOutput(service, outputPath, outFormat) { writer =>
      runWithDeferredBegin(
        writer,
        service.streamRead(inputPath, ReadConfig(maxRows = conversionConfig.maxRows))
      )
    }.map(_ => ())

  private[cli] def executeConvertMulti(
      service: ParquetService,
      inputPaths: List[String],
      cmd: ConvertCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{outputPath, compression, maxRows, schemaMode, dryRun, schemaFile}
    val inputExt      = FileExtension.of(inputPaths.head)
    val mismatchedExt = inputPaths.find(p => FileExtension.of(p) != inputExt)
    val fieldsOrError = mismatchedExt match
      case Some(badPath) =>
        Left(
          ParqueteerError.InvalidFormat(
            badPath,
            s"Mixed input formats in matched files: expected '$inputExt' (from ${inputPaths.head}), " +
              s"found '${FileExtension.of(badPath)}' in $badPath. All matched files must share the same format."
          )
        )
      case None if schemaFile.isDefined && inputExt == "parquet" =>
        Left(schemaNotApplicable(inputPaths.head))
      case None => loadWriteSchema(service, schemaFile)
    fieldsOrError match
      case Left(error)   => reportError("Failed to convert file", globalOptions)(error)
      case Right(fields) =>
        val writeConfig = writeConfigFor(compression, None, cmd.writer)
        val route       = multiRoute(inputPaths, outputPath)
        if dryRun then
          route.flatMap {
            case ConversionRoute.ParquetToParquet =>
              service.checkMergeFiles(
                inputPaths,
                outputPath,
                schemaMode,
                globalOptions.fileParallelism
              )
            case ConversionRoute.ParquetToText(_) =>
              service
                .checkSchemaCompatibility(inputPaths, schemaMode, globalOptions.fileParallelism)
                .flatMap(_ => checkTextOutput(service, outputPath))
            case ConversionRoute.RawToParquet(format) =>
              service.checkMultiRawToParquet(
                inputPaths,
                format,
                outputPath,
                writeConfig,
                schemaMode,
                fields
              )
          } match
            case Left(error) => reportError("Failed to convert file", globalOptions)(error)
            case Right(_)    =>
              DryRunReport(
                s"convert ${inputPaths.size} files → $outputPath",
                List(
                  field("Input format", inputExt),
                  schemaSource(schemaFile, fields),
                  field("Schema mode", schemaMode),
                  field("Compression", s"${codec(compression)} (output)")
                )
              ).print()
        else
          val result: Either[ParqueteerError, Long] = route.flatMap {
            case ConversionRoute.ParquetToParquet =>
              val onProgress: (Int, Int, String) => Unit = (i, n, path) =>
                if !globalOptions.quiet then System.err.println(s"[$i/$n] Converting: $path")
              service.mergeFiles(
                inputPaths,
                outputPath,
                writeConfig,
                schemaMode,
                onProgress,
                globalOptions.fileParallelism
              )
            case ConversionRoute.ParquetToText(format) =>
              convertParquetMultiStreamed(
                service,
                inputPaths,
                outputPath,
                format,
                schemaMode,
                maxRows,
                globalOptions.fileParallelism
              )
            case ConversionRoute.RawToParquet(format) =>
              service.writeMultiRawToParquet(
                inputPaths,
                format,
                outputPath,
                writeConfig,
                schemaMode,
                fileParallelism = globalOptions.fileParallelism,
                explicitFields = fields
              )
          }
          result match
            case Right(count) =>
              if !globalOptions.quiet then
                println(
                  s"Successfully converted ${inputPaths.size} files ($count rows) → $outputPath"
                )
              0
            case Left(error) => reportError("Failed to convert file", globalOptions)(error)
        end if
    end match

  end executeConvertMulti

  private[cli] def convertParquetMultiStreamed(
      service: ParquetService,
      inputPaths: List[String],
      outputPath: String,
      outFormat: OutputFormat,
      schemaMode: SchemaMode,
      maxRows: Option[Long],
      fileParallelism: Int
  ): Either[ParqueteerError, Long] =
    service.checkSchemaCompatibility(inputPaths, schemaMode, fileParallelism).flatMap { _ =>
      withSafeTextOutput(service, outputPath, outFormat) { writer =>
        // Every closure shares one budget, so --limit applies to the
        // concatenated output, the same semantics ParquetService.streamAllFiles
        // uses for multi-file `read`.
        val budget = RowBudget(maxRows)
        val reads: List[(Map[String, CellValue] => Unit) => Either[ParqueteerError, Long]] =
          inputPaths.map { path => process =>
            if budget.isExhausted then Right(0L)
            else
              service.streamRead(path, ReadConfig(maxRows = budget.nextLimit))(process).map { n =>
                budget.consume(n)
                n
              }
          }
        // The budget is consumed in file order, so honoring it requires each
        // file to finish before the next starts: only prefetch ahead when
        // there's no limit to honor.
        val effectiveParallelism = if maxRows.isDefined then 1 else fileParallelism
        runWithDeferredBeginMulti(writer, reads, effectiveParallelism)
      }
    }

  private[cli] def executeMerge(
      service: ParquetService,
      cmd: MergeCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{inputPaths, outputPath, compression, schemaMode, dryRun}
    val writeConfig = writeConfigFor(compression, None, cmd.writer)
    checkOutputWritable(outputPath) match
      case Left(err) =>
        reportError("Failed to merge", globalOptions)(err)
      case Right(_) =>
        if dryRun then
          service.checkMergeFiles(
            inputPaths,
            outputPath,
            schemaMode,
            globalOptions.fileParallelism
          ) match
            case Left(error) => reportError("Failed to merge", globalOptions)(error)
            case Right(_)    =>
              executeMergeDryRun(
                service,
                inputPaths,
                outputPath,
                compression,
                schemaMode
              )
        else
          val onProgress: (Int, Int, String) => Unit = (i, n, path) =>
            if !globalOptions.quiet then System.err.println(s"[$i/$n] Merging: $path")

          service.mergeFiles(
            inputPaths,
            outputPath,
            writeConfig,
            schemaMode,
            onProgress,
            globalOptions.fileParallelism
          ) match
            case Right(count) =>
              if !globalOptions.quiet then
                println(s"Merged ${inputPaths.size} files ($count rows) → $outputPath")
              0
            case Left(error) =>
              reportError("Failed to merge", globalOptions)(error)
    end match

  end executeMerge

  private[cli] def executeMergeDryRun(
      service: ParquetService,
      inputPaths: List[String],
      outputPath: String,
      compression: CompressionType,
      schemaMode: SchemaMode
  ): Int =
    val perFile = inputPaths.zipWithIndex.map { (path, i) =>
      val summary = service.getFileInfo(path) match
        case Right(file) =>
          val rows = file.schema.map(_.totalRowCount).getOrElse(0L)
          val cols = file.schema.map(_.columns.size).getOrElse(0)
          s"($rows rows, $cols columns)"
        case Left(error) => s"— error: ${error.userMessage}"
      detail(s"[${i + 1}/${inputPaths.size}] $path $summary")
    }
    DryRunReport(
      s"merge ${inputPaths.size} files → $outputPath",
      field("Schema mode", schemaMode) :: field("Compression", codec(compression)) :: perFile
    ).print()
end WriteCommands
