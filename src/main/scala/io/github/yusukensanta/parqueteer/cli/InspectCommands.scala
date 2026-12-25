package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.services.{ParquetService, StatsAssertion}
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.formatters.TableFormatter
import CommandSupport.*
import MultiFileReport.*

/** Handlers for the metadata commands: info, validate, schema, schema diff, stats, count. */
private[cli] object InspectCommands:

  // Shared by executeInfo/executeInfoMulti so the two rendering paths can't
  // silently drift apart (JSON vs table branch, metadata/schema/row-group
  // sections) the way they used to when each had its own copy.
  private[cli] def formatInfoText(
      file: ParquetFile,
      format: OutputFormat,
      verbose: Boolean
  ): String = format match
    case OutputFormat.JSON => CliOutputFormatter.formatInfoJson(file, verbose)
    case _                 =>
      val metaOut = file.metadata match
        case Some(metadata) => new TableFormatter().formatMetadata(metadata)
        case None           => "No metadata information available"
      val schemaOut = file.schema.fold("") { s =>
        s"\nRows:        ${s.totalRowCount}\n" +
          s"Row Groups:  ${s.rowGroupCount}\n" +
          s"Columns:     ${s.columns.size}"
      }
      val verboseOut =
        if verbose && file.rowGroups.nonEmpty then
          "\n\n" + CliOutputFormatter.formatRowGroupsTable(file.rowGroups)
        else ""
      metaOut + schemaOut + verboseOut

  private[cli] def executeInfo(
      service: ParquetService,
      cmd: InfoCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{filePath, format, verbose}
    service.getFileInfo(filePath) match
      case Right(file) =>
        if !globalOptions.quiet then println(formatInfoText(file, format, verbose))
        0
      case Left(error) =>
        reportError("Failed to get file info", globalOptions)(error)

  private[cli] def executeInfoMulti(
      service: ParquetService,
      paths: List[String],
      cmd: InfoCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{format, verbose}
    runMultiFileReport(paths, format, globalOptions) { path =>
      service.getFileInfo(path).map(file => (formatInfoText(file, format, verbose), 0))
    }

  // validate's --verbose schema summary. Returns "" when there's no schema to
  // show (missing file info, or the file legitimately has none).
  private[cli] def formatValidateVerboseSchema(service: ParquetService, path: String): String =
    service.getFileInfo(path) match
      case Right(file) =>
        file.schema.fold("") { s =>
          s"  Columns:    ${s.columns.size}\n" +
            s"  Row groups: ${s.rowGroupCount}\n" +
            s"  Total rows: ${s.totalRowCount}"
        }
      case Left(_) => ""

  /** One line (or block) of a file's validate report. */
  private enum ValidateCheck(val exitCode: Int):
    /** A success line; `--quiet` hides it. */
    case Passed(text: String) extends ValidateCheck(0)

    /** A failed check; always printed, on stdout. */
    case Failed(text: String, code: Int) extends ValidateCheck(code)

    /** A check that could not run; always reported, on stderr. */
    case NotRun(prefix: String, error: ParqueteerError) extends ValidateCheck(error.exitCode)

  import ValidateCheck.*

  /**
   * Validates one file, for single-file and multi-file `validate` alike.
   * Every requested check runs so one report shows all failures; only a file
   * that is itself invalid skips the rest. Left when the file could not be
   * validated at all.
   */
  private def validateOne(
      service: ParquetService,
      path: String,
      cmd: ValidateCommand
  ): Either[ParqueteerError, List[ValidateCheck]] =
    service.validateFile(path, cmd.deep).map { result =>
      if result.isValid then
        val summary = if cmd.verbose then formatValidateVerboseSchema(service, path) else ""
        Passed(s"✓ File $path is valid") ::
          Option.when(summary.nonEmpty)(Passed(summary)).toList :::
          cmd.expectSchema.map(checkContract(service, path, _)).toList :::
          checkAsserts(service, path, cmd.asserts)
      else
        List(
          Failed(
            (s"✗ File $path has issues:" :: result.issues.map(i => s"  - $i")).mkString("\n"),
            1
          )
        )
    }

  private def checkContract(
      service: ParquetService,
      path: String,
      contract: String
  ): ValidateCheck =
    service.checkSchemaContract(path, contract) match
      case Left(error) => NotRun("Failed to check schema contract", error)
      case Right(diff) =>
        val text = formatContractResult(path, contract, diff)
        if diff.identical then Passed(text)
        else
          Failed(text, ParqueteerError.SchemaMismatch(path, s"does not match $contract").exitCode)

  private def checkAsserts(
      service: ParquetService,
      path: String,
      asserts: List[StatsAssertion]
  ): List[ValidateCheck] =
    if asserts.isEmpty then Nil
    else
      service.getStats(path) match
        case Left(error)  => List(NotRun("Failed to read statistics", error))
        case Right(stats) =>
          asserts.map { a =>
            val result = StatsAssertion.evaluate(a, stats)
            val text   = formatAssertResults(List(result))
            if result.ok then Passed(text) else Failed(text, 1)
          }

  // The first failure in report order is the most specific one: the contract
  // comes before the assertions.
  private def validateExitCode(checks: List[ValidateCheck]): Int =
    checks.map(_.exitCode).find(_ != 0).getOrElse(0)

  private def printChecks(checks: List[ValidateCheck], quiet: Boolean)(
      printNotRun: NotRun => Unit
  ): Unit =
    checks.foreach {
      case Passed(text)    => if !quiet then println(text)
      case Failed(text, _) => println(text)
      case notRun: NotRun  => printNotRun(notRun)
    }

  private[cli] def executeValidate(
      service: ParquetService,
      cmd: ValidateCommand,
      globalOptions: GlobalOptions
  ): Int =
    validateOne(service, cmd.filePath, cmd) match
      case Left(error)   => reportError("Failed to validate file", globalOptions)(error)
      case Right(checks) =>
        printChecks(checks, globalOptions.quiet) { notRun =>
          val _ = reportError(notRun.prefix, globalOptions)(notRun.error)
        }
        validateExitCode(checks)

  /**
   * One `==> path <==` block per file, laid out like `runMultiFileReport`'s
   * table mode. Under `-q` only files with a failed check get a block.
   */
  private[cli] def executeValidateMulti(
      service: ParquetService,
      paths: List[String],
      cmd: ValidateCommand,
      globalOptions: GlobalOptions
  ): Int =
    val quiet   = globalOptions.quiet
    val results =
      fetchBounded(paths, globalOptions.fileParallelism)(path => validateOne(service, path, cmd))
    results.foldLeft(false) { case (printedAny, (path, result)) =>
      val hasFailure = result.exists(_.exists {
        case _: Failed => true
        case _         => false
      })
      val show = !quiet || hasFailure
      if show then
        if printedAny then println()
        println(s"==> $path <==")
      result match
        case Left(error)   => printError(path, error)
        case Right(checks) => printChecks(checks, quiet)(notRun => printError(path, notRun.error))
      printedAny || show
    }
    exitCodeOf(results.map(_._2.fold(_.exitCode, validateExitCode)))

  end executeValidateMulti

  // One ✓/✗ line per assertion, with the value the footer actually holds.
  // The detail quotes footer statistics, so it is sanitized like the stats
  // table (CLAUDE.md rule 6); the source is too, as it is echoed back.
  private[cli] def formatAssertResults(results: List[StatsAssertion.Result]): String =
    import CellValue.sanitizeInline
    results
      .map { r =>
        val mark = if r.ok then "✓" else "✗"
        s"$mark assert ${sanitizeInline(r.assertion.source)} (${sanitizeInline(r.detail)})"
      }
      .mkString("\n")

  // One line when the schema matches; otherwise the standard schema-diff
  // table with the contract as the "before" side.
  private[cli] def formatContractResult(path: String, contract: String, diff: SchemaDiff): String =
    if diff.identical then s"✓ Schema of $path matches $contract"
    else
      s"✗ Schema of $path does not match $contract\n" +
        CliOutputFormatter.formatSchemaDiffTable(contract, path, diff)

  private[cli] def formatSchemaText(
      file: ParquetFile,
      format: OutputFormat,
      detail: Boolean = false
  ): String =
    format match
      case OutputFormat.JSON => CliOutputFormatter.formatSchemaJson(file)
      case _                 =>
        file.schema match
          case Some(schema) if detail => new TableFormatter().formatSchemaDetail(schema)
          case Some(schema)           => new TableFormatter().formatSchema(schema)
          case None                   => "No schema information available"

  private[cli] def executeSchemaInfo(
      service: ParquetService,
      cmd: SchemaCommand,
      globalOptions: GlobalOptions
  ): Int =
    if cmd.filePath.isEmpty then
      System.err.println(
        "[parqueteer] error: schema requires a file path, or use 'schema diff FILE1 FILE2'"
      )
      2
    else
      service.getFileInfo(cmd.filePath) match
        case Left(error) =>
          reportError("Failed to read schema", globalOptions)(error)
        case Right(file) =>
          if !globalOptions.quiet then println(formatSchemaText(file, cmd.format, cmd.detail))
          0

  private[cli] def executeSchemaInfoMulti(
      service: ParquetService,
      paths: List[String],
      format: OutputFormat,
      detail: Boolean,
      globalOptions: GlobalOptions
  ): Int =
    runMultiFileReport(paths, format, globalOptions) { path =>
      service.getFileInfo(path).map(file => (formatSchemaText(file, format, detail), 0))
    }

  private[cli] def executeSchemaDiff(
      service: ParquetService,
      cmd: SchemaDiffCommand,
      globalOptions: GlobalOptions
  ): Int =
    service.diffSchemas(cmd.file1, cmd.file2) match
      case Left(error) =>
        reportError("Failed to diff schemas", globalOptions)(error)
      case Right(diff) =>
        if !globalOptions.quiet then
          cmd.format match
            case OutputFormat.JSON =>
              println(CliOutputFormatter.formatSchemaDiffJson(diff))
            case _ =>
              println(
                CliOutputFormatter.formatSchemaDiffTable(
                  cmd.file1,
                  cmd.file2,
                  diff
                )
              )
        if diff.identical then 0 else 1

  private[cli] def formatStatsText(stats: FileStats, format: OutputFormat): String =
    format match
      case OutputFormat.JSON => CliOutputFormatter.formatStatsJson(stats)
      case _                 => CliOutputFormatter.formatStatsTable(stats)

  private[cli] def executeStats(
      service: ParquetService,
      cmd: StatsCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{filePath, format}
    service.getStats(filePath) match
      case Right(stats) =>
        if !globalOptions.quiet then println(formatStatsText(stats, format))
        0
      case Left(error) =>
        reportError("Failed to get stats", globalOptions)(error)

  private[cli] def executeStatsMulti(
      service: ParquetService,
      paths: List[String],
      cmd: StatsCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.format
    runMultiFileReport(paths, format, globalOptions) { path =>
      service.getStats(path).map(stats => (formatStatsText(stats, format), 0))
    }

  private[cli] def formatMetadataText(report: ParquetMetadataReport, format: OutputFormat): String =
    format match
      case OutputFormat.JSON => MetadataFormatter.formatJson(report)
      case _                 => MetadataFormatter.formatTable(report)

  private[cli] def executeMetadata(
      service: ParquetService,
      cmd: MetadataCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{filePath, format, options}
    service.getDetailedMetadata(filePath, options) match
      case Right(report) =>
        if !globalOptions.quiet then println(formatMetadataText(report, format))
        0
      case Left(error) =>
        reportError("Failed to read metadata", globalOptions)(error)

  private[cli] def executeMetadataMulti(
      service: ParquetService,
      paths: List[String],
      cmd: MetadataCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{format, options}
    runMultiFileReport(paths, format, globalOptions) { path =>
      service.getDetailedMetadata(path, options).map(r => (formatMetadataText(r, format), 0))
    }

  private[cli] def formatCountText(count: Long, format: OutputFormat): String =
    format match
      case OutputFormat.JSON => CliOutputFormatter.formatCountJson(count)
      case _                 => count.toString

  private[cli] def executeCount(
      service: ParquetService,
      cmd: CountCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.{filePath, format}
    service.getFileInfo(filePath) match
      case Right(file) =>
        if !globalOptions.quiet then
          val count = file.schema.fold(0L)(_.totalRowCount)
          println(formatCountText(count, format))
        0
      case Left(error) =>
        reportError("Failed to count rows", globalOptions)(error)

  private[cli] def executeCountMulti(
      service: ParquetService,
      paths: List[String],
      cmd: CountCommand,
      globalOptions: GlobalOptions
  ): Int =
    import cmd.format
    runMultiFileReport(paths, format, globalOptions) { path =>
      service.getFileInfo(path).map { file =>
        val count = file.schema.fold(0L)(_.totalRowCount)
        (formatCountText(count, format), 0)
      }
    }
end InspectCommands
