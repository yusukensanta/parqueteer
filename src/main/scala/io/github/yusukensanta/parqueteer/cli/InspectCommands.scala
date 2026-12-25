package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.services.{ParquetService, StatsAssertion}
import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.formatters.TableFormatter
import io.circe.Json
import CommandSupport.*
import MultiFileReport.*

/** Handlers for the metadata commands: info, validate, schema, schema diff, stats, count. */
private[cli] object InspectCommands:

  /**
   * Runs a read-only command over the file, or every file of the glob, at
   * `path`: one file prints its bare report, several go through
   * [[MultiFileReport.runMultiFileReport]]. `errorPrefix` introduces the error
   * of a single file, or of a path that cannot be resolved.
   */
  private def inspect[A](
      service: ParquetService,
      path: String,
      format: OutputFormat,
      errorPrefix: String,
      globalOptions: GlobalOptions
  )(
      fetch: String => Either[ParqueteerError, A]
  )(toJson: A => Json, toTable: A => String): Int =
    withResolvedPaths(service, path, errorPrefix, globalOptions)(
      one =>
        fetch(one) match
          case Left(error)  => reportError(errorPrefix, globalOptions)(error)
          case Right(value) =>
            if !globalOptions.quiet then
              println(format match
                case OutputFormat.JSON => toJson(value).spaces2
                case _                 => toTable(value))
            0
      ,
      paths => runMultiFileReport(paths, format, globalOptions)(fetch)(toJson, toTable)
    )

  private[cli] def formatInfoTable(file: ParquetFile, verbose: Boolean): String =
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
    inspect(service, cmd.filePath, cmd.format, "Failed to get file info", globalOptions)(
      service.getFileInfo
    )(
      CliOutputFormatter.formatInfoJson(_, cmd.verbose),
      formatInfoTable(_, cmd.verbose)
    )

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
            // An issue quotes parquet-mr's message, which can hold column names.
            (s"✗ File $path has issues:" ::
              result.issues.map(i => s"  - ${ParqueteerError.sanitizeMessage(i)}")).mkString("\n"),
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
   * One `==> path <==` block per file. Under `-q` only files with a failed
   * check get a block.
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
    def hasFailure(checks: List[ValidateCheck]): Boolean = checks.exists {
      case _: Failed => true
      case _         => false
    }
    printBlocks(results, show = !quiet || _.exists(hasFailure)) { (path, checks) =>
      printChecks(checks, quiet)(notRun => printError(path, notRun.error))
    }
    exitCodeOf(results.map(_._2.fold(_.exitCode, validateExitCode)))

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

  private[cli] def formatSchemaTable(file: ParquetFile, detail: Boolean = false): String =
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
      inspect(service, cmd.filePath, cmd.format, "Failed to read schema", globalOptions)(
        service.getFileInfo
      )(CliOutputFormatter.formatSchemaJson, formatSchemaTable(_, cmd.detail))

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

  private[cli] def executeStats(
      service: ParquetService,
      cmd: StatsCommand,
      globalOptions: GlobalOptions
  ): Int =
    inspect(service, cmd.filePath, cmd.format, "Failed to get stats", globalOptions)(
      service.getStats
    )(CliOutputFormatter.formatStatsJson, CliOutputFormatter.formatStatsTable)

  private[cli] def executeMetadata(
      service: ParquetService,
      cmd: MetadataCommand,
      globalOptions: GlobalOptions
  ): Int =
    inspect(service, cmd.filePath, cmd.format, "Failed to read metadata", globalOptions)(
      service.getDetailedMetadata(_, cmd.options)
    )(MetadataFormatter.formatJson, MetadataFormatter.formatTable)

  private[cli] def executeCount(
      service: ParquetService,
      cmd: CountCommand,
      globalOptions: GlobalOptions
  ): Int =
    inspect(service, cmd.filePath, cmd.format, "Failed to count rows", globalOptions)(
      service.getFileInfo(_).map(_.schema.fold(0L)(_.totalRowCount))
    )(CliOutputFormatter.formatCountJson, _.toString)
end InspectCommands
