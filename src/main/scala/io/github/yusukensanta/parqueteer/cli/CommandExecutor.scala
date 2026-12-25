package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.services.ParquetService
import io.github.yusukensanta.parqueteer.core.models.*
import CommandSupport.*
import ReadCommands.*
import InspectCommands.*
import WriteCommands.*

/** Entry point: routes a parsed Command to its handler, expanding globs first. */
private[cli] object CommandExecutor:

  def execute(
      command: Command,
      service: ParquetService,
      globalOptions: GlobalOptions
  ): Int =
    command match
      case cmd: ReadCommand =>
        withResolvedPaths(service, cmd.filePath, "Error", globalOptions)(
          path =>
            warnIfSchemaModeNoop(cmd.schemaMode, globalOptions)
            executeRead(service, cmd.copy(filePath = path), globalOptions)
          ,
          paths => executeReadMulti(service, paths, cmd, globalOptions)
        )

      case cmd: InfoCommand =>
        executeInfo(service, cmd, globalOptions)

      case cmd: WriteCommand =>
        withResolvedPaths(service, cmd.inputPath, "Failed to write file", globalOptions)(
          path =>
            warnIfSchemaModeNoop(cmd.schemaMode, globalOptions)
            executeWrite(service, cmd.copy(inputPath = path), globalOptions)
          ,
          paths => executeWriteMulti(service, paths, cmd, globalOptions)
        )

      case cmd: ValidateCommand =>
        withResolvedPaths(service, cmd.filePath, "Failed to validate file", globalOptions)(
          path => executeValidate(service, cmd.copy(filePath = path), globalOptions),
          paths => executeValidateMulti(service, paths, cmd, globalOptions)
        )

      case cmd: ConvertCommand =>
        withResolvedPaths(service, cmd.inputPath, "Failed to convert file", globalOptions)(
          path =>
            warnIfSchemaModeNoop(cmd.schemaMode, globalOptions)
            executeConvert(service, cmd.copy(inputPath = path), globalOptions)
          ,
          paths => executeConvertMulti(service, paths, cmd, globalOptions)
        )

      case cmd: ConfigCommand =>
        executeConfig(cmd, globalOptions)

      case cmd: SchemaCommand =>
        executeSchemaInfo(service, cmd, globalOptions)

      case cmd: SchemaDiffCommand =>
        executeSchemaDiff(service, cmd, globalOptions)

      case cmd: StatsCommand =>
        executeStats(service, cmd, globalOptions)

      case cmd: MetadataCommand =>
        executeMetadata(service, cmd, globalOptions)

      case cmd: CountCommand =>
        executeCount(service, cmd, globalOptions)

      case cmd: MergeCommand =>
        resolveAllGlobs(service, cmd.inputPaths) match
          case Left(error)          => reportError("Failed to merge", globalOptions)(error)
          case Right(expandedPaths) =>
            executeMerge(service, cmd.copy(inputPaths = expandedPaths), globalOptions)

      case CompletionsCommand(shell) =>
        executeCompletions(shell, globalOptions)

  private[cli] def resolveAllGlobs(
      service: ParquetService,
      paths: List[String]
  ): Either[ParqueteerError, List[String]] =
    paths.foldLeft[Either[ParqueteerError, List[String]]](Right(Nil)) { (acc, p) =>
      acc.flatMap(resolved => service.resolveGlob(p).map(resolved ++ _))
    }

  private[cli] def executeCompletions(
      shell: Shell,
      globalOptions: GlobalOptions
  ): Int =
    if !globalOptions.quiet then println(ShellCompletions.scriptFor(shell))
    0

  private[cli] def executeConfig(
      cmd: ConfigCommand,
      globalOptions: GlobalOptions
  ): Int = ConfigCommandRenderer.render(cmd, globalOptions)
end CommandExecutor
