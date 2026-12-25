package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.services.ParquetService
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import io.github.yusukensanta.parqueteer.core.models.{GlobalOptions, ParqueteerError}
import io.github.yusukensanta.parqueteer.config.{AppConfig, ConfigurationManager, EnvConfig}
import io.github.yusukensanta.parqueteer.core.util.{CredentialRedactor, SafeLogger, TerminalText}
import scopt.OParser

object CliApp:
  private val logger = SafeLogger(getClass)

  def main(args: Array[String]): Unit =
    // Route JUL (used by GCS Hadoop connector) through SLF4J so
    // simplelogger.properties filters apply (com.google.cloud=error).
    org.slf4j.bridge.SLF4JBridgeHandler.removeHandlersForRootLogger()
    org.slf4j.bridge.SLF4JBridgeHandler.install()

    // Force UTF-8 for stdout/stderr regardless of platform locale.
    // The launcher scripts also pass -Dfile.encoding=UTF-8 / -Dstdout.encoding=UTF-8
    // so this backstop only matters when the JAR is invoked directly via `java -jar`.
    //
    // stdout is buffered (autoFlush=false) since row-streaming commands (read, convert)
    // write one line per record; unbuffered+autoflush was one syscall per row. A shutdown
    // hook flushes it on every exit path, including System.exit and uncaught exceptions.
    // stderr stays unbuffered/autoflush: it carries progress/warnings that must not lag.
    val utf8    = java.nio.charset.StandardCharsets.UTF_8
    val utf8Out = new java.io.PrintStream(
      new java.io.BufferedOutputStream(
        new java.io.FileOutputStream(java.io.FileDescriptor.out),
        1 << 16
      ),
      false,
      utf8
    )
    val utf8Err = new java.io.PrintStream(System.err, true, utf8)
    System.setOut(utf8Out)
    System.setErr(utf8Err)
    Runtime.getRuntime.addShutdownHook(new Thread(() => utf8Out.flush()))
    Console.withOut(utf8Out) {
      Console.withErr(utf8Err) {
        mainImpl(args)
      }
    }

  end main

  private def mainImpl(args: Array[String]): Unit =
    if shouldShowVersion(args) then
      showVersion()
      System.exit(0)

    // Show custom top-level help only when no subcommand is present
    if shouldShowTopLevelHelp(args) then
      println(HelpFormatter.topLevelHelp())
      System.exit(0)

    // Show subcommand-specific help when subcommand + --help is present
    detectSubcommandHelp(args).foreach { cmd =>
      HelpFormatter.subcommandHelp(cmd).foreach(println)
      System.exit(0)
    }

    val initialConfig = ArgumentParser.Config(
      globalOptions = EnvConfig.buildInitialGlobalOptions
    )
    OParser.parse(ArgumentParser.parser, args, initialConfig) match
      case Some(config) =>
        val exitCode = run(config)
        System.exit(exitCode)
      case None => System.exit(2)

  private def showVersion(): Unit =
    import io.github.yusukensanta.parqueteer.BuildInfo
    val javaVersion  = System.getProperty("java.version")
    val javaVendor   = System.getProperty("java.vendor", "")
    val vendorSuffix = if javaVendor.nonEmpty then s" ($javaVendor)" else ""
    println(s"parqueteer ${BuildInfo.version}")
    println(s"Scala ${BuildInfo.scalaVersion} · Java $javaVersion$vendorSuffix")

  /** What a command line asks for before it is parsed: its command, and --help or --version. */
  private case class Request(
      command: Option[CliSpec.CmdSpec] = None,
      help: Boolean = false,
      version: Boolean = false
  )

  // The command is named by the leading non-option arguments, so a file called
  // "count" is not one. An option's value is skipped, and "--" ends the options,
  // as in scopt; anything unknown is left for the parser to report.
  private def requestOf(args: Array[String]): Request =
    @scala.annotation.tailrec
    def scan(rest: List[String], request: Request, inCommand: Boolean): Request =
      rest match
        case Nil | "--" :: _                                      => request
        case arg :: tail if arg.startsWith("-") && arg.length > 1 =>
          val option = CliSpec.optionsInScope(request.command).find(_.matches(arg))
          scan(
            if option.exists(_.takesValue) then tail.drop(1) else tail,
            request.copy(
              help = request.help || option.exists(_.long == "help"),
              version = request.version || option.exists(_.long == "version")
            ),
            inCommand
          )
        case arg :: tail =>
          val path    = request.command.fold(arg)(c => s"${c.path} $arg")
          val command = if inCommand then CliSpec.command(path) else None
          scan(tail, request.copy(command = command.orElse(request.command)), command.isDefined)
    scan(args.toList, Request(), inCommand = true)

  private[cli] def shouldShowVersion(args: Array[String]): Boolean = requestOf(args).version

  private[cli] def shouldShowTopLevelHelp(args: Array[String]): Boolean =
    val request = requestOf(args)
    request.help && request.command.isEmpty

  private[cli] def detectSubcommandHelp(args: Array[String]): Option[String] =
    val request = requestOf(args)
    request.command.filter(_ => request.help).map(_.path)

  private[cli] def run(config: ArgumentParser.Config): Int =
    config.command match
      case None =>
        println(HelpFormatter.topLevelHelp())
        1
      case Some(cmd) =>
        try
          val appConfig = new ConfigurationManager()
            .loadConfig(config.globalOptions.configPath) match
            case scala.util.Success(c) => c
            case scala.util.Failure(e) =>
              // `config --validate` reports the same problem itself, as an error.
              if !config.globalOptions.quiet && cmd != ConfigCommand(validate = true) then
                System.err.println(
                  TerminalText.multiLine(
                    s"[parqueteer] warning: could not load config: ${CredentialRedactor
                        .redact(Option(e.getMessage).getOrElse("unknown error"))}; using defaults"
                  )
                )
              AppConfig()
          val opts         = applyAppConfig(config.globalOptions, appConfig)
          val effectiveCmd = applyAppConfigToCommand(cmd, appConfig)
          val repository   = new HadoopParquetRepository(
            profile = opts.profile,
            region = opts.region,
            s3EndpointUrl = opts.s3EndpointUrl
          )
          val service = new ParquetService(repository)
          CommandExecutor.execute(effectiveCmd, service, opts)
        catch
          case e: Exception =>
            logger.error(
              s"Unexpected error: ${CredentialRedactor
                  .redact(Option(e.getMessage).getOrElse(e.getClass.getName))}"
            )
            System.err.println(
              TerminalText.multiLine(
                s"Error: ${CredentialRedactor.redact(Option(e.getMessage).getOrElse(e.getClass.getSimpleName))}"
              )
            )
            if config.globalOptions.verbose then
              System.err.println(TerminalText.multiLine(CredentialRedactor.redactThrowable(e)))
            ParqueteerError.IOError(e).exitCode

  private[cli] def applyAppConfig(
      opts: GlobalOptions,
      appConfig: AppConfig
  ): GlobalOptions =
    val s3 = appConfig.cloud.s3
    opts.copy(
      profile = opts.profile.orElse(s3.profile),
      region = opts.region.orElse(s3.defaultRegion),
      s3EndpointUrl = opts.s3EndpointUrl.orElse(s3.endpointUrl)
    )

  private[cli] def applyAppConfigToCommand(
      cmd: Command,
      appConfig: AppConfig
  ): Command =
    val outCfg = appConfig.output
    cmd match
      case r: ReadCommand =>
        r.copy(maxRows = r.maxRows.orElse(outCfg.maxRows))
      case c: ConvertCommand =>
        c.copy(maxRows = c.maxRows.orElse(outCfg.maxRows))
      case other => other
end CliApp
