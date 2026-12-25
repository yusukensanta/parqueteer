package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.services.ParquetService
import io.github.yusukensanta.parqueteer.core.util.CredentialRedactor

/** Path resolution, error reporting and output-path checks shared by every command handler. */
private[cli] object CommandSupport:

  private[cli] def reportError(
      prefix: String,
      opts: GlobalOptions,
      hint: Option[String] = None
  )(error: ParqueteerError): Int =
    System.err.println(
      s"$prefix: ${CredentialRedactor.redact(error.userMessage)}"
    )
    hint.foreach(System.err.println)
    if opts.verbose then
      error match
        case ParqueteerError.IOError(cause) =>
          System.err.println(
            s"[verbose] ${ParqueteerError.sanitizeMessage(CredentialRedactor.redactThrowable(cause))}"
          )
          cause.getStackTrace.foreach(f =>
            System.err.println(s"\tat ${CredentialRedactor.redact(f.toString)}")
          )
        case ParqueteerError.CloudAuthError(_, _, Some(detail)) =>
          System.err.println(
            s"[verbose] ${ParqueteerError.sanitizeMessage(CredentialRedactor.redact(detail))}"
          )
        case _ => ()
    error.exitCode

  /**
   * Expands a possibly-glob `path` and routes to the single-file handler for
   * exactly one match, or the multi-file handler otherwise. Resolution errors
   * (bad location, no glob match) are reported with `errorPrefix`.
   */
  private[cli] def withResolvedPaths(
      service: ParquetService,
      path: String,
      errorPrefix: String,
      globalOptions: GlobalOptions
  )(single: String => Int, multi: List[String] => Int): Int =
    service.resolveGlob(path) match
      case Left(error)      => reportError(errorPrefix, globalOptions)(error)
      case Right(List(one)) => single(one)
      case Right(paths)     => multi(paths)

  private[cli] def warnIfSchemaModeNoop(
      schemaMode: SchemaMode,
      globalOptions: GlobalOptions
  ): Unit =
    if schemaMode != SchemaMode.Strict && !globalOptions.quiet then
      System.err.println(
        "[parqueteer] warning: --schema-mode has no effect — the path resolved to a single file."
      )

  private[cli] def checkOutputWritable(
      outputPath: String
  ): Either[ParqueteerError, Unit] =
    // An output that already exists is refused with OutputExists (exit 8) by every write path's
    // own check, so its directory's permissions must not turn that into an I/O error first.
    // Follows links as those checks do: a dangling symlink is still checked here.
    if StorageLocationParser.hasCloudScheme(outputPath) ||
      java.nio.file.Files.exists(java.nio.file.Paths.get(outputPath))
    then Right(())
    else
      val parent = java.nio.file.Paths.get(outputPath).toAbsolutePath.getParent
      // Files.isWritable performs a real access() check via the filesystem
      // provider and respects POSIX ACLs; java.io.File#canWrite does not.
      // This is still check-then-act (the real write can still fail after
      // this passes) — it's a fail-fast UX nicety, not a security boundary.
      if parent != null && java.nio.file.Files.exists(parent) &&
        !java.nio.file.Files.isDirectory(parent)
      then
        Left(
          ParqueteerError.IOError(
            new java.io.IOException(s"Output parent is not a directory: $parent")
          )
        )
      else if parent != null && java.nio.file.Files.exists(parent) &&
        !java.nio.file.Files.isWritable(parent)
      then
        Left(
          ParqueteerError.IOError(
            new java.io.IOException(
              s"Output directory is not writable: $parent"
            )
          )
        )
      else Right(())
end CommandSupport
