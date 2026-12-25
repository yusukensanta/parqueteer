package io.github.yusukensanta.parqueteer.cli

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.services.ParquetService

/**
 * Exposes the cli's private convert path to tests in other packages (the S3
 * integration suite lives in core.cloud, which CI runs by class name).
 */
object CliTestAccess:

  def convert(
      service: ParquetService,
      inputPath: String,
      outputPath: String
  ): Either[ParqueteerError, Unit] =
    WriteCommands.performConvert(service, inputPath, outputPath, ConversionConfig())

  /** Runs write, convert and merge (one and several inputs) to `output`; returns the exit codes. */
  def writeCommandCodes(
      service: ParquetService,
      csvInputs: List[String],
      parquetInputs: List[String],
      output: String => String,
      dryRun: Boolean
  ): Map[String, Int] =
    val quiet   = GlobalOptions(quiet = true)
    val csv     = csvInputs.head
    val parquet = parquetInputs.head
    val write   = WriteCommand(csv, output("write.parquet"), InputFormat.Csv, dryRun = dryRun)
    def convert(input: String, out: String) =
      ConvertCommand(input, output(out), dryRun = dryRun)
    Map(
      "write"       -> WriteCommands.executeWrite(service, write, quiet),
      "write multi" -> WriteCommands.executeWriteMulti(
        service,
        csvInputs,
        write.copy(outputPath = output("write-multi.parquet")),
        quiet
      ),
      "csv to parquet" ->
        WriteCommands.executeConvert(service, convert(csv, "csv.parquet"), quiet),
      "parquet to parquet" ->
        WriteCommands.executeConvert(service, convert(parquet, "copy.parquet"), quiet),
      "parquet to csv" ->
        WriteCommands.executeConvert(service, convert(parquet, "text.csv"), quiet),
      "parquet to csv multi" -> WriteCommands.executeConvertMulti(
        service,
        parquetInputs,
        convert(parquet, "text-multi.csv"),
        quiet
      ),
      "merge" -> WriteCommands.executeMerge(
        service,
        MergeCommand(parquetInputs, output("merged.parquet"), dryRun = dryRun),
        quiet
      )
    )
  end writeCommandCodes
end CliTestAccess
