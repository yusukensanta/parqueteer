package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.models.ParqueteerError.toParqueteerError
import io.github.yusukensanta.parqueteer.core.repositories.ParquetRepository
import io.github.yusukensanta.parqueteer.core.services.LocationParsing.{
  parseLocation,
  parseLocations
}
import io.github.yusukensanta.parqueteer.core.util.Eithers

/**
 * Multi-file parquet operations that stream rows into one output: merging
 * several parquet files and parquet → parquet conversion.
 */
private[services] class MergeOperations(
    repository: ParquetRepository,
    streamWrite: StreamWriteSupport
):

  import streamWrite.{
    abortOnReadError,
    buildExplicitSchema,
    handleStreamWriteResult,
    projectRow,
    refuseExistingOutput
  }

  def mergeFiles(
      inputPaths: List[String],
      outputPath: String,
      writeConfig: WriteConfig,
      schemaMode: SchemaMode,
      onProgress: (Int, Int, String) => Unit = (_, _, _) => (),
      fileParallelism: Int = 1
  ): Either[ParqueteerError, Long] =
    planMerge(inputPaths, outputPath, schemaMode, fileParallelism).flatMap(
      streamMerge(_, inputPaths, writeConfig, onProgress, fileParallelism)
    )

  /** Runs every check `mergeFiles` makes before it opens the output, and writes nothing. */
  def checkMergeFiles(
      inputPaths: List[String],
      outputPath: String,
      schemaMode: SchemaMode,
      fileParallelism: Int
  ): Either[ParqueteerError, Unit] =
    planMerge(inputPaths, outputPath, schemaMode, fileParallelism).flatMap(plan =>
      validateSchema(plan.schema)
    )

  // What a write needs once its inputs and output have passed every check.
  private case class WritePlan(
      inputLocations: Vector[StorageLocation],
      outputLocation: StorageLocation,
      schema: ParquetSchema
  )

  // The writer rejects a schema it can't write once it runs; a check has to ask.
  private def validateSchema(schema: ParquetSchema): Either[ParqueteerError, Unit] =
    repository.validateWriteSchema(schema).toParqueteerError

  private def planMerge(
      inputPaths: List[String],
      outputPath: String,
      schemaMode: SchemaMode,
      fileParallelism: Int
  ): Either[ParqueteerError, WritePlan] =
    if inputPaths.size < 2 then
      Left(
        ParqueteerError.UnsupportedOperation(
          "merge",
          "merge requires at least two input files"
        )
      )
    else
      for
        inputLocations <- parseLocations(inputPaths)
        schemas        <- readAllSchemas(inputLocations, fileParallelism)
        mergedFields   <- SchemaReconciler.reconcile(schemas, inputPaths, schemaMode)
        outputLocation <- parseLocation(outputPath)
        _              <- refuseExistingOutput(outputLocation)
        _              <- refuseUnmergeable(mergedFields)
      yield
        // compression controlled by WriteConfig, not ColumnInfo
        WritePlan(
          inputLocations,
          outputLocation,
          buildExplicitSchema(mergedFields, compressionCodec = "")
        )

  private def refuseUnmergeable(fields: List[FieldSummary]): Either[ParqueteerError, Unit] =
    val nestedFields = fields.filterNot(f => NestedType.isWritable(f.dataType))
    if nestedFields.isEmpty then Right(())
    else
      Left(
        ParqueteerError.UnsupportedOperation(
          "merge",
          s"Cannot merge files containing MAP or other non-STRUCT/LIST nested columns: ${nestedFields.map(_.name).mkString(", ")}. " +
            "Flatten them before merging."
        )
      )

  def checkSchemaCompatibility(
      paths: List[String],
      schemaMode: SchemaMode,
      fileParallelism: Int = 1
  ): Either[ParqueteerError, Unit] =
    for
      locations <- parseLocations(paths)
      schemas   <- readAllSchemas(locations, fileParallelism)
      _         <- SchemaReconciler.reconcile(schemas, paths, schemaMode)
    yield ()

  /**
   * Read the field-summary schema for each input file, up to
   * `fileParallelism` at once, preserving order. Stops on a read failure and
   * returns the first one in input order.
   */
  private def readAllSchemas(
      locations: Vector[StorageLocation],
      fileParallelism: Int
  ): Either[ParqueteerError, Vector[List[FieldSummary]]] =
    Eithers.traverseBounded(locations, fileParallelism, "parqueteer-schema-read")(loc =>
      repository.readSchemaFields(ParquetFile(loc)).toParqueteerError
    )

  /**
   * Stream rows from each input file into a single output writer. On the first
   * read failure throws a sentinel exception through the writer so the partial
   * output is deleted before returning the real error. Returns the count of
   * rows written on success.
   */
  private def streamMerge(
      plan: WritePlan,
      inputPaths: List[String],
      writeConfig: WriteConfig,
      onProgress: (Int, Int, String) => Unit,
      fileParallelism: Int
  ): Either[ParqueteerError, Long] =
    import plan.{inputLocations, outputLocation, schema}
    val fieldNames                    = schema.columns.map(_.name).toArray
    val nameToIndex: Map[String, Int] = fieldNames.zipWithIndex.toMap
    val writeResult                   = repository
      .writeContentStream(outputLocation, schema, writeConfig) { write =>
        // Up to `fileParallelism` input files are fetched concurrently
        // ahead of `write`, each buffered through a bounded queue — see
        // RowPipeline. Output row order still matches inputLocations order
        // regardless of which file's cloud fetch happens to finish first.
        val pipelineResult = RowPipeline.run(
          inputLocations.zipWithIndex.toList,
          fileParallelism
        ) { case ((loc, i), sink) =>
          onProgress(i + 1, inputLocations.size, inputPaths(i))
          repository
            .streamContent(ParquetFile(loc), ReadConfig())(row =>
              sink(projectRow(row, fieldNames, nameToIndex))
            )
            .toEither
        }(write)
        abortOnReadError(pipelineResult.toTry)
      }

    handleStreamWriteResult(writeResult)

  end streamMerge

  /**
   * Stream parquet → parquet conversion without loading the entire file into
   * memory. Reads the source schema, opens a streaming writer for the output,
   * and feeds rows one at a time. Deletes partial output on failure.
   */
  def convertParquetFile(
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig
  ): Either[ParqueteerError, Long] =
    planConvert(inputPath, outputPath, conversionConfig).flatMap { plan =>
      val writeResult = repository.writeContentStream(
        plan.outputLocation,
        plan.schema,
        conversionConfig.writeConfig
      ) { write =>
        val readResult = repository
          .streamContent(
            ParquetFile(plan.inputLocations.head),
            ReadConfig(maxRows = conversionConfig.maxRows)
          )(write)
        abortOnReadError(readResult)
      }
      handleStreamWriteResult(writeResult)
    }

  /** Runs every check `convertParquetFile` makes before it opens the output, and writes nothing. */
  def checkConvertParquetFile(
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig
  ): Either[ParqueteerError, Unit] =
    planConvert(inputPath, outputPath, conversionConfig).flatMap(plan =>
      validateSchema(plan.schema)
    )

  private def planConvert(
      inputPath: String,
      outputPath: String,
      conversionConfig: ConversionConfig
  ): Either[ParqueteerError, WritePlan] =
    for
      inputLocation  <- parseLocation(inputPath)
      outputLocation <- parseLocation(outputPath)
      _              <- refuseExistingOutput(outputLocation)
      schemaFields   <- repository
        .readSchemaFields(ParquetFile(inputLocation))
        .toParqueteerError
    yield WritePlan(
      Vector(inputLocation),
      outputLocation,
      buildExplicitSchema(schemaFields, conversionConfig.writeConfig.compressionType.codecName)
    )
end MergeOperations
