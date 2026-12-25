package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.*
import io.github.yusukensanta.parqueteer.core.repositories.HadoopParquetRepository
import io.github.yusukensanta.parqueteer.core.models.SchemaMode
import org.scalatest.Tag
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import org.apache.parquet.schema.{MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition

object MergeIntegrationTest extends Tag("IntegrationTest")

class MergeIntegrationTest extends AnyFlatSpec with Matchers:

  private val repo    = new HadoopParquetRepository()
  private val service = new ParquetService(repo)

  private def tempFile(): java.io.File =
    val f = Files.createTempFile("parqueteer_merge_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    f

  private def writeTemp(data: List[Map[String, CellValue]]): String =
    val f = tempFile()
    repo
      .writeContent(LocalPath(f.getAbsolutePath), data, None)
      .fold(e => throw e, _ => f.getAbsolutePath)

  private def writeTempWithSchema(schema: MessageType): String =
    import org.apache.parquet.hadoop.example.ExampleParquetWriter
    val f      = tempFile()
    val conf   = new org.apache.hadoop.conf.Configuration()
    val writer = ExampleParquetWriter
      .builder(new org.apache.hadoop.fs.Path(f.getAbsolutePath))
      .withType(schema)
      .withConf(conf)
      .build()
    writer.close()
    f.getAbsolutePath

  private val data1 = List(
    Map("id" -> CellValue.I64(1L), "name" -> CellValue.Str("Alice")),
    Map("id" -> CellValue.I64(2L), "name" -> CellValue.Str("Bob"))
  )

  private val data2 = List(
    Map("id" -> CellValue.I64(3L), "name" -> CellValue.Str("Charlie")),
    Map("id" -> CellValue.I64(4L), "name" -> CellValue.Str("Dana"))
  )

  // ── Strict mode ─────────────────────────────────────────────────────────

  "ParquetService.mergeFiles" should "merge two identical-schema files" taggedAs MergeIntegrationTest in {
    val in1 = writeTemp(data1)
    val in2 = writeTemp(data2)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isRight shouldBe true
    result.toOption.get shouldBe 4L

    val content =
      repo.readContent(ParquetFile(LocalPath(out)), ReadConfig()).get
    content.rows should have length 4
    content.rows.map(_("id")) should contain allOf (
      CellValue.I64(1L),
      CellValue.I64(2L),
      CellValue.I64(3L),
      CellValue.I64(4L)
    )
  }

  it should "fail strict merge when schemas differ" taggedAs MergeIntegrationTest in {
    val in1 = writeTemp(
      List(Map("id" -> CellValue.I64(1L), "name" -> CellValue.Str("Alice")))
    )
    val in2 = writeTemp(
      List(Map("id" -> CellValue.I64(2L), "score" -> CellValue.F64(99.0)))
    )
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("Schema mismatch")
  }

  it should "fail strict merge when nested struct schemas differ" taggedAs MergeIntegrationTest in {
    val schemaWithStreet = Types
      .buildMessage()
      .addField(
        Types
          .optionalGroup()
          .addField(
            Types
              .primitive(PrimitiveTypeName.BINARY, Repetition.OPTIONAL)
              .named("street")
          )
          .named("address")
      )
      .named("msg")
    val schemaWithZip = Types
      .buildMessage()
      .addField(
        Types
          .optionalGroup()
          .addField(
            Types
              .primitive(PrimitiveTypeName.INT32, Repetition.OPTIONAL)
              .named("zip")
          )
          .named("address")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaWithStreet)
    val in2 = writeTempWithSchema(schemaWithZip)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("Schema mismatch")
  }

  it should "detect type conflict in union merge when nested struct schemas differ" taggedAs MergeIntegrationTest in {
    val schemaWithStreet = Types
      .buildMessage()
      .addField(
        Types
          .optionalGroup()
          .addField(
            Types
              .primitive(PrimitiveTypeName.BINARY, Repetition.OPTIONAL)
              .named("street")
          )
          .named("address")
      )
      .named("msg")
    val schemaWithZip = Types
      .buildMessage()
      .addField(
        Types
          .optionalGroup()
          .addField(
            Types
              .primitive(PrimitiveTypeName.INT32, Repetition.OPTIONAL)
              .named("zip")
          )
          .named("address")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaWithStreet)
    val in2 = writeTempWithSchema(schemaWithZip)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Union)
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("Type conflicts")
  }

  it should "fail with fewer than two input files" taggedAs MergeIntegrationTest in {
    val in1 = writeTemp(data1)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
  }

  it should "fail with empty input list" taggedAs MergeIntegrationTest in {
    val out    = tempFile().getAbsolutePath
    val result =
      service.mergeFiles(List.empty, out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
  }

  it should "succeed strict merge when files have the same columns in different physical order" taggedAs MergeIntegrationTest in {
    val schemaIdName = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.OPTIONAL)
          .named("id")
      )
      .addField(
        Types
          .primitive(PrimitiveTypeName.BINARY, Repetition.OPTIONAL)
          .named("name")
      )
      .named("msg")
    val schemaNameId = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.BINARY, Repetition.OPTIONAL)
          .named("name")
      )
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.OPTIONAL)
          .named("id")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaIdName)
    val in2 = writeTempWithSchema(schemaNameId)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isRight shouldBe true
  }

  it should "fail strict merge when fields have the same name and type but different nullability" taggedAs MergeIntegrationTest in {
    val schemaOptional = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.OPTIONAL)
          .named("id")
      )
      .named("msg")
    val schemaRequired = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaOptional)
    val in2 = writeTempWithSchema(schemaRequired)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
    result.left.toOption.get.userMessage should include("Schema mismatch")
  }

  it should "include 'type/nullability changed' detail when column exists in both files but with different type" taggedAs MergeIntegrationTest in {
    val schemaInt32 = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT32, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")
    val schemaInt64 = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaInt32)
    val in2 = writeTempWithSchema(schemaInt64)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
    val msg = result.left.toOption.get.userMessage
    msg should include("Schema mismatch")
    msg should include("type/nullability changed")
    msg should include("id")
    msg should not include "missing:"
    msg should not include "extra:"
  }

  it should "include 'type/nullability changed' detail when column exists in both files but with different nullability" taggedAs MergeIntegrationTest in {
    val schemaOptional = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.OPTIONAL)
          .named("id")
      )
      .named("msg")
    val schemaRequired = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")

    val in1 = writeTempWithSchema(schemaOptional)
    val in2 = writeTempWithSchema(schemaRequired)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Strict)
    result.isLeft shouldBe true
    val msg = result.left.toOption.get.userMessage
    msg should include("Schema mismatch")
    msg should include("type/nullability changed")
    msg should include("id")
  }

  // ── Union mode ──────────────────────────────────────────────────────────

  it should "merge files with different schemas in union mode" taggedAs MergeIntegrationTest in {
    val in1 = writeTemp(
      List(Map("id" -> CellValue.I64(1L), "name" -> CellValue.Str("Alice")))
    )
    val in2 = writeTemp(
      List(Map("id" -> CellValue.I64(2L), "score" -> CellValue.F64(99.0)))
    )
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Union)
    result.isRight shouldBe true
    result.toOption.get shouldBe 2L

    val rows =
      repo.readContent(ParquetFile(LocalPath(out)), ReadConfig()).get.rows
    rows should have length 2
  }

  it should "preserve REQUIRED nullability for columns present and required in all union inputs" taggedAs MergeIntegrationTest in {
    val requiredSchema = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")
    val in1 = writeTempWithSchema(requiredSchema)
    val in2 = writeTempWithSchema(requiredSchema)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Union)
    result.isRight shouldBe true

    val schema = repo.readFileInfo(ParquetFile(LocalPath(out))).map(_._1).get
    val idCol  = schema.columns.find(_.name == "id").get
    idCol.isOptional shouldBe false
  }

  it should "mark column as OPTIONAL in union mode if it is absent from any input" taggedAs MergeIntegrationTest in {
    val schemaWithId = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .addField(
        Types
          .primitive(PrimitiveTypeName.BINARY, Repetition.OPTIONAL)
          .named("name")
      )
      .named("msg")
    val schemaIdOnly = Types
      .buildMessage()
      .addField(
        Types
          .primitive(PrimitiveTypeName.INT64, Repetition.REQUIRED)
          .named("id")
      )
      .named("msg")
    val in1 = writeTempWithSchema(schemaWithId)
    val in2 = writeTempWithSchema(schemaIdOnly)
    val out = tempFile().getAbsolutePath

    val result =
      service.mergeFiles(List(in1, in2), out, WriteConfig(), SchemaMode.Union)
    result.isRight shouldBe true

    val schema  = repo.readFileInfo(ParquetFile(LocalPath(out))).map(_._1).get
    val idCol   = schema.columns.find(_.name == "id").get
    val nameCol = schema.columns.find(_.name == "name").get
    idCol.isOptional shouldBe false  // required in both
    nameCol.isOptional shouldBe true // absent from in2
  }

  it should "call progress callback for each input file" taggedAs MergeIntegrationTest in {
    val in1 = writeTemp(data1)
    val in2 = writeTemp(data2)
    val out = tempFile().getAbsolutePath

    val calls = scala.collection.mutable.ListBuffer[(Int, Int, String)]()
    service.mergeFiles(
      List(in1, in2),
      out,
      WriteConfig(),
      SchemaMode.Strict,
      (i, n, p) => calls += ((i, n, p))
    )

    calls should have length 2
    calls(0)._1 shouldBe 1
    calls(1)._1 shouldBe 2
    calls(0)._2 shouldBe 2
  }

  // A dataset directory as pyarrow and Hadoop jobs write it: the row groups in `_metadata`
  // point at the data files, so reading them from `_metadata` itself fails.
  @scala.annotation.nowarn("cat=deprecation")
  private def writeSummaryFiles(dir: java.nio.file.Path, names: List[String]): Unit =
    import org.apache.hadoop.fs.Path as HadoopPath
    import org.apache.parquet.hadoop.util.HadoopInputFile
    import org.apache.parquet.hadoop.{Footer, ParquetFileReader, ParquetFileWriter}
    import scala.jdk.CollectionConverters.*
    val conf    = new org.apache.hadoop.conf.Configuration()
    val root    = new HadoopPath(dir.toUri)
    val footers = names.map { name =>
      val path = new HadoopPath(root, name)
      scala.util.Using.resource(ParquetFileReader.open(HadoopInputFile.fromPath(path, conf)))(r =>
        new Footer(path, r.getFooter)
      )
    }
    ParquetFileWriter.writeMetadataFile(conf, root, footers.asJava)
    // Hadoop's local file system adds checksum files, which `*` would match too.
    List("._metadata.crc", "._common_metadata.crc").foreach(n =>
      Files.deleteIfExists(dir.resolve(n))
    )

  "A glob over a directory with summary files" should "read, merge and count the data files only" taggedAs MergeIntegrationTest in {
    val dir   = Files.createTempDirectory("parqueteer_summary_")
    val names = List("p0.parquet", "p1.parquet")
    try
      names.zip(List(data1, data2)).foreach { (name, rows) =>
        repo.writeContent(LocalPath(dir.resolve(name).toString), rows, None).get
      }
      writeSummaryFiles(dir, names)
      Files.exists(dir.resolve("_metadata")) shouldBe true
      Files.exists(dir.resolve("_common_metadata")) shouldBe true

      val paths = service.resolveGlob(dir.resolve("*").toString).toOption.get
      paths shouldBe names.map(dir.resolve(_).toString)
      paths.flatMap(p =>
        repo.readContent(ParquetFile(LocalPath(p)), ReadConfig()).get.rows
      ) shouldBe data1 ++ data2
      val out = tempFile().getAbsolutePath
      service.mergeFiles(paths, out, WriteConfig(), SchemaMode.Strict) shouldBe Right(4L)
      repo.readContent(ParquetFile(LocalPath(out)), ReadConfig()).get.rows shouldBe data1 ++ data2

      // Named without a glob, the summary file is still opened: its footer lists every row.
      val summary = dir.resolve("_metadata").toString
      service.resolveGlob(summary) shouldBe Right(List(summary))
      service.getFileInfo(summary).toOption.get.rowGroups.map(_.rowCount).sum shouldBe 4L
    finally
      scala.util.Using.resource(Files.list(dir))(_.forEach(Files.delete(_)))
      Files.delete(dir)
  }
end MergeIntegrationTest
