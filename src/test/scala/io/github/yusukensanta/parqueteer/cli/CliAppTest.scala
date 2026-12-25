package io.github.yusukensanta.parqueteer.cli

import io.circe.Json
import io.circe.syntax.*
import io.github.yusukensanta.parqueteer.config.{
  AppConfig,
  CloudConfig,
  ConfigurationManager,
  OutputConfig,
  S3Config
}
import io.github.yusukensanta.parqueteer.core.models.GlobalOptions
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.file.Files

class CliAppTest extends AnyFlatSpec with Matchers:

  "shouldShowVersion" should "detect --version flag" in {
    CliApp.shouldShowVersion(Array("--version")) shouldBe true
  }

  it should "detect -V flag" in {
    CliApp.shouldShowVersion(Array("-V")) shouldBe true
  }

  it should "return false when no version flag" in {
    CliApp.shouldShowVersion(Array("read", "file.parquet")) shouldBe false
  }

  it should "return false for empty args" in {
    CliApp.shouldShowVersion(Array.empty) shouldBe false
  }

  "shouldShowTopLevelHelp" should "return true for --help with no command" in {
    CliApp.shouldShowTopLevelHelp(Array("--help")) shouldBe true
  }

  it should "return true for -h with no command" in {
    CliApp.shouldShowTopLevelHelp(Array("-h")) shouldBe true
  }

  it should "return false for --help with known command" in {
    CliApp.shouldShowTopLevelHelp(Array("read", "--help")) shouldBe false
  }

  it should "return false when no help flag" in {
    CliApp.shouldShowTopLevelHelp(Array("read", "file.parquet")) shouldBe false
  }

  "detectSubcommandHelp" should "detect read --help" in {
    CliApp.detectSubcommandHelp(Array("read", "--help")) shouldBe Some("read")
  }

  it should "prefer longer match (schema diff over schema)" in {
    CliApp.detectSubcommandHelp(
      Array("schema", "diff", "--help")
    ) shouldBe Some("schema diff")
  }

  it should "return None when no help flag" in {
    CliApp.detectSubcommandHelp(Array("read", "file.parquet")) shouldBe None
  }

  it should "detect convert -h" in {
    CliApp.detectSubcommandHelp(Array("convert", "-h")) shouldBe Some("convert")
  }

  it should "return None for --help without known command" in {
    CliApp.detectSubcommandHelp(Array("--help")) shouldBe None
  }

  it should "route --help to every command the parser declares" in
    CliSpec.commands.foreach { c =>
      val args = c.path.split(' ') :+ "--help"
      withClue(c.path) {
        CliApp.detectSubcommandHelp(args) shouldBe Some(c.path)
        CliApp.shouldShowTopLevelHelp(args) shouldBe false
      }
    }

  // Command line -> the command whose help it shows; None is the top-level help.
  private val helpRequests = List(
    // An argument that is spelled like a command is not one.
    "read count --help"                 -> Some("read"),
    "read a.parquet schema diff --help" -> Some("read"),
    "schema a.parquet diff --help"      -> Some("schema"),
    "count diff schema -h"              -> Some("count"),
    "schema diff read count --help"     -> Some("schema diff"),
    "completions config --help"         -> Some("completions"),
    "read a.parquet --filter count -h"  -> Some("read"),
    "merge a b --output schema --help"  -> Some("merge"),
    "schema diff a b --format json -h"  -> Some("schema diff"),
    // Options, with or without a value, before the command.
    "--help read"                       -> Some("read"),
    "-h schema diff"                    -> Some("schema diff"),
    "schema --help diff"                -> Some("schema diff"),
    "--config x.yaml read --help"       -> Some("read"),
    "--config=x.yaml read --help"       -> Some("read"),
    "--config count read --help"        -> Some("read"),
    "--quiet --region r schema diff -h" -> Some("schema diff"),
    "--config count --help"             -> None,
    // No command, or an unknown one.
    "--help"            -> None,
    "bogus --help"      -> None,
    "bogus read --help" -> None,
    "diff --help"       -> None,
    "- read --help"     -> None
  )

  "--help" should "belong to the command named by the leading non-option arguments" in
    helpRequests.foreach { case (line, expected) =>
      val args = line.split(' ')
      withClue(s"$line: ") {
        CliApp.detectSubcommandHelp(args) shouldBe expected
        CliApp.shouldShowTopLevelHelp(args) shouldBe expected.isEmpty
      }
    }

  it should "not be recognized as an option's value or after --" in
    List(
      "read a.parquet --filter --help",
      "read a.parquet -f -h",
      "--config --help read a.parquet",
      "read -- --help",
      "-- -h",
      ""
    ).foreach { line =>
      val args = line.split(' ').filter(_.nonEmpty)
      withClue(s"$line: ") {
        CliApp.detectSubcommandHelp(args) shouldBe None
        CliApp.shouldShowTopLevelHelp(args) shouldBe false
      }
    }

  "--version" should "not be recognized as an option's value or after --" in
    List(
      "read a.parquet --filter -V",
      "read a.parquet -f --version",
      "--config -V read a.parquet",
      "merge a b -o -V",
      "read -- -V",
      "-- --version"
    ).foreach(line =>
      withClue(s"$line: ")(CliApp.shouldShowVersion(line.split(' ')) shouldBe false)
    )

  it should "be recognized as an option anywhere else" in
    List(
      "read a.parquet -V",
      "read a.parquet --filter x --version",
      "read a.parquet --filter=x -V",
      "read a.parquet --stream -V",
      "--config x.yaml -V",
      "bogus --version",
      "read --help -V"
    ).foreach(line => withClue(s"$line: ")(CliApp.shouldShowVersion(line.split(' ')) shouldBe true))

  "applyAppConfig" should "prefer CLI opts over app config" in {
    val opts   = GlobalOptions(profile = Some("cli-profile"), region = Some("us-west-2"))
    val appCfg = AppConfig(cloud =
      CloudConfig(s3 = S3Config(profile = Some("file-profile"), defaultRegion = Some("eu-west-1")))
    )
    val result = CliApp.applyAppConfig(opts, appCfg)
    result.profile shouldBe Some("cli-profile")
    result.region shouldBe Some("us-west-2")
  }

  it should "fill missing opts from app config" in {
    val opts   = GlobalOptions()
    val appCfg = AppConfig(cloud =
      CloudConfig(s3 = S3Config(profile = Some("file-profile"), defaultRegion = Some("eu-west-1")))
    )
    val result = CliApp.applyAppConfig(opts, appCfg)
    result.profile shouldBe Some("file-profile")
    result.region shouldBe Some("eu-west-1")
  }

  it should "leave None when neither CLI nor config provides values" in {
    val result = CliApp.applyAppConfig(GlobalOptions(), AppConfig())
    result.profile shouldBe None
    result.region shouldBe None
    result.s3EndpointUrl shouldBe None
  }

  it should "wire s3EndpointUrl from config when CLI does not set it" in {
    val appCfg =
      AppConfig(cloud = CloudConfig(s3 = S3Config(endpointUrl = Some("http://minio:9000"))))
    val result = CliApp.applyAppConfig(GlobalOptions(), appCfg)
    result.s3EndpointUrl shouldBe Some("http://minio:9000")
  }

  it should "prefer CLI s3EndpointUrl over config" in {
    val opts   = GlobalOptions(s3EndpointUrl = Some("http://cli-host:9000"))
    val appCfg =
      AppConfig(cloud = CloudConfig(s3 = S3Config(endpointUrl = Some("http://config-host:9000"))))
    val result = CliApp.applyAppConfig(opts, appCfg)
    result.s3EndpointUrl shouldBe Some("http://cli-host:9000")
  }

  "applyAppConfigToCommand" should "fill ReadCommand maxRows from config" in {
    val cmd    = ReadCommand(filePath = "test.parquet")
    val appCfg = AppConfig(output = OutputConfig(maxRows = Some(100)))
    val result = CliApp.applyAppConfigToCommand(cmd, appCfg).asInstanceOf[ReadCommand]
    result.maxRows shouldBe Some(100)
  }

  it should "prefer CLI maxRows over config" in {
    val cmd    = ReadCommand(filePath = "test.parquet", maxRows = Some(50))
    val appCfg = AppConfig(output = OutputConfig(maxRows = Some(100)))
    val result = CliApp.applyAppConfigToCommand(cmd, appCfg).asInstanceOf[ReadCommand]
    result.maxRows shouldBe Some(50)
  }

  it should "fill ConvertCommand maxRows from config" in {
    val cmd    = ConvertCommand(inputPath = "in.csv", outputPath = "out.parquet")
    val appCfg = AppConfig(output = OutputConfig(maxRows = Some(200)))
    val result = CliApp.applyAppConfigToCommand(cmd, appCfg).asInstanceOf[ConvertCommand]
    result.maxRows shouldBe Some(200)
  }

  it should "pass through unrelated commands unchanged" in {
    val cmd    = InfoCommand(filePath = "test.parquet")
    val appCfg = AppConfig(output = OutputConfig(maxRows = Some(100)))
    CliApp.applyAppConfigToCommand(cmd, appCfg) shouldBe cmd
  }

  // One AppConfig per setting, with only that setting changed from its default.
  private def singleChanges: List[(String, AppConfig)] =
    def changed(value: Json): List[Json] =
      value.fold(
        List(Json.fromString("x"), Json.fromInt(7)), // an unset Option of unknown type
        b => List(Json.fromBoolean(!b)),
        n => List(Json.fromInt(n.toInt.get + 1)),
        s => List(Json.fromString(s + "x")),
        _ => Nil,
        _ => Nil
      )
    AppConfig.settings(AppConfig()).map { case (key, value) =>
      val config = changed(value).iterator
        .map(v => key.split('.').foldRight(v)((name, inner) => Json.obj(name -> inner)))
        .flatMap(_.as[AppConfig].toOption)
        .find(_.asJson != AppConfig().asJson)
      key -> config.getOrElse(fail(s"could not change $key"))
    }

  "ConfigurationManager.AppliedSettings" should "list exactly the settings CliApp applies" in {
    def effect(config: AppConfig) = (
      CliApp.applyAppConfig(GlobalOptions(), config),
      CliApp.applyAppConfigToCommand(ReadCommand(filePath = "in.parquet"), config),
      CliApp.applyAppConfigToCommand(
        ConvertCommand(inputPath = "in.csv", outputPath = "out.parquet"),
        config
      )
    )
    val applied = singleChanges.collect {
      case (key, config) if effect(config) != effect(AppConfig()) => key
    }
    applied.toSet shouldBe ConfigurationManager.AppliedSettings
  }

  private def runWithBrokenConfig(validate: Boolean): (Int, String) =
    val file = Files.createTempFile("parqueteer_config_", ".yaml")
    file.toFile.deleteOnExit()
    Files.writeString(file, "output: [unclosed")
    val err     = new ByteArrayOutputStream()
    val prevErr = System.err
    System.setErr(new PrintStream(err, true))
    try
      val code = Console.withOut(new ByteArrayOutputStream()) {
        CliApp.run(
          ArgumentParser.Config(
            command = Some(ConfigCommand(validate = validate)),
            globalOptions = GlobalOptions(configPath = Some(file.toString))
          )
        )
      }
      (code, err.toString)
    finally System.setErr(prevErr)

  "run" should "report a broken config file once for config --validate" in {
    val (code, err) = runWithBrokenConfig(validate = true)
    code shouldBe 1
    err should startWith("Config error: Invalid YAML syntax")
    err should not include "could not load config"
  }

  it should "still warn about a broken config file for other commands" in {
    val (code, err) = runWithBrokenConfig(validate = false)
    code shouldBe 0
    err should include("could not load config")
  }
end CliAppTest
