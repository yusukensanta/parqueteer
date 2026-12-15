package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.FieldSummary
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SchemaContractTest extends AnyFlatSpec with Matchers:

  "SchemaContract.parse" should "read name, dataType and optional and ignore other keys" in {
    val json =
      """{
        |  "totalRowCount": 3,
        |  "rowGroupCount": 1,
        |  "columns": [
        |    { "name": "id", "dataType": "INT64", "optional": false, "encodings": ["PLAIN"] },
        |    { "name": "name", "dataType": "STRING", "optional": true, "encodings": [] }
        |  ]
        |}""".stripMargin
    SchemaContract.parse(json) shouldBe Right(
      List(FieldSummary("id", "INT64", false), FieldSummary("name", "STRING", true))
    )
  }

  it should "reject invalid JSON" in {
    SchemaContract.parse("{ not json").left.toOption.get should startWith("not valid JSON")
  }

  it should "reject a document without a columns array" in {
    SchemaContract.parse("""{"fields": []}""").left.toOption.get should include("\"columns\" array")
  }

  it should "reject an empty columns array" in {
    SchemaContract.parse("""{"columns": []}""").left.toOption.get should include(
      "must not be empty"
    )
  }

  it should "name the first malformed column" in {
    val json =
      """{"columns": [{"name": "id", "dataType": "INT64", "optional": false}, {"name": "x"}]}"""
    SchemaContract.parse(json).left.toOption.get should include("column #2")
  }

  // The shape `schema --format json` gives a nested file: leaf columns with the groups above them.
  private val nestedContract =
    """{"columns": [
      |  {"name": "id", "dataType": "INT64", "optional": false, "groups": []},
      |  {"name": "address.city", "dataType": "STRING", "optional": true,
      |   "groups": [{"name": "address", "repetition": "OPTIONAL", "logicalType": null}]},
      |  {"name": "address.zip", "dataType": "INT64", "optional": true,
      |   "groups": [{"name": "address", "repetition": "OPTIONAL", "logicalType": null}]},
      |  {"name": "tags.list.element", "dataType": "STRING", "optional": true,
      |   "groups": [{"name": "tags", "repetition": "REQUIRED", "logicalType": {"type": "LIST"}},
      |              {"name": "list", "repetition": "REPEATED", "logicalType": null}]},
      |  {"name": "items.list.element.sku", "dataType": "STRING", "optional": true,
      |   "groups": [{"name": "items", "repetition": "OPTIONAL", "logicalType": {"type": "LIST"}},
      |              {"name": "list", "repetition": "REPEATED", "logicalType": null},
      |              {"name": "element", "repetition": "OPTIONAL", "logicalType": null}]}
      |]}""".stripMargin

  "SchemaContract.parseForWrite" should "fold nested leaf columns into STRUCT/LIST columns" in {
    SchemaContract.parseForWrite(nestedContract) shouldBe Right(
      List(
        FieldSummary("id", "INT64", isOptional = false),
        FieldSummary("address", "STRUCT<city:STRING,zip:INT64>", isOptional = true),
        FieldSummary("tags", "LIST<STRING>", isOptional = false),
        FieldSummary("items", "LIST<STRUCT<sku:STRING>>", isOptional = true)
      )
    )
  }

  it should "keep a flat contract, or a hand-written nested dataType, as written" in {
    val json =
      """{"columns": [{"name": "a", "dataType": "INT32", "optional": false},
        |{"name": "s", "dataType": "STRUCT<x:INT64>", "optional": true}]}""".stripMargin
    SchemaContract.parseForWrite(json) shouldBe SchemaContract.parse(json)
  }

  it should "reject a MAP column" in {
    val json =
      """{"columns": [{"name": "m.key_value.key", "dataType": "STRING", "optional": false,
        | "groups": [{"name": "m", "repetition": "OPTIONAL", "logicalType": {"type": "MAP"}},
        |            {"name": "key_value", "repetition": "REPEATED", "logicalType": null}]}]}""".stripMargin
    SchemaContract.parseForWrite(json).left.toOption.get should include("a MAP group")
  }

  it should "reject a repeated group outside a LIST" in {
    val json =
      """{"columns": [{"name": "r.x", "dataType": "INT32", "optional": true,
        | "groups": [{"name": "r", "repetition": "REPEATED", "logicalType": null}]}]}""".stripMargin
    SchemaContract.parseForWrite(json).left.toOption.get should include("a repeated group")
  }

  it should "reject a leaf whose name doesn't follow its groups" in {
    val json =
      """{"columns": [{"name": "x", "dataType": "INT32", "optional": true,
        | "groups": [{"name": "r", "repetition": "OPTIONAL", "logicalType": null}]}]}""".stripMargin
    SchemaContract.parseForWrite(json).left.toOption.get should include("does not start with")
  }

  it should "report the same errors as parse for a malformed contract" in {
    SchemaContract.parseForWrite("""{"columns": []}""") shouldBe SchemaContract.parse(
      """{"columns": []}"""
    )
  }
end SchemaContractTest
