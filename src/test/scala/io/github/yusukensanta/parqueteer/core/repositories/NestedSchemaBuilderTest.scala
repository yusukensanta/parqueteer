package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.parquet.schema.MessageTypeParser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.collection.immutable.VectorMap

/** STRUCT/LIST schema building, inference and write-type rendering. */
class NestedSchemaBuilderTest extends AnyFlatSpec with Matchers:

  private def schemaOf(columns: (String, String, Boolean)*): ParquetSchema =
    ParquetSchema(
      columns.toList.map((n, t, opt) => ColumnInfo(n, t, opt, 0, 0, "")),
      0L,
      0L
    )

  private def normalized(s: String) = MessageTypeParser.parseMessageType(s).toString

  // MessageType.getType(String) is ambiguous with its String* overload in Scala 3.
  private def field(g: org.apache.parquet.schema.GroupType, name: String) =
    g.getType(g.getFieldIndex(name))

  "buildMessageType" should "build STRUCT and standard 3-level LIST groups from their dataType" in {
    val built = ParquetSchemaBuilder.buildMessageType(
      schemaOf(
        ("s", "STRUCT<a:INT64,b:LIST<STRING>>", true),
        ("l", "LIST<STRUCT<x:DATE>>", false)
      )
    )
    built.toString shouldBe normalized(
      """message root {
        |  optional group s {
        |    optional int64 a;
        |    optional group b (LIST) {
        |      repeated group list {
        |        optional binary element (STRING);
        |      }
        |    }
        |  }
        |  required group l (LIST) {
        |    repeated group list {
        |      optional group element {
        |        optional int32 x (DATE);
        |      }
        |    }
        |  }
        |}""".stripMargin
    )
  }

  it should "name the column in a type syntax error" in {
    val ex = the[IllegalArgumentException] thrownBy
      ParquetSchemaBuilder.buildMessageType(schemaOf(("s", "STRUCT<a:INT64", true)))
    ex.getMessage should startWith("Column 's': invalid type")
  }

  it should "reject an unknown primitive inside a nested type" in {
    val ex = the[IllegalArgumentException] thrownBy
      ParquetSchemaBuilder.buildMessageType(schemaOf(("s", "STRUCT<a:NOPE>", true)))
    ex.getMessage should include("Unknown dataType 'NOPE'")
  }

  it should "reject MAP and GROUP types, also inside a STRUCT" in
    List("MAP<STRING,INT64>", "GROUP<a:INT32>", "STRUCT<m:MAP<STRING,INT64>>").foreach { t =>
      val ex = the[IllegalArgumentException] thrownBy
        ParquetSchemaBuilder.buildMessageType(schemaOf(("m", t, true)))
      ex.getMessage should include("is not supported for writing")
    }

  "writableTypeOf" should "render STRUCT and LIST groups (legacy lists too) and refuse other layouts" in {
    val schema = MessageTypeParser.parseMessageType(
      """message m {
        |  optional group s { optional int64 a; required binary b (STRING); }
        |  optional group l (LIST) { repeated group list { required int32 element; } }
        |  optional group m (MAP) {
        |    repeated group key_value { required binary key (STRING); optional int32 value; }
        |  }
        |  optional group legacy (LIST) { repeated group array { optional int32 x; } }
        |  optional group twoLevel (LIST) { repeated int32 element; }
        |  optional group nestedRepeated (LIST) { repeated group b { repeated int32 c; } }
        |  optional group withRepeated { repeated int32 c; }
        |  repeated group r { optional int32 x; }
        |  optional group sm { optional group m (MAP) {
        |    repeated group key_value { required binary key (STRING); }
        |  } }
        |}""".stripMargin
    )
    def typeOf(name: String) =
      ParquetSchemaBuilder.writableTypeOf(field(schema, name)).map(_.render)
    typeOf("s") shouldBe Some("STRUCT<a:INT64,b:STRING>")
    typeOf("l") shouldBe Some("LIST<INT32>")
    typeOf("legacy") shouldBe Some("LIST<STRUCT<x:INT32>>")
    typeOf("twoLevel") shouldBe Some("LIST<INT32>")
    typeOf("nestedRepeated") shouldBe Some("LIST<STRUCT<c:LIST<INT32>>>")
    // A repeated field nested in a record is a list of its values.
    typeOf("withRepeated") shouldBe Some("STRUCT<c:LIST<INT32>>")
    List("m", "r", "sm").foreach(typeOf(_) shouldBe None)
  }

  "needsGroupDecoding" should "be true for a nested repeated field and false for structs, MAPs and top-level repeated fields" in {
    def needs(fields: String) =
      ParquetSchemaBuilder.needsGroupDecoding(
        MessageTypeParser.parseMessageType(s"message m { $fields }")
      )
    needs(
      "optional group l (LIST) { repeated group list { optional int32 element; } }"
    ) shouldBe true
    needs("optional group s { optional group t { repeated int32 c; } }") shouldBe true
    needs(
      "optional int32 a; optional group s { optional group t { optional int32 c; } }"
    ) shouldBe false
    needs(
      "optional group m (MAP) { repeated group key_value { required binary key (STRING); optional int32 value; } }"
    ) shouldBe false
    needs("repeated int32 a; repeated group r { repeated int32 c; }") shouldBe false
  }

  "inferSchemaFromRows" should "infer nested types and render them as write types" in {
    val rows = List(
      Map(
        "s" -> CellValue.Struct(VectorMap("a" -> CellValue.I64(1L))),
        "l" -> CellValue.Arr(Vector(CellValue.Arr(Vector(CellValue.Bool(true)))))
      )
    )
    val inferred = ParquetSchemaBuilder.inferSchemaFromRows(rows.iterator)
    ParquetSchemaBuilder.writableTypeOf(field(inferred, "s")).map(_.render) shouldBe
      Some("STRUCT<a:INT64>")
    ParquetSchemaBuilder.writableTypeOf(field(inferred, "l")).map(_.render) shouldBe
      Some("LIST<LIST<BOOLEAN>>")
  }

  it should "name the nested path when a decimal is too wide" in {
    val wide = CellValue.Dec(BigDecimal("1" * 30 + "." + "1" * 10))
    val rows = List(Map("s" -> CellValue.Struct(VectorMap("d" -> CellValue.Arr(Vector(wide))))))
    val ex   = the[IllegalArgumentException] thrownBy
      ParquetSchemaBuilder.inferSchemaFromRows(rows.iterator)
    ex.getMessage should startWith("Column 's.d[]' requires precision 40")
  }

  "HadoopParquetRepository.inferSchemaFromRows" should "report a nested column as one top-level column" in {
    val repo = new HadoopParquetRepository()
    val rows = List(
      Map(
        "id" -> CellValue.I64(1L),
        "s"  -> CellValue.Struct(VectorMap("a" -> CellValue.Str("x")))
      )
    )
    repo.inferSchemaFromRows(rows.iterator).get.columns.map(c => (c.name, c.dataType)) shouldBe
      List("id" -> "INT64", "s" -> "STRUCT<a:STRING>")
  }

  "ParquetWriteOps.writeRowToGroup" should "name the nested field a row doesn't declare" in {
    val schema = ParquetSchemaBuilder.buildMessageType(schemaOf(("s", "STRUCT<a:INT64>", true)))
    val group  = new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema).newGroup()
    val ex     = the[ParqueteerError.RowSchemaMismatchException] thrownBy
      ParquetWriteOps.writeRowToGroup(
        group,
        Map("s" -> CellValue.Struct(VectorMap("zzz" -> CellValue.I64(1L)))),
        schema
      )
    ex.getMessage should include("Column 's.zzz'")
  }

  it should "reject an array for a STRUCT column and a struct for a scalar column" in {
    val schema = ParquetSchemaBuilder.buildMessageType(
      schemaOf(("s", "STRUCT<a:INT64>", true), ("n", "INT64", true))
    )
    def write(row: Map[String, CellValue]) =
      ParquetWriteOps.writeRowToGroup(
        new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema).newGroup(),
        row,
        schema
      )
    (the[IllegalArgumentException] thrownBy write(
      Map("s" -> CellValue.Arr(Vector.empty))
    )).getMessage should
      include("cannot write arr value '[]' to a STRUCT column")
    (the[IllegalArgumentException] thrownBy write(
      Map("n" -> CellValue.Struct(VectorMap("a" -> CellValue.I64(1L))))
    )).getMessage should include("Column 'n'")
  }
end NestedSchemaBuilderTest
