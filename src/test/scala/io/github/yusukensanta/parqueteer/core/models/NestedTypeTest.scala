package io.github.yusukensanta.parqueteer.core.models

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import org.scalacheck.Gen

class NestedTypeTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  "NestedType.isNested" should "recognise STRUCT, MAP and LIST type names" in {
    NestedType.isNested("STRUCT<a:INT32>") shouldBe true
    NestedType.isNested("MAP<STRING,INT64>") shouldBe true
    NestedType.isNested("LIST<STRING>") shouldBe true
  }

  it should "reject primitive and logical type names" in
    List("INT64", "STRING", "DECIMAL(10,2)", "TIMESTAMP_MILLIS").foreach(
      NestedType.isNested(_) shouldBe false
    )

  "NestedType.struct" should "produce a name isNested recognises" in {
    NestedType.isNested(NestedType.struct("a:INT32")) shouldBe true
    NestedType.struct("a:INT32") shouldBe "STRUCT<a:INT32>"
  }

  "FieldSummary.isNested" should "delegate to NestedType" in {
    FieldSummary("s", "STRUCT<x:INT32>", isOptional = true).isNested shouldBe true
    FieldSummary("id", "INT64", isOptional = false).isNested shouldBe false
  }

  "NestedType.isWritable" should "accept primitives, STRUCT and LIST but not MAP or GROUP" in {
    List("INT64", "STRUCT<a:INT32>", "LIST<STRING>").foreach(NestedType.isWritable(_) shouldBe true)
    List("MAP<STRING,INT64>", "GROUP<a:INT32>").foreach(NestedType.isWritable(_) shouldBe false)
  }

  "NestedType.parse" should "parse nested STRUCT and LIST types" in {
    NestedType.parse("STRUCT<a:INT64,b:LIST<STRUCT<c:DECIMAL(10,2),d:STRING>>>") shouldBe Right(
      TypeExpr.Struct(
        List(
          "a" -> TypeExpr.Primitive("INT64"),
          "b" -> TypeExpr.ListOf(
            TypeExpr.Struct(
              List("c" -> TypeExpr.Primitive("DECIMAL(10,2)"), "d" -> TypeExpr.Primitive("STRING"))
            )
          )
        )
      )
    )
  }

  it should "accept lower-case keywords and spaces" in {
    NestedType.parse(" list < struct< a : int64 , b:string > > ") shouldBe Right(
      TypeExpr.ListOf(
        TypeExpr.Struct(
          List("a" -> TypeExpr.Primitive("int64"), "b" -> TypeExpr.Primitive("string"))
        )
      )
    )
  }

  it should "read backtick-quoted field names" in {
    NestedType.parse("STRUCT<`a,b:c`:INT64,`x``y`:STRING>") shouldBe Right(
      TypeExpr.Struct(
        List("a,b:c" -> TypeExpr.Primitive("INT64"), "x`y" -> TypeExpr.Primitive("STRING"))
      )
    )
  }

  it should "keep an unsupported nested type as one primitive token" in {
    NestedType.parse("STRUCT<m:MAP<STRING,INT64>>") shouldBe Right(
      TypeExpr.Struct(List("m" -> TypeExpr.Primitive("MAP<STRING,INT64>")))
    )
  }

  it should "reject malformed types with a message" in
    List(
      "STRUCT<>",
      "STRUCT<a>",
      "STRUCT<a:INT64",
      "LIST<>",
      "LIST<INT64>>",
      "STRUCT<a:INT64,a:STRING>",
      "STRUCT<`a:INT64>"
    ).foreach { t =>
      NestedType.parse(t).left.toOption.get should startWith(s"invalid type '$t'")
    }

  private val genName: Gen[String] =
    Gen.frequency(
      3 -> Gen.identifier,
      2 -> Gen.asciiPrintableStr,
      1 -> Gen
        .listOf(Gen.oneOf("`", ",", "<", ">", ":", " ", "", "a", "é", "日本", "😀"))
        .map(_.mkString),
      1 -> Gen.const("")
    )

  "TypeExpr.quoteName" should "round-trip any field name, including an empty one" in
    forAll(genName, genName) { (a, b) =>
      val t = TypeExpr.Struct(
        List(
          a        -> TypeExpr.Primitive("INT64"),
          s"${b}x" -> TypeExpr.ListOf(TypeExpr.Primitive("STRING"))
        )
      )
      NestedType.parse(t.render) shouldBe Right(t)
    }

  "NestedType.parse" should "accept an empty quoted field name but not an empty unquoted one" in {
    NestedType.parse("STRUCT<``:INT64>") shouldBe Right(
      TypeExpr.Struct(List("" -> TypeExpr.Primitive("INT64")))
    )
    NestedType.parse("STRUCT<:INT64>").isLeft shouldBe true
  }

  private def genType(depth: Int): Gen[TypeExpr] =
    val leaf = Gen.oneOf("INT64", "STRING", "DECIMAL(10,2)", "BOOLEAN").map(TypeExpr.Primitive(_))
    if depth == 0 then leaf
    else
      Gen.frequency(
        2 -> leaf,
        1 -> genType(depth - 1).map(TypeExpr.ListOf(_)),
        1 -> Gen
          .choose(1, 3)
          .flatMap(n => Gen.listOfN(n, Gen.zip(genName, genType(depth - 1))))
          .map(fs => fs.distinctBy(_._1))
          .map(TypeExpr.Struct(_))
      )

  "TypeExpr.render" should "round-trip through NestedType.parse" in
    forAll(genType(4)) { t =>
      NestedType.parse(t.render) shouldBe Right(t)
    }
end NestedTypeTest
