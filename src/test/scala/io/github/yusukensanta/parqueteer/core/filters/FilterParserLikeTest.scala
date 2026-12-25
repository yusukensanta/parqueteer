package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.FilterPredicates
import org.apache.parquet.filter2.predicate.{FilterPredicate, Operators}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class FilterParserLikeTest extends AnyFlatSpec with Matchers:

  private def field(name: String, t: PrimitiveTypeName, ann: Option[LogicalTypeAnnotation] = None) =
    val b = Types.primitive(t, Repetition.OPTIONAL)
    ann.fold(b)(a => b.as(a)).named(name)

  private val s: MessageType = new MessageType(
    "test",
    field("name", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.stringType())),
    field("raw", PrimitiveTypeName.BINARY),
    field("kind", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.enumType())),
    field("doc", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.jsonType())),
    field("price", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.decimalType(2, 10))),
    Types
      .primitive(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, Repetition.OPTIONAL)
      .length(4)
      .named("fixed"),
    field("age", PrimitiveTypeName.INT32),
    field("like", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.stringType())),
    Types
      .optionalGroup()
      .addField(field("city", PrimitiveTypeName.BINARY, Some(LogicalTypeAnnotation.stringType())))
      .addField(field("zip", PrimitiveTypeName.INT32))
      .named("address")
  )

  private def predicate(expr: String): FilterPredicate =
    FilterParser.parseWithSchema(expr, s) match
      case Right(f)  => FilterPredicates.of(f)
      case Left(err) => fail(s"expected '$expr' to parse, got: ${err.message}")

  private def error(expr: String): String =
    FilterParser.parseWithSchema(expr, s) match
      case Left(err) => err.message
      case Right(_)  => fail(s"expected '$expr' to be rejected")

  // The LikePredicate inside the predicate of a single LIKE or NOT LIKE.
  private def udp(expr: String): LikePredicate =
    predicate(expr) match
      case a: Operators.And =>
        a.getRight match
          case u: Operators.UserDefined[?, ?] =>
            u.getUserDefinedPredicate.asInstanceOf[LikePredicate]
          case other => fail(s"expected a user-defined predicate, got $other")
      case other => fail(s"expected and(...), got $other")

  "LIKE" should "build a non-null test and a record-level predicate on a string column" in {
    predicate("""name LIKE "a%"""").toString shouldBe
      "and(noteq(name, null), userdefinedbyinstance(name, like(\"a%\")))"
  }

  it should "build NOT LIKE as its own predicate, so NULL matches neither" in {
    predicate("""name NOT LIKE "a%"""").toString shouldBe
      "and(noteq(name, null), userdefinedbyinstance(name, notlike(\"a%\")))"
    udp("""name NOT LIKE "a%"""").keep(null) shouldBe false
    udp("""name LIKE "a%"""").keep(null) shouldBe false
  }

  it should "read LIKE, NOT and ESCAPE in any case" in {
    predicate("""name like "a%"""").toString should include("like(\"a%\")")
    predicate("""name not Like "a%"""").toString should include("notlike(\"a%\")")
    predicate("""name LIKE "a!%" escape "!"""").toString should include(
      "like(\"a!%\" escape \"!\")"
    )
  }

  it should "match with the pattern's wildcards and ESCAPE" in {
    val p = udp("""name LIKE "100!%%" ESCAPE "!"""")
    p.keep(Binary.fromString("100% done")) shouldBe true
    p.keep(Binary.fromString("1000")) shouldBe false
    udp("""name LIKE "_日%"""").keep(Binary.fromString("a日b")) shouldBe true
  }

  it should "keep a column named like a keyword usable" in {
    predicate("""like LIKE "x%"""").toString should include("userdefinedbyinstance(like,")
  }

  it should "accept unannotated BINARY, ENUM and JSON columns" in {
    predicate("""raw LIKE "a%"""").toString should include("userdefinedbyinstance(raw,")
    predicate("""kind LIKE "a%"""").toString should include("userdefinedbyinstance(kind,")
    predicate("""doc LIKE "%x%"""").toString should include("userdefinedbyinstance(doc,")
  }

  it should "work on a nested string leaf" in {
    predicate("""address.city LIKE "To%"""").toString shouldBe
      "and(noteq(address.city, null), userdefinedbyinstance(address.city, like(\"To%\")))"
  }

  it should "combine with AND, OR and NOT" in {
    predicate("""name LIKE "a%" AND age > 3""").toString should startWith("and(and(noteq(name")
    predicate("""age > 3 OR name NOT LIKE "a%"""").toString should startWith("or(gt(age, 3)")
    predicate("""NOT name LIKE "a%"""").toString should startWith("not(and(noteq(name")
  }

  it should "parse without a schema" in {
    FilterParser.parse("""name LIKE "a%"""") shouldBe a[Right[?, ?]]
    FilterParser.parse("""name NOT LIKE "a%" ESCAPE "!"""") shouldBe a[Right[?, ?]]
  }

  "LIKE errors" should "name a non-string column" in {
    for col <- List("age", "price", "fixed", "address.zip") do
      val msg = error(s"""$col LIKE "1%"""")
      msg should include("Filter parse error")
      msg should include(s"'$col'")
      msg should include("string column")
    error("""age NOT LIKE "1%"""") should include("NOT LIKE")
  }

  it should "name the column for a pattern that is not a string" in {
    for pattern <- List("5", "1.5", "true", "NULL", "") do
      val msg = error(s"name LIKE $pattern")
      msg should include("'name'")
      msg should include("takes a quoted string pattern")
    FilterParser.parse("name LIKE 5").left.toOption.get.message should include("'name'")
  }

  it should "reject a group column and a missing column" in {
    error("""address LIKE "a%"""") should include("group column 'address'")
    error("""nope LIKE "a%"""") should include("'nope' not found")
  }

  it should "reject a bad ESCAPE" in {
    error("""name LIKE "a" ESCAPE "ab"""") should include("one character")
    error("""name LIKE "a" ESCAPE """"") should include("one character")
    error("""name LIKE "a" ESCAPE "%"""") should include("wildcard")
    error("""name LIKE "a!b" ESCAPE "!"""") should include("must be followed by")
    error("""name LIKE "a!" ESCAPE "!"""") should include("ends with")
    error("""name LIKE "a" ESCAPE 1""") should include("ESCAPE")
    error("""name LIKE "a" ESCAPE""") should include("ESCAPE")
  }

  it should "require LIKE after a column's NOT" in {
    error("""name NOT "a"""") should include("expected LIKE after 'name NOT'")
    error("""name NOT = "a"""") should include("expected LIKE")
  }
end FilterParserLikeTest
