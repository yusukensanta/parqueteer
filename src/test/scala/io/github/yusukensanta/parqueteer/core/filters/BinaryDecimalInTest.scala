package io.github.yusukensanta.parqueteer.core.filters

import com.github.mjakubowski84.parquet4s.FilterPredicates
import org.apache.parquet.filter2.predicate.{Operators, Statistics}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{
  LogicalTypeAnnotation,
  MessageTypeParser,
  PrimitiveComparator,
  Types
}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

class BinaryDecimalInTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private val numericOrder = Types
    .required(PrimitiveTypeName.BINARY)
    .as(LogicalTypeAnnotation.decimalType(0, 30))
    .named("d")
    .comparator[Binary]()

  private def bytes(v: BigInt, padding: Int): Array[Byte] =
    Array.fill(padding)((if v < 0 then -1 else 0).toByte) ++ v.toByteArray

  private def bin(v: BigInt, padding: Int = 0): Binary =
    Binary.fromConstantByteArray(bytes(v, padding))

  private def in(vs: BigInt*): BinaryDecimalIn = new BinaryDecimalIn(vs.map(bin(_)))

  private def stats(min: Binary, max: Binary): Statistics[Binary] =
    new Statistics(min, max, numericOrder)

  // Close together, so that lists and values overlap, and around the points where the byte length grows.
  private val number: Gen[BigInt] = Gen.oneOf(
    Gen.choose(-5, 5).map(BigInt(_)),
    Gen.choose(-3, 3).map(BigInt(128) + _),
    Gen.choose(-3, 3).map(BigInt(-128) + _),
    Gen.choose(-2, 2).map(BigInt(2).pow(80) + _),
    Gen.choose(-2, 2).map(-BigInt(2).pow(80) + _)
  )

  private val stored: Gen[(BigInt, Binary)] =
    for v <- number; padding <- Gen.choose(0, 4) yield (v, bin(v, padding))

  "IN on a BINARY or FIXED decimal column" should "be one lookup, however long the list" in {
    val schema = MessageTypeParser.parseMessageType(
      """message m {
        |  optional binary b (DECIMAL(20,2));
        |  optional fixed_len_byte_array(9) f (DECIMAL(20,2));
        |}""".stripMargin
    )
    for col <- List("b", "f") do
      val expr = s"$col IN (${(1 to 1000).mkString(", ")})"
      FilterPredicates.of(FilterParser.parseWithSchema(expr, schema).toOption.get) match
        case and: Operators.And =>
          and.getLeft.toString shouldBe s"noteq($col, null)"
          and.getRight shouldBe a[Operators.UserDefinedByInstance[?, ?]]
        case other => fail(s"expected a null test and a lookup, got ${other.getClass}")
  }

  "BinaryDecimalIn" should "never keep a null" in {
    in(0).keep(null) shouldBe false
    in(0).acceptsNullValue shouldBe false
  }

  it should "find a number however its bytes are padded" in
    forAll(Gen.nonEmptyListOf(number), stored, minSuccessful(2000)) { case (list, (v, binary)) =>
      in(list*).keep(binary) shouldBe list.contains(v)
    }

  it should "read an empty value as zero, as Parquet's numeric order does" in {
    val empty = Binary.fromConstantByteArray(Array.emptyByteArray)
    numericOrder.compare(empty, bin(0)) shouldBe 0
    in(0).keep(empty) shouldBe true
    in(1).keep(empty) shouldBe false
    in(1).canDrop(stats(empty, empty)) shouldBe true
  }

  it should "not hold on to the buffer of a value or a literal" in {
    val buffer    = bytes(7, padding = 2)
    val predicate = new BinaryDecimalIn(List(Binary.fromReusedByteArray(buffer)))
    predicate.keep(Binary.fromReusedByteArray(buffer)) shouldBe true
    buffer(2) = 9
    predicate.keep(Binary.fromReusedByteArray(buffer)) shouldBe false
    predicate.keep(bin(7)) shouldBe true
  }

  it should "drop exactly the row groups whose range holds no literal" in
    forAll(Gen.nonEmptyListOf(number), stored, stored, minSuccessful(2000)) { case (list, a, b) =>
      val (min, max) = if a._1 <= b._1 then (a, b) else (b, a)
      in(list*).canDrop(stats(min._2, max._2)) shouldBe
        !list.exists(v => v >= min._1 && v <= max._1)
    }

  it should "drop a row group under NOT exactly when its only value is in the list" in {
    forAll(Gen.nonEmptyListOf(number), stored, stored, minSuccessful(2000)) { case (list, a, b) =>
      val (min, max) = if a._1 <= b._1 then (a, b) else (b, a)
      in(list*).inverseCanDrop(stats(min._2, max._2)) shouldBe
        (min._1 == max._1 && list.contains(min._1))
    }
    // Same number, different padding.
    in(-3).inverseCanDrop(stats(bin(-3, 4), bin(-3))) shouldBe true
  }

  it should "not drop a row group whose statistics are in another order" in {
    // As unsigned bytes, 1 sorts before -1 (0xFF), so the numeric range is reversed.
    val unsigned = PrimitiveComparator.UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR
    in(5).canDrop(new Statistics(bin(1), bin(2), unsigned)) shouldBe false
    in(1).inverseCanDrop(new Statistics(bin(1), bin(1), unsigned)) shouldBe false
    in(5).canDrop(stats(bin(1), bin(-1))) shouldBe false
    in(1).inverseCanDrop(stats(bin(1), bin(-1))) shouldBe false
  }

  it should "survive serialization, equal to the original" in {
    val out = new ByteArrayOutputStream()
    new ObjectOutputStream(out).writeObject(in(1, -200))
    val copy = new ObjectInputStream(new ByteArrayInputStream(out.toByteArray)).readObject()
    copy shouldBe in(-200, 1)
    copy.hashCode shouldBe in(-200, 1).hashCode
    copy should not be in(1)
    copy.asInstanceOf[BinaryDecimalIn].keep(bin(-200, 3)) shouldBe true
    copy.toString shouldBe "in(-200, 1)"
  }
end BinaryDecimalInTest
