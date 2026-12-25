package io.github.yusukensanta.parqueteer.core.models

import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import scala.collection.immutable.VectorMap

class RowColumnsTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  private def cells(values: Int*): Array[CellValue] = values.map(CellValue.I32(_)).toArray

  private val row = new RowColumns(Array("b", "a", "c")).row(cells(1, 2, 3))

  "a row" should "behave as a VectorMap built from the same pairs, also with repeated names" in
    // Few names, so that most samples repeat one.
    forAll(Gen.listOf(Gen.oneOf("a", "b", "c", "d", "e", "f", "g", "h"))) { names =>
      val values   = cells(names.indices*)
      val expected = VectorMap.from(names.zip(values))
      val actual   = new RowColumns(names.toArray).row(values)
      actual.toList shouldBe expected.toList
      actual shouldBe expected
      actual.hashCode shouldBe expected.hashCode
      actual.size shouldBe expected.size
      List("a", "b", "h", "z").foreach(n => actual.get(n) shouldBe expected.get(n))
    }

  it should "keep its order when changed" in {
    row.removed("a").toList shouldBe List("b" -> CellValue.I32(1), "c" -> CellValue.I32(3))
    row.updated("a", CellValue.Null).keys.toList shouldBe List("b", "a", "c")
    row.updated("z", CellValue.Null).keys.toList shouldBe List("b", "a", "c", "z")
    row.map((k, v) => k.toUpperCase -> v).keys.toList shouldBe List("B", "A", "C")
  }

  it should "need one value per name" in {
    an[IllegalArgumentException] should be thrownBy new RowColumns(Array("a")).row(cells(1, 2))
  }

  "RowColumns.project" should "reorder columns, fill missing ones with Null and drop the others" in {
    new RowColumns(Array("c", "x", "b")).project(row).toList shouldBe
      List("c" -> CellValue.I32(3), "x" -> CellValue.Null, "b" -> CellValue.I32(1))
  }

  "RowColumns.Reusing" should "follow a change of names between rows" in {
    val rows = new RowColumns.Reusing
    rows.row(Array("a", "b"), cells(1, 2)).toList shouldBe
      List("a" -> CellValue.I32(1), "b" -> CellValue.I32(2))
    rows.row(Array("b", "a"), cells(3, 4)).toList shouldBe
      List("b" -> CellValue.I32(3), "a" -> CellValue.I32(4))
    rows.row(Array("b"), cells(5)).toList shouldBe List("b" -> CellValue.I32(5))
    rows.row(Array.empty, cells()).toList shouldBe Nil
  }
end RowColumnsTest
