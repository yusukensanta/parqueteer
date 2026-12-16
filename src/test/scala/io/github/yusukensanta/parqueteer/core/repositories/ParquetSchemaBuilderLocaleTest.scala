package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.*
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.Locale

/** Declared type names must map the same way whatever the JVM default locale is. */
class ParquetSchemaBuilderLocaleTest extends AnyFlatSpec with Matchers:

  private val turkish = Locale.forLanguageTag("tr-TR")

  // Forked tests run one suite at a time, so changing the default is safe here.
  private def underTurkish[A](body: => A): A =
    val saved = Locale.getDefault
    Locale.setDefault(turkish)
    try body
    finally Locale.setDefault(saved)

  "ParquetSchemaBuilder.buildMessageType" should "accept lowercase type names containing i under tr_TR" in
    underTurkish {
      val built = ParquetSchemaBuilder.buildMessageType(
        ParquetSchema(
          List(
            ColumnInfo("a", "int", false, 0, 0, ""),
            ColumnInfo("c", "string", true, 0, 0, "")
          ),
          0L,
          0L
        )
      )
      built
        .getType(built.getFieldIndex("a"))
        .asPrimitiveType
        .getPrimitiveTypeName shouldBe PrimitiveTypeName.INT32
      built
        .getType(built.getFieldIndex("c"))
        .asPrimitiveType
        .getPrimitiveTypeName shouldBe PrimitiveTypeName.BINARY
    }
end ParquetSchemaBuilderLocaleTest
