package io.github.yusukensanta.parqueteer.core.repositories

import io.github.yusukensanta.parqueteer.core.models.CellValue
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.example.data.simple.SimpleGroupFactory

class ParquetRecordDecoderTest extends AnyFlatSpec with Matchers:

  // ── rowDecoder ───────────────────────────────────────────────────────────

  "ParquetRecordDecoder.rowDecoder" should "decode plain INT32 field" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int32 age; }"
    )
    val group  = new SimpleGroupFactory(schema).newGroup().append("age", 42)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("age") shouldBe CellValue.I32(42)
  }

  it should "decode plain INT64 field" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int64 big_num; }"
    )
    val group =
      new SimpleGroupFactory(schema).newGroup().append("big_num", 9876543210L)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("big_num") shouldBe CellValue.I64(9876543210L)
  }

  it should "decode BOOLEAN field" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required boolean active; }"
    )
    val group  = new SimpleGroupFactory(schema).newGroup().append("active", true)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("active") shouldBe CellValue.Bool(true)
  }

  it should "decode BINARY field as UTF-8 string" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required binary name (UTF8); }"
    )
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("name", org.apache.parquet.io.api.Binary.fromString("Alice"))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("name") shouldBe CellValue.Str("Alice")
  }

  it should "decode unannotated BINARY field as CellValue.Bytes (not Str)" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required binary raw_data; }"
    )
    val bytes = Array[Byte](0x00.toByte, 0xff.toByte, 0xfe.toByte)
    val bin   = org.apache.parquet.io.api.Binary.fromConstantByteArray(bytes)
    val group =
      new SimpleGroupFactory(schema).newGroup().append("raw_data", bin)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("raw_data") match
      case CellValue.Bytes(actual) => actual.toSeq shouldBe bytes.toSeq
      case other                   => fail(s"Expected CellValue.Bytes, got $other")
  }

  it should "decode STRING-annotated BINARY as Str, not Bytes" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required binary label (STRING); }"
    )
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("label", org.apache.parquet.io.api.Binary.fromString("hello"))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("label") shouldBe CellValue.Str("hello")
  }

  it should "decode INT32 DATE field as LocalDate" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int32 dob (DATE); }"
    )
    // epoch day 0 = 1970-01-01
    val group  = new SimpleGroupFactory(schema).newGroup().append("dob", 0)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("dob") shouldBe CellValue.Date(java.time.LocalDate.of(1970, 1, 1))
  }

  it should "decode INT32 DATE field for a known date" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int32 birth (DATE); }"
    )
    val epochDay = java.time.LocalDate.of(1990, 6, 15).toEpochDay.toInt
    val group    =
      new SimpleGroupFactory(schema).newGroup().append("birth", epochDay)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("birth") shouldBe CellValue.Date(java.time.LocalDate.of(1990, 6, 15))
  }

  it should "emit CellValue.Null for absent optional field (not omit it)" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int32 maybe_field; }"
    )
    // Create group without appending the field — repetition count stays 0
    val group  = new SimpleGroupFactory(schema).newGroup()
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result.contains("maybe_field") shouldBe true
    result("maybe_field") shouldBe CellValue.Null
  }

  it should "emit Null for absent optional non-primitive (GROUP) field without throwing ClassCastException" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int32 id;
        |  optional group tags {
        |    repeated binary item (UTF8);
        |  }
        |}""".stripMargin
    )
    val group = new SimpleGroupFactory(schema).newGroup().append("id", 1)
    // Absent optional nested group must emit Null (not omit the key) so parallel
    // and sequential read paths produce identical key sets.
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("id") shouldBe CellValue.I32(1)
    result("tags") shouldBe CellValue.Null
  }

  it should "convert TIMESTAMP_MICROS in decodeGroup (positive)" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int64 ts (TIMESTAMP_MICROS); }"
    )
    val micros =
      java.time.Instant.parse("2024-01-01T00:00:00Z").toEpochMilli * 1000L
    val group  = new SimpleGroupFactory(schema).newGroup().append("ts", micros)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("ts") shouldBe CellValue.Ts(
      java.time.Instant.parse("2024-01-01T00:00:00Z")
    )
  }

  it should "convert negative TIMESTAMP_MICROS in decodeGroup (pre-epoch)" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required int64 ts (TIMESTAMP_MICROS); }"
    )
    val group  = new SimpleGroupFactory(schema).newGroup().append("ts", -1L)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("ts") shouldBe CellValue.Ts(
      java.time.Instant.EPOCH.minus(1L, java.time.temporal.ChronoUnit.MICROS)
    )
  }

  it should "convert extreme negative TIMESTAMP_MICROS without arithmetic overflow" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int64 ts (TIMESTAMP_MICROS); }"
    )
    val micros = Long.MinValue / 2
    val group  = new SimpleGroupFactory(schema).newGroup().append("ts", micros)
    ParquetRecordDecoder.rowDecoder(schema)(group)("ts") shouldBe CellValue.Ts(
      java.time.Instant.ofEpochSecond(
        Math.floorDiv(micros, 1_000_000L),
        Math.floorMod(micros, 1_000_000L) * 1000L
      )
    )
  }

  // ── null/absent fields ────────────────────────────────────────────────────

  it should "emit CellValue.Null for absent optional INT32 field" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int32 age; required binary name (UTF8); }"
    )
    // only 'name' is set; 'age' is absent (repetition count == 0)
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("name", org.apache.parquet.io.api.Binary.fromString("Alice"))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result.contains("age") shouldBe true
    result("age") shouldBe CellValue.Null
    result("name") shouldBe CellValue.Str("Alice")
  }

  it should "include all column keys even when all optional fields are absent" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int32 x; optional int64 y; }"
    )
    val group  = new SimpleGroupFactory(schema).newGroup()
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result.keys.toSet shouldBe Set("x", "y")
    result("x") shouldBe CellValue.Null
    result("y") shouldBe CellValue.Null
  }

  it should "decode BINARY+DECIMAL field as BigDecimal" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { required binary price (DECIMAL(10,2)); }"
    )
    val unscaled = java.math.BigInteger.valueOf(999L)
    val bin      = org.apache.parquet.io.api.Binary.fromConstantByteArray(
      unscaled.toByteArray
    )
    val group  = new SimpleGroupFactory(schema).newGroup().append("price", bin)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("price") shouldBe CellValue.Dec(BigDecimal("9.99"))
  }

  it should "preserve insertion order (schema field order) when emitting Null" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int32 z; optional int32 a; optional int32 m; }"
    )
    val group  = new SimpleGroupFactory(schema).newGroup()
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result.keys.toList shouldBe List("z", "a", "m")
  }

  // ── decodeGroup: INT96 and FIXED_LEN_BYTE_ARRAY ─────────────────────────

  "ParquetRecordDecoder.decodeGroup" should "decode INT96 timestamp to CellValue.Ts" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int96 ts; }"
    )
    // 2024-01-01T00:00:00Z: nanosOfDay=0, julianDay=2460311
    // bytes 0-7: nanos (int64 LE) = 0; bytes 8-11: julian day (int32 LE)
    val bytes = new Array[Byte](12)
    val buf   =
      java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(0, 0L)
    buf.putInt(8, 2460311)
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("ts", Binary.fromConstantByteArray(bytes))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("ts") shouldBe CellValue.Ts(
      java.time.Instant.parse("2024-01-01T00:00:00Z")
    )
  }

  it should "decode INT96 with non-zero nanoseconds within the day" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional int96 ts; }"
    )
    // 1970-01-01T00:00:01.500000000Z: julianDay=2440588 (epoch), nanosOfDay=1_500_000_000
    val bytes = new Array[Byte](12)
    val buf   =
      java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(0, 1_500_000_000L)
    buf.putInt(8, 2440588)
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("ts", Binary.fromConstantByteArray(bytes))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("ts") shouldBe CellValue.Ts(
      java.time.Instant.ofEpochSecond(1L, 500_000_000L)
    )
  }

  it should "decode unannotated FIXED_LEN_BYTE_ARRAY field to CellValue.Bytes" in {
    val schema = MessageTypeParser.parseMessageType(
      "message root { optional fixed_len_byte_array(4) fba; }"
    )
    val bytes = Array[Byte](1, 2, 3, 4)
    val group = new SimpleGroupFactory(schema)
      .newGroup()
      .append("fba", Binary.fromConstantByteArray(bytes))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("fba") match
      case CellValue.Bytes(b) => b.toSeq shouldBe bytes.toSeq
      case other              => fail(s"Expected CellValue.Bytes, got $other")
  }

  // ── decodeGroup: LIST fields ──────────────────────────────────────────────

  it should "decode a LIST<STRING> field as an Arr" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group tags (LIST) {
        |    repeated group list {
        |      optional binary element (STRING);
        |    }
        |  }
        |}""".stripMargin
    )
    val group         = new SimpleGroupFactory(schema).newGroup()
    val listContainer = group.addGroup("tags")
    listContainer.addGroup("list").append("element", Binary.fromString("hello"))
    listContainer.addGroup("list").append("element", Binary.fromString("world"))
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("tags") shouldBe CellValue.Arr(Vector(CellValue.Str("hello"), CellValue.Str("world")))
  }

  it should "decode an empty LIST field as an empty Arr" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group tags (LIST) {
        |    repeated group list {
        |      optional binary element (STRING);
        |    }
        |  }
        |}""".stripMargin
    )
    val group = new SimpleGroupFactory(schema).newGroup()
    group.addGroup("tags") // outer list present but no elements
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("tags") shouldBe CellValue.Arr(Vector.empty)
  }

  it should "decode a LIST<INT32> field as an Arr, keeping a null element in place" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group nums (LIST) {
        |    repeated group list {
        |      optional int32 element;
        |    }
        |  }
        |}""".stripMargin
    )
    val group         = new SimpleGroupFactory(schema).newGroup()
    val listContainer = group.addGroup("nums")
    listContainer.addGroup("list").append("element", 1)
    listContainer.addGroup("list")
    listContainer.addGroup("list").append("element", 3)
    val result = ParquetRecordDecoder.rowDecoder(schema)(group)
    result("nums") shouldBe CellValue.Arr(
      Vector(CellValue.I32(1), CellValue.Null, CellValue.I32(3))
    )
  }

  it should "decode a LIST<STRUCT> field as an Arr of Structs" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group items (LIST) {
        |    repeated group list {
        |      optional group element {
        |        optional binary name (STRING);
        |      }
        |    }
        |  }
        |}""".stripMargin
    )
    val group         = new SimpleGroupFactory(schema).newGroup()
    val listContainer = group.addGroup("items")
    val elem1         = listContainer.addGroup("list").addGroup("element")
    elem1.append("name", Binary.fromString("a"))
    val elem2 = listContainer.addGroup("list").addGroup("element")
    elem2.append("name", Binary.fromString("b"))
    val result             = ParquetRecordDecoder.rowDecoder(schema)(group)
    def item(name: String) =
      CellValue.Struct(scala.collection.immutable.VectorMap("name" -> CellValue.Str(name)))
    result("items") shouldBe CellValue.Arr(Vector(item("a"), item("b")))
  }

  it should "decode a STRUCT field as a Struct, with absent fields as Null" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group address {
        |    optional binary city (STRING);
        |    optional int32 day (DATE);
        |  }
        |}""".stripMargin
    )
    val group = new SimpleGroupFactory(schema).newGroup()
    group.addGroup("address").append("day", 1)
    ParquetRecordDecoder.rowDecoder(schema)(group)("address") shouldBe CellValue.Struct(
      scala.collection.immutable.VectorMap(
        "city" -> CellValue.Null,
        "day"  -> CellValue.Date(java.time.LocalDate.ofEpochDay(1))
      )
    )
  }

  it should "still decode a MAP field as Null" in {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional group attrs (MAP) {
        |    repeated group key_value {
        |      required binary key (STRING);
        |      optional int32 value;
        |    }
        |  }
        |}""".stripMargin
    )
    val group = new SimpleGroupFactory(schema).newGroup()
    group.addGroup("attrs").addGroup("key_value").append("key", "k").append("value", 1)
    ParquetRecordDecoder.rowDecoder(schema)(group)("attrs") shouldBe CellValue.Null
  }

  // ── INT96 decoding ─────────────────────────────────────────────────────

  "ParquetRecordDecoder.decodeInt96Binary" should "decode INT96 bytes to CellValue.Ts with nanosecond precision" in {
    // 2024-06-10T12:00:00Z: nanos-of-day = 12*3600*1e9, julian-day = 2440588 + epochDay
    val epochDay   = java.time.LocalDate.parse("2024-06-10").toEpochDay
    val julianDay  = (2440588L + epochDay).toInt
    val nanosOfDay = 12L * 3600L * 1_000_000_000L // noon UTC
    val buf        =
      java.nio.ByteBuffer.allocate(12).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(nanosOfDay)
    buf.putInt(julianDay)
    val result = ParquetRecordDecoder.decodeInt96Binary(buf.array())
    result shouldBe CellValue.Ts(
      java.time.Instant.parse("2024-06-10T12:00:00Z")
    )
  }

  it should "preserve sub-millisecond nanosecond precision" in {
    val epochDay   = java.time.LocalDate.parse("2024-06-10").toEpochDay
    val julianDay  = (2440588L + epochDay).toInt
    val nanosOfDay =
      12L * 3600L * 1_000_000_000L + 123_456_789L // noon + 123,456,789 ns
    val buf =
      java.nio.ByteBuffer.allocate(12).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(nanosOfDay)
    buf.putInt(julianDay)
    val result = ParquetRecordDecoder.decodeInt96Binary(buf.array())
    result shouldBe CellValue.Ts(
      java.time.Instant.parse("2024-06-10T12:00:00.123456789Z")
    )
  }

  "ParquetRecordDecoder.decodeInt96Binary" should "return Null when Julian-day arithmetic overflows" in {
    // Craft a 12-byte INT96 with julianDay so large that julianDay * 86400e9 overflows Long.
    // julianDay = Int.MaxValue gives a value far beyond Long range.
    val buf =
      java.nio.ByteBuffer.allocate(12).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(0, 0L) // nanosOfDay = 0
    buf.putInt(
      8,
      Int.MaxValue
    ) // Julian day = 2147483647 → overflow when * 86400e9
    ParquetRecordDecoder.decodeInt96Binary(buf.array()) shouldBe CellValue.Null
  }

  it should "return a valid Timestamp for a normal Julian day (2023-01-01)" in {
    // Julian day for 2023-01-01 = 2459945. Offset from epoch: 2459945 - 2440588 = 19357.
    val julianDay2023 = 2459945
    val buf           =
      java.nio.ByteBuffer.allocate(12).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    buf.putLong(0, 0L) // midnight (nanosOfDay = 0)
    buf.putInt(8, julianDay2023)
    ParquetRecordDecoder.decodeInt96Binary(buf.array()) shouldBe a[CellValue.Ts]
  }

  // ── footer strings in warnings (CLAUDE.md rule 6) ─────────────────────────

  "ParquetRecordDecoder warnings" should "sanitize a footer column name and cause before they reach a terminal" in {
    val hostile = "m\u001b]0;pwned\u0007\u001b[2J\nx"
    val schema  = org.apache.parquet.schema.Types
      .buildMessage()
      .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64)
      .named("id")
      .optionalGroup()
      .as(org.apache.parquet.schema.LogicalTypeAnnotation.mapType())
      .repeatedGroup()
      .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
      .as(org.apache.parquet.schema.LogicalTypeAnnotation.stringType())
      .named("key")
      .optional(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
      .as(org.apache.parquet.schema.LogicalTypeAnnotation.stringType())
      .named("value")
      .named("key_value")
      .named(hostile)
      .named("m")
    val f = java.nio.file.Files.createTempFile("parqueteer_hostile_map_", ".parquet").toFile
    f.delete()
    f.deleteOnExit()
    val writer = org.apache.parquet.hadoop.example.ExampleParquetWriter
      .builder(new org.apache.hadoop.fs.Path(f.getAbsolutePath))
      .withType(schema)
      .build()
    try
      val g = new SimpleGroupFactory(schema).newGroup().append("id", 1L)
      g.addGroup(hostile).addGroup("key_value").append("key", "k").append("value", "v")
      writer.write(g)
    finally writer.close()
    val name = schema.getType(1).getName
    name shouldBe hostile
    // Both read paths reach the warning for this column, and read it as Null.
    val repo = new HadoopParquetRepository()
    List(1, 4).foreach { parallelism =>
      repo
        .readContent(
          io.github.yusukensanta.parqueteer.core.models.ParquetFile(
            io.github.yusukensanta.parqueteer.core.models.LocalPath(f.getAbsolutePath)
          ),
          io.github.yusukensanta.parqueteer.core.models.ReadConfig(parallelism = parallelism)
        )
        .get
        .rows
        .head(name) shouldBe CellValue.Null
    }
    val messages = List(
      ParquetRecordDecoder.undecodableMessage(name),
      ParquetRecordDecoder.repeatedMessage(name, 3),
      ParquetRecordDecoder.groupLayoutMessage(name, s"bad group $hostile"),
      ParquetRecordDecoder.groupLayoutMessage(name, null)
    )
    messages.foreach { message =>
      message.exists(c => Character.isISOControl(c)) shouldBe false
      message should include("pwned")
    }
  }

  "a repeated column name" should "keep its first position and take its last value" in {
    val schema = MessageTypeParser.parseMessageType(
      "message m { optional int32 a; optional int32 b; optional int32 a; }"
    )
    val group = new SimpleGroupFactory(schema).newGroup()
    (0 to 2).foreach(i => group.add(i, i))
    ParquetRecordDecoder.rowDecoder(schema)(group).toList shouldBe
      List("a" -> CellValue.I32(2), "b" -> CellValue.I32(1))
  }
end ParquetRecordDecoderTest
