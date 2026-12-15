package io.github.yusukensanta.parqueteer.core.filters

import org.apache.parquet.filter2.predicate.Statistics
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.PrimitiveComparator
import org.scalacheck.{Gen, Shrink}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.nio.charset.StandardCharsets
import java.util.regex.Pattern

class LikePatternTest extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks:

  given noShrink[A]: Shrink[A] = Shrink.shrinkAny

  // A pattern as data, rendered to LIKE text and, independently, to a java.util.regex oracle.
  private enum Elem:
    case Lit(cp: Int)
    case One
    case Any

  private def cpString(cp: Int): String = new String(Character.toChars(cp))

  private def render(elems: List[Elem], escape: Option[Int]): String =
    elems.map {
      case Elem.One                                                              => "_"
      case Elem.Any                                                              => "%"
      case Elem.Lit(cp) if escape.exists(e => cp == '%' || cp == '_' || cp == e) =>
        cpString(escape.get) + cpString(cp)
      case Elem.Lit(cp) => cpString(cp)
    }.mkString

  private def oracle(elems: List[Elem]): Pattern =
    Pattern.compile(
      elems.map {
        case Elem.One     => "."
        case Elem.Any     => ".*"
        case Elem.Lit(cp) => Pattern.quote(cpString(cp))
      }.mkString,
      Pattern.DOTALL
    )

  // Letters, regex metacharacters, the wildcards themselves, the escape character, a newline,
  // two- and three-byte UTF-8 characters and a supplementary character (a surrogate pair in Java).
  private val alphabet: List[Int] =
    List('a', 'b', '%', '_', '!', '.', '*', '(', '[', '\\', '$', '^', '\n', 'é', '日').map(
      _.toInt
    ) :+
      0x1f600

  // Sizes stay small: the regex oracle backtracks exponentially on patterns like %a%a%a.
  private def textUpTo(max: Int): Gen[String] =
    Gen
      .choose(0, max)
      .flatMap(Gen.listOfN(_, Gen.oneOf(alphabet)))
      .map(_.map(cpString).mkString)

  private val text: Gen[String] = textUpTo(16)

  private def elems(literals: List[Int]): Gen[List[Elem]] =
    Gen
      .choose(0, 8)
      .flatMap(
        Gen.listOfN(
          _,
          Gen.frequency(
            6 -> Gen.oneOf(literals).map(Elem.Lit(_)),
            2 -> Gen.const(Elem.One),
            2 -> Gen.const(Elem.Any)
          )
        )
      )

  private def compile(p: String, escape: Option[String] = None): LikePattern =
    LikePattern.compile(p, escape).fold(e => fail(s"pattern '$p' rejected: $e"), identity)

  "LikePattern" should "agree with a regex translation without an escape character" in {
    val noWildcards = alphabet.filterNot(c => c == '%' || c == '_')
    forAll(elems(noWildcards), text, minSuccessful(2000)) { (es, s) =>
      compile(render(es, None)).matches(s) shouldBe oracle(es).matcher(s).matches()
    }
  }

  it should "agree with a regex translation with ESCAPE, matching % _ and the escape literally" in
    forAll(elems(alphabet), text, minSuccessful(2000)) { (es, s) =>
      compile(render(es, Some('!')), Some("!")).matches(s) shouldBe oracle(es).matcher(s).matches()
    }

  it should "agree with the regex on strings built to match the pattern" in {
    // Random strings rarely match a long pattern; fill each wildcard with random text instead.
    val gen = for
      es   <- elems(alphabet)
      fill <- Gen.listOfN(es.size, textUpTo(6))
    yield (
      es,
      es.zip(fill)
        .map {
          case (Elem.Lit(cp), _) => cpString(cp)
          case (Elem.One, f)     => f.codePoints.toArray.headOption.fold("x")(cpString)
          case (Elem.Any, f)     => f
        }
        .mkString
    )
    forAll(gen, minSuccessful(1000)) { case (es, s) =>
      val p = compile(render(es, Some('!')), Some("!"))
      p.matches(s) shouldBe true
      p.matches(s) shouldBe oracle(es).matcher(s).matches()
    }
  }

  it should "treat _ as one Unicode code point, not one byte or one UTF-16 unit" in {
    compile("_").matches("é") shouldBe true
    compile("_").matches("日") shouldBe true
    compile("_").matches("\uD83D\uDE00") shouldBe true
    compile("__").matches("\uD83D\uDE00") shouldBe false
    compile("a_c").matches("a日c") shouldBe true
    compile("_").matches("") shouldBe false
  }

  it should "be case-sensitive and match the whole string" in {
    compile("abc%").matches("ABCdef") shouldBe false
    compile("abc").matches("abcd") shouldBe false
    compile("%b%").matches("abc") shouldBe true
    compile("%").matches("") shouldBe true
    compile("").matches("") shouldBe true
    compile("").matches("a") shouldBe false
  }

  it should "treat regex metacharacters and backslashes as plain characters" in {
    compile("a.c").matches("abc") shouldBe false
    compile("a.c").matches("a.c") shouldBe true
    compile("\\d%").matches("\\d1") shouldBe true
    compile("[a]*").matches("[a]*") shouldBe true
  }

  it should "match long inputs with many wildcards without exponential backtracking" in {
    val s = "a" * 20000
    compile("%a%a%a%a%a%a%a%a%b").matches(s) shouldBe false
  }

  "LikePattern.compile" should "make % _ and the escape literal after the escape character" in {
    val p = compile("100!%", Some("!"))
    p.matches("100%") shouldBe true
    p.matches("1000") shouldBe false
    compile("a!_b", Some("!")).matches("a_b") shouldBe true
    compile("a!_b", Some("!")).matches("axb") shouldBe false
    compile("a!!", Some("!")).matches("a!") shouldBe true
    compile("日%", Some("日")).matches("%") shouldBe true
    compile("日%", Some("日")).matches("日") shouldBe false
  }

  it should "reject an escape that is not one character, or is a wildcard" in {
    LikePattern.compile("a", Some("")).left.toOption.get should include("one character")
    LikePattern.compile("a", Some("ab")).left.toOption.get should include("one character")
    LikePattern.compile("a", Some("%")).left.toOption.get should include("wildcard")
    LikePattern.compile("a", Some("_")).left.toOption.get should include("wildcard")
    LikePattern.compile("a", Some("\uD83D\uDE00")) shouldBe a[Right[?, ?]]
  }

  it should "reject an escape followed by anything but % _ or itself, or at the end" in {
    LikePattern.compile("a!b", Some("!")).left.toOption.get should include("must be followed by")
    LikePattern.compile("a!", Some("!")).left.toOption.get should include("ends with")
  }

  "LikePattern.prefixUpperBound" should "be the least byte string above every string with the prefix" in {
    def b(xs: Int*) = xs.map(_.toByte).toArray
    LikePattern.prefixUpperBound(b(0x61, 0x62)).map(_.toList) shouldBe Some(b(0x61, 0x63).toList)
    LikePattern.prefixUpperBound(b(0x61, 0xff)).map(_.toList) shouldBe Some(b(0x62).toList)
    LikePattern.prefixUpperBound(b(0x61, 0xfe)).map(_.toList) shouldBe Some(b(0x61, 0xff).toList)
    LikePattern.prefixUpperBound(b(0xff, 0xff)) shouldBe None
    LikePattern.prefixUpperBound(b()) shouldBe None
  }

  // ── The parquet-mr predicate ──────────────────────────────────────────────

  private def bin(s: String) = Binary.fromString(s)

  private def unsignedCompare(a: String, b: String): Int =
    java.util.Arrays.compareUnsigned(
      a.getBytes(StandardCharsets.UTF_8),
      b.getBytes(StandardCharsets.UTF_8)
    )

  private def stats(values: Seq[String]): Statistics[Binary] =
    val sorted = values.sortWith(unsignedCompare(_, _) < 0)
    new Statistics(
      bin(sorted.head),
      bin(sorted.last),
      PrimitiveComparator.UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR
    )

  private def like(p: String)    = new LikePredicate(compile(p), negated = false)
  private def notLike(p: String) = new LikePredicate(compile(p), negated = true)

  "LikePredicate" should "never keep a null, for LIKE or NOT LIKE" in {
    like("%").keep(null) shouldBe false
    notLike("x").keep(null) shouldBe false
    like("%").acceptsNullValue shouldBe false
    notLike("x").acceptsNullValue shouldBe false
  }

  it should "keep values by the pattern, negated for NOT LIKE" in {
    like("a%").keep(bin("abc")) shouldBe true
    like("a%").keep(bin("bcd")) shouldBe false
    notLike("a%").keep(bin("abc")) shouldBe false
    notLike("a%").keep(bin("bcd")) shouldBe true
  }

  it should "drop a row group whose range lies outside the literal prefix" in {
    like("abc%").canDrop(stats(Seq("aa", "abb"))) shouldBe true
    like("abc%").canDrop(stats(Seq("abd", "abz"))) shouldBe true
    like("abc%").canDrop(stats(Seq("abb", "abc"))) shouldBe false
    like("abc%").canDrop(stats(Seq("abcz", "abd"))) shouldBe false
    like("ab_d").canDrop(stats(Seq("b", "c"))) shouldBe true
    like("abc").canDrop(stats(Seq("abd", "b"))) shouldBe true
    // No literal prefix: nothing to prune on.
    like("%abc").canDrop(stats(Seq("x", "y"))) shouldBe false
    like("_abc").canDrop(stats(Seq("x", "y"))) shouldBe false
  }

  it should "drop a row group for NOT LIKE only when every value in its range has the prefix" in {
    notLike("abc%").canDrop(stats(Seq("abc", "abcz"))) shouldBe true
    notLike("abc%%").canDrop(stats(Seq("abc", "abcz"))) shouldBe true
    notLike("%").canDrop(stats(Seq("a", "z"))) shouldBe true
    notLike("abc%").canDrop(stats(Seq("abc", "abd"))) shouldBe false
    notLike("abc%d").canDrop(stats(Seq("abc", "abcz"))) shouldBe false
    notLike("abc_").canDrop(stats(Seq("abcd", "abce"))) shouldBe false
  }

  it should "never prune under NOT ( ... ), which keeps nulls the statistics cannot count" in {
    like("abc%").inverseCanDrop(stats(Seq("abc", "abcz"))) shouldBe false
    notLike("abc%").inverseCanDrop(stats(Seq("x", "y"))) shouldBe false
  }

  it should "not prune when the statistics are not ordered as unsigned bytes" in {
    val signed = new Statistics(
      bin("x"),
      bin("y"),
      // A DECIMAL column's BINARY values compare as signed integers.
      org.apache.parquet.schema.Types
        .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
        .as(org.apache.parquet.schema.LogicalTypeAnnotation.decimalType(2, 10))
        .named("d")
        .comparator[Binary]()
    )
    like("abc%").canDrop(signed) shouldBe false
    notLike("%").canDrop(signed) shouldBe false
  }

  it should "not prune on a prefix holding U+FFFD, which invalid UTF-8 also decodes to" in {
    like("\uFFFD%").canDrop(stats(Seq("a", "b"))) shouldBe false
    notLike("\uFFFD%").canDrop(stats(Seq("\uFFFD", "\uFFFDz"))) shouldBe false
  }

  it should "only drop row groups in which no value (LIKE) or every value (NOT LIKE) matches" in {
    val short = Gen.listOf(Gen.oneOf('a', 'b', '%', '_', 'é', '日')).map(_.mkString)
    val pats  = elems(List('a', 'b', 'é', '日').map(_.toInt)).map(render(_, None))
    forAll(Gen.nonEmptyListOf(short), pats, minSuccessful(3000)) { (values, p) =>
      val s       = stats(values)
      val matched = values.map(compile(p).matches)
      if like(p).canDrop(s) then matched.forall(!_) shouldBe true
      if notLike(p).canDrop(s) then matched.forall(identity) shouldBe true
    }
  }

  it should "prune on prefix patterns" in {
    // Guards against a canDrop that is sound only because it never fires.
    like("b%").canDrop(stats(Seq("a", "ab"))) shouldBe true
    notLike("b%").canDrop(stats(Seq("b", "bz"))) shouldBe true
  }

  it should "describe itself with its pattern" in {
    like("a%").toString shouldBe "like(\"a%\")"
    notLike("a%").toString shouldBe "notlike(\"a%\")"
    new LikePredicate(compile("a!%", Some("!")), negated = false).toString shouldBe
      "like(\"a!%\" escape \"!\")"
  }
end LikePatternTest
