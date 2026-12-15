package io.github.yusukensanta.parqueteer.core.services

import io.github.yusukensanta.parqueteer.core.models.{FieldSummary, NestedType, TypeExpr}
import io.github.yusukensanta.parqueteer.core.util.Eithers
import io.circe.{parser, HCursor}

/**
 * An expected schema kept in version control, checked by
 * `validate --expect-schema`. The accepted format is exactly what
 * `parqueteer schema --format json` prints, so a contract is produced with
 * `parqueteer schema data.parquet --format json > contract.json`. Only each
 * column's `name`, `dataType` and `optional` are compared; other keys
 * (encodings, row counts) are ignored because they describe one file, not
 * the schema.
 */
object SchemaContract:

  def parse(json: String): Either[String, List[FieldSummary]] =
    for
      doc     <- parser.parse(json).left.map(e => s"not valid JSON: ${e.message}")
      columns <- doc.hcursor
        .downField("columns")
        .as[List[HCursor]]
        .left
        .map(_ =>
          """expected an object with a "columns" array (the output of `parqueteer schema --format json`)"""
        )
        .flatMap(cs => columnsOf(cs))
      _ <- if columns.isEmpty then Left(""""columns" must not be empty""") else Right(())
    yield columns

  private def columnsOf(cursors: List[HCursor]): Either[String, List[FieldSummary]] =
    cursors.zipWithIndex.foldLeft[Either[String, List[FieldSummary]]](Right(Nil)) {
      case (acc, (c, i)) =>
        acc.flatMap { done =>
          (for
            name     <- c.downField("name").as[String]
            dataType <- c.downField("dataType").as[String]
            optional <- c.downField("optional").as[Boolean]
          yield FieldSummary(name, dataType, optional)).left
            .map(_ =>
              s"""column #${i + 1} needs string "name", string "dataType" and boolean "optional""""
            )
            .map(done :+ _)
        }
    }

  /**
   * The contract as the columns of a schema to write (`write`/`convert
   * --schema`). `schema --format json` lists a nested column as its leaf
   * columns (`address.city`, `tags.list.element`), each with the `groups`
   * above it; those leaves are folded back into one top-level column whose
   * dataType is its `STRUCT<...>`/`LIST<...>` type. A column with no
   * `groups` key (or an empty one) is taken as written, so a hand-written
   * contract may also give a top-level `STRUCT<...>`/`LIST<...>` dataType.
   */
  def parseForWrite(json: String): Either[String, List[FieldSummary]] =
    for
      _      <- parse(json)
      leaves <- parser
        .parse(json)
        .left
        .map(_.message)
        .flatMap(_.hcursor.downField("columns").as[List[HCursor]].left.map(_.message))
        .map(_.map(leafOf))
      fields <- foldLeaves(leaves)
    yield fields

  private case class GroupStep(name: String, repetition: String, logicalType: Option[String])
  private case class Leaf(field: FieldSummary, groups: List[GroupStep])

  // parse() has already checked name/dataType/optional; groups are optional.
  private def leafOf(c: HCursor): Leaf =
    val field = FieldSummary(
      c.downField("name").as[String].getOrElse(""),
      c.downField("dataType").as[String].getOrElse(""),
      c.downField("optional").as[Boolean].getOrElse(true)
    )
    val groups = c
      .downField("groups")
      .as[List[HCursor]]
      .getOrElse(Nil)
      .map(g =>
        GroupStep(
          g.downField("name").as[String].getOrElse(""),
          g.downField("repetition").as[String].getOrElse("OPTIONAL"),
          g.downField("logicalType").downField("type").as[String].toOption
        )
      )
    Leaf(field, groups)

  // A group on the way to some leaves, with its children in first-seen order.
  final private class Node(val step: GroupStep):
    val children = scala.collection.mutable.LinkedHashMap.empty[String, Node | FieldSummary]

  private def foldLeaves(leaves: List[Leaf]): Either[String, List[FieldSummary]] =
    val top = scala.collection.mutable.LinkedHashMap.empty[String, Node | FieldSummary]
    // Places a leaf under its groups, creating each group the first time a
    // leaf below it is seen.
    def place(leaf: Leaf): Either[String, Unit] =
      val prefix = leaf.groups.map(_.name).mkString("", ".", ".")
      if leaf.groups.isEmpty then Right(top.update(leaf.field.name, leaf.field))
      else if !leaf.field.name.startsWith(prefix) then
        Left(s"column '${leaf.field.name}' does not start with its groups' path '$prefix'")
      else
        val parent = leaf.groups.foldLeft[Option[Node]](None) { (above, step) =>
          val siblings = above.fold(top)(_.children)
          siblings.get(step.name) match
            case Some(n: Node) => Some(n)
            case _             =>
              val n = new Node(step)
              siblings.update(step.name, n)
              Some(n)
        }
        Right(parent.foreach(_.children.update(leaf.field.name.stripPrefix(prefix), leaf.field)))
    for
      _      <- Eithers.traverse(leaves)(place)
      fields <- Eithers.traverse(top.toList) {
        case (_, f: FieldSummary) => Right(f)
        case (name, n: Node)      =>
          typeOf(n, name).map(t => FieldSummary(name, t.render, n.step.repetition != "REQUIRED"))
      }
    yield fields.toList
  end foldLeaves

  private def typeOf(child: Node | FieldSummary, path: String): Either[String, TypeExpr] =
    child match
      case f: FieldSummary => Right(TypeExpr.Primitive(f.dataType))
      case n: Node         =>
        def unsupported(what: String) =
          Left(
            s"column '$path' is $what, which can't be written (only STRUCT and standard 3-level LIST groups can)"
          )
        n.step.logicalType match
          case Some(NestedType.List) =>
            n.children.values.toList match
              case List(rep: Node) if rep.step.repetition == "REPEATED" && rep.children.size == 1 =>
                typeOf(rep.children.values.head, s"$path.${rep.step.name}").map(TypeExpr.ListOf(_))
              case _ => unsupported("a LIST with a non-standard layout")
          case Some(other)                             => unsupported(s"a $other group")
          case None if n.step.repetition == "REPEATED" => unsupported("a repeated group")
          case None                                    =>
            Eithers
              .traverse(n.children.toList)((name, c) => typeOf(c, s"$path.$name").map(name -> _))
              .map(fields => TypeExpr.Struct(fields.toList))
end SchemaContract
