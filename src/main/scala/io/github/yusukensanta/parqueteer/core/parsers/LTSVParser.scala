package io.github.yusukensanta.parqueteer.core.parsers

import io.github.yusukensanta.parqueteer.core.models.{CellValue, RowColumns}
import io.github.yusukensanta.parqueteer.core.util.Warnings

object LTSVParser:

  // Valid LTSV label chars: 0x21–0x7E excluding ':' and '='
  private def isValidLabelChar(c: Char): Boolean =
    c > 0x20 && c <= 0x7e && c != ':' && c != '='

  private def isValidLabel(label: String): Boolean =
    label.nonEmpty && label.forall(isValidLabelChar)

  def parse(content: String): List[Map[String, CellValue]] =
    parseLines(content.linesIterator).toList

  def parseLines(lines: Iterator[String]): Iterator[Map[String, CellValue]] =
    val rows = new RowColumns.Reusing
    lines.zipWithIndex
      .filter { case (line, _) => line.strip.nonEmpty }
      .map { case (line, lineIdx) =>
        val pairs = line
          .stripSuffix("\r")
          .split("\t", -1)
          .map { field =>
            val colon = field.indexOf(':')
            if colon < 0 then
              throw new IllegalArgumentException(
                s"LTSV line ${lineIdx + 1}: field '$field' has no ':' separator"
              )
            val label = field.substring(0, colon)
            val value = field.substring(colon + 1)
            if !isValidLabel(label) then
              throw new IllegalArgumentException(
                s"LTSV line ${lineIdx + 1}: invalid label '$label' — allowed chars: [0x21-0x7E] except ':' and '='"
              )
            label -> TypeInferrer.inferCsvValue(value)
          }
        val lhm =
          scala.collection.mutable.LinkedHashMap.empty[String, CellValue]
        pairs.foreach { case (label, value) =>
          if lhm.contains(label) then
            Warnings.emit(
              s"LTSV line ${lineIdx + 1}: duplicate label '$label' — last value wins"
            )
          lhm(label) = value
        }
        rows.row(lhm.keysIterator.toArray, lhm.valuesIterator.toArray)
      }
  end parseLines
end LTSVParser
