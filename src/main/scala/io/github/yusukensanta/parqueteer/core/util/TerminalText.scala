package io.github.yusukensanta.parqueteer.core.util

/**
 * Makes text that may come from a file (column names, metadata, statistics,
 * exception messages quoting them) safe to print on a terminal. Every function
 * only removes characters or turns them into a space, so applying one twice
 * changes nothing.
 */
private[parqueteer] object TerminalText:

  /** Removes C0 controls except tab, LF and CR, and DEL and the C1 controls. */
  def stripControls(s: String): String =
    if s.exists(isControlCode) then s.filterNot(isControlCode) else s

  /**
   * For messages and reports of several lines: keeps LF and tab. Also removes
   * bidirectional overrides, which reorder what the terminal shows, and turns
   * CR into a space, so it can't move the cursor back over the text.
   */
  def multiLine(s: String): String =
    val t = if s.exists(isUnsafe) then s.filterNot(isUnsafe) else s
    if t.indexOf('\r') >= 0 then t.replace('\r', ' ') else t

  /** For text that has to stay on one line: as [[multiLine]], with tab and LF as spaces too. */
  def singleLine(s: String): String =
    val t = multiLine(s)
    if t.exists(c => c == '\t' || c == '\n') then t.replace('\t', ' ').replace('\n', ' ') else t

  private def isUnsafe(c: Char): Boolean = isControlCode(c) || isBidiControl(c)

  private def isControlCode(c: Char): Boolean =
    (c < ' ' && c != '\t' && c != '\n' && c != '\r') ||
      c == '\u007F' ||
      (c >= '\u0080' && c <= '\u009F')

  // Embeddings, overrides and isolates. The plain marks (LRM, RLM, ALM) reorder
  // nothing but their neighbours, and right-to-left text uses them.
  private def isBidiControl(c: Char): Boolean =
    (c >= '\u202A' && c <= '\u202E') || (c >= '\u2066' && c <= '\u2069')
end TerminalText
