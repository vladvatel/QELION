package com.example.ui.components

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.IntrinsicSize
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Check
import androidx.compose.material.icons.outlined.ContentCopy
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.VerticalDivider
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.platform.UriHandler
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.LinkAnnotation
import androidx.compose.ui.text.LinkInteractionListener
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.TextLinkStyles
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.font.FontStyle
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextDecoration
import androidx.compose.ui.text.withLink
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.example.R
import com.example.ui.theme.JetBrainsMonoFontFamily
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionCodeBackground
import com.example.ui.theme.QelionSubtleDivider
import com.example.ui.theme.QelionSuccessGreen
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import kotlinx.coroutines.delay

enum class TableAlignment {
    START,
    CENTER,
    END
}

sealed interface MarkdownBlock {
    data class Heading(val level: Int, val text: String) : MarkdownBlock
    data class Paragraph(val text: String) : MarkdownBlock
    data class CodeBlock(val language: String, val code: String) : MarkdownBlock
    data class BulletItem(val indentLevel: Int, val text: String) : MarkdownBlock
    data class OrderedItem(
        val number: String,
        val text: String,
        val indentLevel: Int = 0
    ) : MarkdownBlock
    data class BlockQuote(val text: String) : MarkdownBlock
    data class Table(
        val headers: List<String>,
        val alignments: List<TableAlignment>,
        val rows: List<List<String>>
    ) : MarkdownBlock
    data object Divider : MarkdownBlock
}

object MarkdownParser {
    private val orderedRegex = Regex("^(\\s*)(\\d+)\\.\\s+(.*)$")
    private val bulletRegex = Regex("^(\\s*)[-*•]\\s+(.*)$")
    private val headingRegex = Regex("^(#{1,4})\\s+(.*)$")
    private val dividerRegex = Regex("^([-*_]){3,}\\s*$")
    private val tableSeparatorCellRegex = Regex("^:?-{3,}:?$")

    fun parse(markdown: String): List<MarkdownBlock> {
        val lines = markdown.replace("\r\n", "\n").lines()
        val blocks = mutableListOf<MarkdownBlock>()
        var i = 0
        val paragraphBuffer = mutableListOf<String>()

        fun flushParagraph() {
            if (paragraphBuffer.isNotEmpty()) {
                blocks.add(MarkdownBlock.Paragraph(paragraphBuffer.joinToString("\n")))
                paragraphBuffer.clear()
            }
        }

        while (i < lines.size) {
            val line = lines[i]
            val trimmed = line.trim()

            if (trimmed.startsWith("```")) {
                flushParagraph()
                val lang = trimmed.removePrefix("```").trim()
                val codeLines = mutableListOf<String>()
                i++
                while (i < lines.size && !lines[i].trim().startsWith("```")) {
                    codeLines.add(lines[i])
                    i++
                }
                blocks.add(MarkdownBlock.CodeBlock(language = lang, code = codeLines.joinToString("\n")))
                if (i < lines.size) i++
                continue
            }

            if (trimmed.isEmpty()) {
                flushParagraph()
                i++
                continue
            }

            // Markdown Table detection: header row + separator row
            if (i + 1 < lines.size && isTableRowCandidate(trimmed) && isTableSeparatorRow(lines[i + 1].trim())) {
                flushParagraph()
                val headers = splitTableCells(trimmed)
                val separatorCells = splitTableCells(lines[i + 1].trim())
                val colCount = maxOf(headers.size, separatorCells.size)
                val normalizedHeaders = (0 until colCount).map { idx -> headers.getOrElse(idx) { "" } }
                val alignments = (0 until colCount).map { idx ->
                    parseAlignment(separatorCells.getOrElse(idx) { "---" })
                }

                val rows = mutableListOf<List<String>>()
                i += 2
                while (i < lines.size) {
                    val rowLine = lines[i].trim()
                    if (rowLine.isEmpty() || !rowLine.contains('|')) break
                    val rawCells = splitTableCells(rowLine)
                    val normalizedRow = (0 until colCount).map { idx -> rawCells.getOrElse(idx) { "" } }
                    rows.add(normalizedRow)
                    i++
                }
                blocks.add(MarkdownBlock.Table(headers = normalizedHeaders, alignments = alignments, rows = rows))
                continue
            }

            if (dividerRegex.matches(trimmed)) {
                flushParagraph()
                blocks.add(MarkdownBlock.Divider)
                i++
                continue
            }

            val headingMatch = headingRegex.matchEntire(trimmed)
            if (headingMatch != null) {
                flushParagraph()
                val level = headingMatch.groupValues[1].length
                val text = headingMatch.groupValues[2]
                blocks.add(MarkdownBlock.Heading(level = level, text = text))
                i++
                continue
            }

            if (trimmed.startsWith(">")) {
                flushParagraph()
                val quoteLines = mutableListOf<String>()
                while (i < lines.size && lines[i].trim().startsWith(">")) {
                    quoteLines.add(lines[i].trim().removePrefix(">").trimStart())
                    i++
                }
                blocks.add(MarkdownBlock.BlockQuote(quoteLines.joinToString("\n")))
                continue
            }

            val bulletMatch = bulletRegex.matchEntire(line)
            if (bulletMatch != null) {
                flushParagraph()
                val indent = (bulletMatch.groupValues[1].length / 2).coerceAtMost(3)
                blocks.add(MarkdownBlock.BulletItem(indent, bulletMatch.groupValues[2]))
                i++
                continue
            }

            val orderedMatch = orderedRegex.matchEntire(line)
            if (orderedMatch != null) {
                flushParagraph()
                val indent = (orderedMatch.groupValues[1].length / 2).coerceAtMost(3)
                blocks.add(
                    MarkdownBlock.OrderedItem(
                        number = orderedMatch.groupValues[2],
                        text = orderedMatch.groupValues[3],
                        indentLevel = indent
                    )
                )
                i++
                continue
            }

            paragraphBuffer.add(line)
            i++
        }
        flushParagraph()
        return blocks
    }

    private fun isTableRowCandidate(trimmedLine: String): Boolean {
        return trimmedLine.contains('|') && splitTableCells(trimmedLine).isNotEmpty()
    }

    private fun isTableSeparatorRow(trimmedLine: String): Boolean {
        if (!trimmedLine.contains('|')) return false
        val cells = splitTableCells(trimmedLine)
        return cells.isNotEmpty() && cells.all { tableSeparatorCellRegex.matches(it.trim()) }
    }

    private fun splitTableCells(trimmedLine: String): List<String> {
        var stripped = trimmedLine
        if (stripped.startsWith("|")) stripped = stripped.drop(1)
        if (stripped.endsWith("|") && !stripped.endsWith("\\|")) stripped = stripped.dropLast(1)
        if (stripped.isEmpty()) return emptyList()

        val cells = mutableListOf<String>()
        val current = StringBuilder()
        var i = 0
        while (i < stripped.length) {
            if (stripped[i] == '\\' && i + 1 < stripped.length && stripped[i + 1] == '|') {
                current.append('|')
                i += 2
            } else if (stripped[i] == '|') {
                cells.add(current.toString().trim())
                current.clear()
                i++
            } else {
                current.append(stripped[i])
                i++
            }
        }
        cells.add(current.toString().trim())
        return cells
    }

    private fun parseAlignment(cell: String): TableAlignment {
        val c = cell.trim()
        return when {
            c.startsWith(":") && c.endsWith(":") -> TableAlignment.CENTER
            c.endsWith(":") -> TableAlignment.END
            else -> TableAlignment.START
        }
    }
}

/**
 * Exact incremental Markdown parser for monotonic streaming updates.
 *
 * Caches completed blocks strictly before the last blank-line (`\n\n`) boundary outside any
 * open fenced code block (where `parse(prefix + tail) == parse(prefix) + parse(tail)` holds
 * unconditionally in [MarkdownParser]), re-parsing only the trailing active block on each delta.
 */
class IncrementalMarkdownState {
    private var lastRawMarkdown: String = ""
    private var lastNormalized: String = ""
    private var stablePrefixLength: Int = 0
    private var stableBlocks: List<MarkdownBlock> = emptyList()
    private var cachedBlocks: List<MarkdownBlock> = emptyList()

    var reParsedTailCount: Int = 0
        private set

    var fullParseCount: Int = 0
        private set

    fun parse(rawMarkdown: String): List<MarkdownBlock> {
        if (rawMarkdown == lastRawMarkdown) return cachedBlocks

        val normalized = if (rawMarkdown.contains('\r')) {
            rawMarkdown.replace("\r\n", "\n")
        } else {
            rawMarkdown
        }

        val canReusePrefix = stablePrefixLength > 0 &&
            normalized.length >= lastNormalized.length &&
            normalized.startsWith(lastNormalized) &&
            lastNormalized.length >= stablePrefixLength

        val nextBlocks = if (canReusePrefix) {
            reParsedTailCount += 1
            val tail = normalized.substring(stablePrefixLength)
            val newBoundaryInTail = findLastSafeBoundaryOffset(tail)
            if (newBoundaryInTail > 0) {
                val newlyCommitted = tail.substring(0, newBoundaryInTail)
                val remainingTail = tail.substring(newBoundaryInTail)
                val committedBlocks = MarkdownParser.parse(newlyCommitted)
                stableBlocks = stableBlocks + committedBlocks
                stablePrefixLength += newBoundaryInTail
                val tailBlocks = if (remainingTail.isEmpty()) emptyList() else MarkdownParser.parse(remainingTail)
                stableBlocks + tailBlocks
            } else {
                val tailBlocks = if (tail.isEmpty()) emptyList() else MarkdownParser.parse(tail)
                stableBlocks + tailBlocks
            }
        } else {
            fullParseCount += 1
            val boundary = findLastSafeBoundaryOffset(normalized)
            if (boundary > 0) {
                val prefix = normalized.substring(0, boundary)
                val tail = normalized.substring(boundary)
                stableBlocks = MarkdownParser.parse(prefix)
                stablePrefixLength = boundary
                val tailBlocks = if (tail.isEmpty()) emptyList() else MarkdownParser.parse(tail)
                stableBlocks + tailBlocks
            } else {
                stableBlocks = emptyList()
                stablePrefixLength = 0
                MarkdownParser.parse(normalized)
            }
        }

        lastRawMarkdown = rawMarkdown
        lastNormalized = normalized
        cachedBlocks = nextBlocks
        return nextBlocks
    }

    companion object {
        /**
         * Finds the character offset right after the last blank line (`\n\n`) that occurs
         * outside any fenced code block (even number of ```` ``` ```` fence lines prior to it).
         */
        internal fun findLastSafeBoundaryOffset(normalized: String): Int {
            var inFence = false
            var lineStart = 0
            var lastSafeOffset = 0
            var previousLineWasBlank = false
            val len = normalized.length

            while (lineStart <= len) {
                val nlIdx = normalized.indexOf('\n', lineStart)
                val lineEnd = if (nlIdx == -1) len else nlIdx
                val trimmed = normalized.substring(lineStart, lineEnd).trim()

                if (trimmed.startsWith("```")) {
                    inFence = !inFence
                    previousLineWasBlank = false
                } else if (trimmed.isEmpty() && !inFence) {
                    if (nlIdx != -1 && !previousLineWasBlank && lineStart > 0) {
                        lastSafeOffset = nlIdx + 1
                    }
                    previousLineWasBlank = true
                } else {
                    previousLineWasBlank = false
                }

                if (nlIdx == -1) break
                lineStart = nlIdx + 1
            }
            return lastSafeOffset
        }
    }
}

@Composable
fun MarkdownText(
    markdown: String,
    modifier: Modifier = Modifier
) {
    val parserState = remember { IncrementalMarkdownState() }
    val blocks = remember(markdown) { parserState.parse(markdown) }
    val uriHandler = LocalUriHandler.current

    // Scope SelectionContainer to individual selectable text blocks (and code text inside
    // CodeBlockCard) instead of wrapping the entire Column, avoiding gesture conflicts with
    // horizontalScroll containers (code blocks & tables) and copy IconButtons.
    Column(
        modifier = modifier,
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        blocks.forEach { block ->
            when (block) {
                is MarkdownBlock.Heading -> {
                    val style = when (block.level) {
                        1 -> MaterialTheme.typography.headlineMedium
                        2 -> MaterialTheme.typography.headlineSmall
                        3 -> MaterialTheme.typography.titleMedium
                        else -> MaterialTheme.typography.titleSmall
                    }
                    val annotated = remember(block.text, uriHandler) {
                        parseInlineMarkdown(block.text, uriHandler)
                    }
                    SelectionContainer {
                        Text(
                            text = annotated,
                            style = style,
                            color = QelionTextPrimary,
                            modifier = Modifier.padding(top = 4.dp)
                        )
                    }
                }

                is MarkdownBlock.Paragraph -> {
                    val annotated = remember(block.text, uriHandler) {
                        parseInlineMarkdown(block.text, uriHandler)
                    }
                    SelectionContainer {
                        Text(
                            text = annotated,
                            style = MaterialTheme.typography.bodyLarge,
                            color = QelionTextPrimary
                        )
                    }
                }

                is MarkdownBlock.BulletItem -> {
                    val annotated = remember(block.text, uriHandler) {
                        parseInlineMarkdown(block.text, uriHandler)
                    }
                    Row(
                        modifier = Modifier.padding(start = (block.indentLevel * 14).dp),
                        verticalAlignment = Alignment.Top
                    ) {
                        Text(
                            text = "•",
                            style = MaterialTheme.typography.bodyLarge,
                            color = QelionBlueBright,
                            modifier = Modifier.padding(end = 8.dp)
                        )
                        SelectionContainer(modifier = Modifier.weight(1f)) {
                            Text(
                                text = annotated,
                                style = MaterialTheme.typography.bodyLarge,
                                color = QelionTextPrimary
                            )
                        }
                    }
                }

                is MarkdownBlock.OrderedItem -> {
                    val annotated = remember(block.text, uriHandler) {
                        parseInlineMarkdown(block.text, uriHandler)
                    }
                    Row(
                        modifier = Modifier.padding(start = (block.indentLevel * 14).dp),
                        verticalAlignment = Alignment.Top
                    ) {
                        Text(
                            text = "${block.number}.",
                            style = MaterialTheme.typography.bodyLarge.copy(fontWeight = FontWeight.Medium),
                            color = QelionBlueBright,
                            modifier = Modifier.padding(end = 8.dp)
                        )
                        SelectionContainer(modifier = Modifier.weight(1f)) {
                            Text(
                                text = annotated,
                                style = MaterialTheme.typography.bodyLarge,
                                color = QelionTextPrimary
                            )
                        }
                    }
                }

                is MarkdownBlock.BlockQuote -> {
                    val annotated = remember(block.text, uriHandler) {
                        parseInlineMarkdown(block.text, uriHandler)
                    }
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .height(IntrinsicSize.Min)
                            .clip(RoundedCornerShape(8.dp))
                            .background(QelionCharcoalElevated.copy(alpha = 0.6f))
                            .padding(vertical = 8.dp, horizontal = 12.dp)
                            .testTag("markdown_blockquote")
                    ) {
                        Box(
                            modifier = Modifier
                                .width(3.dp)
                                .fillMaxHeight()
                                .background(QelionBlue, RoundedCornerShape(2.dp))
                                .testTag("markdown_blockquote_bar")
                        )
                        Spacer(modifier = Modifier.width(10.dp))
                        SelectionContainer(modifier = Modifier.weight(1f)) {
                            Text(
                                text = annotated,
                                style = MaterialTheme.typography.bodyMedium,
                                color = QelionTextSecondary
                            )
                        }
                    }
                }

                is MarkdownBlock.CodeBlock -> {
                    CodeBlockCard(language = block.language, code = block.code)
                }

                is MarkdownBlock.Table -> {
                    MarkdownTableCard(table = block, uriHandler = uriHandler)
                }

                MarkdownBlock.Divider -> {
                    HorizontalDivider(
                        modifier = Modifier.padding(vertical = 4.dp),
                        color = QelionSubtleDivider
                    )
                }
            }
        }
    }
}

@Composable
private fun MarkdownTableCard(
    table: MarkdownBlock.Table,
    uriHandler: UriHandler
) {
    val columnWidths = remember(table) {
        table.headers.indices.map { colIdx ->
            val headerLen = table.headers.getOrElse(colIdx) { "" }.length
            val maxCellLen = table.rows.maxOfOrNull { row -> row.getOrElse(colIdx) { "" }.length } ?: 0
            val estimatedDp = (maxOf(headerLen, maxCellLen) * 9 + 28).coerceIn(110, 240)
            estimatedDp.dp
        }
    }

    Box(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(12.dp))
            .background(QelionCodeBackground)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
            .horizontalScroll(rememberScrollState())
            .testTag("markdown_table")
    ) {
        Column {
            // Header row
            Row(
                modifier = Modifier
                    .height(IntrinsicSize.Min)
                    .background(QelionCharcoalElevated)
            ) {
                table.headers.forEachIndexed { colIdx, header ->
                    val align = table.alignments.getOrElse(colIdx) { TableAlignment.START }
                    Text(
                        text = parseInlineMarkdown(header, uriHandler),
                        style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.SemiBold),
                        color = QelionBlueBright,
                        textAlign = align.toTextAlign(),
                        modifier = Modifier
                            .width(columnWidths[colIdx])
                            .padding(horizontal = 12.dp, vertical = 10.dp)
                    )
                    if (colIdx < table.headers.lastIndex) {
                        VerticalDivider(
                            modifier = Modifier.fillMaxHeight(),
                            color = QelionSurfaceBorder
                        )
                    }
                }
            }

            HorizontalDivider(color = QelionSurfaceBorder)

            // Data rows
            table.rows.forEachIndexed { rowIdx, row ->
                val bgColor = if (rowIdx % 2 == 0) QelionCodeBackground else QelionCharcoal.copy(alpha = 0.55f)
                Row(
                    modifier = Modifier
                        .height(IntrinsicSize.Min)
                        .background(bgColor)
                ) {
                    row.forEachIndexed { colIdx, cell ->
                        val align = table.alignments.getOrElse(colIdx) { TableAlignment.START }
                        Text(
                            text = parseInlineMarkdown(cell, uriHandler),
                            style = MaterialTheme.typography.bodyMedium,
                            color = QelionTextPrimary,
                            textAlign = align.toTextAlign(),
                            modifier = Modifier
                                .width(columnWidths.getOrElse(colIdx) { 140.dp })
                                .padding(horizontal = 12.dp, vertical = 9.dp)
                        )
                        if (colIdx < row.lastIndex) {
                            VerticalDivider(
                                modifier = Modifier.fillMaxHeight(),
                                color = QelionSubtleDivider
                            )
                        }
                    }
                }
                if (rowIdx < table.rows.lastIndex) {
                    HorizontalDivider(color = QelionSubtleDivider)
                }
            }
        }
    }
}

private fun TableAlignment.toTextAlign(): TextAlign = when (this) {
    TableAlignment.START -> TextAlign.Start
    TableAlignment.CENTER -> TextAlign.Center
    TableAlignment.END -> TextAlign.End
}

@Composable
private fun CodeBlockCard(
    language: String,
    code: String
) {
    val clipboardManager = LocalClipboardManager.current
    var copied by remember { mutableStateOf(false) }

    LaunchedEffect(copied) {
        if (copied) {
            delay(1800)
            copied = false
        }
    }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(12.dp))
            .background(QelionCodeBackground)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
    ) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .background(QelionCharcoalElevated.copy(alpha = 0.85f))
                .padding(start = 12.dp, end = 4.dp, top = 2.dp, bottom = 2.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Text(
                text = language.ifBlank { stringResource(R.string.code_block_default_label) },
                style = MaterialTheme.typography.labelSmall,
                color = QelionTextSecondary
            )
            IconButton(
                onClick = {
                    clipboardManager.setText(AnnotatedString(code))
                    copied = true
                },
                modifier = Modifier.minimumInteractiveComponentSize()
            ) {
                Icon(
                    imageVector = if (copied) Icons.Outlined.Check else Icons.Outlined.ContentCopy,
                    contentDescription = stringResource(R.string.cd_copy_code),
                    tint = if (copied) QelionSuccessGreen else QelionTextSecondary,
                    modifier = Modifier.size(16.dp)
                )
            }
        }
        HorizontalDivider(color = QelionSurfaceBorder)
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .horizontalScroll(rememberScrollState())
                .padding(12.dp)
        ) {
            SelectionContainer {
                Text(
                    text = code,
                    fontFamily = JetBrainsMonoFontFamily,
                    fontSize = 13.sp,
                    lineHeight = 19.sp,
                    color = QelionTextPrimary
                )
            }
        }
    }
}

fun parseInlineMarkdown(
    text: String,
    uriHandler: UriHandler? = null
): AnnotatedString {
    return buildAnnotatedString {
        appendInlineMarkdown(text = text, uriHandler = uriHandler, depth = 0)
    }
}

private const val MAX_INLINE_DEPTH = 6

private fun AnnotatedString.Builder.appendInlineMarkdown(
    text: String,
    uriHandler: UriHandler?,
    depth: Int
) {
    if (depth >= MAX_INLINE_DEPTH) {
        append(text)
        return
    }

    var idx = 0
    var nextLinkCloseHint = text.indexOf("](")
    while (idx < text.length) {
        when {
            // Backslash escape
            text[idx] == '\\' && idx + 1 < text.length -> {
                append(text[idx + 1])
                idx += 2
            }

            // Inline code `...` (leaf token, no nested formatting inside)
            text[idx] == '`' -> {
                val end = text.indexOf('`', idx + 1)
                if (end != -1) {
                    val code = text.substring(idx + 1, end)
                    withStyle(
                        SpanStyle(
                            fontFamily = JetBrainsMonoFontFamily,
                            fontSize = 13.5.sp,
                            background = QelionBlueContainer,
                            color = QelionBlueBright
                        )
                    ) {
                        append(" $code ")
                    }
                    idx = end + 1
                } else {
                    append(text[idx])
                    idx++
                }
            }

            // Bold + Italic ***...*** or ___...___
            text.startsWith("***", idx) || text.startsWith("___", idx) -> {
                val marker = text.substring(idx, idx + 3)
                val end = findClosingDelimiter(text, marker, idx + 3)
                if (end != -1) {
                    val inner = text.substring(idx + 3, end)
                    withStyle(
                        SpanStyle(
                            fontWeight = FontWeight.SemiBold,
                            fontStyle = FontStyle.Italic,
                            color = QelionTextPrimary
                        )
                    ) {
                        appendInlineMarkdown(inner, uriHandler, depth + 1)
                    }
                    idx = end + 3
                } else {
                    append(marker)
                    idx += 3
                }
            }

            // Bold **...** or __...__
            text.startsWith("**", idx) || text.startsWith("__", idx) -> {
                val marker = text.substring(idx, idx + 2)
                val end = findClosingDelimiter(text, marker, idx + 2)
                if (end != -1) {
                    val inner = text.substring(idx + 2, end)
                    withStyle(SpanStyle(fontWeight = FontWeight.SemiBold, color = QelionTextPrimary)) {
                        appendInlineMarkdown(inner, uriHandler, depth + 1)
                    }
                    idx = end + 2
                } else {
                    append(marker)
                    idx += 2
                }
            }

            // Strikethrough ~~...~~
            text.startsWith("~~", idx) -> {
                val end = findClosingDelimiter(text, "~~", idx + 2)
                if (end != -1) {
                    val inner = text.substring(idx + 2, end)
                    withStyle(SpanStyle(textDecoration = TextDecoration.LineThrough)) {
                        appendInlineMarkdown(inner, uriHandler, depth + 1)
                    }
                    idx = end + 2
                } else {
                    append("~~")
                    idx += 2
                }
            }

            // Italic *...*
            text[idx] == '*' && !text.startsWith("**", idx) -> {
                val end = findSingleItalicClose(text, '*', idx + 1)
                if (end != -1 && end > idx + 1) {
                    val inner = text.substring(idx + 1, end)
                    withStyle(SpanStyle(fontStyle = FontStyle.Italic)) {
                        appendInlineMarkdown(inner, uriHandler, depth + 1)
                    }
                    idx = end + 1
                } else {
                    append(text[idx])
                    idx++
                }
            }

            // Italic _..._ (only at word/space boundaries so snake_case identifiers stay untouched)
            text[idx] == '_' && !text.startsWith("__", idx) && isItalicUnderscoreStart(text, idx) -> {
                val end = findSingleItalicClose(text, '_', idx + 1)
                if (end != -1 && end > idx + 1 && isItalicUnderscoreEnd(text, end)) {
                    val inner = text.substring(idx + 1, end)
                    withStyle(SpanStyle(fontStyle = FontStyle.Italic)) {
                        appendInlineMarkdown(inner, uriHandler, depth + 1)
                    }
                    idx = end + 1
                } else {
                    append(text[idx])
                    idx++
                }
            }

            // Markdown clickable link [label](url)
            text[idx] == '[' -> {
                if (nextLinkCloseHint in 0 until idx) {
                    nextLinkCloseHint = text.indexOf("](", idx)
                }
                val parsedLink = if (nextLinkCloseHint != -1) {
                    parseMarkdownLinkAt(text, idx)
                } else {
                    null
                }
                if (parsedLink != null) {
                    val (label, url, nextIdx) = parsedLink
                    if (isSafeExternalUrl(url)) {
                        val linkStyle = TextLinkStyles(
                            style = SpanStyle(
                                color = QelionBlueBright,
                                textDecoration = TextDecoration.Underline
                            )
                        )
                        val annotation = LinkAnnotation.Url(
                            url = url,
                            styles = linkStyle,
                            linkInteractionListener = LinkInteractionListener { link ->
                                val targetUrl = (link as? LinkAnnotation.Url)?.url ?: url
                                if (isSafeExternalUrl(targetUrl)) {
                                    runCatching { uriHandler?.openUri(targetUrl) }
                                }
                            }
                        )
                        withLink(annotation) {
                            appendInlineMarkdown(label, uriHandler, depth + 1)
                        }
                    } else {
                        appendInlineMarkdown(label, uriHandler, depth + 1)
                    }
                    idx = nextIdx
                } else {
                    append(text[idx])
                    idx++
                }
            }

            else -> {
                append(text[idx])
                idx++
            }
        }
    }
}

private fun findClosingDelimiter(text: String, delimiter: String, startIndex: Int): Int {
    var i = startIndex
    while (i <= text.length - delimiter.length) {
        if (text[i] == '`') {
            val codeEnd = text.indexOf('`', i + 1)
            if (codeEnd != -1) {
                i = codeEnd + 1
                continue
            }
        }
        if (text.startsWith(delimiter, i)) {
            return i
        }
        i++
    }
    return -1
}

private fun findSingleItalicClose(text: String, marker: Char, startIndex: Int): Int {
    var i = startIndex
    while (i < text.length) {
        if (text[i] == '\\' && i + 1 < text.length) {
            i += 2
            continue
        }
        if (text[i] == '`') {
            val codeEnd = text.indexOf('`', i + 1)
            if (codeEnd != -1) {
                i = codeEnd + 1
                continue
            }
        }
        if (text[i] == marker) {
            // Skip double marker ** or __ when looking for single
            if (i + 1 < text.length && text[i + 1] == marker) {
                i += 2
                continue
            }
            return i
        }
        i++
    }
    return -1
}

private fun isItalicUnderscoreStart(text: String, idx: Int): Boolean {
    if (idx == 0) return true
    val prev = text[idx - 1]
    return !prev.isLetterOrDigit()
}

private fun isItalicUnderscoreEnd(text: String, idx: Int): Boolean {
    if (idx + 1 >= text.length) return true
    val next = text[idx + 1]
    return !next.isLetterOrDigit()
}

private const val MAX_LINK_BRACKET_DEPTH = 16

internal fun parseMarkdownLinkAt(text: String, startIdx: Int): Triple<String, String, Int>? {
    if (startIdx < 0 || startIdx >= text.length || text[startIdx] != '[') return null
    var i = startIdx + 1
    var bracketDepth = 1
    while (i < text.length && bracketDepth > 0) {
        if (text[i] == '\\' && i + 1 < text.length) {
            i += 2
            continue
        }
        when (text[i]) {
            '[' -> {
                bracketDepth++
                if (bracketDepth > MAX_LINK_BRACKET_DEPTH) return null
            }
            ']' -> bracketDepth--
            '\n', '\r' -> return null
        }
        if (bracketDepth > 0) i++
    }
    if (bracketDepth != 0) return null
    val closeBracket = i
    if (closeBracket + 1 >= text.length || text[closeBracket + 1] != '(') return null

    val urlStart = closeBracket + 2
    var urlPos = urlStart
    var parenDepth = 1
    while (urlPos < text.length && parenDepth > 0) {
        val ch = text[urlPos]
        when {
            ch == '\\' && urlPos + 1 < text.length -> urlPos += 2
            ch == '(' -> {
                parenDepth++
                urlPos++
            }
            ch == ')' -> {
                parenDepth--
                if (parenDepth > 0) urlPos++
            }
            ch == '\n' || ch == '\r' -> return null
            else -> urlPos++
        }
    }
    if (parenDepth != 0) return null
    val closeParen = urlPos

    val label = text.substring(startIdx + 1, closeBracket)
    val url = text.substring(urlStart, closeParen).trim()
    if (url.isEmpty()) return null
    return Triple(label, url, closeParen + 1)
}

private fun isSafeExternalUrl(url: String): Boolean {
    val lower = url.lowercase()
    return lower.startsWith("https://") || lower.startsWith("http://") || lower.startsWith("mailto:")
}
