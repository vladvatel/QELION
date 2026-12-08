package com.example.data.document

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import android.util.Log
import com.example.R
import com.example.domain.model.AttachedDocument
import com.example.domain.model.DocumentFormat
import com.tom_roush.pdfbox.android.PDFBoxResourceLoader
import com.tom_roush.pdfbox.io.MemoryUsageSetting
import com.tom_roush.pdfbox.pdmodel.PDDocument
import com.tom_roush.pdfbox.pdmodel.encryption.InvalidPasswordException
import com.tom_roush.pdfbox.text.PDFTextStripper
import com.tom_roush.pdfbox.text.TextPosition
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.xml.sax.Attributes
import org.xml.sax.InputSource
import org.xml.sax.SAXException
import org.xml.sax.helpers.DefaultHandler
import java.io.BufferedInputStream
import java.io.ByteArrayInputStream
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.io.InputStreamReader
import java.io.StringReader
import java.nio.charset.CharacterCodingException
import java.nio.charset.Charset
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.zip.ZipInputStream
import javax.xml.parsers.SAXParserFactory

sealed interface DocumentExtractionResult {
    data class Success(val document: AttachedDocument) : DocumentExtractionResult
    data class Error(val message: String) : DocumentExtractionResult
}

interface DocumentExtractor {
    suspend fun extract(uri: Uri): DocumentExtractionResult
}

class FileSizeLimitExceededException(
    val limitBytes: Long
) : IOException("File exceeded maximum allowed limit of $limitBytes bytes")

enum class ZipLimitReason {
    TOO_MANY_ENTRIES,
    ENTRY_TOO_LARGE,
    TOTAL_SIZE_TOO_LARGE
}

class ZipLimitExceededException(
    val reason: ZipLimitReason,
    val limit: Long
) : IOException("ZIP archive limit exceeded: $reason ($limit)")

class PdfPageLimitExceededException(
    val pageCount: Int,
    val maxPages: Int
) : IOException("PDF page limit exceeded: $pageCount > $maxPages")

/**
 * Wraps an [InputStream] and enforces a strict byte read cap even when the provider does not
 * report [OpenableColumns.SIZE] (size == -1).
 */
class BoundedInputStream(
    delegate: InputStream,
    private val maxBytes: Long
) : FilterInputStream(delegate) {
    private var bytesRead: Long = 0L

    override fun read(): Int {
        val b = super.read()
        if (b != -1) {
            bytesRead++
            if (bytesRead > maxBytes) {
                throw FileSizeLimitExceededException(maxBytes)
            }
        }
        return b
    }

    override fun read(b: ByteArray, off: Int, len: Int): Int {
        val count = super.read(b, off, len)
        if (count > 0) {
            bytesRead += count
            if (bytesRead > maxBytes) {
                throw FileSizeLimitExceededException(maxBytes)
            }
        }
        return count
    }
}

/**
 * Thread-safe double-checked one-time initializer.
 * If [block] throws, the initializer remains uninitialized so a later attempt can retry cleanly.
 */
class ThreadSafeOnceInitializer {
    private val lock = Any()

    @Volatile
    private var initialized = false

    val isInitialized: Boolean
        get() = initialized

    fun ensureInitialized(block: () -> Unit) {
        if (initialized) return
        synchronized(lock) {
            if (!initialized) {
                block()
                initialized = true
            }
        }
    }
}

data class DecodedTextResult(
    val text: String,
    val wasTruncated: Boolean,
    val charsetName: String
)

/**
 * Streams plain-text input while enforcing a strict character cap so large TXT/Markdown files
 * are never loaded completely into memory.
 *
 * Decoding order (no external dependencies):
 * 1. Explicit BOM detection: UTF-8 (`EF BB BF`), UTF-16 LE (`FF FE`), UTF-16 BE (`FE FF`).
 * 2. Strict UTF-8 decoding (`CodingErrorAction.REPORT`) over a bounded rewindable stream window.
 * 3. Legacy Romanian fallback (`windows-1250`, or `ISO-8859-2` if unavailable on the runtime)
 *    when invalid UTF-8 byte sequences are encountered (handles legacy `ă, â, î, ş/ș, ţ/ț`).
 */
object PlainTextBoundedReader {
    private const val STREAM_BUFFER_BYTES = 8 * 1024
    private const val MAX_UTF8_MARK_BYTES = 512 * 1024

    internal fun resolveLegacyRomanianCharset(): Charset {
        return runCatching { Charset.forName("windows-1250") }
            .recoverCatching { Charset.forName("ISO-8859-2") }
            .getOrDefault(StandardCharsets.ISO_8859_1)
    }

    fun readBounded(
        inputStream: InputStream,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): Pair<String, Boolean> {
        val result = readBoundedWithEncoding(inputStream, maxChars)
        return result.text to result.wasTruncated
    }

    fun readBoundedWithEncoding(
        inputStream: InputStream,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): DecodedTextResult {
        if (maxChars <= 0) {
            return DecodedTextResult(text = "", wasTruncated = false, charsetName = StandardCharsets.UTF_8.name())
        }
        val buffered = BufferedInputStream(inputStream, STREAM_BUFFER_BYTES)

        // Step 1: Detect BOM (max 3 bytes) without consuming regular content.
        buffered.mark(4)
        val b0 = buffered.read()
        if (b0 == -1) {
            return DecodedTextResult(text = "", wasTruncated = false, charsetName = StandardCharsets.UTF_8.name())
        }
        val b1 = buffered.read()
        val b2 = if (b0 == 0xEF && b1 == 0xBB) buffered.read() else -1

        val hasUtf8Bom = b0 == 0xEF && b1 == 0xBB && b2 == 0xBF
        val hasUtf16LeBom = b0 == 0xFF && b1 == 0xFE
        val hasUtf16BeBom = b0 == 0xFE && b1 == 0xFF

        when {
            hasUtf16LeBom -> {
                val (text, truncated) = readWithCharset(
                    stream = buffered,
                    charset = StandardCharsets.UTF_16LE,
                    strict = false,
                    maxChars = maxChars
                )
                return DecodedTextResult(text, truncated, StandardCharsets.UTF_16LE.name())
            }
            hasUtf16BeBom -> {
                val (text, truncated) = readWithCharset(
                    stream = buffered,
                    charset = StandardCharsets.UTF_16BE,
                    strict = false,
                    maxChars = maxChars
                )
                return DecodedTextResult(text, truncated, StandardCharsets.UTF_16BE.name())
            }
            hasUtf8Bom -> {
                // Stream position is already right after EF BB BF.
            }
            else -> {
                buffered.reset()
            }
        }

        // Step 2: Strict UTF-8 over a bounded mark window (never buffers an entire 20 MB file).
        val worstCaseUtf8Bytes = ((maxChars.toLong() + 1L) * 4L + STREAM_BUFFER_BYTES.toLong())
            .coerceAtMost((MAX_UTF8_MARK_BYTES + STREAM_BUFFER_BYTES).toLong())
            .toInt()
        buffered.mark(worstCaseUtf8Bytes)

        return try {
            val (text, truncated) = readWithCharset(
                stream = buffered,
                charset = StandardCharsets.UTF_8,
                strict = true,
                maxChars = maxChars
            )
            DecodedTextResult(text, truncated, StandardCharsets.UTF_8.name())
        } catch (_: CharacterCodingException) {
            // Step 3: Rewind and decode with Windows-1250 (legacy Romanian ANSI encoding).
            buffered.reset()
            val fallbackCharset = resolveLegacyRomanianCharset()
            val (text, truncated) = readWithCharset(
                stream = buffered,
                charset = fallbackCharset,
                strict = false,
                maxChars = maxChars
            )
            DecodedTextResult(text, truncated, fallbackCharset.name())
        }
    }

    private fun readWithCharset(
        stream: InputStream,
        charset: Charset,
        strict: Boolean,
        maxChars: Int
    ): Pair<String, Boolean> {
        val decoder = charset.newDecoder()
        val action = if (strict) CodingErrorAction.REPORT else CodingErrorAction.REPLACE
        decoder.onMalformedInput(action)
        decoder.onUnmappableCharacter(action)

        val reader = InputStreamReader(stream, decoder)
        val buffer = CharArray(4096)
        val sb = StringBuilder(minOf(maxChars, 16_384))
        val targetLimit = maxChars + 1
        var isFirstChunk = true
        var truncated = false

        while (sb.length < targetLimit) {
            val read = reader.read(buffer)
            if (read == -1) break
            var start = 0
            var count = read
            if (isFirstChunk && count > 0 && buffer[0] == '\uFEFF') {
                start = 1
                count -= 1
            }
            isFirstChunk = false
            if (count <= 0) continue

            val remaining = targetLimit - sb.length
            if (count > remaining) {
                sb.append(buffer, start, remaining)
                truncated = true
                break
            } else {
                sb.append(buffer, start, count)
            }
        }
        if (sb.length > maxChars) {
            truncated = true
            sb.setLength(maxChars)
        }
        return sb.toString() to truncated
    }
}

class AndroidDocumentExtractor(
    private val context: Context
) : DocumentExtractor {

    companion object {
        private const val TAG = "DocumentExtractor"
        const val MAX_FILE_SIZE_BYTES = 20L * 1024L * 1024L
        const val MAX_EXTRACTED_CHARS = 120_000
        const val MAX_PDF_PAGES = 500
        private const val EXTRACTION_TIMEOUT_MS = 30_000L

        private val pdfBoxInitializer = ThreadSafeOnceInitializer()

        fun detectDocumentFormat(fileName: String, mimeType: String?): DocumentFormat? {
            val lowerName = fileName.lowercase()
            return when {
                lowerName.endsWith(".pdf") -> DocumentFormat.PDF
                lowerName.endsWith(".docx") -> DocumentFormat.DOCX
                lowerName.endsWith(".md") || lowerName.endsWith(".markdown") -> DocumentFormat.MARKDOWN
                lowerName.endsWith(".txt") || lowerName.endsWith(".log") || lowerName.endsWith(".csv") -> DocumentFormat.TXT
                mimeType == "application/pdf" -> DocumentFormat.PDF
                mimeType == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" -> DocumentFormat.DOCX
                mimeType == "text/markdown" || mimeType == "text/x-markdown" -> DocumentFormat.MARKDOWN
                mimeType == "text/plain" -> DocumentFormat.TXT
                else -> null
            }
        }
    }

    override suspend fun extract(uri: Uri): DocumentExtractionResult = withContext(Dispatchers.IO) {
        val resolver = context.contentResolver
        val (fileName, fileSize) = queryFileMetadata(uri)
        val mimeType = resolver.getType(uri).orEmpty()

        if (fileSize > MAX_FILE_SIZE_BYTES) {
            return@withContext DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_too_large, fileName)
            )
        }

        val format = detectDocumentFormat(fileName, mimeType)
            ?: return@withContext DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_unsupported, fileName)
            )

        // Pre-allocate memory-limit error copy before parsing so reporting an OOM avoids
        // allocating formatted Android resources under low-memory pressure.
        val preAllocatedMemoryError = context.getString(R.string.error_doc_pdf_memory_limit, fileName)

        try {
            val (rawText, truncatedDuringRead) = withTimeout(EXTRACTION_TIMEOUT_MS) {
                resolver.openInputStream(uri)?.use { rawStream ->
                    BoundedInputStream(rawStream, MAX_FILE_SIZE_BYTES).use { boundedStream ->
                        when (format) {
                            DocumentFormat.TXT, DocumentFormat.MARKDOWN ->
                                PlainTextBoundedReader.readBounded(boundedStream, MAX_EXTRACTED_CHARS)
                            DocumentFormat.PDF ->
                                extractPdfText(boundedStream)
                            DocumentFormat.DOCX ->
                                DocxZipExtractor.extractTextWithMetadata(
                                    inputStream = boundedStream,
                                    maxExtractedChars = MAX_EXTRACTED_CHARS
                                )
                        }
                    }
                } ?: throw IOException("Flux indisponibil")
            }

            val normalized = rawText
                .replace("\r\n", "\n")
                .replace(Regex("\n{3,}"), "\n\n")
                .trim()

            if (normalized.isBlank()) {
                return@withContext DocumentExtractionResult.Error(
                    context.getString(R.string.error_doc_empty, fileName)
                )
            }

            val wasTruncated = truncatedDuringRead || normalized.length > MAX_EXTRACTED_CHARS
            val finalContent = if (normalized.length > MAX_EXTRACTED_CHARS) {
                normalized.take(MAX_EXTRACTED_CHARS)
            } else {
                normalized
            }

            DocumentExtractionResult.Success(
                AttachedDocument(
                    id = UUID.randomUUID().toString(),
                    fileName = fileName,
                    mimeType = mimeType.ifBlank { defaultMimeFor(format) },
                    format = format,
                    extractedText = finalContent,
                    charCount = finalContent.length,
                    wasTruncated = wasTruncated
                )
            )
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            Log.w(TAG, "Document extraction timed out (format=${format.name})")
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_timeout, fileName)
            )
        } catch (e: CancellationException) {
            throw e
        } catch (_: FileSizeLimitExceededException) {
            Log.w(TAG, "Document stream exceeded compressed size limit (format=${format.name})")
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_too_large, fileName)
            )
        } catch (e: ZipLimitExceededException) {
            Log.w(TAG, "DOCX archive rejected by safety limit (reason=${e.reason.name})")
            val errorMsg = when (e.reason) {
                ZipLimitReason.TOO_MANY_ENTRIES ->
                    context.getString(R.string.error_doc_too_many_entries, fileName)
                ZipLimitReason.ENTRY_TOO_LARGE ->
                    context.getString(R.string.error_doc_xml_too_large, fileName)
                ZipLimitReason.TOTAL_SIZE_TOO_LARGE ->
                    context.getString(R.string.error_doc_archive_too_large, fileName)
            }
            DocumentExtractionResult.Error(errorMsg)
        } catch (e: PdfPageLimitExceededException) {
            Log.w(TAG, "PDF page limit exceeded (pages=${e.pageCount}, max=${e.maxPages})")
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_pdf_too_many_pages, fileName, e.maxPages)
            )
        } catch (e: PdfMemoryLimitExceededException) {
            Log.w(TAG, "PDF memory guard triggered (reason=${e.reason.name})")
            DocumentExtractionResult.Error(preAllocatedMemoryError)
        } catch (_: InvalidPdfFormatException) {
            Log.w(TAG, "Invalid PDF header rejected")
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_pdf_invalid, fileName)
            )
        } catch (_: InvalidPasswordException) {
            Log.w(TAG, "Encrypted PDF rejected (format=${format.name})")
            DocumentExtractionResult.Error(
                context.getString(
                    R.string.error_doc_read,
                    fileName,
                    "Documentul PDF este protejat cu parolă."
                )
            )
        } catch (_: OutOfMemoryError) {
            // Explicit handling of OutOfMemoryError only (never broad Throwable).
            // All PDF handles and temp files have already been released by PdfSafeExtractor.
            Log.e(TAG, "Document extraction aborted due to OutOfMemoryError")
            DocumentExtractionResult.Error(preAllocatedMemoryError)
        } catch (e: Exception) {
            Log.e(TAG, "Failed to extract document (format=${format.name}, type=${e::class.java.simpleName})")
            DocumentExtractionResult.Error(
                context.getString(
                    R.string.error_doc_read,
                    fileName,
                    "Fișierul nu a putut fi procesat."
                )
            )
        }
    }

    private fun queryFileMetadata(uri: Uri): Pair<String, Long> {
        var displayName: String? = null
        var size: Long = -1L
        runCatching {
            context.contentResolver.query(
                uri,
                arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE),
                null,
                null,
                null
            )?.use { cursor ->
                if (cursor.moveToFirst()) {
                    val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                    if (nameIdx >= 0) {
                        displayName = cursor.getString(nameIdx)
                    }
                    val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                    if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
                        size = cursor.getLong(sizeIdx)
                    }
                }
            }
        }
        val fallbackName = uri.lastPathSegment?.substringAfterLast('/') ?: "document"
        return (displayName?.takeIf { it.isNotBlank() } ?: fallbackName) to size
    }

    private suspend fun extractPdfText(inputStream: InputStream): Pair<String, Boolean> {
        val coroutineCtx = currentCoroutineContext()
        val limits = PdfExtractionLimits(
            maxFileSizeBytes = MAX_FILE_SIZE_BYTES,
            maxExtractedChars = MAX_EXTRACTED_CHARS,
            maxPages = MAX_PDF_PAGES
        )
        return PdfSafeExtractor.extractWithManagedResources(
            inputStream = inputStream,
            tempRootDir = context.cacheDir,
            limits = limits,
            checkCancelled = { coroutineCtx.ensureActive() },
            onBeforeOpen = {
                pdfBoxInitializer.ensureInitialized {
                    PDFBoxResourceLoader.init(context.applicationContext)
                }
            },
            openDocument = { inputFile, scratchDir, activeLimits ->
                val memorySetting = MemoryUsageSetting
                    .setupTempFileOnly(activeLimits.maxScratchBytes)
                    .setTempDir(scratchDir)
                val pdDocument = PDDocument.load(inputFile, memorySetting)
                PdfBoxDocumentHandle(pdDocument)
            }
        )
    }

    private class PdfBoxDocumentHandle(
        private val document: PDDocument
    ) : PdfDocumentHandle {
        private val stripper = BoundedPdfTextStripper().apply {
            sortByPosition = true
        }

        override val pageCount: Int
            get() = document.numberOfPages

        override fun writePageText(
            pageNumber: Int,
            writer: BoundedTextWriter,
            glyphBudget: PageGlyphBudget
        ) {
            stripper.activeGlyphBudget = glyphBudget
            stripper.startPage = pageNumber
            stripper.endPage = pageNumber
            try {
                stripper.writeText(document, writer)
            } finally {
                stripper.activeGlyphBudget = null
            }
        }

        override fun close() {
            document.close()
        }
    }

    private class BoundedPdfTextStripper : PDFTextStripper() {
        var activeGlyphBudget: PageGlyphBudget? = null

        override fun processTextPosition(text: TextPosition) {
            activeGlyphBudget?.recordGlyph()
            super.processTextPosition(text)
        }
    }

    private fun defaultMimeFor(format: DocumentFormat): String = when (format) {
        DocumentFormat.PDF -> "application/pdf"
        DocumentFormat.TXT -> "text/plain"
        DocumentFormat.MARKDOWN -> "text/markdown"
        DocumentFormat.DOCX -> "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    }
}

private class ByteBudgetCounter(val maxTotalBytes: Long) {
    var totalRead: Long = 0L

    fun record(count: Int) {
        if (count <= 0) return
        totalRead += count
        if (totalRead > maxTotalBytes) {
            throw ZipLimitExceededException(ZipLimitReason.TOTAL_SIZE_TOO_LARGE, maxTotalBytes)
        }
    }
}

/**
 * Non-closing wrapper over [ZipInputStream] that strictly bounds both per-entry decompressed
 * bytes and total cumulative decompressed bytes across the entire DOCX archive.
 */
private class NonClosingZipEntryBoundedStream(
    delegate: InputStream,
    private val maxEntryBytes: Long,
    private val totalCounter: ByteBudgetCounter
) : FilterInputStream(delegate) {
    private var entryRead: Long = 0L

    override fun read(): Int {
        val b = super.read()
        if (b != -1) {
            entryRead++
            if (entryRead > maxEntryBytes) {
                throw ZipLimitExceededException(ZipLimitReason.ENTRY_TOO_LARGE, maxEntryBytes)
            }
            totalCounter.record(1)
        }
        return b
    }

    override fun read(b: ByteArray, off: Int, len: Int): Int {
        val count = super.read(b, off, len)
        if (count > 0) {
            entryRead += count
            if (entryRead > maxEntryBytes) {
                throw ZipLimitExceededException(ZipLimitReason.ENTRY_TOO_LARGE, maxEntryBytes)
            }
            totalCounter.record(count)
        }
        return count
    }

    override fun close() {
        // Intentionally do not close the underlying ZipInputStream.
    }
}

object DocxZipExtractor {
    const val MAX_ZIP_ENTRIES = 500
    const val MAX_ENTRY_DECOMPRESSED_BYTES = 8L * 1024L * 1024L
    const val MAX_TOTAL_DECOMPRESSED_BYTES = 20L * 1024L * 1024L
    private const val MAX_SKIP_TOTAL_BYTES = 50L * 1024L * 1024L

    private val headerRegex = Regex("^word/header[^/]*\\.xml$", RegexOption.IGNORE_CASE)
    private val footerRegex = Regex("^word/footer[^/]*\\.xml$", RegexOption.IGNORE_CASE)

    fun isSafeEntryName(name: String): Boolean {
        if (name.isBlank() || name.startsWith("/") || name.startsWith("\\") || name.contains('\u0000')) {
            return false
        }
        val normalized = name.replace('\\', '/')
        val segments = normalized.split('/')
        return segments.none { it == ".." }
    }

    /**
     * Extracts text from a DOCX ZIP archive with strict ZIP-bomb protection, guaranteeing
     * logical order: headers -> word/document.xml -> footers regardless of ZIP entry order.
     */
    fun extractText(
        inputStream: InputStream,
        maxEntries: Int = MAX_ZIP_ENTRIES,
        maxEntryBytes: Long = MAX_ENTRY_DECOMPRESSED_BYTES,
        maxTotalBytes: Long = MAX_TOTAL_DECOMPRESSED_BYTES,
        maxExtractedChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): String {
        return extractTextWithMetadata(
            inputStream = inputStream,
            maxEntries = maxEntries,
            maxEntryBytes = maxEntryBytes,
            maxTotalBytes = maxTotalBytes,
            maxExtractedChars = maxExtractedChars
        ).first
    }

    fun extractTextWithMetadata(
        inputStream: InputStream,
        maxEntries: Int = MAX_ZIP_ENTRIES,
        maxEntryBytes: Long = MAX_ENTRY_DECOMPRESSED_BYTES,
        maxTotalBytes: Long = MAX_TOTAL_DECOMPRESSED_BYTES,
        maxExtractedChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): Pair<String, Boolean> {
        val headers = mutableListOf<Pair<String, String>>()
        var documentBody: String? = null
        val footers = mutableListOf<Pair<String, String>>()
        val xmlByteBudget = ByteBudgetCounter(maxTotalBytes)
        val totalArchiveSkipBudget = ByteBudgetCounter(maxOf(maxTotalBytes, MAX_SKIP_TOTAL_BYTES))
        var entryCount = 0
        var totalCharsCollected = 0
        var anyTruncated = false
        val skipBuffer = ByteArray(4096)

        ZipInputStream(inputStream).use { zip ->
            var entry = zip.nextEntry
            while (entry != null) {
                entryCount++
                if (entryCount > maxEntries) {
                    throw ZipLimitExceededException(ZipLimitReason.TOO_MANY_ENTRIES, maxEntries.toLong())
                }

                val name = entry.name
                val declaredSize = entry.size
                val isTargetXml = !entry.isDirectory && isSafeEntryName(name) && (
                    headerRegex.matches(name) ||
                        name.equals("word/document.xml", ignoreCase = true) ||
                        footerRegex.matches(name)
                    )

                if (isTargetXml) {
                    if (declaredSize > maxEntryBytes) {
                        throw ZipLimitExceededException(ZipLimitReason.ENTRY_TOO_LARGE, maxEntryBytes)
                    }
                    if (declaredSize > 0 && xmlByteBudget.totalRead + declaredSize > maxTotalBytes) {
                        throw ZipLimitExceededException(ZipLimitReason.TOTAL_SIZE_TOO_LARGE, maxTotalBytes)
                    }

                    val remainingChars = (maxExtractedChars + 1 - totalCharsCollected).coerceAtLeast(1)
                    val boundedEntryStream = NonClosingZipEntryBoundedStream(
                        delegate = zip,
                        maxEntryBytes = maxEntryBytes,
                        totalCounter = xmlByteBudget
                    )
                    val (parsed, entryTruncated) = DocxXmlParser.extractTextFromXmlStream(
                        inputStream = boundedEntryStream,
                        maxChars = remainingChars
                    )
                    if (parsed.isNotBlank()) {
                        totalCharsCollected += parsed.length
                        when {
                            headerRegex.matches(name) -> headers.add(name to parsed)
                            name.equals("word/document.xml", ignoreCase = true) -> documentBody = parsed
                            footerRegex.matches(name) -> footers.add(name to parsed)
                        }
                    }
                    if (entryTruncated || totalCharsCollected > maxExtractedChars) {
                        anyTruncated = true
                        // Drain remaining bytes only within safety cap to avoid hanging on a bomb.
                        drainBounded(boundedEntryStream, skipBuffer)
                        break
                    }
                    // Ensure any trailing XML bytes inside this entry are accounted for in the budget.
                    drainBounded(boundedEntryStream, skipBuffer)
                } else if (!entry.isDirectory) {
                    if (declaredSize > totalArchiveSkipBudget.maxTotalBytes) {
                        throw ZipLimitExceededException(
                            ZipLimitReason.TOTAL_SIZE_TOO_LARGE,
                            totalArchiveSkipBudget.maxTotalBytes
                        )
                    }
                    while (true) {
                        val read = zip.read(skipBuffer)
                        if (read == -1) break
                        totalArchiveSkipBudget.record(read)
                    }
                }

                zip.closeEntry()
                entry = zip.nextEntry
            }
        }

        val orderedParts = buildList {
            headers.sortedBy { it.first }.forEach { add(it.second) }
            documentBody?.let { add(it) }
            footers.sortedBy { it.first }.forEach { add(it.second) }
        }
        val combined = orderedParts.joinToString("\n\n")
        return if (combined.length > maxExtractedChars) {
            combined.take(maxExtractedChars) to true
        } else {
            combined to anyTruncated
        }
    }

    private fun drainBounded(stream: InputStream, buffer: ByteArray) {
        while (stream.read(buffer) != -1) {
            // Bounded stream enforces per-entry and cumulative byte caps automatically.
        }
    }
}

private class CharLimitReachedSaxException : SAXException("Character limit reached")

object DocxXmlParser {

    fun extractTextFromXml(
        xmlBytes: ByteArray,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): String {
        return extractTextFromXmlStream(ByteArrayInputStream(xmlBytes), maxChars).first
    }

    /**
     * Streams WordprocessingML XML via a hardened [SAXParserFactory] (external entities and DTDs
     * disabled) and stops immediately once [maxChars] is reached.
     */
    fun extractTextFromXmlStream(
        inputStream: InputStream,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
    ): Pair<String, Boolean> {
        val factory = createHardenedSaxFactory()
        val parser = factory.newSAXParser()
        val sb = StringBuilder(minOf(maxChars, 8192))
        var truncated = false
        val captureLimit = maxChars + 1

        val handler = object : DefaultHandler() {
            private var insideTextTag = false

            override fun resolveEntity(publicId: String?, systemId: String?): InputSource {
                return InputSource(StringReader(""))
            }

            override fun startElement(
                uri: String?,
                localName: String?,
                qName: String?,
                attributes: Attributes?
            ) {
                val tag = (qName?.takeIf { it.isNotEmpty() } ?: localName.orEmpty()).substringAfter(':')
                when (tag) {
                    "t" -> insideTextTag = true
                    "tab" -> appendChar('\t')
                    "br", "cr" -> appendChar('\n')
                }
            }

            override fun characters(ch: CharArray, start: Int, length: Int) {
                if (!insideTextTag || length <= 0) return
                val remaining = captureLimit - sb.length
                if (remaining <= 0) {
                    truncated = true
                    throw CharLimitReachedSaxException()
                }
                if (length >= remaining) {
                    sb.append(ch, start, remaining)
                    if (sb.length > maxChars) {
                        truncated = true
                        throw CharLimitReachedSaxException()
                    }
                } else {
                    sb.append(ch, start, length)
                }
            }

            override fun endElement(uri: String?, localName: String?, qName: String?) {
                val tag = (qName?.takeIf { it.isNotEmpty() } ?: localName.orEmpty()).substringAfter(':')
                when (tag) {
                    "t" -> insideTextTag = false
                    "p" -> {
                        if (sb.isNotEmpty() && sb.last() != '\n') {
                            appendChar('\n')
                        }
                    }
                    "tc" -> {
                        if (sb.isNotEmpty() && sb.last() != '\n' && sb.last() != '\t') {
                            appendString(" | ")
                        }
                    }
                }
            }

            private fun appendChar(c: Char) {
                if (sb.length >= captureLimit) {
                    truncated = true
                    throw CharLimitReachedSaxException()
                }
                sb.append(c)
                if (sb.length > maxChars) {
                    truncated = true
                    throw CharLimitReachedSaxException()
                }
            }

            private fun appendString(s: String) {
                for (c in s) {
                    appendChar(c)
                }
            }
        }

        try {
            val source = InputSource(inputStream).apply {
                encoding = "UTF-8"
            }
            parser.parse(source, handler)
        } catch (_: CharLimitReachedSaxException) {
            truncated = true
        }

        if (sb.length > maxChars) {
            truncated = true
            sb.setLength(maxChars)
        }
        return sb.toString().trim() to truncated
    }

    private fun createHardenedSaxFactory(): SAXParserFactory {
        return SAXParserFactory.newInstance().apply {
            isNamespaceAware = false
            isValidating = false
            runCatching { setFeature("http://apache.org/xml/features/disallow-doctype-decl", true) }
            runCatching { setFeature("http://xml.org/sax/features/external-general-entities", false) }
            runCatching { setFeature("http://xml.org/sax/features/external-parameter-entities", false) }
            runCatching { setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false) }
            runCatching { isXIncludeAware = false }
        }
    }
}
