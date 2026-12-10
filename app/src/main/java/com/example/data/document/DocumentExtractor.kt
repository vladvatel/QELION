package com.example.data.document

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import android.util.Log
import com.example.R
import com.example.core.text.safeSetLength
import com.example.core.text.safeTruncate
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
import org.xml.sax.ext.LexicalHandler
import org.xml.sax.helpers.DefaultHandler
import java.io.BufferedInputStream
import java.io.ByteArrayInputStream
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.io.InputStreamReader
import java.nio.charset.CharacterCodingException
import java.nio.charset.Charset
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.UUID
import java.util.concurrent.TimeUnit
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

class DocumentExtractionTimeoutException(
    message: String = "Document extraction exceeded wall-clock deadline"
) : CancellationException(message)

/**
 * Wraps an [InputStream] and enforces a strict byte read cap even when the provider does not
 * report [OpenableColumns.SIZE] (size == -1), while checking cooperative cancellation.
 */
class BoundedInputStream(
    delegate: InputStream,
    private val maxBytes: Long,
    private val checkCancelled: () -> Unit = {}
) : FilterInputStream(delegate) {
    private var bytesRead: Long = 0L
    private var lastCancelledCheckBytes: Long = 0L

    private fun maybeCheckCancelled() {
        if (bytesRead - lastCancelledCheckBytes >= 8192L || bytesRead == 0L) {
            lastCancelledCheckBytes = bytesRead
            checkCancelled()
        }
    }

    override fun read(): Int {
        maybeCheckCancelled()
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
        checkCancelled()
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
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
    ): Pair<String, Boolean> {
        val result = readBoundedWithEncoding(inputStream, maxChars, checkCancelled)
        return result.text to result.wasTruncated
    }

    fun readBoundedWithEncoding(
        inputStream: InputStream,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
    ): DecodedTextResult {
        if (maxChars <= 0) {
            return DecodedTextResult(text = "", wasTruncated = false, charsetName = StandardCharsets.UTF_8.name())
        }
        checkCancelled()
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
                    maxChars = maxChars,
                    checkCancelled = checkCancelled
                )
                return DecodedTextResult(text, truncated, StandardCharsets.UTF_16LE.name())
            }
            hasUtf16BeBom -> {
                val (text, truncated) = readWithCharset(
                    stream = buffered,
                    charset = StandardCharsets.UTF_16BE,
                    strict = false,
                    maxChars = maxChars,
                    checkCancelled = checkCancelled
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
                maxChars = maxChars,
                checkCancelled = checkCancelled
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
                maxChars = maxChars,
                checkCancelled = checkCancelled
            )
            DecodedTextResult(text, truncated, fallbackCharset.name())
        }
    }

    private fun readWithCharset(
        stream: InputStream,
        charset: Charset,
        strict: Boolean,
        maxChars: Int,
        checkCancelled: () -> Unit = {}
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
            checkCancelled()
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
            sb.safeSetLength(maxChars)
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

        val coroutineCtx = currentCoroutineContext()
        val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(EXTRACTION_TIMEOUT_MS)
        val checkCancelled: () -> Unit = {
            coroutineCtx.ensureActive()
            if (System.nanoTime() - deadlineNanos >= 0L) {
                throw DocumentExtractionTimeoutException()
            }
        }

        try {
            val (rawText, truncatedDuringRead) = withTimeout(EXTRACTION_TIMEOUT_MS) {
                resolver.openInputStream(uri)?.use { rawStream ->
                    BoundedInputStream(rawStream, MAX_FILE_SIZE_BYTES, checkCancelled).use { boundedStream ->
                        when (format) {
                            DocumentFormat.TXT, DocumentFormat.MARKDOWN ->
                                PlainTextBoundedReader.readBounded(
                                    inputStream = boundedStream,
                                    maxChars = MAX_EXTRACTED_CHARS,
                                    checkCancelled = checkCancelled
                                )
                            DocumentFormat.PDF ->
                                extractPdfText(boundedStream, checkCancelled)
                            DocumentFormat.DOCX ->
                                DocxZipExtractor.extractTextWithMetadata(
                                    inputStream = boundedStream,
                                    maxExtractedChars = MAX_EXTRACTED_CHARS,
                                    checkCancelled = checkCancelled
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
                normalized.safeTruncate(MAX_EXTRACTED_CHARS)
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
        } catch (_: DocumentExtractionTimeoutException) {
            coroutineCtx.ensureActive()
            Log.w(TAG, "Document extraction exceeded cooperative deadline (format=${format.name})")
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_timeout, fileName)
            )
        } catch (_: TimeoutCancellationException) {
            coroutineCtx.ensureActive()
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

    private fun extractPdfText(
        inputStream: InputStream,
        checkCancelled: () -> Unit
    ): Pair<String, Boolean> {
        val limits = PdfExtractionLimits(
            maxFileSizeBytes = MAX_FILE_SIZE_BYTES,
            maxExtractedChars = MAX_EXTRACTED_CHARS,
            maxPages = MAX_PDF_PAGES
        )
        return PdfSafeExtractor.extractWithManagedResources(
            inputStream = inputStream,
            tempRootDir = context.cacheDir,
            limits = limits,
            checkCancelled = checkCancelled,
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
    private val totalCounter: ByteBudgetCounter,
    private val checkCancelled: () -> Unit = {}
) : FilterInputStream(delegate) {
    private var entryRead: Long = 0L
    private var lastCancelledCheckBytes: Long = 0L

    private fun maybeCheckCancelled() {
        if (entryRead - lastCancelledCheckBytes >= 8192L || entryRead == 0L) {
            lastCancelledCheckBytes = entryRead
            checkCancelled()
        }
    }

    override fun read(): Int {
        maybeCheckCancelled()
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
        checkCancelled()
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
        maxExtractedChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
    ): String {
        return extractTextWithMetadata(
            inputStream = inputStream,
            maxEntries = maxEntries,
            maxEntryBytes = maxEntryBytes,
            maxTotalBytes = maxTotalBytes,
            maxExtractedChars = maxExtractedChars,
            checkCancelled = checkCancelled
        ).first
    }

    fun extractTextWithMetadata(
        inputStream: InputStream,
        maxEntries: Int = MAX_ZIP_ENTRIES,
        maxEntryBytes: Long = MAX_ENTRY_DECOMPRESSED_BYTES,
        maxTotalBytes: Long = MAX_TOTAL_DECOMPRESSED_BYTES,
        maxExtractedChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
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
                checkCancelled()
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
                        totalCounter = xmlByteBudget,
                        checkCancelled = checkCancelled
                    )
                    val (parsed, entryTruncated) = DocxXmlParser.extractTextFromXmlStream(
                        inputStream = boundedEntryStream,
                        maxChars = remainingChars,
                        checkCancelled = checkCancelled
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
                        drainBounded(boundedEntryStream, skipBuffer, checkCancelled)
                        break
                    }
                    // Ensure any trailing XML bytes inside this entry are accounted for in the budget.
                    drainBounded(boundedEntryStream, skipBuffer, checkCancelled)
                } else if (!entry.isDirectory) {
                    if (declaredSize > totalArchiveSkipBudget.maxTotalBytes) {
                        throw ZipLimitExceededException(
                            ZipLimitReason.TOTAL_SIZE_TOO_LARGE,
                            totalArchiveSkipBudget.maxTotalBytes
                        )
                    }
                    while (true) {
                        checkCancelled()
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
            combined.safeTruncate(maxExtractedChars) to true
        } else {
            combined to anyTruncated
        }
    }

    private fun drainBounded(
        stream: InputStream,
        buffer: ByteArray,
        checkCancelled: () -> Unit = {}
    ) {
        while (true) {
            checkCancelled()
            if (stream.read(buffer) == -1) break
        }
    }
}

private class CharLimitReachedSaxException : SAXException("Character limit reached")

internal class ForbiddenXmlDeclarationException(
    message: String
) : IOException(message)

/**
 * Streaming filter that enforces fail-closed rejection of `<!DOCTYPE` and `<!ENTITY` declarations
 * before the underlying XML parser processes DTDs — even on parsers that ignore
 * `http://apache.org/xml/features/disallow-doctype-decl` (such as Android Expat).
 *
 * Ignores `0x00` bytes so UTF-16 LE / BE and UTF-8 / single-byte encodings are handled uniformly
 * while still allowing XML comments (`<!-- ... -->`) and CDATA sections (`<![CDATA[ ... ]]>`).
 */
internal class XmlDoctypeRejectingInputStream(
    delegate: InputStream
) : FilterInputStream(delegate) {
    private enum class ScanState {
        NORMAL,
        AFTER_LT,
        IN_BANG,
        IN_COMMENT,
        IN_CDATA
    }

    private var state = ScanState.NORMAL
    private val bangToken = StringBuilder(16)
    private var endSeqMatch = 0

    override fun read(): Int {
        val b = super.read()
        if (b != -1) {
            inspectByte(b)
        }
        return b
    }

    override fun read(b: ByteArray, off: Int, len: Int): Int {
        val count = super.read(b, off, len)
        for (i in 0 until count) {
            inspectByte(b[off + i].toInt() and 0xFF)
        }
        return count
    }

    private fun inspectByte(byteVal: Int) {
        if (byteVal == 0) return
        val ch = (byteVal and 0x7F).toChar()
        when (state) {
            ScanState.NORMAL -> {
                if (byteVal == '<'.code) {
                    state = ScanState.AFTER_LT
                }
            }
            ScanState.AFTER_LT -> {
                state = if (byteVal == '!'.code) {
                    bangToken.setLength(0)
                    ScanState.IN_BANG
                } else if (byteVal == '<'.code) {
                    ScanState.AFTER_LT
                } else {
                    ScanState.NORMAL
                }
            }
            ScanState.IN_BANG -> {
                if (byteVal == '>'.code) {
                    state = ScanState.NORMAL
                    return
                }
                if (bangToken.length < 16) {
                    bangToken.append(ch)
                }
                val tokenStr = bangToken.toString()
                val upperToken = tokenStr.uppercase(Locale.ROOT)
                when {
                    tokenStr == "--" -> {
                        state = ScanState.IN_COMMENT
                        endSeqMatch = 0
                    }
                    upperToken == "[CDATA[" -> {
                        state = ScanState.IN_CDATA
                        endSeqMatch = 0
                    }
                    upperToken.startsWith("DOCTYPE") || upperToken.startsWith("ENTITY") -> {
                        throw ForbiddenXmlDeclarationException(
                            "Forbidden XML DTD/ENTITY declaration encountered"
                        )
                    }
                    tokenStr.length >= 16 -> {
                        state = ScanState.NORMAL
                    }
                }
            }
            ScanState.IN_COMMENT -> {
                endSeqMatch = when {
                    byteVal == '-'.code -> (endSeqMatch + 1).coerceAtMost(2)
                    byteVal == '>'.code && endSeqMatch >= 2 -> {
                        state = ScanState.NORMAL
                        0
                    }
                    else -> 0
                }
            }
            ScanState.IN_CDATA -> {
                endSeqMatch = when {
                    byteVal == ']'.code -> (endSeqMatch + 1).coerceAtMost(2)
                    byteVal == '>'.code && endSeqMatch >= 2 -> {
                        state = ScanState.NORMAL
                        0
                    }
                    else -> 0
                }
            }
        }
    }
}

object DocxXmlParser {

    fun extractTextFromXml(
        xmlBytes: ByteArray,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
    ): String {
        return extractTextFromXmlStream(ByteArrayInputStream(xmlBytes), maxChars, checkCancelled).first
    }

    private data class TableCellState(
        var pendingCellSeparator: Boolean,
        var hasContent: Boolean = false,
        var hasClosedParagraph: Boolean = false
    )

    /**
     * Streams WordprocessingML XML via a fail-closed [SAXParserFactory] (blocking external entities,
     * DTDs, and `<!DOCTYPE`/`<!ENTITY` declarations across all Android/JVM SAX implementations) and
     * stops immediately once [maxChars] or cooperative cancellation is reached.
     */
    fun extractTextFromXmlStream(
        inputStream: InputStream,
        maxChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
        checkCancelled: () -> Unit = {}
    ): Pair<String, Boolean> {
        checkCancelled()
        val factory = createHardenedSaxFactory()
        val parser = factory.newSAXParser()
        val sb = StringBuilder(minOf(maxChars, 8192))
        var truncated = false
        val captureLimit = maxChars + 1

        val lexicalHandler = object : LexicalHandler {
            override fun startDTD(name: String?, publicId: String?, systemId: String?) {
                throw SAXException("DOCTYPE declarations are forbidden")
            }
            override fun endDTD() = Unit
            override fun startEntity(name: String?) = Unit
            override fun endEntity(name: String?) = Unit
            override fun startCDATA() = Unit
            override fun endCDATA() = Unit
            override fun comment(ch: CharArray?, start: Int, length: Int) = Unit
        }
        runCatching {
            parser.setProperty("http://xml.org/sax/properties/lexical-handler", lexicalHandler)
        }

        val handler = object : DefaultHandler() {
            private var insideTextTag = false
            private var pPrDepth = 0
            private var fallbackDepth = 0
            private val rowHasNonEmptyCellStack = ArrayDeque<Boolean>()
            private val cellStack = ArrayDeque<TableCellState>()
            private var eventCounter = 0

            private fun tickCancellation() {
                eventCounter += 1
                if ((eventCounter and 63) == 0 || eventCounter == 1) {
                    checkCancelled()
                }
            }

            override fun resolveEntity(publicId: String?, systemId: String?): InputSource {
                throw SAXException("External XML entities are forbidden")
            }

            override fun notationDecl(name: String?, publicId: String?, systemId: String?) {
                throw SAXException("DTD notation declarations are forbidden")
            }

            override fun unparsedEntityDecl(
                name: String?,
                publicId: String?,
                systemId: String?,
                notationName: String?
            ) {
                throw SAXException("Unparsed XML entity declarations are forbidden")
            }

            override fun startElement(
                uri: String?,
                localName: String?,
                qName: String?,
                attributes: Attributes?
            ) {
                tickCancellation()
                val tag = (qName?.takeIf { it.isNotEmpty() } ?: localName.orEmpty()).substringAfter(':')
                when (tag) {
                    "Fallback" -> fallbackDepth += 1
                    "pPr" -> if (fallbackDepth == 0) pPrDepth += 1
                    "t" -> if (fallbackDepth == 0) insideTextTag = true
                    "tab" -> if (fallbackDepth == 0 && pPrDepth == 0) {
                        prepareCellPrefixIfNeeded()
                        appendChar('\t')
                    }
                    "br", "cr" -> if (fallbackDepth == 0) {
                        prepareCellPrefixIfNeeded()
                        appendChar('\n')
                    }
                    "tr" -> if (fallbackDepth == 0) {
                        rowHasNonEmptyCellStack.addLast(false)
                    }
                    "tc" -> if (fallbackDepth == 0) {
                        val needSeparator = rowHasNonEmptyCellStack.lastOrNull() == true
                        cellStack.addLast(TableCellState(pendingCellSeparator = needSeparator))
                    }
                }
            }

            override fun characters(ch: CharArray, start: Int, length: Int) {
                checkCancelled()
                if (fallbackDepth > 0 || !insideTextTag || length <= 0) return
                prepareCellPrefixIfNeeded()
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
                tickCancellation()
                val tag = (qName?.takeIf { it.isNotEmpty() } ?: localName.orEmpty()).substringAfter(':')
                when (tag) {
                    "Fallback" -> if (fallbackDepth > 0) fallbackDepth -= 1
                    "pPr" -> if (fallbackDepth == 0 && pPrDepth > 0) pPrDepth -= 1
                    "t" -> insideTextTag = false
                    "p" -> if (fallbackDepth == 0) {
                        val activeCell = cellStack.lastOrNull()
                        if (activeCell != null) {
                            if (activeCell.hasContent) {
                                activeCell.hasClosedParagraph = true
                            }
                        } else if (sb.isNotEmpty() && sb.last() != '\n') {
                            appendChar('\n')
                        }
                    }
                    "tc" -> if (fallbackDepth == 0) {
                        val completedCell = cellStack.removeLastOrNull()
                        if (completedCell != null && completedCell.hasContent &&
                            rowHasNonEmptyCellStack.isNotEmpty()
                        ) {
                            rowHasNonEmptyCellStack[rowHasNonEmptyCellStack.lastIndex] = true
                        }
                    }
                    "tr" -> if (fallbackDepth == 0) {
                        val rowHadContent = rowHasNonEmptyCellStack.removeLastOrNull() == true
                        if (rowHadContent) {
                            val outerCell = cellStack.lastOrNull()
                            if (outerCell != null) {
                                outerCell.hasClosedParagraph = true
                            } else if (sb.isNotEmpty() && sb.last() != '\n') {
                                appendChar('\n')
                            }
                        }
                    }
                }
            }

            private fun prepareCellPrefixIfNeeded() {
                val cell = cellStack.lastOrNull() ?: return
                if (cell.pendingCellSeparator) {
                    cell.pendingCellSeparator = false
                    cell.hasContent = true
                    appendRawString(" | ")
                } else if (cell.hasClosedParagraph) {
                    cell.hasClosedParagraph = false
                    cell.hasContent = true
                    appendRawChar('\n')
                } else {
                    cell.hasContent = true
                }
            }

            private fun appendRawChar(c: Char) {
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

            private fun appendRawString(s: String) {
                for (c in s) {
                    appendRawChar(c)
                }
            }

            private fun appendChar(c: Char) {
                appendRawChar(c)
            }
        }

        try {
            val shieldedStream = XmlDoctypeRejectingInputStream(inputStream)
            val source = InputSource(shieldedStream)
            parser.parse(source, handler)
        } catch (_: CharLimitReachedSaxException) {
            truncated = true
        } catch (e: ForbiddenXmlDeclarationException) {
            throw SAXException(e.message, e)
        } catch (e: SAXException) {
            val cancellation = (e.exception as? CancellationException)
                ?: (e.cause as? CancellationException)
            if (cancellation != null) throw cancellation
            throw e
        }

        if (sb.length > maxChars) {
            truncated = true
            sb.safeSetLength(maxChars)
        }
        return sb.toString().trim() to truncated
    }

    private fun createHardenedSaxFactory(): SAXParserFactory {
        return SAXParserFactory.newInstance().apply {
            isNamespaceAware = false
            isValidating = false
            setFeatureIfSupported("http://apache.org/xml/features/disallow-doctype-decl", true)
            setFeatureIfSupported("http://xml.org/sax/features/external-general-entities", false)
            setFeatureIfSupported("http://xml.org/sax/features/external-parameter-entities", false)
            setFeatureIfSupported("http://apache.org/xml/features/nonvalidating/load-external-dtd", false)
            runCatching { isXIncludeAware = false }
        }
    }

    private fun SAXParserFactory.setFeatureIfSupported(feature: String, value: Boolean) {
        try {
            setFeature(feature, value)
        } catch (_: Exception) {
            // Secondary parser-specific features are reinforced by XmlDoctypeRejectingInputStream + LexicalHandler.
        }
    }
}
