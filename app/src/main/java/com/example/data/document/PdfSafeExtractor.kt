package com.example.data.document

import kotlinx.coroutines.CancellationException
import java.io.Closeable
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.Writer
import java.util.UUID

/**
 * Specific reason why a PDF document was rejected by pre-flight or streaming memory guards.
 */
enum class PdfSafetyFailureReason {
    LOW_HEAP_HEADROOM,
    GLYPH_LIMIT_EXCEEDED
}

/**
 * Thrown when processing a PDF would exceed safe heap headroom or per-page glyph/object budgets.
 */
class PdfMemoryLimitExceededException(
    val reason: PdfSafetyFailureReason,
    message: String
) : IOException(message)

/**
 * Thrown when an input stream does not start with a valid `%PDF-` header within the ISO 32000-1
 * initial scan window (1024 bytes).
 */
class InvalidPdfFormatException(
    message: String
) : IOException(message)

/**
 * Internal fast-stop signal thrown by [BoundedTextWriter] the instant extracted text exceeds
 * `maxChars`, stopping PDF page stripping mid-page without allocating an unbounded buffer.
 */
internal class PdfCharLimitReachedException :
    RuntimeException("PDF character extraction limit reached")

/**
 * Configurable safety limits for PDF disk-backed streaming extraction.
 */
data class PdfExtractionLimits(
    val maxFileSizeBytes: Long = AndroidDocumentExtractor.MAX_FILE_SIZE_BYTES,
    val maxExtractedChars: Int = AndroidDocumentExtractor.MAX_EXTRACTED_CHARS,
    val maxPages: Int = AndroidDocumentExtractor.MAX_PDF_PAGES,
    val maxScratchBytes: Long = DEFAULT_MAX_SCRATCH_BYTES,
    val minHeapHeadroomBytes: Long = DEFAULT_MIN_HEAP_HEADROOM_BYTES,
    val maxGlyphsPerPage: Int = DEFAULT_MAX_GLYPHS_PER_PAGE,
    val staleTempDirMaxAgeMs: Long = DEFAULT_STALE_TEMP_MAX_AGE_MS
) {
    init {
        require(maxFileSizeBytes > 0L) { "maxFileSizeBytes must be positive" }
        require(maxExtractedChars > 0) { "maxExtractedChars must be positive" }
        require(maxPages > 0) { "maxPages must be positive" }
        require(maxScratchBytes > 0L) { "maxScratchBytes must be positive" }
        require(minHeapHeadroomBytes >= 0L) { "minHeapHeadroomBytes must be non-negative" }
        require(maxGlyphsPerPage > 0) { "maxGlyphsPerPage must be positive" }
        require(staleTempDirMaxAgeMs >= 0L) { "staleTempDirMaxAgeMs must be non-negative" }
    }

    companion object {
        const val DEFAULT_MAX_SCRATCH_BYTES: Long = 24L * 1024L * 1024L
        const val DEFAULT_MIN_HEAP_HEADROOM_BYTES: Long = 12L * 1024L * 1024L
        const val DEFAULT_MAX_GLYPHS_PER_PAGE: Int = 250_000
        const val DEFAULT_STALE_TEMP_MAX_AGE_MS: Long = 60L * 60L * 1000L
    }
}

/**
 * Provides estimated remaining JVM heap headroom (`maxMemory - usedMemory`) in bytes.
 * Injectable so memory-pressure guards can be verified deterministically in JVM unit tests.
 */
fun interface HeapHeadroomProvider {
    fun availableHeapBytes(): Long

    companion object {
        val RUNTIME = HeapHeadroomProvider {
            val runtime = Runtime.getRuntime()
            val used = (runtime.totalMemory() - runtime.freeMemory()).coerceAtLeast(0L)
            (runtime.maxMemory() - used).coerceAtLeast(0L)
        }
    }
}

/**
 * Tracks positioned glyphs accumulated while parsing a single PDF page so adversarial compressed
 * stream bombs are aborted *before* `PDFTextStripper` sorts millions of `TextPosition` instances.
 */
class PageGlyphBudget(
    private val maxGlyphs: Int,
    private val checkCancelled: () -> Unit
) {
    private var processedOnPage: Int = 0

    val count: Int
        get() = processedOnPage

    fun reset() {
        processedOnPage = 0
    }

    fun recordGlyph() {
        processedOnPage += 1
        if ((processedOnPage and 511) == 0) {
            checkCancelled()
        }
        if (processedOnPage > maxGlyphs) {
            throw PdfMemoryLimitExceededException(
                reason = PdfSafetyFailureReason.GLYPH_LIMIT_EXCEEDED,
                message = "PDF page exceeded maximum glyph budget ($maxGlyphs)"
            )
        }
    }
}

/**
 * Streaming [Writer] that caps buffered characters at [maxChars] and throws
 * [PdfCharLimitReachedException] the instant one additional character is emitted,
 * eliminating per-page unbounded `StringWriter` / `String` allocations inside `getText()`.
 */
class BoundedTextWriter(
    private val maxChars: Int,
    private val checkCancelled: () -> Unit = {}
) : Writer() {
    private val buffer = StringBuilder(minOf(maxChars, 16_384))
    private var singleCharWriteCounter = 0

    var wasTruncated: Boolean = false
        private set

    val length: Int
        get() = buffer.length

    override fun write(c: Int) {
        singleCharWriteCounter += 1
        if ((singleCharWriteCounter and 255) == 0) {
            checkCancelled()
        }
        if (buffer.length >= maxChars) {
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        val ch = c.toChar()
        if (buffer.length == maxChars - 1 && Character.isHighSurrogate(ch)) {
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        buffer.append(ch)
    }

    override fun write(cbuf: CharArray, off: Int, len: Int) {
        if (off < 0 || len < 0 || off + len > cbuf.size) {
            throw IndexOutOfBoundsException("Invalid offset/length for write")
        }
        if (len == 0) return
        checkCancelled()
        val remaining = maxChars - buffer.length
        if (remaining <= 0) {
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        if (len > remaining) {
            val safeRemaining = if (Character.isHighSurrogate(cbuf[off + remaining - 1])) {
                remaining - 1
            } else {
                remaining
            }
            if (safeRemaining > 0) {
                buffer.append(cbuf, off, safeRemaining)
            }
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        buffer.append(cbuf, off, len)
    }

    override fun write(str: String, off: Int, len: Int) {
        if (off < 0 || len < 0 || off + len > str.length) {
            throw IndexOutOfBoundsException("Invalid offset/length for write")
        }
        if (len == 0) return
        checkCancelled()
        val remaining = maxChars - buffer.length
        if (remaining <= 0) {
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        if (len > remaining) {
            val safeRemaining = if (Character.isHighSurrogate(str[off + remaining - 1])) {
                remaining - 1
            } else {
                remaining
            }
            if (safeRemaining > 0) {
                buffer.append(str, off, off + safeRemaining)
            }
            wasTruncated = true
            throw PdfCharLimitReachedException()
        }
        buffer.append(str, off, off + len)
    }

    override fun flush() = Unit

    override fun close() = Unit

    fun snapshotText(): String {
        if (wasTruncated && buffer.isNotEmpty() && Character.isHighSurrogate(buffer[buffer.length - 1])) {
            return buffer.substring(0, buffer.length - 1)
        }
        return buffer.toString()
    }
}

/**
 * Minimal abstraction over an opened PDF document (`PDDocument` on Android, fake/real in JVM tests).
 */
interface PdfDocumentHandle : Closeable {
    val pageCount: Int
    fun writePageText(pageNumber: Int, writer: BoundedTextWriter, glyphBudget: PageGlyphBudget)
}

/**
 * Result of [PdfSafeExtractor.extractSafeOutcome], explicitly modeling controlled memory abort
 * without catching arbitrary [Throwable] instances.
 */
sealed interface PdfSafeOutcome {
    data class Success(val text: String, val wasTruncated: Boolean) : PdfSafeOutcome
    data class MemoryExhausted(val message: String) : PdfSafeOutcome
}

/**
 * Pure, memory-bounded, temp-file-backed PDF extraction orchestrator.
 *
 * Mitigates `OutOfMemoryError` and temp-file leaks by:
 * 1. Copying at most [PdfExtractionLimits.maxFileSizeBytes] via an 8 KB buffer into a dedicated
 *    per-extraction working directory (`input.pdf` + bounded `scratch/`), avoiding full-file RAM loads.
 * 2. Validating the `%PDF-` magic header within the first 1024 bytes before copying the whole file
 *    or initializing PDFBox.
 * 3. Checking JVM heap headroom before copy, before document open, and before every page.
 * 4. Streaming each page through [BoundedTextWriter] and [PageGlyphBudget] so oversized pages stop
 *    mid-page instead of materializing unbounded strings or glyph lists.
 * 5. Checking cooperative cancellation throughout copy, page iteration, glyph processing, and writes.
 * 6. Always closing the document handle and recursively deleting the per-extraction directory in
 *    `finally` across success, I/O errors, limit rejections, cancellation, and `OutOfMemoryError`.
 */
object PdfSafeExtractor {
    const val WORK_DIR_PREFIX = "qelion_pdf_extract_"
    const val PDF_HEADER_SCAN_WINDOW_BYTES = 1024
    private const val COPY_BUFFER_BYTES = 8 * 1024
    private const val MAX_FILE_SIZE_HEADROOM_SURCHARGE_BYTES = 8L * 1024L * 1024L

    private val PDF_MAGIC = byteArrayOf(0x25, 0x50, 0x44, 0x46, 0x2D) // "%PDF-"

    fun containsPdfHeader(bytes: ByteArray, length: Int): Boolean {
        val scanLen = minOf(length, bytes.size, PDF_HEADER_SCAN_WINDOW_BYTES)
        if (scanLen < PDF_MAGIC.size) return false
        val maxStart = scanLen - PDF_MAGIC.size
        for (start in 0..maxStart) {
            var matched = true
            for (j in PDF_MAGIC.indices) {
                if (bytes[start + j] != PDF_MAGIC[j]) {
                    matched = false
                    break
                }
            }
            if (matched) return true
        }
        return false
    }

    internal fun requiredOpenHeapBytes(fileSizeBytes: Long, minHeapHeadroomBytes: Long): Long {
        if (minHeapHeadroomBytes <= 0L) return 0L
        val surcharge = (fileSizeBytes.coerceAtLeast(0L) / 4L)
            .coerceAtMost(MAX_FILE_SIZE_HEADROOM_SURCHARGE_BYTES)
        return minHeapHeadroomBytes + surcharge
    }

    fun ensureSufficientHeap(
        requiredBytes: Long,
        heapHeadroomProvider: HeapHeadroomProvider
    ) {
        if (requiredBytes <= 0L) return
        val available = heapHeadroomProvider.availableHeapBytes()
        if (available < requiredBytes) {
            throw PdfMemoryLimitExceededException(
                reason = PdfSafetyFailureReason.LOW_HEAP_HEADROOM,
                message = "Insufficient JVM heap headroom for safe PDF extraction ($available < $requiredBytes)"
            )
        }
    }

    /**
     * Copies [inputStream] into [targetFile] enforcing [maxBytes], `%PDF-` header validation within
     * the first 1024 bytes, and cooperative cancellation. Deletes [targetFile] if copying fails.
     */
    fun copyBoundedPdfToTempFile(
        inputStream: InputStream,
        targetFile: File,
        maxBytes: Long,
        checkCancelled: () -> Unit = {}
    ): Long {
        val copyBuf = ByteArray(COPY_BUFFER_BYTES)
        val headerWindow = ByteArray(PDF_HEADER_SCAN_WINDOW_BYTES)
        var headerFilled = 0
        var headerValidated = false
        var totalWritten = 0L
        var completed = false

        try {
            FileOutputStream(targetFile).use { output ->
                while (true) {
                    checkCancelled()
                    val read = inputStream.read(copyBuf)
                    if (read == -1) break
                    if (read == 0) continue

                    totalWritten += read
                    if (totalWritten > maxBytes) {
                        throw FileSizeLimitExceededException(maxBytes)
                    }

                    if (!headerValidated) {
                        val headerCopyLen = minOf(read, PDF_HEADER_SCAN_WINDOW_BYTES - headerFilled)
                        if (headerCopyLen > 0) {
                            System.arraycopy(copyBuf, 0, headerWindow, headerFilled, headerCopyLen)
                            headerFilled += headerCopyLen
                        }
                        if (headerFilled >= PDF_MAGIC.size && containsPdfHeader(headerWindow, headerFilled)) {
                            headerValidated = true
                        } else if (headerFilled >= PDF_HEADER_SCAN_WINDOW_BYTES) {
                            throw InvalidPdfFormatException("Missing %PDF- header within first $PDF_HEADER_SCAN_WINDOW_BYTES bytes")
                        }
                    }

                    checkCancelled()
                    output.write(copyBuf, 0, read)
                }
                output.flush()
            }

            if (totalWritten == 0L || (!headerValidated && !containsPdfHeader(headerWindow, headerFilled))) {
                throw InvalidPdfFormatException("Input is empty or missing a valid %PDF- header")
            }
            completed = true
            return totalWritten
        } finally {
            if (!completed) {
                deleteRecursivelyQuietly(targetFile)
            }
        }
    }

    /**
     * Best-effort cleanup of orphaned `qelion_pdf_extract_*` work directories left behind by a
     * prior process kill. Never touches unrelated files or recent active extraction directories.
     */
    fun cleanupStaleWorkDirs(
        tempRootDir: File,
        maxAgeMs: Long,
        nowMs: Long = System.currentTimeMillis()
    ) {
        val children = tempRootDir.listFiles() ?: return
        for (child in children) {
            if (child.isDirectory && child.name.startsWith(WORK_DIR_PREFIX)) {
                val ageMs = nowMs - child.lastModified()
                if (ageMs >= maxAgeMs) {
                    deleteRecursivelyQuietly(child)
                }
            }
        }
    }

    fun deleteRecursivelyQuietly(target: File) {
        try {
            if (!target.exists()) return
            if (target.isDirectory) {
                val children = target.listFiles()
                if (children != null) {
                    for (child in children) {
                        deleteRecursivelyQuietly(child)
                    }
                }
            }
            target.delete()
        } catch (_: SecurityException) {
            // Best-effort cleanup must never mask the primary extraction failure or cancellation.
        } catch (_: IOException) {
            // Best-effort cleanup.
        } catch (_: OutOfMemoryError) {
            // Avoid secondary OOM during cleanup.
        }
    }

    private fun closeQuietly(handle: PdfDocumentHandle?) {
        if (handle == null) return
        try {
            handle.close()
        } catch (_: IOException) {
            // Ignore close error so primary error/cancellation/OOM is preserved.
        } catch (_: OutOfMemoryError) {
            // Avoid secondary OOM while closing document under memory exhaustion.
        }
    }

    /**
     * Runs PDF extraction inside a dedicated per-call temp directory with strict cleanup guarantees.
     */
    fun extractWithManagedResources(
        inputStream: InputStream,
        tempRootDir: File,
        limits: PdfExtractionLimits = PdfExtractionLimits(),
        heapHeadroomProvider: HeapHeadroomProvider = HeapHeadroomProvider.RUNTIME,
        checkCancelled: () -> Unit = {},
        onBeforeOpen: () -> Unit = {},
        openDocument: (inputFile: File, scratchDir: File, limits: PdfExtractionLimits) -> PdfDocumentHandle
    ): Pair<String, Boolean> {
        checkCancelled()
        try {
            cleanupStaleWorkDirs(tempRootDir, limits.staleTempDirMaxAgeMs)
        } catch (_: SecurityException) {
            // Best-effort stale directory cleanup.
        }

        if (tempRootDir.exists() && !tempRootDir.isDirectory) {
            throw IOException("PDF temporary root path is not a directory")
        }
        if (!tempRootDir.exists() && !tempRootDir.mkdirs() && !tempRootDir.isDirectory) {
            throw IOException("Unable to create PDF temporary root directory")
        }

        val workDir = File(tempRootDir, "$WORK_DIR_PREFIX${UUID.randomUUID()}")
        val scratchDir = File(workDir, "scratch")
        val inputFile = File(workDir, "input.pdf")
        var document: PdfDocumentHandle? = null

        try {
            if (!workDir.mkdirs() || !scratchDir.mkdirs()) {
                throw IOException("Unable to create isolated PDF working directory")
            }

            checkCancelled()
            ensureSufficientHeap(limits.minHeapHeadroomBytes, heapHeadroomProvider)

            val fileSizeBytes = copyBoundedPdfToTempFile(
                inputStream = inputStream,
                targetFile = inputFile,
                maxBytes = limits.maxFileSizeBytes,
                checkCancelled = checkCancelled
            )

            checkCancelled()
            ensureSufficientHeap(
                requiredBytes = requiredOpenHeapBytes(fileSizeBytes, limits.minHeapHeadroomBytes),
                heapHeadroomProvider = heapHeadroomProvider
            )

            onBeforeOpen()
            document = openDocument(inputFile, scratchDir, limits)

            val totalPages = document.pageCount
            if (totalPages > limits.maxPages) {
                throw PdfPageLimitExceededException(totalPages, limits.maxPages)
            }

            val writer = BoundedTextWriter(
                maxChars = limits.maxExtractedChars,
                checkCancelled = checkCancelled
            )
            val glyphBudget = PageGlyphBudget(
                maxGlyphs = limits.maxGlyphsPerPage,
                checkCancelled = checkCancelled
            )

            for (page in 1..totalPages) {
                checkCancelled()
                ensureSufficientHeap(limits.minHeapHeadroomBytes, heapHeadroomProvider)
                glyphBudget.reset()
                try {
                    document.writePageText(page, writer, glyphBudget)
                } catch (_: PdfCharLimitReachedException) {
                    break
                }
            }

            return writer.snapshotText() to writer.wasTruncated
        } finally {
            closeQuietly(document)
            document = null
            deleteRecursivelyQuietly(workDir)
        }
    }

    /**
     * Executes [extractWithManagedResources] and explicitly intercepts ONLY [OutOfMemoryError]
     * (never broad [Throwable]) to abort processing immediately with a pre-allocated error message
     * after releasing document handles and temporary files.
     *
     * All [CancellationException]s, [IOException]s, limit exceptions, and unrelated JVM [Error]s
     * propagate untouched.
     */
    fun extractSafeOutcome(
        inputStream: InputStream,
        tempRootDir: File,
        preAllocatedMemoryErrorMessage: String,
        limits: PdfExtractionLimits = PdfExtractionLimits(),
        heapHeadroomProvider: HeapHeadroomProvider = HeapHeadroomProvider.RUNTIME,
        checkCancelled: () -> Unit = {},
        onBeforeOpen: () -> Unit = {},
        openDocument: (inputFile: File, scratchDir: File, limits: PdfExtractionLimits) -> PdfDocumentHandle
    ): PdfSafeOutcome {
        return try {
            val (text, truncated) = extractWithManagedResources(
                inputStream = inputStream,
                tempRootDir = tempRootDir,
                limits = limits,
                heapHeadroomProvider = heapHeadroomProvider,
                checkCancelled = checkCancelled,
                onBeforeOpen = onBeforeOpen,
                openDocument = openDocument
            )
            PdfSafeOutcome.Success(text = text, wasTruncated = truncated)
        } catch (e: CancellationException) {
            throw e
        } catch (_: OutOfMemoryError) {
            // Abort immediately without continuing in a memory-compromised state.
            // Document handle and temp files were already released in extractWithManagedResources's finally block.
            PdfSafeOutcome.MemoryExhausted(preAllocatedMemoryErrorMessage)
        }
    }
}
