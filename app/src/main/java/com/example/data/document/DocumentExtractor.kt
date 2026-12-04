package com.example.data.document

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import android.util.Log
import com.example.R
import com.example.domain.model.AttachedDocument
import com.example.domain.model.DocumentFormat
import com.tom_roush.pdfbox.android.PDFBoxResourceLoader
import com.tom_roush.pdfbox.pdmodel.PDDocument
import com.tom_roush.pdfbox.pdmodel.encryption.InvalidPasswordException
import com.tom_roush.pdfbox.text.PDFTextStripper
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.xmlpull.v1.XmlPullParser
import org.xmlpull.v1.XmlPullParserFactory
import java.io.ByteArrayInputStream
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.zip.ZipInputStream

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

class AndroidDocumentExtractor(
    private val context: Context
) : DocumentExtractor {

    companion object {
        private const val TAG = "DocumentExtractor"
        const val MAX_FILE_SIZE_BYTES = 20L * 1024L * 1024L
        private const val MAX_EXTRACTED_CHARS = 120_000

        @Volatile
        private var pdfBoxInitialized = false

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

        try {
            val rawText = resolver.openInputStream(uri)?.use { rawStream ->
                BoundedInputStream(rawStream, MAX_FILE_SIZE_BYTES).use { boundedStream ->
                    when (format) {
                        DocumentFormat.TXT, DocumentFormat.MARKDOWN -> extractPlainText(boundedStream)
                        DocumentFormat.PDF -> extractPdfText(boundedStream)
                        DocumentFormat.DOCX -> DocxZipExtractor.extractText(boundedStream)
                    }
                }
            } ?: return@withContext DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_read, fileName, "Flux indisponibil")
            )

            val normalized = rawText
                .replace("\r\n", "\n")
                .replace(Regex("\n{3,}"), "\n\n")
                .trim()

            if (normalized.isBlank()) {
                return@withContext DocumentExtractionResult.Error(
                    context.getString(R.string.error_doc_empty, fileName)
                )
            }

            val wasTruncated = normalized.length > MAX_EXTRACTED_CHARS
            val finalContent = if (wasTruncated) {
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
                    charCount = normalized.length,
                    wasTruncated = wasTruncated
                )
            )
        } catch (e: FileSizeLimitExceededException) {
            Log.w(TAG, "Stream exceeded 20 MB limit: $fileName", e)
            DocumentExtractionResult.Error(
                context.getString(R.string.error_doc_too_large, fileName)
            )
        } catch (e: InvalidPasswordException) {
            Log.w(TAG, "Encrypted PDF rejected: $fileName", e)
            DocumentExtractionResult.Error(
                context.getString(
                    R.string.error_doc_read,
                    fileName,
                    "Documentul PDF este protejat cu parolă."
                )
            )
        } catch (e: Exception) {
            Log.e(TAG, "Failed to extract document: $fileName", e)
            DocumentExtractionResult.Error(
                context.getString(
                    R.string.error_doc_read,
                    fileName,
                    e.localizedMessage ?: "Eroare necunoscută"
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

    private fun extractPlainText(inputStream: InputStream): String {
        val text = inputStream.bufferedReader(StandardCharsets.UTF_8).use { it.readText() }
        return text.removePrefix("\uFEFF")
    }

    private fun extractPdfText(inputStream: InputStream): String {
        if (!pdfBoxInitialized) {
            PDFBoxResourceLoader.init(context.applicationContext)
            pdfBoxInitialized = true
        }
        return PDDocument.load(inputStream).use { document ->
            val stripper = PDFTextStripper().apply {
                sortByPosition = true
            }
            stripper.getText(document)
        }
    }

    private fun defaultMimeFor(format: DocumentFormat): String = when (format) {
        DocumentFormat.PDF -> "application/pdf"
        DocumentFormat.TXT -> "text/plain"
        DocumentFormat.MARKDOWN -> "text/markdown"
        DocumentFormat.DOCX -> "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    }
}

object DocxZipExtractor {
    private val headerRegex = Regex("^word/header.*\\.xml$", RegexOption.IGNORE_CASE)
    private val footerRegex = Regex("^word/footer.*\\.xml$", RegexOption.IGNORE_CASE)

    /**
     * Extracts text from a DOCX ZIP archive, guaranteeing logical order:
     * headers -> word/document.xml -> footers regardless of ZIP entry storage order.
     */
    fun extractText(inputStream: InputStream): String {
        val headers = mutableListOf<Pair<String, String>>()
        var documentBody: String? = null
        val footers = mutableListOf<Pair<String, String>>()

        ZipInputStream(inputStream).use { zip ->
            var entry = zip.nextEntry
            while (entry != null) {
                val name = entry.name
                if (!entry.isDirectory) {
                    when {
                        headerRegex.matches(name) -> {
                            val parsed = DocxXmlParser.extractTextFromXml(zip.readBytes())
                            if (parsed.isNotBlank()) headers.add(name to parsed)
                        }
                        name.equals("word/document.xml", ignoreCase = true) -> {
                            val parsed = DocxXmlParser.extractTextFromXml(zip.readBytes())
                            if (parsed.isNotBlank()) documentBody = parsed
                        }
                        footerRegex.matches(name) -> {
                            val parsed = DocxXmlParser.extractTextFromXml(zip.readBytes())
                            if (parsed.isNotBlank()) footers.add(name to parsed)
                        }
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
        return orderedParts.joinToString("\n\n")
    }
}

object DocxXmlParser {
    fun extractTextFromXml(xmlBytes: ByteArray): String {
        val factory = XmlPullParserFactory.newInstance().apply {
            isNamespaceAware = false
        }
        val parser = factory.newPullParser().apply {
            setInput(ByteArrayInputStream(xmlBytes), "UTF-8")
        }

        val sb = StringBuilder()
        var insideTextTag = false
        var eventType = parser.eventType
        while (eventType != XmlPullParser.END_DOCUMENT) {
            val tagName = parser.name?.substringAfter(':')
            when (eventType) {
                XmlPullParser.START_TAG -> {
                    when (tagName) {
                        "t" -> insideTextTag = true
                        "tab" -> sb.append('\t')
                        "br", "cr" -> sb.append('\n')
                    }
                }
                XmlPullParser.TEXT -> {
                    if (insideTextTag) {
                        sb.append(parser.text.orEmpty())
                    }
                }
                XmlPullParser.END_TAG -> {
                    when (tagName) {
                        "t" -> insideTextTag = false
                        "p" -> {
                            if (sb.isNotEmpty() && sb.last() != '\n') {
                                sb.append('\n')
                            }
                        }
                        "tc" -> {
                            if (sb.isNotEmpty() && sb.last() != '\n' && sb.last() != '\t') {
                                sb.append(" | ")
                            }
                        }
                    }
                }
            }
            eventType = parser.next()
        }
        return sb.toString().trim()
    }
}
