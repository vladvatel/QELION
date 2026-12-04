package com.example

import com.example.data.ai.StreamFallbackExecutor
import com.example.data.ai.StreamTimeoutHelper
import com.example.data.document.AndroidDocumentExtractor
import com.example.data.document.BoundedInputStream
import com.example.data.document.DocxZipExtractor
import com.example.data.document.FileSizeLimitExceededException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class StreamingAndDocumentTest {

    @Test
    fun `stream succeeds when total duration exceeds first-chunk timeout but chunks arrive within inactivity window`() = runTest {
        val emitted = mutableListOf<String>()
        val result = StreamFallbackExecutor.execute(
            primaryFirstChunkTimeoutMs = 150L,
            fallbackFirstChunkTimeoutMs = 200L,
            chunkInactivityTimeoutMs = 120L,
            isTransientFailure = { false },
            primaryStream = {
                flow {
                    delay(50L)
                    emit("Unu ")
                    delay(60L)
                    emit("Doi ")
                    delay(60L)
                    emit("Trei")
                }
            },
            fallbackStream = {
                flow { emit("Fallback nefolosit") }
            },
            onDelta = { emitted.add(it) }
        )

        assertEquals("Unu Doi Trei", result)
        assertEquals(listOf("Unu ", "Unu Doi ", "Unu Doi Trei"), emitted)
    }

    @Test
    fun `stream falls back when primary times out before emitting any text`() = runTest {
        var fallbackUsed = false
        val result = StreamFallbackExecutor.execute(
            primaryFirstChunkTimeoutMs = 80L,
            fallbackFirstChunkTimeoutMs = 200L,
            chunkInactivityTimeoutMs = 80L,
            isTransientFailure = { false },
            primaryStream = {
                flow {
                    delay(300L)
                    emit("Prea târziu")
                }
            },
            fallbackStream = {
                flow { emit("Răspuns fallback") }
            },
            onDelta = {},
            onFallbackSelected = { fallbackUsed = true }
        )

        assertTrue(fallbackUsed)
        assertEquals("Răspuns fallback", result)
    }

    @Test
    fun `stream does NOT fall back when text was already emitted before inactivity timeout`() = runTest {
        var fallbackUsed = false
        val deltas = mutableListOf<String>()
        var threwTimeout = false

        try {
            StreamFallbackExecutor.execute(
                primaryFirstChunkTimeoutMs = 150L,
                fallbackFirstChunkTimeoutMs = 200L,
                chunkInactivityTimeoutMs = 80L,
                isTransientFailure = { false },
                primaryStream = {
                    flow {
                        emit("Început valid ")
                        delay(250L)
                        emit("Nu ar trebui să ajungă")
                    }
                },
                fallbackStream = {
                    flow { emit("Fallback interzis") }
                },
                onDelta = { deltas.add(it) },
                onFallbackSelected = { fallbackUsed = true }
            )
        } catch (_: TimeoutCancellationException) {
            threwTimeout = true
        }

        assertTrue(threwTimeout)
        assertFalse(fallbackUsed)
        assertEquals(listOf("Început valid "), deltas)
    }

    @Test
    fun `collectWithInactivityTimeout propagates upstream exceptions cleanly`() = runTest {
        var caught = false
        try {
            StreamTimeoutHelper.collectWithInactivityTimeout(
                source = flow<String> {
                    emit("chunk")
                    throw IllegalStateException("Eroare flux")
                },
                firstItemTimeoutMs = 100L,
                chunkInactivityTimeoutMs = 100L
            ) {}
        } catch (e: IllegalStateException) {
            caught = e.message == "Eroare flux"
        }
        assertTrue(caught)
    }

    @Test
    fun `bounded input stream enforces 20 MB cap even when metadata size is unknown`() {
        val exactLimitBytes = ByteArray(1024)
        BoundedInputStream(ByteArrayInputStream(exactLimitBytes), 1024L).use { stream ->
            assertEquals(1024, stream.readBytes().size)
        }

        val overLimitBytes = ByteArray(1025)
        var exceeded = false
        try {
            BoundedInputStream(ByteArrayInputStream(overLimitBytes), 1024L).use { stream ->
                stream.readBytes()
            }
        } catch (_: FileSizeLimitExceededException) {
            exceeded = true
        }
        assertTrue(exceeded)
        assertEquals(20L * 1024L * 1024L, AndroidDocumentExtractor.MAX_FILE_SIZE_BYTES)
    }

    @Test
    fun `docx zip extractor orders header before document xml before footer`() {
        val baos = ByteArrayOutputStream()
        ZipOutputStream(baos).use { zip ->
            // Write intentionally in reverse order: footer -> document -> header
            zip.putNextEntry(ZipEntry("word/footer1.xml"))
            zip.write(docxXml("Subsol pagină").toByteArray())
            zip.closeEntry()

            zip.putNextEntry(ZipEntry("word/document.xml"))
            zip.write(docxXml("Conținut principal").toByteArray())
            zip.closeEntry()

            zip.putNextEntry(ZipEntry("word/header1.xml"))
            zip.write(docxXml("Antet document").toByteArray())
            zip.closeEntry()
        }

        val extracted = DocxZipExtractor.extractText(ByteArrayInputStream(baos.toByteArray()))
        val headerIdx = extracted.indexOf("Antet document")
        val bodyIdx = extracted.indexOf("Conținut principal")
        val footerIdx = extracted.indexOf("Subsol pagină")

        assertTrue(headerIdx >= 0 && bodyIdx > headerIdx && footerIdx > bodyIdx)
    }

    private fun docxXml(text: String): String = """
        <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
        <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
          <w:body>
            <w:p><w:r><w:t>$text</w:t></w:r></w:p>
          </w:body>
        </w:document>
    """.trimIndent()
}
