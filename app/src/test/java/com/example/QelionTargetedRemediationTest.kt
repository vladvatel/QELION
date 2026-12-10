package com.example

import android.app.Application
import android.net.Uri
import com.example.core.logging.LogRedactor
import com.example.core.text.safeSetLength
import com.example.core.text.safeTruncate
import com.example.data.ai.AiProvider
import com.example.data.ai.AiStreamEvent
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.document.BoundedInputStream
import com.example.data.document.BoundedTextWriter
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractionTimeoutException
import com.example.data.document.DocumentExtractor
import com.example.data.document.DocxXmlParser
import com.example.data.document.DocxZipExtractor
import com.example.data.document.PageGlyphBudget
import com.example.data.document.PdfDocumentHandle
import com.example.data.document.PdfExtractionLimits
import com.example.data.document.PdfSafeExtractor
import com.example.data.document.PlainTextBoundedReader
import com.example.data.local.AppPreferences
import com.example.data.local.QelionDatabase
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.memory.PromptSecurityFormatter
import com.example.data.repository.AtomicFilePendingReconciliationStore
import com.example.data.repository.CloudMigrationSafety
import com.example.data.repository.CloudOperationReconciler
import com.example.data.repository.CloudReconciliationScope
import com.example.data.repository.CloudSyncCapable
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.ConversationRepository
import com.example.data.repository.DurableReadResult
import com.example.data.repository.FirestoreAsyncWriteError
import com.example.data.repository.PaginatedCloudMigrationRunner
import com.example.data.repository.PendingReconciliationJournal
import com.example.data.repository.ReconciliationOutcome
import com.example.data.repository.deterministicMemoryFactId
import com.example.data.repository.normalizeMemoryFactKey
import com.example.domain.model.AttachedDocument
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.DocumentFormat
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole
import com.example.ui.chat.AUTO_SUMMARIZE_STEP_MESSAGES
import com.example.ui.chat.ChatViewModel
import com.example.ui.chat.canAddOrUpdateMemoryFact
import com.example.ui.chat.shouldAutoSummarizeConversation
import com.example.ui.components.CloudSyncStatus
import com.example.ui.components.parseMarkdownLinkAt
import com.google.firebase.auth.FirebaseUser
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.xml.sax.SAXException
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

@OptIn(ExperimentalCoroutinesApi::class)
class QelionTargetedRemediationTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private val testDispatcher = StandardTestDispatcher()

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
    }

    @After
    fun tearDown() {
        Dispatchers.resetMain()
    }

    // -------------------------------------------------------------------------
    // Fix 1: deleteAllCloudData & deleteConversation reset isSending/isGenerating
    //        even when cancelActiveGeneration() invalidates the operation token.
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 1 deleteAllCloudData resets sending and generating even while delete is pending or fails`() = runTest(testDispatcher) {
        val conv = Conversation("conv-1", "Activă", 10L, 20L)
        val deleteGate = CompletableDeferred<Result<Unit>>()
        val repo = FakeCloudRepository(
            initialConversations = listOf(conv),
            deleteAllDeferred = deleteGate
        )
        val ai = HangingStreamAiProvider()
        val vm = createViewModel(repo, ai)
        advanceUntilIdle()

        vm.selectConversation("conv-1")
        vm.updateInputText("Generează un răspuns lung")
        vm.sendMessage()
        runCurrent()
        assertTrue(vm.uiState.value.isGenerating)

        vm.deleteAllCloudData {}
        runCurrent()

        // Immediately after cancellation inside deleteAllCloudData, flags must NOT be stuck true
        assertFalse(vm.uiState.value.isSending)
        assertFalse(vm.uiState.value.isGenerating)
        assertEquals("", vm.uiState.value.streamingText)
        assertTrue(vm.uiState.value.isDeletingCloudData)

        // Complete deleteAll with failure: flags stay false and isDeletingCloudData recovers
        deleteGate.complete(Result.failure(IOException("offline during deleteAll")))
        advanceUntilIdle()

        assertFalse(vm.uiState.value.isSending)
        assertFalse(vm.uiState.value.isGenerating)
        assertFalse(vm.uiState.value.isDeletingCloudData)
        assertEquals(CloudSyncStatus.ERROR, vm.uiState.value.syncStatus)
        assertNotNull(vm.uiState.value.syncError)
    }

    @Test
    fun `Fix 1 deleteConversation on active chat resets sending and generating even on delete failure`() = runTest(testDispatcher) {
        val conv = Conversation("conv-1", "Activă", 10L, 20L)
        val repo = FakeCloudRepository(
            initialConversations = listOf(conv),
            failDeleteConversation = true
        )
        val ai = HangingStreamAiProvider()
        val vm = createViewModel(repo, ai)
        advanceUntilIdle()

        vm.selectConversation("conv-1")
        vm.updateInputText("Întrebare în curs")
        vm.sendMessage()
        runCurrent()
        assertTrue(vm.uiState.value.isGenerating)

        vm.deleteConversation("conv-1")
        advanceUntilIdle()

        assertFalse(vm.uiState.value.isSending)
        assertFalse(vm.uiState.value.isGenerating)
        assertEquals("", vm.uiState.value.streamingText)
        assertNotNull(vm.uiState.value.syncError)
    }

    // -------------------------------------------------------------------------
    // Fix 2: Case-insensitive deterministic memory fact keys & capacity guard
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 2 deterministic memoryFact IDs deduplicate case variants cleanly`() {
        val k1 = normalizeMemoryFactKey("  Limbă Preferată ")
        val k2 = normalizeMemoryFactKey("limbă preferată")
        val k3 = normalizeMemoryFactKey("Oraș natal")

        val id1 = deterministicMemoryFactId(k1)
        val id2 = deterministicMemoryFactId(k2)
        val id3 = deterministicMemoryFactId(k3)

        assertEquals(id1, id2)
        assertNotEquals(id1, id3)
        assertTrue(id1.startsWith("kf_"))
        assertEquals(67, id1.length)
        assertTrue(Regex("^[a-zA-Z0-9_\\-]{1,128}$").matches(id1))

        val existing = (1..PromptSecurityFormatter.MAX_MEMORY_FACTS).map { idx ->
            MemoryFact("id-$idx", "Key$idx", "Val$idx", null, idx.toLong())
        }
        assertTrue(canAddOrUpdateMemoryFact(existing, "  key1  "))
        assertFalse(canAddOrUpdateMemoryFact(existing, "BrandNewKey"))
    }

    // -------------------------------------------------------------------------
    // Fix 3: summarizeWithCascade continues on TimeoutCancellationException
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 3 summarizeWithCascade cascades to fallback model on TimeoutCancellationException but propagates external cancel`() = runTest {
        val attempted = mutableListOf<String>()
        val result = FirebaseGeminiAiProvider.summarizeWithCascade(
            modelIds = listOf("model-slow", "model-fallback"),
            timeoutMs = 100L,
            generateForModel = { modelId ->
                attempted.add(modelId)
                if (modelId == "model-slow") {
                    delay(5_000L)
                    "too late"
                } else {
                    "Rezumat valid din fallback"
                }
            }
        )
        assertEquals(listOf("model-slow", "model-fallback"), attempted)
        assertEquals("Rezumat valid din fallback", result)

        // External coroutine cancellation must stop immediately without cascading
        val cancelledAttempts = mutableListOf<String>()
        var propagatedCancel = false
        val job = launch {
            try {
                FirebaseGeminiAiProvider.summarizeWithCascade(
                    modelIds = listOf("model-1", "model-2"),
                    timeoutMs = 10_000L,
                    generateForModel = { modelId ->
                        cancelledAttempts.add(modelId)
                        delay(5_000L)
                        "never"
                    }
                )
            } catch (_: CancellationException) {
                propagatedCancel = true
            }
        }
        runCurrent()
        job.cancel()
        advanceUntilIdle()
        assertTrue(propagatedCancel)
        assertEquals(listOf("model-1"), cancelledAttempts)
    }

    // -------------------------------------------------------------------------
    // Fix 4: Journal corruption quarantine + forward-compatible line skipping
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 4 corrupt journal is quarantined preserving bytes and unknown future lines are skipped`() {
        val dir = File(tempFolder.root, "fix4_quarantine")
        val store = AtomicFilePendingReconciliationStore(dir)
        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.DeleteConversation("conv-2")
        store.saveScopes("uid-alice", listOf(s1))
        store.saveScopes("uid-alice", listOf(s1, s2))

        val corruptPrimary = "CORRUPT_PRIMARY".toByteArray(StandardCharsets.UTF_8)
        val corruptBackup = "CORRUPT_BACKUP".toByteArray(StandardCharsets.UTF_8)
        store.fileForUid("uid-alice").writeBytes(corruptPrimary)
        store.backupFileForUid("uid-alice").writeBytes(corruptBackup)

        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, store)
        journal.restoreForSession("uid-alice")

        assertFalse(journal.isJournalUnreadable("uid-alice"))
        assertFalse(tracker.hasJournalPersistenceError)
        assertFalse(store.fileForUid("uid-alice").exists())
        assertFalse(store.backupFileForUid("uid-alice").exists())

        val quarantined = dir.listFiles().orEmpty().filter { ".corrupt." in it.name }
        assertEquals(2, quarantined.size)
        assertTrue(quarantined.any { it.readBytes().contentEquals(corruptPrimary) })
        assertTrue(quarantined.any { it.readBytes().contentEquals(corruptBackup) })

        // Subsequent writes succeed normally after quarantine
        val tok = journal.beginPreventiveWrite("uid-alice", s1)
        assertTrue(tok.id > 0L)
        assertEquals(DurableReadResult.Valid(listOf(s1)), store.readScopesDetailed("uid-alice"))

        // Forward-compatible unknown line is skipped when header is valid
        store.fileForUid("uid-bob").writeBytes(
            "${AtomicFilePendingReconciliationStore.HEADER_V1}\n${s2.serialize()}\nv99|new_scope|abc\n"
                .toByteArray(StandardCharsets.UTF_8)
        )
        assertEquals(DurableReadResult.Valid(listOf(s2)), store.readScopesDetailed("uid-bob"))
    }

    // -------------------------------------------------------------------------
    // Fix 5: Reconciliation ordering & timestamp monotonicity
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 5 older scopes never supersede newer mutations on same resource`() {
        val h1 = "hash_1"
        val h2 = "hash_2"
        val renameOlder = CloudReconciliationScope.RenameConversation("conv-1", h1, 100L)
        val renameNewer = CloudReconciliationScope.RenameConversation("conv-1", h2, 200L)
        assertFalse(renameOlder.supersedes(renameNewer))
        assertTrue(renameNewer.supersedes(renameOlder))

        val factOlder = CloudReconciliationScope.SaveMemoryFact("fact-1", "k", h1, 100L)
        val factNewer = CloudReconciliationScope.SaveMemoryFact("fact-1", "k", h2, 200L)
        assertFalse(factOlder.supersedes(factNewer))
        assertTrue(factNewer.supersedes(factOlder))

        val msgOlder = CloudReconciliationScope.SaveMessage("conv-1", "msg-1", 100L)
        val msgNewer = CloudReconciliationScope.SaveMessage("conv-1", "msg-1", 200L)
        assertFalse(msgOlder.supersedes(msgNewer))
        assertTrue(msgNewer.supersedes(msgOlder))

        // Tracker preserves newer requirement when an older requirement on the same resource reconciles
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-1")
        val olderToken = tracker.beginWrite(CloudReconciliationScope.RenameConversation("conv-1", h1, 100L))
        assertTrue(tracker.onWriteCancelled(olderToken))
        val newerToken = tracker.beginWrite(CloudReconciliationScope.RenameConversation("conv-1", h2, 200L))
        assertTrue(tracker.onWriteCancelled(newerToken))

        val reqs = tracker.pendingReconciliationRequirements
        assertEquals(2, reqs.size)
        val reqOlder = reqs[0]
        val reqNewer = reqs[1]

        assertTrue(tracker.markReconciled(reqOlder.id, "uid-1"))
        tracker.markOlderSupersededByRequirement(reqOlder)
        assertEquals(listOf(reqNewer.id), tracker.pendingReconciliationRequirements.map { it.id })
        assertTrue(tracker.hasPendingReconciliations.value)
    }

    // -------------------------------------------------------------------------
    // Fix 6: Local->Cloud migration eligibility & verification guards
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 6 migration checks eligibility strictly and refuses local cleanup on integrity or content mismatch`() = runTest {
        assertFalse(CloudMigrationSafety.checkConversationEligibility("T".repeat(201), null).eligible)
        assertFalse(CloudMigrationSafety.checkConversationEligibility("Valid", "S".repeat(20_001)).eligible)
        assertFalse(CloudMigrationSafety.checkMessageEligibility("UNKNOWN", "hi", null, null).eligible)
        assertFalse(CloudMigrationSafety.checkMessageEligibility("USER", "A".repeat(250_001), null, null).eligible)
        assertFalse(CloudMigrationSafety.checkMessageEligibility("USER", "hi", "f".repeat(301), null).eligible)
        assertFalse(CloudMigrationSafety.checkMemoryFactEligibility("", "val").eligible)
        assertFalse(CloudMigrationSafety.checkMemoryFactEligibility("key", "V".repeat(4_001)).eligible)
        assertTrue(CloudMigrationSafety.checkMemoryFactEligibility("Stil", "Concis").eligible)

        suspend fun runReconcile(
            integrityOk: Boolean = true,
            contentMatches: Boolean = true,
            noLocalMutations: Boolean = true
        ): Pair<ReconciliationOutcome, Boolean> {
            var roomCleared = false
            val outcome = CloudOperationReconciler.reconcileLocalToCloudMigration(
                profileExistsOnServer = { true },
                loadLocalConversations = { listOf("conv-1") },
                loadLocalMessages = { emptyList() },
                loadLocalFacts = { emptyList() },
                conversationIdOf = { it },
                messageIdOf = { it: String -> it },
                factIdOf = { it: String -> it },
                fetchServerConversationIds = { setOf("conv-1") },
                fetchServerMessageIds = { emptySet() },
                fetchServerFactIds = { emptySet() },
                validateLocalIntegrity = { integrityOk },
                verifyServerContentMatches = { contentMatches },
                verifyNoLocalMutationsSinceSnapshot = { noLocalMutations },
                clearLocalStorage = { roomCleared = true },
                isSessionActive = { true }
            )
            return outcome to roomCleared
        }

        val (outIntegrity, cleared1) = runReconcile(integrityOk = false)
        assertTrue(outIntegrity is ReconciliationOutcome.StillPending)
        assertEquals("local_records_require_preservation", (outIntegrity as ReconciliationOutcome.StillPending).reason)
        assertFalse(cleared1)

        val (outContent, cleared2) = runReconcile(contentMatches = false)
        assertTrue(outContent is ReconciliationOutcome.StillPending)
        assertEquals("server_content_mismatch", (outContent as ReconciliationOutcome.StillPending).reason)
        assertFalse(cleared2)

        val (outMutated, cleared3) = runReconcile(noLocalMutations = false)
        assertTrue(outMutated is ReconciliationOutcome.StillPending)
        assertEquals("local_storage_mutated_during_migration", (outMutated as ReconciliationOutcome.StillPending).reason)
        assertFalse(cleared3)

        val (outSuccess, cleared4) = runReconcile()
        assertEquals(ReconciliationOutcome.Reconciled, outSuccess)
        assertTrue(cleared4)
    }

    // -------------------------------------------------------------------------
    // Fix 7: Cooperative timeout / cancellation inside document parsers
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 7 document parsers honor cooperative cancellation and PdfSafeExtractor cleans temp dir on timeout`() {
        // BoundedInputStream
        var cancelledCount = 0
        val bis = BoundedInputStream(
            delegate = ByteArrayInputStream("hello".toByteArray(StandardCharsets.UTF_8)),
            maxBytes = 1024L,
            checkCancelled = {
                cancelledCount++
                throw DocumentExtractionTimeoutException()
            }
        )
        var boundedTimedOut = false
        try {
            bis.read()
        } catch (_: DocumentExtractionTimeoutException) {
            boundedTimedOut = true
        }
        assertTrue(boundedTimedOut)
        assertEquals(1, cancelledCount)

        // PlainTextBoundedReader
        var plainTimedOut = false
        try {
            PlainTextBoundedReader.readBoundedWithEncoding(
                inputStream = ByteArrayInputStream("abc".toByteArray(StandardCharsets.UTF_8)),
                checkCancelled = { throw DocumentExtractionTimeoutException() }
            )
        } catch (_: DocumentExtractionTimeoutException) {
            plainTimedOut = true
        }
        assertTrue(plainTimedOut)

        // DocxXmlParser
        var xmlTimedOut = false
        try {
            DocxXmlParser.extractTextFromXmlStream(
                inputStream = ByteArrayInputStream(docxXml("Salve").toByteArray(StandardCharsets.UTF_8)),
                checkCancelled = { throw DocumentExtractionTimeoutException() }
            )
        } catch (_: DocumentExtractionTimeoutException) {
            xmlTimedOut = true
        }
        assertTrue(xmlTimedOut)

        // PdfSafeExtractor cleans working directory when DocumentExtractionTimeoutException hits mid-page
        val tempRoot = File(tempFolder.root, "fix7_pdf_tmp").apply { mkdirs() }
        val fakePdf = "%PDF-1.4\n1 0 obj\n<<>>\nendobj\ntrailer\n<<>>\n%%EOF".toByteArray(StandardCharsets.US_ASCII)
        var closed = false
        var calls = 0
        var pdfTimedOut = false
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(fakePdf),
                tempRootDir = tempRoot,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                checkCancelled = {
                    calls++
                    if (calls >= 8) throw DocumentExtractionTimeoutException()
                },
                openDocument = { _, _, _ ->
                    object : PdfDocumentHandle {
                        override val pageCount: Int = 5
                        override fun writePageText(pageNumber: Int, writer: BoundedTextWriter, glyphBudget: PageGlyphBudget) {
                            writer.write("Pagina $pageNumber\n")
                            calls = 10
                        }
                        override fun close() { closed = true }
                    }
                }
            )
        } catch (_: DocumentExtractionTimeoutException) {
            pdfTimedOut = true
        }
        assertTrue(pdfTimedOut)
        assertTrue(closed)
        assertEquals(0, tempRoot.listFiles().orEmpty().size)
    }

    // -------------------------------------------------------------------------
    // Fix 8: Fail-closed DOCTYPE / ENTITY rejection (incl. UTF-16 & comments)
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 8 docx xml parser blocks DOCTYPE and ENTITY across UTF-8 and UTF-16 without false positives in comments`() {
        val utf16LeDtd = (
            "<?xml version=\"1.0\" encoding=\"UTF-16LE\"?>" +
                "<!DOCTYPE root [<!ENTITY e \"x\">]>" +
                "<w:document xmlns:w=\"http://schemas.openxmlformats.org/wordprocessingml/2006/main\">" +
                "<w:body><w:p><w:r><w:t>&e;</w:t></w:r></w:p></w:body></w:document>"
            ).toByteArray(StandardCharsets.UTF_16LE)

        var utf16LeBlocked = false
        try {
            DocxXmlParser.extractTextFromXmlStream(ByteArrayInputStream(utf16LeDtd))
        } catch (_: SAXException) {
            utf16LeBlocked = true
        }
        assertTrue("UTF-16LE DOCTYPE must be rejected fail-closed", utf16LeBlocked)

        val utf16BeEntity = (
            "<?xml version=\"1.0\" encoding=\"UTF-16BE\"?>" +
                "<!ENTITY bad \"boom\">" +
                "<w:document xmlns:w=\"http://schemas.openxmlformats.org/wordprocessingml/2006/main\">" +
                "<w:body><w:p><w:r><w:t>ok</w:t></w:r></w:p></w:body></w:document>"
            ).toByteArray(StandardCharsets.UTF_16BE)

        var utf16BeBlocked = false
        try {
            DocxXmlParser.extractTextFromXmlStream(ByteArrayInputStream(utf16BeEntity))
        } catch (_: SAXException) {
            utf16BeBlocked = true
        }
        assertTrue("UTF-16BE ENTITY must be rejected fail-closed", utf16BeBlocked)

        // Comments or CDATA mentioning <!DOCTYPE must NOT be false-rejected
        val benignWithComment = """
            <?xml version="1.0" encoding="UTF-8"?>
            <!-- Documentație: nu folosiți <!DOCTYPE> în XML -->
            <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
              <w:body><w:p><w:r><w:t><![CDATA[Exemplu <!DOCTYPE> sigur]]></w:t></w:r></w:p></w:body>
            </w:document>
        """.trimIndent().toByteArray(StandardCharsets.UTF_8)
        val extracted = DocxXmlParser.extractTextFromXml(benignWithComment)
        assertTrue(extracted.contains("Exemplu <!DOCTYPE> sigur"))
    }

    // -------------------------------------------------------------------------
    // Fix 9: Byte-size and 100-op chunking for Firestore migration batches
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 9 chunkByCountAndBytes splits by MAX_BATCH_OPS and byte budget during migration`() = runTest {
        // 250 small items split into 100 + 100 + 50
        val countSplit = CloudMigrationSafety.chunkByCountAndBytes((1..250).toList()) { 64 }
        assertEquals(listOf(100, 100, 50), countSplit.map { it.size })

        // Large messages split by MAX_BATCH_ESTIMATED_BYTES even below 100 ops
        val byteSplit = CloudMigrationSafety.chunkByCountAndBytes(listOf("A", "B", "C", "D", "E")) {
            900 * 1024 // 900 KiB each => max 2 per 2 MiB batch
        }
        assertEquals(listOf(2, 2, 1), byteSplit.map { it.size })

        // Verify PaginatedCloudMigrationRunner forwards custom batch chunking
        val writtenMessageBatchSizes = mutableListOf<Int>()
        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = listOf("conv-1"),
            facts = emptyList<String>(),
            targetConversationIdOf = { it },
            targetMessageIdOf = { it: String -> it },
            targetFactIdOf = { it: String -> it },
            fetchExistingConversationIds = { setOf("conv-1") },
            fetchExistingMessageIds = { emptySet() },
            fetchExistingFactIds = { emptySet() },
            loadLocalMessages = { (1..10).map { idx -> "m-$idx" } },
            writeConversationBatch = {},
            writeMessageBatch = { _, batch -> writtenMessageBatchSizes.add(batch.size) },
            writeFactBatch = {},
            clearLocalStorage = {},
            chunkMessages = { list ->
                CloudMigrationSafety.chunkByCountAndBytes(list, maxOps = 4, maxBytes = 10_000) { 128 }
            }
        )
        assertEquals(listOf(4, 4, 2), writtenMessageBatchSizes)
    }

    // -------------------------------------------------------------------------
    // Fix 10: selectConversation clears previous messages immediately
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 10 selectConversation clears stale messages before delayed stream emits new chat`() = runTest(testDispatcher) {
        val conv1 = Conversation("conv-1", "Prima", 10L, 10L)
        val conv2 = Conversation("conv-2", "A doua", 20L, 20L)
        val repo = FakeCloudRepository(
            initialConversations = listOf(conv1, conv2),
            initialMessages = listOf(
                ChatMessage("m1", "conv-1", MessageRole.USER, "Mesaj din conv 1", createdAt = 100L)
            )
        )
        val vm = createViewModel(repo, IdleAiProvider())
        advanceUntilIdle()

        vm.selectConversation("conv-1")
        advanceUntilIdle()
        assertEquals(1, vm.uiState.value.messages.size)

        vm.selectConversation("conv-2")
        // Even immediately on switching, old conv-1 messages are cleared
        assertEquals(emptyList<ChatMessage>(), vm.uiState.value.messages)
    }

    // -------------------------------------------------------------------------
    // Fix 11 (a-d): DOCX table spacing, pPr tab skip, mc:Fallback skip, encoding
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 11 docx parser handles multi-paragraph table cells, pPr tabs, mc Fallback, and ISO-8859-2 XML`() {
        val complexDocxXml = """
            <?xml version="1.0" encoding="ISO-8859-2"?>
            <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"
                        xmlns:mc="http://schemas.openxmlformats.org/markup-compatibility/2006">
              <w:body>
                <w:p>
                  <w:pPr><w:tabs><w:tab w:val="left" w:pos="720"/></w:tabs></w:pPr>
                  <w:r><w:t>Bună</w:t><w:tab/><w:t>ţară</w:t></w:r>
                </w:p>
                <w:tbl>
                  <w:tr>
                    <w:tc>
                      <w:p><w:r><w:t>C1P1</w:t></w:r></w:p>
                      <w:p><w:r><w:t>C1P2</w:t></w:r></w:p>
                    </w:tc>
                    <w:tc>
                      <w:p><w:r><w:t>C2</w:t></w:r></w:p>
                    </w:tc>
                  </w:tr>
                </w:tbl>
                <mc:AlternateContent>
                  <mc:Choice Requires="w14"><w:p><w:r><w:t>ChoiceVizibil</w:t></w:r></w:p></mc:Choice>
                  <mc:Fallback><w:p><w:r><w:t>FallbackIgnorat</w:t></w:r></w:p></mc:Fallback>
                </mc:AlternateContent>
              </w:body>
            </w:document>
        """.trimIndent().toByteArray(Charset.forName("ISO-8859-2"))

        val extracted = DocxXmlParser.extractTextFromXml(complexDocxXml)
        assertTrue("Expected ISO-8859-2 diacritics in $extracted", extracted.contains("ţară"))
        assertFalse("pPr tab definition should not add leading tab", extracted.startsWith("\t"))
        assertTrue("Body run tab must remain preserved", extracted.contains("Bună\tţară"))
        assertTrue("Table cell separation after closed paragraph must contain pipe", extracted.contains("C1P1\nC1P2 | C2"))
        assertTrue(extracted.contains("ChoiceVizibil"))
        assertFalse(extracted.contains("FallbackIgnorat"))
    }

    // -------------------------------------------------------------------------
    // Fix 12: LogRedactor bounded regex input + OAuth ya29 & JSON field redaction
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 12 LogRedactor redacts OAuth ya29 tokens, JSON auth fields, and bounds massive inputs`() {
        val raw = """{"uid":"alice-secret-99","access_token":"ya29.a0AfB_secret_12345","note":"ok"}"""
        val sanitized = LogRedactor.sanitizeMessage(raw)
        assertFalse(sanitized.contains("alice-secret-99"))
        assertFalse(sanitized.contains("ya29."))
        assertTrue(sanitized.contains("[REDACTED]"))

        val huge = "Prefix safe " + "x".repeat(120_000) + " tail@secret.example"
        val bounded = LogRedactor.sanitizeMessage(huge)
        assertTrue(bounded.length <= 245)
        assertFalse(bounded.contains("tail@secret.example"))
    }

    // -------------------------------------------------------------------------
    // Fix 13, 14, 15, 16, 18: ChatViewModel lifecycle & state fixes
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 13 auto-summarization uses step delta instead of firing every single message`() {
        assertFalse(shouldAutoSummarizeConversation(6, 100, hasExistingSummary = false, lastSummarizedValidCount = null, force = false))
        assertTrue(shouldAutoSummarizeConversation(8, 100, hasExistingSummary = false, lastSummarizedValidCount = null, force = false))
        assertFalse(shouldAutoSummarizeConversation(9, 100, hasExistingSummary = true, lastSummarizedValidCount = 8, force = false))
        assertFalse(shouldAutoSummarizeConversation(13, 100, hasExistingSummary = true, lastSummarizedValidCount = 8, force = false))
        assertTrue(
            shouldAutoSummarizeConversation(
                8 + AUTO_SUMMARIZE_STEP_MESSAGES,
                100,
                hasExistingSummary = true,
                lastSummarizedValidCount = 8,
                force = false
            )
        )
    }

    @Test
    fun `Fix 14 15 16 18 title derivation, no duplicate save on stop after complete, orphan conv cleanup, addMemoryFact callback`() = runTest(testDispatcher) {
        // Fix 14 + 16: attachment-only new chat derives title from filename; saveMessage failure cleans up orphan conv
        val repoFailMsg = FakeCloudRepository(failSaveMessage = true)
        val vmFailMsg = createViewModel(repoFailMsg, IdleAiProvider())
        advanceUntilIdle()
        val doc = AttachedDocument(
            id = "doc-1",
            fileName = "Raport_QELION.pdf",
            mimeType = "application/pdf",
            format = DocumentFormat.PDF,
            extractedText = "Conținut PDF",
            charCount = 12,
            wasTruncated = false
        )
        vmFailMsg.setTestAttachedDocument(doc)
        assertEquals("Analiză: Raport_QELION.pdf", DefaultContextManager().deriveConversationTitle("", doc))

        vmFailMsg.sendMessage()
        advanceUntilIdle()
        assertEquals(listOf("Analiză: Raport_QELION.pdf"), repoFailMsg.createdTitles)
        assertEquals(1, repoFailMsg.deletedConversationIds.size)

        // Fix 15: completed reply does not duplicate if stopGeneration is tapped right during slow pref sync
        val prefGate = CompletableDeferred<Unit>()
        val repoPrefSlow = FakeCloudRepository(syncPrefDeferred = prefGate)
        val prefs = TrackingAppPreferences(devIntroShown = false)
        val vmSlowPref = createViewModel(repoPrefSlow, IdleAiProvider(), prefs = prefs)
        advanceUntilIdle()
        vmSlowPref.updateInputText("Bună!")
        vmSlowPref.sendMessage()
        runCurrent()
        // streamingText & isGenerating are already cleared while syncPreferencesToCloud is awaiting!
        assertEquals("", vmSlowPref.uiState.value.streamingText)
        assertFalse(vmSlowPref.uiState.value.isGenerating)
        vmSlowPref.stopGeneration()
        prefGate.complete(Unit)
        advanceUntilIdle()
        // Only USER + ASSISTANT = 2 messages saved (no duplicate assistant partial save!)
        val activeConvId = vmSlowPref.uiState.value.activeConversationId!!
        assertEquals(2, repoPrefSlow.getMessagesSnapshot(activeConvId).getOrThrow().size)

        // Fix 18: addMemoryFact only calls onSuccess when repo succeeds
        var successCalled = 0
        val repoFactFail = FakeCloudRepository(failSaveFact = true)
        val vmFact = createViewModel(repoFactFail, IdleAiProvider())
        advanceUntilIdle()
        vmFact.addMemoryFact("Rol", "Inginer") { successCalled++ }
        advanceUntilIdle()
        assertEquals(0, successCalled)

        repoFactFail.failSaveFact = false
        vmFact.addMemoryFact("Rol", "Inginer") { successCalled++ }
        advanceUntilIdle()
        assertEquals(1, successCalled)
    }

    // -------------------------------------------------------------------------
    // Fix 19 & 20: UTF-16 surrogate-safe truncation + balanced Markdown links
    // -------------------------------------------------------------------------

    @Test
    fun `Fix 19 UTF-16 surrogate pairs are never split across String, StringBuilder, and BoundedTextWriter`() {
        val emojis = "\uD83D\uDE00\uD83D\uDE01" // 😀😁 (4 chars)
        assertEquals("\uD83D\uDE00", emojis.safeTruncate(3))
        assertEquals("", emojis.safeTruncate(1))
        assertEquals(emojis, emojis.safeTruncate(4))

        val sb = StringBuilder(emojis)
        sb.safeSetLength(3)
        assertEquals("\uD83D\uDE00", sb.toString())

        val writer = BoundedTextWriter(maxChars = 3)
        var hitLimit = false
        try {
            writer.write(emojis)
        } catch (_: RuntimeException) {
            hitLimit = true
        }
        assertTrue(hitLimit)
        assertEquals("\uD83D\uDE00", writer.snapshotText())
    }

    @Test
    fun `Fix 20 Markdown link parser handles balanced nested parentheses and caps excessive bracket nesting`() {
        val wiki = "Citește [Wikipedia](https://en.wikipedia.org/wiki/Kotlin_(programming_language)) acum"
        val start = wiki.indexOf('[')
        val parsed = parseMarkdownLinkAt(wiki, start)
        assertNotNull(parsed)
        assertEquals("Wikipedia", parsed!!.first)
        assertEquals("https://en.wikipedia.org/wiki/Kotlin_(programming_language)", parsed.second)
        assertEquals(" acum", wiki.substring(parsed.third))

        val deepBrackets = "[".repeat(25) + "x" + "]".repeat(25) + "(https://example.com)"
        assertNull(parseMarkdownLinkAt(deepBrackets, 0))
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private fun docxXml(text: String): String = """
        <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
        <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
          <w:body>
            <w:p><w:r><w:t>$text</w:t></w:r></w:p>
          </w:body>
        </w:document>
    """.trimIndent()

    private fun createViewModel(
        repo: ConversationRepository,
        ai: AiProvider,
        prefs: AppPreferences = TrackingAppPreferences()
    ): ChatViewModel {
        return ChatViewModel(
            application = Application(),
            repository = repo,
            aiProvider = ai,
            documentExtractor = object : DocumentExtractor {
                override suspend fun extract(uri: Uri): DocumentExtractionResult =
                    DocumentExtractionResult.Error("unused")
            },
            contextManager = DefaultContextManager(),
            appPreferences = prefs,
            stringResolver = { "error_$it" },
            hasNotificationPermissionProvider = { true },
            replyNotifier = {},
            errorLogger = {}
        )
    }

    private fun ChatViewModel.setTestAttachedDocument(doc: AttachedDocument) {
        val stateField = ChatViewModel::class.java.getDeclaredField("_uiState").apply { isAccessible = true }
        @Suppress("UNCHECKED_CAST")
        val flow = stateField.get(this) as MutableStateFlow<com.example.ui.chat.ChatUiState>
        flow.value = flow.value.copy(attachedDocument = doc)
    }

    private class TrackingAppPreferences(
        devIntroShown: Boolean = true
    ) : AppPreferences {
        private var dest = StartupDestination.NEW_CHAT
        private var devShown = devIntroShown
        private var reqCount = 0

        override fun getStartupDestination() = dest
        override fun setStartupDestination(destination: StartupDestination) { dest = destination }
        override fun hasCompletedStartupChoice() = true
        override fun markStartupChoiceCompleted() {}
        override fun hasShownDeveloperIntroPrompt() = devShown
        override fun markDeveloperIntroPromptShown() { devShown = true }
        override fun hasSeenAuthScreen() = true
        override fun markAuthScreenSeen() {}
        override fun getSentRequestsCount() = reqCount
        override fun incrementAndGetRequestCount() = ++reqCount
        override fun hasAskedNotificationPermission() = true
        override fun markNotificationPermissionAsked() {}
    }

    private class HangingStreamAiProvider : AiProvider {
        override val supportsWebSearch = false
        override fun streamReply(
            referenceContext: String?,
            history: List<ContextTurn>,
            userPrompt: String,
            includeDeveloperIntroQuestion: Boolean
        ): Flow<AiStreamEvent> = flow {
            emit(AiStreamEvent.Delta("Parțial în curs..."))
            delay(60_000L)
        }
        override suspend fun summarizeConversation(
            existingSummary: String?,
            messagesToSummarize: List<ContextTurn>
        ): String? = null
    }

    private class IdleAiProvider : AiProvider {
        override val supportsWebSearch = false
        override fun streamReply(
            referenceContext: String?,
            history: List<ContextTurn>,
            userPrompt: String,
            includeDeveloperIntroQuestion: Boolean
        ): Flow<AiStreamEvent> = flow {
            emit(AiStreamEvent.Delta("Răspuns final"))
            emit(AiStreamEvent.Completed("Răspuns final", "gemini-4-hydrogen"))
        }
        override suspend fun summarizeConversation(
            existingSummary: String?,
            messagesToSummarize: List<ContextTurn>
        ): String? = null
    }

    private class FakeCloudRepository(
        initialConversations: List<Conversation> = emptyList(),
        initialMessages: List<ChatMessage> = emptyList(),
        private val deleteAllDeferred: CompletableDeferred<Result<Unit>>? = null,
        private val failDeleteConversation: Boolean = false,
        private val failSaveMessage: Boolean = false,
        var failSaveFact: Boolean = false,
        private val syncPrefDeferred: CompletableDeferred<Unit>? = null
    ) : ConversationRepository, CloudSyncCapable {

        private val conversations = MutableStateFlow(initialConversations)
        private val messages = MutableStateFlow(initialMessages)
        private val facts = MutableStateFlow<List<MemoryFact>>(emptyList())

        private val _syncStatus = MutableStateFlow(CloudSyncStatus.SYNCED)
        override val syncStatus: StateFlow<CloudSyncStatus> = _syncStatus.asStateFlow()

        private val _asyncWriteErrors = MutableSharedFlow<FirestoreAsyncWriteError>(extraBufferCapacity = 8)
        override val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError> = _asyncWriteErrors.asSharedFlow()

        val createdTitles = mutableListOf<String>()
        val deletedConversationIds = mutableListOf<String>()

        override fun observeConversations(): Flow<List<Conversation>> = conversations
        override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> =
            messages.map { list -> list.filter { it.conversationId == conversationId } }
        override fun observeMemoryFacts(): Flow<List<MemoryFact>> = facts

        override suspend fun createConversation(title: String): Result<Conversation> {
            createdTitles.add(title)
            val now = System.currentTimeMillis()
            val conv = Conversation(UUID.randomUUID().toString(), title, now, now)
            conversations.value = listOf(conv) + conversations.value
            return Result.success(conv)
        }

        override suspend fun getConversation(conversationId: String): Result<Conversation?> =
            Result.success(conversations.value.firstOrNull { it.id == conversationId })

        override suspend fun renameConversation(conversationId: String, newTitle: String) = Result.success(Unit)

        override suspend fun deleteConversation(conversationId: String): Result<Unit> {
            if (failDeleteConversation) return Result.failure(IOException("delete failed"))
            deletedConversationIds.add(conversationId)
            conversations.value = conversations.value.filterNot { it.id == conversationId }
            messages.value = messages.value.filterNot { it.conversationId == conversationId }
            return Result.success(Unit)
        }

        override suspend fun saveMessage(message: ChatMessage): Result<Unit> {
            if (failSaveMessage) return Result.failure(IOException("save message failed"))
            messages.value = messages.value.filterNot { it.id == message.id } + message
            return Result.success(Unit)
        }

        override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> {
            messages.value = messages.value.filterNot { it.conversationId == conversationId && it.id == messageId }
            return Result.success(Unit)
        }

        override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> =
            Result.success(messages.value.filter { it.conversationId == conversationId })

        override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> = Result.success(facts.value)

        override suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?): Result<Unit> {
            if (failSaveFact) return Result.failure(IOException("save fact failed"))
            facts.value = facts.value + MemoryFact(deterministicMemoryFactId(key), key, value, sourceConversationId, 1L)
            return Result.success(Unit)
        }

        override suspend fun deleteMemoryFact(factId: String): Result<Unit> = Result.success(Unit)
        override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> =
            Result.success(Unit)

        override suspend fun initializeAndMigrateFromLocal(
            user: FirebaseUser,
            appPreferences: AppPreferences,
            localDatabase: QelionDatabase
        ): Result<Unit> = Result.success(Unit)

        override suspend fun syncPreferencesToCloud(
            startupDestination: StartupDestination,
            developerIntroShown: Boolean
        ): Result<Unit> {
            syncPrefDeferred?.await()
            return Result.success(Unit)
        }

        override suspend fun deleteAllCloudData(): Result<Unit> {
            if (deleteAllDeferred != null) return deleteAllDeferred.await()
            return Result.success(Unit)
        }
    }
}
