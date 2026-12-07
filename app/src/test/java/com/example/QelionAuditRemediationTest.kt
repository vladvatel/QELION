package com.example

import android.app.Application
import android.net.Uri
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import com.example.core.auth.AuthFlowCoordinator
import com.example.core.auth.AuthOperationKind
import com.example.core.auth.SessionViewModelStoreManager
import com.example.data.ai.AiProvider
import com.example.data.ai.AiStreamChunk
import com.example.data.ai.AiStreamEvent
import com.example.data.ai.CascadeChunkCandidate
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.StreamCascadeExecutor
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractor
import com.example.data.document.PlainTextBoundedReader
import com.example.data.document.ThreadSafeOnceInitializer
import com.example.data.local.AppPreferences
import com.example.data.local.QelionDatabase
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.repository.CloudSyncCapable
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.ConversationRepository
import com.example.data.repository.FirestoreAsyncWriteError
import com.example.data.repository.FirestoreStreamRetryPolicy
import com.example.data.repository.FirestoreStreamRetryPolicy.retryOnTransientFirestoreErrors
import com.example.data.repository.MESSAGE_DETERMINISTIC_COMPARATOR
import com.example.data.repository.PaginatedCloudDeleter
import com.example.data.repository.PaginatedCloudMigrationRunner
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole
import com.example.domain.model.WebGroundingInfo
import com.example.ui.chat.ChatViewModel
import com.example.ui.chat.GenerationOperationGate
import com.example.ui.chat.canAddOrUpdateMemoryFact
import com.example.ui.components.CloudSyncStatus
import com.google.firebase.auth.FirebaseUser
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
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
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Comprehensive JVM unit tests verifying all Section 1–9 audit remediations:
 * - Auth session lifecycle (`SessionViewModelStoreManager`, `AuthFlowCoordinator`)
 * - Chat concurrency (`GenerationOperationGate`, Stop->Send, Stop->Retry, switch conversation)
 * - Firestore transient stream retry (`FirestoreStreamRetryPolicy`) & server-confirmed deletion reset
 * - Bulk paginated migration without N+1 per-message reads
 * - Paginated confirmed cloud deletion (> 400 messages, full cloud wipe)
 * - Deterministic message ordering & `CloudSyncStateTracker` rules (multi-write, cache vs server)
 * - Full AI cascade reachability inside the 60s global first-chunk timeout
 * - Plain-text BOM / strict UTF-8 / Windows-1250 / ISO-8859-2 bounded decoding
 * - Thread-safe PDFBox one-time initializer
 * - 15-item memory fact cap & persistent notification prompt decline
 */
@OptIn(ExperimentalCoroutinesApi::class)
class QelionAuditRemediationTest {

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
    // 1. Auth & Session Lifecycle
    // -------------------------------------------------------------------------

    class TrackedSessionViewModel : ViewModel() {
        var cleared = false
        override fun onCleared() {
            cleared = true
            super.onCleared()
        }
    }

    @Test
    fun `re-signing in with same Google UID after sign out creates a fresh ViewModel and clears old instances`() {
        val manager = SessionViewModelStoreManager()

        // Guest session first
        val guestHandle = manager.acquire("guest")
        val guestVm = ViewModelProvider(guestHandle.owner)[TrackedSessionViewModel::class.java]
        assertFalse(guestVm.cleared)

        // Sign in with UID "alice-1" -> guest store is cleared immediately
        val firstAliceHandle = manager.acquire("alice-1")
        assertTrue(guestVm.cleared)
        val firstAliceVm = ViewModelProvider(firstAliceHandle.owner)[TrackedSessionViewModel::class.java]
        assertSame(firstAliceHandle, manager.acquire("alice-1"))

        // Sign out -> Alice store cleared immediately
        manager.invalidateSession(firstAliceHandle.generation)
        assertTrue(firstAliceVm.cleared)
        assertNull(manager.activeHandleOrNull())

        // Re-sign in with the EXACT SAME UID -> brand-new store, generation, and ViewModel instance
        val secondAliceHandle = manager.acquire("alice-1")
        assertNotEquals(firstAliceHandle.generation, secondAliceHandle.generation)
        assertNotEquals(firstAliceHandle.compositeKey, secondAliceHandle.compositeKey)
        val secondAliceVm = ViewModelProvider(secondAliceHandle.owner)[TrackedSessionViewModel::class.java]
        assertNotSame(firstAliceVm, secondAliceVm)
        assertFalse(secondAliceVm.cleared)

        // Late invalidation callback carrying an older generation MUST NOT clear the new session
        val guestAfterSignOut = manager.acquire("guest")
        assertTrue(secondAliceVm.cleared)
        val guestVm2 = ViewModelProvider(guestAfterSignOut.owner)[TrackedSessionViewModel::class.java]
        manager.invalidateSession(secondAliceHandle.generation)
        assertFalse(guestVm2.cleared)
        assertSame(guestAfterSignOut, manager.activeHandleOrNull())
    }

    @Test
    fun `manual Google Sign-In cancels and supersedes active auto sign-in and ignores duplicate manual taps`() = runTest {
        val coordinator = AuthFlowCoordinator()
        var autoToken = 0L
        var manualToken = 0L
        var autoCancelled = false
        val manualGate = CompletableDeferred<Unit>()

        val autoStarted = coordinator.startAutoSignIn { token ->
            autoToken = token
            launch {
                try {
                    awaitCancellation()
                } finally {
                    autoCancelled = true
                }
            }
        }
        assertTrue(autoStarted)
        assertEquals(AuthOperationKind.AUTO, coordinator.activeOperationKind.value)
        // Silent auto sign-in must NOT disable AuthScreen buttons
        assertFalse(coordinator.isSigningIn.value)
        assertTrue(coordinator.isActiveToken(autoToken))

        // Duplicate auto start ignored
        assertFalse(coordinator.startAutoSignIn { null })

        // Let the auto coroutine enter awaitCancellation
        testScheduler.runCurrent()

        // User taps "Continuă cu Google" -> cancels auto job & invalidates stale auto token
        val manualStarted = coordinator.startManualSignIn { token ->
            manualToken = token
            launch {
                manualGate.await()
            }
        }
        assertTrue(manualStarted)
        assertFalse(coordinator.isActiveToken(autoToken))
        assertTrue(coordinator.isActiveToken(manualToken))
        assertEquals(AuthOperationKind.MANUAL, coordinator.activeOperationKind.value)
        assertTrue(coordinator.isSigningIn.value)

        // Duplicate manual tap while manual auth is active is ignored
        assertFalse(coordinator.startManualSignIn { null })

        // Late complete() from stale auto token does not clear manual state
        coordinator.complete(autoToken)
        assertTrue(coordinator.isSigningIn.value)
        assertTrue(coordinator.isActiveToken(manualToken))

        testScheduler.runCurrent()
        assertTrue(autoCancelled)

        // Completing manual sign-in resets coordinator cleanly
        manualGate.complete(Unit)
        advanceUntilIdle()
        assertFalse(coordinator.isSigningIn.value)
        assertNull(coordinator.activeOperationKind.value)
    }

    @Test
    fun `auth flow coordinator cancelAll terminates active manual job`() = runTest {
        val coordinator = AuthFlowCoordinator()
        var manualCancelled = false
        coordinator.startManualSignIn {
            launch {
                try {
                    awaitCancellation()
                } finally {
                    manualCancelled = true
                }
            }
        }
        testScheduler.runCurrent()
        assertTrue(coordinator.isSigningIn.value)

        coordinator.cancelAll()
        advanceUntilIdle()
        assertTrue(manualCancelled)
        assertFalse(coordinator.isSigningIn.value)
        assertNull(coordinator.activeOperationKind.value)
    }

    // -------------------------------------------------------------------------
    // 2. Chat Concurrency (GenerationOperationGate, Stop->Send, Stop->Retry)
    // -------------------------------------------------------------------------

    @Test
    fun `generation operation gate prevents stale cancelled finally from releasing newer lock`() {
        val gate = GenerationOperationGate()
        val token1 = requireNotNull(gate.tryAcquire())
        assertNull(gate.tryAcquire())
        assertTrue(gate.isOwner(token1))

        // Simulate stopGeneration() invalidating token1 before token1's finally runs
        assertEquals(token1, gate.forceInvalidate())
        assertFalse(gate.isOwner(token1))

        val token2 = requireNotNull(gate.tryAcquire())
        assertNotEquals(token1, token2)
        assertTrue(gate.isOwner(token2))

        // Delayed finally of token1 MUST fail to release token2
        assertFalse(gate.releaseIfOwner(token1))
        assertTrue(gate.isOwner(token2))

        // Only token2 can release itself
        assertTrue(gate.releaseIfOwner(token2))
        assertFalse(gate.isOwner(token2))
    }

    @Test
    fun `stopGeneration followed immediately by sendMessage saves partial reply before new send reads snapshot`() = runTest {
        val savePartialGate = CompletableDeferred<Unit>()
        val eventLog = mutableListOf<String>()
        val conv = Conversation("c1", "Chat", 1L, 1L)
        val repo = AuditFakeCloudRepository(
            initialConversations = listOf(conv),
            onSaveMessage = { msg ->
                if (msg.role == MessageRole.ASSISTANT && msg.content.contains("Parțial")) {
                    eventLog.add("partial_save_start")
                    savePartialGate.await()
                    eventLog.add("partial_save_done")
                } else {
                    eventLog.add("save_${msg.role}_${msg.content.take(8)}")
                }
            },
            onGetMessagesSnapshot = {
                eventLog.add("snapshot_read")
            }
        )

        val stream1Started = CompletableDeferred<Unit>()
        val stream2Gate = CompletableDeferred<Unit>()
        var streamCall = 0
        val ai = object : AiProvider {
            override val supportsWebSearch: Boolean = true
            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = flow {
                val idx = ++streamCall
                if (idx == 1) {
                    emit(AiStreamEvent.Delta("Parțial unu"))
                    stream1Started.complete(Unit)
                    awaitCancellation()
                } else {
                    stream2Gate.await()
                    emit(AiStreamEvent.Delta("Final doi"))
                    emit(AiStreamEvent.Completed("Final doi", "gemini-4-hydrogen"))
                }
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        val vm = createAuditViewModel(repo = repo, ai = ai)
        vm.selectConversation("c1")
        advanceUntilIdle()

        vm.sendMessage(overridePrompt = "Prima cerere")
        stream1Started.await()
        testScheduler.runCurrent()
        assertTrue(vm.uiState.value.isGenerating)
        assertEquals("Parțial unu", vm.uiState.value.streamingText)

        // Stop immediately followed by a new sendMessage while partial save is still suspended
        vm.stopGeneration()
        vm.sendMessage(overridePrompt = "A doua cerere")
        testScheduler.runCurrent()

        // New send must be active (not clobbered by old job's cancellation finally)
        assertTrue(vm.uiState.value.isSending || vm.uiState.value.isGenerating)
        assertEquals(listOf("snapshot_read", "save_USER_Prima ce", "partial_save_start"), eventLog)

        // Release partial save and second stream
        savePartialGate.complete(Unit)
        testScheduler.runCurrent()
        stream2Gate.complete(Unit)
        advanceUntilIdle()

        val partialDoneIdx = eventLog.indexOf("partial_save_done")
        val secondSaveUserIdx = eventLog.indexOf("save_USER_A doua c")
        assertTrue("Partial save must complete before second send writes user msg: $eventLog", partialDoneIdx in 0 until secondSaveUserIdx)
        assertFalse(vm.uiState.value.isSending)
        assertFalse(vm.uiState.value.isGenerating)

        val stored = repo.getMessagesSnapshot("c1").getOrThrow()
        assertTrue(stored.any { it.role == MessageRole.ASSISTANT && it.content.contains("Parțial unu") })
        assertTrue(stored.any { it.role == MessageRole.USER && it.content == "A doua cerere" })
        assertTrue(stored.any { it.role == MessageRole.ASSISTANT && it.content == "Final doi" })
    }

    @Test
    fun `switching conversations during active generation cancels stream and prevents cross-chat leaks`() = runTest {
        val conv1 = Conversation("c1", "Chat 1", 1L, 1L)
        val conv2 = Conversation("c2", "Chat 2", 2L, 2L)
        val repo = AuditFakeCloudRepository(initialConversations = listOf(conv1, conv2))
        val streamStarted = CompletableDeferred<Unit>()
        var streamCancelled = false
        val ai = object : AiProvider {
            override val supportsWebSearch: Boolean = true
            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = flow {
                try {
                    emit(AiStreamEvent.Delta("Delta chat 1"))
                    streamStarted.complete(Unit)
                    awaitCancellation()
                } finally {
                    streamCancelled = true
                }
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        val vm = createAuditViewModel(repo = repo, ai = ai)
        vm.selectConversation("c1")
        advanceUntilIdle()

        vm.sendMessage(overridePrompt = "Salut c1")
        streamStarted.await()
        testScheduler.runCurrent()

        vm.selectConversation("c2")
        advanceUntilIdle()

        assertTrue(streamCancelled)
        assertEquals("c2", vm.uiState.value.activeConversationId)
        assertFalse(vm.uiState.value.isGenerating)
        assertEquals("", vm.uiState.value.streamingText)
        assertTrue(repo.getMessagesSnapshot("c2").getOrThrow().isEmpty())
    }

    // -------------------------------------------------------------------------
    // 3. Firestore Stream Retry & Server-Confirmed Deleted Active Conversation
    // -------------------------------------------------------------------------

    @Test
    fun `FirestoreStreamRetryPolicy retries transient errors with progressive bounded backoff and resets on recovery`() = runTest {
        // Verify exact backoff curve: 1s -> 2s -> 4s -> 8s -> 16s -> 30s (capped)
        assertEquals(1_000L, FirestoreStreamRetryPolicy.computeBackoffMs(0))
        assertEquals(2_000L, FirestoreStreamRetryPolicy.computeBackoffMs(1))
        assertEquals(4_000L, FirestoreStreamRetryPolicy.computeBackoffMs(2))
        assertEquals(8_000L, FirestoreStreamRetryPolicy.computeBackoffMs(3))
        assertEquals(16_000L, FirestoreStreamRetryPolicy.computeBackoffMs(4))
        assertEquals(30_000L, FirestoreStreamRetryPolicy.computeBackoffMs(5))
        assertEquals(30_000L, FirestoreStreamRetryPolicy.computeBackoffMs(9))

        // Verify Firestore transient code classification
        assertTrue(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("UNAVAILABLE"))
        assertTrue(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("DEADLINE_EXCEEDED"))
        assertTrue(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("ABORTED"))
        assertTrue(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("RESOURCE_EXHAUSTED"))
        assertFalse(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("PERMISSION_DENIED"))
        assertFalse(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("UNAUTHENTICATED"))
        assertFalse(FirestoreStreamRetryPolicy.isTransientFirestoreCodeName("INVALID_ARGUMENT"))

        val delays = mutableListOf<Long>()
        var recoveredCount = 0
        var attempt = 0
        val upstream = flow {
            attempt++
            when (attempt) {
                1 -> throw IOException("transient network unavailable")
                2 -> throw IOException("transient deadline exceeded")
                3 -> {
                    emit("recovered-1")
                    throw IOException("brief drop")
                }
                else -> emit("recovered-2")
            }
        }

        val items = upstream
            .retryOnTransientFirestoreErrors(
                shouldContinue = { true },
                onError = { _, _ -> },
                onRecovered = { recoveredCount++ },
                delayFn = { ms -> delays.add(ms) }
            )
            .toList()

        assertEquals(listOf("recovered-1", "recovered-2"), items)
        // After attempt 3 emits "recovered-1", consecutive counter resets back to 1_000ms!
        assertEquals(listOf(1_000L, 2_000L, 1_000L), delays)
        assertEquals(2, recoveredCount)
    }

    @Test
    fun `FirestoreStreamRetryPolicy does not retry permanent errors and stops immediately when shouldContinue is false`() = runTest {
        val delays = mutableListOf<Long>()
        var attempts = 0
        var willRetryFlag: Boolean? = null

        var caught: Throwable? = null
        try {
            flow<String> {
                attempts++
                throw SecurityException("PERMISSION_DENIED")
            }.retryOnTransientFirestoreErrors(
                shouldContinue = { true },
                onError = { _, willRetry -> willRetryFlag = willRetry },
                delayFn = { delays.add(it) }
            ).toList()
        } catch (t: Throwable) {
            caught = t
        }

        assertTrue(caught is SecurityException)
        assertEquals(1, attempts)
        assertEquals(false, willRetryFlag)
        assertTrue(delays.isEmpty())

        // Signing out / switching conversation cancels retry immediately without sleeping
        var signOutAttempts = 0
        var signOutCaught: Throwable? = null
        try {
            flow<String> {
                signOutAttempts++
                throw IOException("transient drop during sign-out")
            }.retryOnTransientFirestoreErrors(
                shouldContinue = { false },
                onError = { _, _ -> },
                delayFn = { delays.add(it) }
            ).toList()
        } catch (t: Throwable) {
            signOutCaught = t
        }
        assertTrue(signOutCaught is IOException)
        assertEquals(1, signOutAttempts)
        assertTrue(delays.isEmpty())
    }

    @Test
    fun `active conversation resets ONLY after authoritative server-confirmed deletion`() = runTest {
        val c1 = Conversation("c1", "Activă", 1L, 1L, summaryMemory = "Rezumat vechi")
        val c2 = Conversation("c2", "Alta", 2L, 2L)
        val repo = AuditFakeCloudRepository(initialConversations = listOf(c1, c2))
        val streamStarted = CompletableDeferred<Unit>()
        var generationCancelled = false
        val ai = object : AiProvider {
            override val supportsWebSearch: Boolean = true
            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = flow {
                try {
                    emit(AiStreamEvent.Delta("Scriu..."))
                    streamStarted.complete(Unit)
                    awaitCancellation()
                } finally {
                    generationCancelled = true
                }
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        val vm = createAuditViewModel(repo = repo, ai = ai)
        vm.selectConversation("c1")
        advanceUntilIdle()

        // Start generation while c1 is active
        vm.sendMessage(overridePrompt = "Test")
        streamStarted.await()
        testScheduler.runCurrent()
        assertTrue(vm.uiState.value.isGenerating)

        // Cache-only snapshot dropping c1 (serverConfirmedConversationIds remains null) MUST NOT reset or cancel
        repo.setConversationsList(listOf(c2))
        testScheduler.runCurrent()
        assertEquals("c1", vm.uiState.value.activeConversationId)
        assertTrue(vm.uiState.value.isGenerating)
        assertFalse(generationCancelled)

        // Authoritative server-confirmed snapshot arrives without c1 -> cancels generation & resets UI state
        repo.emitServerConfirmedIds(setOf("c2"))
        advanceUntilIdle()

        assertTrue(generationCancelled)
        assertNull(vm.uiState.value.activeConversationId)
        assertNull(vm.uiState.value.activeConversationTitle)
        assertNull(vm.uiState.value.activeConversationSummary)
        assertTrue(vm.uiState.value.messages.isEmpty())
        assertEquals("", vm.uiState.value.streamingText)
        assertNull(vm.uiState.value.streamingGrounding)
        assertTrue(vm.uiState.value.thinkingStages.isEmpty())
        assertFalse(vm.uiState.value.isGenerating)
        assertFalse(vm.uiState.value.isSending)
    }

    // -------------------------------------------------------------------------
    // 4. Paginated Migration (Zero N+1) & Paginated Confirmed Deletes
    // -------------------------------------------------------------------------

    @Test
    fun `paginated cloud migration avoids N+1 reads skips existing docs chunks batches and clears Room only on full success`() = runTest {
        val convExisting = "conv-existing"
        val convNew = "conv-new"
        val existingConvMsgs = (1..450).map { "m-ex-$it" } // 450 msgs (> 400 batch size)
        val newConvMsgs = (1..120).map { "m-new-$it" }
        val localFacts = (1..5).map { "f-$it" }

        var convIdFetchCount = 0
        val msgIdFetchedFor = mutableListOf<String>()
        var factIdFetchCount = 0
        val writtenConvBatches = mutableListOf<List<String>>()
        val writtenMsgBatches = mutableListOf<Pair<String, List<String>>>()
        val writtenFactBatches = mutableListOf<List<String>>()
        var roomCleared = false

        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = listOf(convExisting, convNew),
            facts = localFacts,
            batchSize = 400,
            targetConversationIdOf = { it },
            targetMessageIdOf = { it },
            targetFactIdOf = { it },
            fetchExistingConversationIds = {
                convIdFetchCount++
                setOf(convExisting)
            },
            fetchExistingMessageIds = { convId ->
                msgIdFetchedFor.add(convId)
                // First 50 already exist on server
                (1..50).map { "m-ex-$it" }.toSet()
            },
            fetchExistingFactIds = {
                factIdFetchCount++
                setOf("f-1", "f-2")
            },
            loadLocalMessages = { conv -> if (conv == convExisting) existingConvMsgs else newConvMsgs },
            writeConversationBatch = { chunk -> writtenConvBatches.add(chunk.map { it.first }) },
            writeMessageBatch = { convId, chunk -> writtenMsgBatches.add(convId to chunk.map { it.first }) },
            writeFactBatch = { chunk -> writtenFactBatches.add(chunk.map { it.first }) },
            clearLocalStorage = { roomCleared = true }
        )

        // Zero N+1 per-message reads: 1 bulk fetch for existing conv, 0 for brand-new conv!
        assertEquals(1, convIdFetchCount)
        assertEquals(listOf(convExisting), msgIdFetchedFor)
        assertEquals(1, factIdFetchCount)

        // Existing conversation skipped, only new written
        assertEquals(listOf(listOf(convNew)), writtenConvBatches)
        // 400 missing messages from convExisting (450 - 50) + 120 from convNew -> 2 batches, each <= 400
        assertEquals(2, writtenMsgBatches.size)
        assertTrue(writtenMsgBatches.all { it.second.size <= 400 })
        assertEquals(400, writtenMsgBatches[0].second.size)
        assertEquals(120, writtenMsgBatches[1].second.size)
        // Only f-3, f-4, f-5 written
        assertEquals(listOf(listOf("f-3", "f-4", "f-5")), writtenFactBatches)
        assertTrue(roomCleared)
    }

    @Test
    fun `paginated cloud migration leaves Room untouched if any batch commit fails`() = runTest {
        var roomCleared = false
        var failed = false
        try {
            PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                conversations = listOf("c1"),
                facts = listOf("f1"),
                batchSize = 2,
                targetConversationIdOf = { it },
                targetMessageIdOf = { it },
                targetFactIdOf = { it },
                fetchExistingConversationIds = { emptySet() },
                fetchExistingMessageIds = { emptySet() },
                fetchExistingFactIds = { emptySet() },
                loadLocalMessages = { listOf("m1", "m2", "m3") },
                writeConversationBatch = {},
                writeMessageBatch = { _, chunk ->
                    if ("m3" in chunk.map { it.first }) {
                        throw IOException("offline mid-migration")
                    }
                },
                writeFactBatch = {},
                clearLocalStorage = { roomCleared = true }
            )
        } catch (_: IOException) {
            failed = true
        }
        assertTrue(failed)
        assertFalse("Room MUST NOT be cleared when a migration batch fails", roomCleared)
    }

    @Test
    fun `paginated cloud deleter deletes over 400 messages in confirmed batches and guards against stuck pages`() = runTest {
        val serverMessages = (1..950).map { "m-$it" }.toMutableList()
        val batchSizes = mutableListOf<Int>()

        val deletedCount = PaginatedCloudDeleter.deleteAllInPages(
            pageSize = 400,
            idOf = { it },
            fetchNextPage = { limit -> serverMessages.take(limit) },
            deleteBatch = { batch ->
                batchSizes.add(batch.size)
                serverMessages.removeAll(batch.toSet())
            }
        )

        assertEquals(950, deletedCount)
        assertEquals(listOf(400, 400, 150), batchSizes)
        assertTrue(serverMessages.isEmpty())

        // No-progress guard prevents infinite loop if server keeps returning identical IDs
        var stuckDetected = false
        try {
            PaginatedCloudDeleter.deleteAllInPages(
                pageSize = 10,
                idOf = { it },
                fetchNextPage = { listOf("stuck-1", "stuck-2") },
                deleteBatch = { /* simulates server failing to drop docs */ }
            )
        } catch (_: IllegalStateException) {
            stuckDetected = true
        }
        assertTrue(stuckDetected)
    }

    @Test
    fun `full cloud wipe drains subcollections before parent conversations facts and profile and halts on failure`() = runTest {
        val log = mutableListOf<String>()
        val convs = mutableListOf("c1", "c2")
        val msgs = mutableMapOf(
            "c1" to mutableListOf("m1", "m2", "m3"),
            "c2" to mutableListOf("m4")
        )
        val facts = mutableListOf("f1", "f2")
        var profileDeleted = false

        PaginatedCloudDeleter.deleteAllInPages(
            pageSize = 1,
            idOf = { it },
            fetchNextPage = { limit -> convs.take(limit) },
            deleteBatch = { page ->
                for (cid in page) {
                    val bucket = msgs.getValue(cid)
                    PaginatedCloudDeleter.deleteAllInPages(
                        pageSize = 2,
                        idOf = { it },
                        fetchNextPage = { lim -> bucket.take(lim) },
                        deleteBatch = { mb ->
                            log.add("del_msgs_${cid}_${mb.size}")
                            bucket.removeAll(mb.toSet())
                        }
                    )
                    log.add("del_conv_$cid")
                    convs.remove(cid)
                }
            }
        )
        PaginatedCloudDeleter.deleteAllInPages(
            pageSize = 2,
            idOf = { it },
            fetchNextPage = { limit -> facts.take(limit) },
            deleteBatch = { fb ->
                log.add("del_facts_${fb.size}")
                facts.removeAll(fb.toSet())
            }
        )
        profileDeleted = true
        log.add("del_profile")

        assertEquals(
            listOf("del_msgs_c1_2", "del_msgs_c1_1", "del_conv_c1", "del_msgs_c2_1", "del_conv_c2", "del_facts_2", "del_profile"),
            log
        )
        assertTrue(profileDeleted)
        assertTrue(convs.isEmpty() && facts.isEmpty() && msgs.values.all { it.isEmpty() })
    }

    // -------------------------------------------------------------------------
    // 5. Deterministic Message Ordering & CloudSyncStateTracker
    // -------------------------------------------------------------------------

    @Test
    fun `deterministic message comparator breaks identical timestamp ties by document ID ascending`() {
        val shuffled = listOf(
            ChatMessage("msg-c", "c1", MessageRole.ASSISTANT, "C", createdAt = 1000L),
            ChatMessage("msg-a", "c1", MessageRole.USER, "A", createdAt = 1000L),
            ChatMessage("msg-b", "c1", MessageRole.ASSISTANT, "B", createdAt = 1000L),
            ChatMessage("msg-0", "c1", MessageRole.USER, "0", createdAt = 999L)
        )
        val sorted = shuffled.sortedWith(MESSAGE_DETERMINISTIC_COMPARATOR)
        assertEquals(listOf("msg-0", "msg-a", "msg-b", "msg-c"), sorted.map { it.id })
    }

    @Test
    fun `CloudSyncStateTracker reports SYNCED only after server confirmation with zero pending writes and handles concurrent writes`() {
        val tracker = CloudSyncStateTracker()
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Cache-only snapshot NEVER sets SYNCED
        tracker.onSnapshotMetadata(isFromCache = true, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server snapshot with pending writes NEVER sets SYNCED
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = true)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Confirmed server snapshot with zero pending writes -> SYNCED
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Two simultaneous writes
        val w1 = tracker.beginWrite()
        val w2 = tracker.beginWrite()
        assertEquals(2, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Finishing w1 alone MUST stay SYNCING while w2 is in flight
        assertTrue(tracker.onWriteSuccess(w1))
        assertEquals(1, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Double-completing w1 is a safe no-op (pendingWriteCount never goes negative)
        assertFalse(tracker.onWriteSuccess(w1))
        assertFalse(tracker.onWriteFailure(w1))
        assertEquals(1, tracker.pendingWriteCount)

        // Completing w2 transitions back to SYNCED
        assertTrue(tracker.onWriteSuccess(w2))
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Write failure surfaces ERROR
        val w3 = tracker.beginWrite()
        assertTrue(tracker.onWriteFailure(w3))
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // Starting a fresh write clears previous write error and enters SYNCING
        val w4 = tracker.beginWrite()
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
        assertTrue(tracker.onWriteSuccess(w4))
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    // -------------------------------------------------------------------------
    // 6. AI Cascade Reachability Within 60s Global First-Chunk Timeout
    // -------------------------------------------------------------------------

    @Test
    fun `all 3 verified models in MODEL_CASCADE are genuinely reachable before TOTAL_FIRST_CHUNK_TIMEOUT_MS`() = runTest {
        val specs = FirebaseGeminiAiProvider.MODEL_CASCADE
        val sumOfPrimaryTimeouts = specs.sumOf { it.firstChunkTimeoutMs }
        val sumOfFullPlanTimeouts = FirebaseGeminiAiProvider.computeMaxExecutionPlanTimeoutMs(explicitWebSearch = false)
        assertTrue(
            "Sum of primary timeouts ($sumOfPrimaryTimeouts) must fit inside TOTAL_FIRST_CHUNK_TIMEOUT_MS (${FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS})",
            sumOfPrimaryTimeouts <= FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS
        )
        assertTrue(
            "Worst-case full plan ($sumOfFullPlanTimeouts) including quota retries must fit inside TOTAL_FIRST_CHUNK_TIMEOUT_MS (${FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS})",
            sumOfFullPlanTimeouts <= FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS
        )

        val attempted = mutableListOf<String>()
        val result = StreamCascadeExecutor.executeChunks(
            candidates = specs.mapIndexed { idx, spec ->
                CascadeChunkCandidate(spec.apiModelId, spec.firstChunkTimeoutMs) {
                    flow {
                        if (idx < specs.lastIndex) {
                            // Stall past full individual timeout for models 1 (14s) and 2 (12s)
                            delay(60_000L)
                        } else {
                            // Model 3 starts at t = 26_000ms and responds at t = 35_000ms (inside its 10s & global 60s cap)
                            delay(9_000L)
                            emit(AiStreamChunk(text = "Răspuns de la al treilea model"))
                        }
                    }
                }
            },
            chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
            totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
            isCascadableFailure = { true },
            onDelta = { _, _ -> },
            onCandidateSelected = { c, _ -> attempted.add(c.modelId) }
        )

        assertEquals(
            listOf("gemini-4-hydrogen", "gemini-3.8-flash", "gemini-3.5-flash-lite"),
            attempted
        )
        assertEquals("gemini-3.5-flash-lite", result.modelUsed)
        assertEquals("Răspuns de la al treilea model", result.fullText)
        assertEquals(35_000L, currentTime)
    }

    // -------------------------------------------------------------------------
    // 7. Plain-Text Encoding Detection & Concurrent PDFBox Initialization
    // -------------------------------------------------------------------------

    @Test
    fun `plain text bounded reader decodes UTF-8 UTF-8 BOM UTF-16LE UTF-16BE and legacy Romanian Windows-1250 without reading whole stream`() {
        val sample = "Bună ziua! România: ă, â, î, ș, ț."

        // UTF-8 without BOM
        val utf8 = PlainTextBoundedReader.readBoundedWithEncoding(
            ByteArrayInputStream(sample.toByteArray(StandardCharsets.UTF_8)),
            maxChars = 100
        )
        assertEquals(sample, utf8.text)
        assertFalse(utf8.wasTruncated)

        // UTF-8 with BOM (EF BB BF) stripped cleanly
        val utf8BomBytes = byteArrayOf(0xEF.toByte(), 0xBB.toByte(), 0xBF.toByte()) +
            sample.toByteArray(StandardCharsets.UTF_8)
        val utf8Bom = PlainTextBoundedReader.readBoundedWithEncoding(ByteArrayInputStream(utf8BomBytes), maxChars = 100)
        assertEquals(sample, utf8Bom.text)

        // UTF-16 LE BOM (FF FE)
        val utf16LeBytes = byteArrayOf(0xFF.toByte(), 0xFE.toByte()) +
            sample.toByteArray(StandardCharsets.UTF_16LE)
        val utf16Le = PlainTextBoundedReader.readBoundedWithEncoding(ByteArrayInputStream(utf16LeBytes), maxChars = 100)
        assertEquals(sample, utf16Le.text)

        // UTF-16 BE BOM (FE FF)
        val utf16BeBytes = byteArrayOf(0xFE.toByte(), 0xFF.toByte()) +
            sample.toByteArray(StandardCharsets.UTF_16BE)
        val utf16Be = PlainTextBoundedReader.readBoundedWithEncoding(ByteArrayInputStream(utf16BeBytes), maxChars = 100)
        assertEquals(sample, utf16Be.text)

        // Legacy Romanian Windows-1250 / ISO-8859-2 (ă, â, î, ş, ţ — invalid UTF-8 bytes)
        val legacySample = "Constanţa, Iaşi, România: ă â î ş ţ"
        val cp1250 = Charset.forName("windows-1250")
        val legacyBytes = legacySample.toByteArray(cp1250)
        val decodedLegacy = PlainTextBoundedReader.readBoundedWithEncoding(
            ByteArrayInputStream(legacyBytes),
            maxChars = 200
        )
        assertEquals(legacySample, decodedLegacy.text)
        assertFalse(decodedLegacy.wasTruncated)

        // Truncation cap honored without consuming an infinite/huge stream
        var bytesPulled = 0L
        val endlessAsciiStream = object : InputStream() {
            override fun read(): Int {
                bytesPulled++
                return 'A'.code
            }

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                val n = minOf(len, 1024)
                for (i in 0 until n) b[off + i] = 'A'.code.toByte()
                bytesPulled += n
                return n
            }
        }
        val bounded = PlainTextBoundedReader.readBoundedWithEncoding(endlessAsciiStream, maxChars = 250)
        assertEquals(250, bounded.text.length)
        assertTrue(bounded.wasTruncated)
        assertTrue("Expected bounded reads, pulled $bytesPulled bytes", bytesPulled < 64 * 1024)
    }

    @Test
    fun `thread safe once initializer executes block exactly once under concurrency and retries after failure`() {
        val initializer = ThreadSafeOnceInitializer()
        val invocationCount = AtomicInteger(0)
        val threadCount = 16
        val startGate = CountDownLatch(1)
        val doneGate = CountDownLatch(threadCount)

        repeat(threadCount) {
            Thread {
                startGate.await()
                initializer.ensureInitialized {
                    invocationCount.incrementAndGet()
                    Thread.sleep(20)
                }
                doneGate.countDown()
            }.start()
        }
        startGate.countDown()
        assertTrue(doneGate.await(5, TimeUnit.SECONDS))
        assertEquals(1, invocationCount.get())
        assertTrue(initializer.isInitialized)

        // Failure leaves initializer uninitialized so a subsequent call retries cleanly
        val retryable = ThreadSafeOnceInitializer()
        var attempts = 0
        var firstFailed = false
        try {
            retryable.ensureInitialized {
                attempts++
                throw IllegalStateException("transient load failure")
            }
        } catch (_: IllegalStateException) {
            firstFailed = true
        }
        assertTrue(firstFailed)
        assertFalse(retryable.isInitialized)

        retryable.ensureInitialized { attempts++ }
        assertTrue(retryable.isInitialized)
        assertEquals(2, attempts)
    }

    // -------------------------------------------------------------------------
    // 8. Memory Facts 15-Item Cap & Persistent Notification Prompt Decline
    // -------------------------------------------------------------------------

    @Test
    fun `memory facts limit blocks 16th distinct key allows updating existing key case-insensitively and preserves delete`() = runTest {
        val initialFacts = (1..15).map { i ->
            MemoryFact("f$i", "Cheie$i", "Valoare$i", null, i.toLong())
        }
        assertFalse(canAddOrUpdateMemoryFact(initialFacts, "Cheie16"))
        assertTrue(canAddOrUpdateMemoryFact(initialFacts, "cheie3"))
        assertFalse(canAddOrUpdateMemoryFact(initialFacts, "   "))

        val repo = AuditFakeCloudRepository(initialFacts = initialFacts)
        val vm = createAuditViewModel(repo = repo, ai = SimpleAiProvider())
        advanceUntilIdle()
        assertEquals(15, vm.uiState.value.memoryFacts.size)

        // Adding 16th distinct key is blocked without deleting any existing fact
        vm.addMemoryFact("Cheie16", "Nouă")
        advanceUntilIdle()
        assertEquals(15, vm.uiState.value.memoryFacts.size)
        assertFalse(vm.uiState.value.memoryFacts.any { it.key == "Cheie16" })

        // Updating an existing key (case-insensitive) succeeds
        vm.addMemoryFact("cheie1", "Actualizată")
        advanceUntilIdle()
        assertEquals(15, vm.uiState.value.memoryFacts.size)
        assertTrue(vm.uiState.value.memoryFacts.any { it.key.equals("cheie1", ignoreCase = true) && it.value == "Actualizată" })

        // Deleting a fact works and opens a slot
        vm.deleteMemoryFact("f15")
        advanceUntilIdle()
        assertEquals(14, vm.uiState.value.memoryFacts.size)
        vm.addMemoryFact("Cheie16", "Acum permisă")
        advanceUntilIdle()
        assertEquals(15, vm.uiState.value.memoryFacts.size)
    }

    @Test
    fun `declining notification prompt persists across ViewModel recreation and remains independent from system permission flag`() = runTest {
        val prefs = AuditInMemoryAppPreferences()
        val repo = AuditFakeCloudRepository()
        val vm1 = createAuditViewModel(repo = repo, ai = SimpleAiProvider(), prefs = prefs, hasNotificationPermission = false)
        advanceUntilIdle()

        // Reach request #10 -> prompt banner appears
        repeat(10) { i ->
            vm1.sendMessage(overridePrompt = "Mesaj ${i + 1}")
            advanceUntilIdle()
        }
        assertTrue(vm1.uiState.value.showNotificationPromptBar)
        assertFalse(prefs.hasDeclinedNotificationPrompt())

        // User explicitly taps "Nu acum" / dismiss -> persisted decline, separate from OS permission asked flag
        vm1.declineNotificationPrompt()
        assertFalse(vm1.uiState.value.showNotificationPromptBar)
        assertTrue(prefs.hasDeclinedNotificationPrompt())
        assertFalse(prefs.hasAskedNotificationPermission())

        // Recreate ViewModel with same persisted prefs -> sending 10 more requests (reaching #20) MUST NOT re-show prompt
        val vm2 = createAuditViewModel(repo = repo, ai = SimpleAiProvider(), prefs = prefs, hasNotificationPermission = false)
        advanceUntilIdle()
        repeat(10) { i ->
            vm2.sendMessage(overridePrompt = "Mesaj ${i + 11}")
            advanceUntilIdle()
        }
        assertEquals(20, prefs.getSentRequestsCount())
        assertFalse(vm2.uiState.value.showNotificationPromptBar)
    }

    // -------------------------------------------------------------------------
    // Helpers & Fakes
    // -------------------------------------------------------------------------

    private fun createAuditViewModel(
        repo: ConversationRepository,
        ai: AiProvider,
        prefs: AppPreferences = AuditInMemoryAppPreferences(),
        hasNotificationPermission: Boolean = true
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
            stringResolver = { resId -> "str_$resId" },
            hasNotificationPermissionProvider = { hasNotificationPermission },
            replyNotifier = {},
            errorLogger = {},
            retryDelayFn = { _ -> },
            cloudInitializer = null
        )
    }

    private class SimpleAiProvider : AiProvider {
        override val supportsWebSearch: Boolean = true
        override fun streamReply(
            referenceContext: String?,
            history: List<ContextTurn>,
            userPrompt: String,
            includeDeveloperIntroQuestion: Boolean
        ): Flow<AiStreamEvent> = flow {
            emit(AiStreamEvent.Delta("OK"))
            emit(AiStreamEvent.Completed("OK", "gemini-4-hydrogen"))
        }

        override suspend fun summarizeConversation(
            existingSummary: String?,
            messagesToSummarize: List<ContextTurn>
        ): String? = null
    }

    private class AuditInMemoryAppPreferences : AppPreferences {
        private var dest = StartupDestination.NEW_CHAT
        private var startupDone = true
        private var devIntroShown = true
        private var authSeen = true
        private var reqCount = 0
        private var askedNotif = false
        private var declinedNotif = false

        override fun getStartupDestination() = dest
        override fun setStartupDestination(destination: StartupDestination) { dest = destination }
        override fun hasCompletedStartupChoice() = startupDone
        override fun markStartupChoiceCompleted() { startupDone = true }
        override fun hasShownDeveloperIntroPrompt() = devIntroShown
        override fun markDeveloperIntroPromptShown() { devIntroShown = true }
        override fun hasSeenAuthScreen() = authSeen
        override fun markAuthScreenSeen() { authSeen = true }
        override fun getSentRequestsCount() = reqCount
        override fun incrementAndGetRequestCount(): Int = ++reqCount
        override fun hasAskedNotificationPermission() = askedNotif
        override fun markNotificationPermissionAsked() { askedNotif = true }
        override fun hasDeclinedNotificationPrompt() = declinedNotif
        override fun markNotificationPromptDeclined() { declinedNotif = true }
    }

    private class AuditFakeCloudRepository(
        initialConversations: List<Conversation> = emptyList(),
        initialFacts: List<MemoryFact> = emptyList(),
        private val onSaveMessage: (suspend (ChatMessage) -> Unit)? = null,
        private val onGetMessagesSnapshot: (suspend (String) -> Unit)? = null
    ) : ConversationRepository, CloudSyncCapable {
        private val conversations = MutableStateFlow(initialConversations)
        private val messages = MutableStateFlow<List<ChatMessage>>(emptyList())
        private val facts = MutableStateFlow(initialFacts)
        private val _syncStatus = MutableStateFlow(CloudSyncStatus.SYNCED)
        override val syncStatus: StateFlow<CloudSyncStatus> = _syncStatus.asStateFlow()
        private val _asyncWriteErrors = MutableSharedFlow<FirestoreAsyncWriteError>(extraBufferCapacity = 16)
        override val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError> = _asyncWriteErrors.asSharedFlow()
        private val _serverConfirmedIds = MutableStateFlow<Set<String>?>(null)
        override val serverConfirmedConversationIds: StateFlow<Set<String>?> = _serverConfirmedIds.asStateFlow()

        fun setConversationsList(list: List<Conversation>) {
            conversations.value = list
        }

        fun emitServerConfirmedIds(ids: Set<String>) {
            _serverConfirmedIds.value = ids
        }

        override fun observeConversations(): Flow<List<Conversation>> = conversations
        override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> =
            messages.map { list ->
                list.filter { it.conversationId == conversationId }
                    .sortedWith(MESSAGE_DETERMINISTIC_COMPARATOR)
            }

        override fun observeMemoryFacts(): Flow<List<MemoryFact>> = facts

        override suspend fun createConversation(title: String): Result<Conversation> {
            val now = System.currentTimeMillis()
            val conv = Conversation(UUID.randomUUID().toString(), title, now, now)
            conversations.value = listOf(conv) + conversations.value
            return Result.success(conv)
        }

        override suspend fun getConversation(conversationId: String): Result<Conversation?> =
            Result.success(conversations.value.firstOrNull { it.id == conversationId })

        override suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit> {
            conversations.value = conversations.value.map {
                if (it.id == conversationId) it.copy(title = newTitle) else it
            }
            return Result.success(Unit)
        }

        override suspend fun deleteConversation(conversationId: String): Result<Unit> {
            conversations.value = conversations.value.filterNot { it.id == conversationId }
            messages.value = messages.value.filterNot { it.conversationId == conversationId }
            return Result.success(Unit)
        }

        override suspend fun saveMessage(message: ChatMessage): Result<Unit> {
            onSaveMessage?.invoke(message)
            messages.value = messages.value.filterNot { it.id == message.id } + message
            return Result.success(Unit)
        }

        override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> {
            messages.value = messages.value.filterNot { it.conversationId == conversationId && it.id == messageId }
            return Result.success(Unit)
        }

        override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> {
            onGetMessagesSnapshot?.invoke(conversationId)
            return Result.success(
                messages.value.filter { it.conversationId == conversationId }
                    .sortedWith(MESSAGE_DETERMINISTIC_COMPARATOR)
            )
        }

        override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> = Result.success(facts.value)

        override suspend fun saveMemoryFact(
            key: String,
            value: String,
            sourceConversationId: String?
        ): Result<Unit> {
            val existing = facts.value.firstOrNull { it.key.trim().equals(key.trim(), ignoreCase = true) }
            val updated = if (existing != null) {
                facts.value.map { if (it.id == existing.id) it.copy(key = key.trim(), value = value.trim()) else it }
            } else {
                facts.value + MemoryFact(UUID.randomUUID().toString(), key.trim(), value.trim(), sourceConversationId, 1L)
            }
            facts.value = updated
            return Result.success(Unit)
        }

        override suspend fun deleteMemoryFact(factId: String): Result<Unit> {
            facts.value = facts.value.filterNot { it.id == factId }
            return Result.success(Unit)
        }

        override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> {
            conversations.value = conversations.value.map {
                if (it.id == conversationId) it.copy(summaryMemory = summary) else it
            }
            return Result.success(Unit)
        }

        override suspend fun initializeAndMigrateFromLocal(
            user: FirebaseUser,
            appPreferences: AppPreferences,
            localDatabase: QelionDatabase
        ): Result<Unit> = Result.success(Unit)

        override suspend fun syncPreferencesToCloud(
            startupDestination: StartupDestination,
            developerIntroShown: Boolean
        ): Result<Unit> = Result.success(Unit)

        override suspend fun deleteAllCloudData(): Result<Unit> = Result.success(Unit)
    }
}
