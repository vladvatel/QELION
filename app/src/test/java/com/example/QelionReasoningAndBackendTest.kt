package com.example

import android.app.Application
import android.net.Uri
import com.example.data.ai.AiProvider
import com.example.data.ai.AiProviderException
import com.example.data.ai.AiStreamEvent
import com.example.data.ai.BackendQwenAiProvider
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.QuotaExhaustionTracker
import com.example.data.ai.RoutedQelionAiProvider
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractor
import com.example.data.local.AppPreferences
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.repository.ConversationRepository
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.domain.model.ReasoningLevel
import com.example.ui.chat.ChatViewModel
import com.google.firebase.ai.type.ThinkingLevel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.InetAddress
import java.net.ServerSocket
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@OptIn(ExperimentalCoroutinesApi::class)
class QelionReasoningAndBackendTest {

    private val mainDispatcher = StandardTestDispatcher()

    @Before
    fun setUp() {
        Dispatchers.setMain(mainDispatcher)
    }

    @After
    fun tearDown() {
        Dispatchers.resetMain()
    }

    private fun testStringResolver(resId: Int): String = when (resId) {
        R.string.error_qwen_backend_not_configured -> "BACKEND_NOT_CONFIGURED"
        R.string.error_qwen_requires_google_auth -> "REQUIRES_GOOGLE_AUTH"
        R.string.error_app_check -> "APP_CHECK_ERROR"
        R.string.error_quota_exceeded -> "QUOTA_EXCEEDED"
        R.string.error_server_busy -> "SERVER_BUSY"
        R.string.error_network -> "NETWORK_ERROR"
        R.string.error_timeout -> "TIMEOUT_ERROR"
        R.string.error_empty_response -> "EMPTY_RESPONSE"
        R.string.error_generic -> "GENERIC_ERROR"
        R.string.error_current_tier_quota_exceeded ->
            "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua."
        R.string.error_all_plans_quota_exceeded ->
            "Ai atins limita de utilizare a planului tău. Încearcă din nou mai târziu."
        R.string.sync_error_generic -> "SYNC_ERROR"
        R.string.error_storage_create_conversation -> "CREATE_ERROR"
        R.string.error_storage_save_message -> "SAVE_MSG_ERROR"
        R.string.error_storage_save_reply -> "SAVE_REPLY_ERROR"
        else -> "res:$resId"
    }

    @Test
    fun `reasoning level mapping matches global model order and never cross-cascades Gemini tiers`() {
        assertEquals("gemini-4-hydrogen", FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.MAX)?.apiModelId)
        assertEquals(ThinkingLevel.LOW, FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.MAX)?.thinkingLevel)

        assertEquals("gemini-3.8-flash", FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.HIGH)?.apiModelId)
        assertEquals(ThinkingLevel.LOW, FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.HIGH)?.thinkingLevel)

        assertEquals("gemini-3.5-flash-lite", FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.LOW)?.apiModelId)
        assertEquals(ThinkingLevel.MINIMAL, FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.LOW)?.thinkingLevel)

        assertNull(FirebaseGeminiAiProvider.specForReasoningLevel(ReasoningLevel.MEDIUM))
        assertTrue(FirebaseGeminiAiProvider.buildExecutionPlanForLevel(ReasoningLevel.MEDIUM, false).isEmpty())

        val highPlan = FirebaseGeminiAiProvider.buildExecutionPlanForLevel(ReasoningLevel.HIGH, explicitWebSearch = false)
        assertEquals(listOf("gemini-3.8-flash", "gemini-3.8-flash"), highPlan.map { it.spec.apiModelId })
        assertEquals(listOf(true, false), highPlan.map { it.enableWebSearch })
        assertEquals(listOf(false, false), highPlan.map { it.onlyOnPriorQuotaFailure })
        assertEquals(
            listOf(
                FirebaseGeminiAiProvider.SINGLE_LEVEL_PRIMARY_TIMEOUT_MS,
                FirebaseGeminiAiProvider.SINGLE_LEVEL_NO_SEARCH_RETRY_TIMEOUT_MS
            ),
            highPlan.map { it.firstChunkTimeoutMs }
        )
        assertTrue(highPlan.sumOf { it.firstChunkTimeoutMs } <= FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS)

        val highSearchPlan = FirebaseGeminiAiProvider.buildExecutionPlanForLevel(ReasoningLevel.HIGH, explicitWebSearch = true)
        assertEquals(1, highSearchPlan.size)
        assertEquals(true, highSearchPlan.single().enableWebSearch)
        assertEquals(FirebaseGeminiAiProvider.SINGLE_LEVEL_EXPLICIT_SEARCH_TIMEOUT_MS, highSearchPlan.single().firstChunkTimeoutMs)

        assertEquals(
            listOf(ReasoningLevel.LOW, ReasoningLevel.HIGH, ReasoningLevel.MAX),
            ReasoningLevel.eligibleLevels(isSignedIn = false)
        )
        assertEquals(
            listOf(ReasoningLevel.LOW, ReasoningLevel.MEDIUM, ReasoningLevel.HIGH, ReasoningLevel.MAX),
            ReasoningLevel.eligibleLevels(isSignedIn = true)
        )
        assertEquals(ReasoningLevel.MAX, ReasoningLevel.effectiveForAuth(ReasoningLevel.MEDIUM, isSignedIn = false))
        assertEquals(ReasoningLevel.MEDIUM, ReasoningLevel.effectiveForAuth(ReasoningLevel.MEDIUM, isSignedIn = true))
    }

    @Test
    fun `single-level plan retries same model without Google Search when Search attempt times out`() = runTest {
        val plan = FirebaseGeminiAiProvider.buildExecutionPlanForLevel(
            level = ReasoningLevel.MAX,
            explicitWebSearch = false
        )
        val attempted = mutableListOf<Pair<String, Boolean>>()

        val result = com.example.data.ai.StreamCascadeExecutor.executeChunks(
            candidates = plan.map { attempt ->
                com.example.data.ai.CascadeChunkCandidate(
                    modelId = attempt.spec.apiModelId,
                    firstChunkTimeoutMs = attempt.firstChunkTimeoutMs,
                    enableWebSearch = attempt.enableWebSearch,
                    onlyOnPriorQuotaFailure = attempt.onlyOnPriorQuotaFailure,
                    stream = {
                        flow {
                            if (attempt.enableWebSearch) {
                                // Simulate Search-enabled attempt stalling past 25s primary timeout
                                kotlinx.coroutines.delay(attempt.firstChunkTimeoutMs + 5_000L)
                            } else {
                                kotlinx.coroutines.delay(1_000L)
                                emit(com.example.data.ai.AiStreamChunk(text = "Răspuns reușit fără Search"))
                            }
                        }
                    }
                )
            },
            chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
            totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
            isCascadableFailure = { true },
            isQuotaFailure = { false },
            onDelta = { _, _ -> },
            onCandidateSelected = { candidate, _ ->
                attempted.add(candidate.modelId to candidate.enableWebSearch)
            }
        )

        assertEquals(
            listOf(
                "gemini-4-hydrogen" to true,
                "gemini-4-hydrogen" to false
            ),
            attempted
        )
        assertEquals("gemini-4-hydrogen", result.modelUsed)
        assertEquals("Răspuns reușit fără Search", result.fullText)
    }

    @Test
    fun `backend url validation requires https except loopback and provider rejects missing config or auth`() = runTest {
        assertNull(BackendQwenAiProvider.validateBaseUrl(""))
        assertNull(BackendQwenAiProvider.validateBaseUrl("http://example.com"))
        assertEquals(
            "https://qelion-qwen-backend.example.workers.dev",
            BackendQwenAiProvider.validateBaseUrl("https://qelion-qwen-backend.example.workers.dev/")
        )
        assertEquals(
            "http://127.0.0.1:8787",
            BackendQwenAiProvider.validateBaseUrl("http://127.0.0.1:8787/")
        )

        val unconfigured = BackendQwenAiProvider(
            context = Application(),
            baseUrlProvider = { "" },
            idTokenProvider = { "id-tok" },
            appCheckTokenProvider = { "app-tok" },
            stringResolver = ::testStringResolver
        )
        val unconfiguredErr = runCatching {
            unconfigured.streamReply(null, emptyList(), "Salut").toList()
        }.exceptionOrNull() as? AiProviderException
        assertNotNull(unconfiguredErr)
        assertEquals("BACKEND_NOT_CONFIGURED", unconfiguredErr?.message)

        val guestBlocked = BackendQwenAiProvider(
            context = Application(),
            baseUrlProvider = { "https://qelion.example.workers.dev" },
            idTokenProvider = { null },
            appCheckTokenProvider = { "app-tok" },
            stringResolver = ::testStringResolver
        )
        val guestErr = runCatching {
            guestBlocked.streamReply(null, emptyList(), "Salut").toList()
        }.exceptionOrNull() as? AiProviderException
        assertNotNull(guestErr)
        assertEquals("REQUIRES_GOOGLE_AUTH", guestErr?.message)
    }

    private fun readHttpRequest(socket: java.net.Socket): Triple<String?, String?, String> {
        val input = socket.getInputStream()
        val raw = java.io.ByteArrayOutputStream()
        val headerEndBytes = "\r\n\r\n".toByteArray(StandardCharsets.US_ASCII)
        var headerEndIndex = -1
        val singleByte = ByteArray(1)
        while (headerEndIndex < 0) {
            val b = input.read()
            if (b < 0) break
            singleByte[0] = b.toByte()
            raw.write(singleByte)
            val arr = raw.toByteArray()
            if (arr.size >= 4 &&
                arr[arr.size - 4] == headerEndBytes[0] &&
                arr[arr.size - 3] == headerEndBytes[1] &&
                arr[arr.size - 2] == headerEndBytes[2] &&
                arr[arr.size - 1] == headerEndBytes[3]
            ) {
                headerEndIndex = arr.size
            }
        }
        val headersText = String(raw.toByteArray(), StandardCharsets.UTF_8)
        var authHeader: String? = null
        var appCheckHeader: String? = null
        var contentLength = 0
        for (line in headersText.split("\r\n")) {
            if (line.startsWith("Authorization:", ignoreCase = true)) {
                authHeader = line.substringAfter(':').trim()
            } else if (line.startsWith("X-Firebase-AppCheck:", ignoreCase = true)) {
                appCheckHeader = line.substringAfter(':').trim()
            } else if (line.startsWith("Content-Length:", ignoreCase = true)) {
                contentLength = line.substringAfter(':').trim().toIntOrNull() ?: 0
            }
        }
        val bodyBytes = ByteArray(contentLength)
        var readTotal = 0
        while (readTotal < contentLength) {
            val n = input.read(bodyBytes, readTotal, contentLength - readTotal)
            if (n < 0) break
            readTotal += n
        }
        return Triple(authHeader, appCheckHeader, String(bodyBytes, 0, readTotal, StandardCharsets.UTF_8))
    }

    @Test
    fun `backend qwen provider streams SSE deltas with auth headers and ignores ping heartbeats`() = runTest {
        val server = ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).apply {
            soTimeout = 5_000
        }
        val executor = Executors.newSingleThreadExecutor()
        var capturedAuthHeader: String? = null
        var capturedAppCheckHeader: String? = null
        var capturedBody = ""

        val acceptFuture = executor.submit<Unit> {
            server.accept().use { socket ->
                val (auth, appCheck, body) = readHttpRequest(socket)
                capturedAuthHeader = auth
                capturedAppCheckHeader = appCheck
                capturedBody = body

                val ssePayload = buildString {
                    append(": ping\n\n")
                    append("event: meta\n")
                    append("data: {\"provider\":\"openrouter\",\"officialName\":\"Qwen3.8 27B (OpenRouter)\"}\n\n")
                    append("event: delta\n")
                    append("data: {\"text\":\"Salut \"}\n\n")
                    append(": ping\n\n")
                    append("event: delta\n")
                    append("data: {\"text\":\"din Qwen!\"}\n\n")
                    append("event: done\n")
                    append("data: {\"modelUsed\":\"Qwen3.8 27B (OpenRouter)\"}\n\n")
                }
                val httpResponse = buildString {
                    append("HTTP/1.1 200 OK\r\n")
                    append("Content-Type: text/event-stream; charset=utf-8\r\n")
                    append("Connection: close\r\n\r\n")
                    append(ssePayload)
                }
                socket.getOutputStream().write(httpResponse.toByteArray(StandardCharsets.UTF_8))
                socket.getOutputStream().flush()
            }
        }

        try {
            val provider = BackendQwenAiProvider(
                context = Application(),
                baseUrlProvider = { "http://127.0.0.1:${server.localPort}" },
                idTokenProvider = { "firebase-id-token-abc" },
                appCheckTokenProvider = { "app-check-token-xyz" },
                stringResolver = ::testStringResolver
            )

            val events = provider.streamReply(
                referenceContext = null,
                history = listOf(ContextTurn(com.example.domain.model.MessageRole.USER, "Întrebare anterioară")),
                userPrompt = "Test Qwen",
                includeDeveloperIntroQuestion = false,
                reasoningLevel = ReasoningLevel.MEDIUM
            ).toList()

            acceptFuture.get(5, TimeUnit.SECONDS)
            assertEquals("Bearer firebase-id-token-abc", capturedAuthHeader)
            assertEquals("app-check-token-xyz", capturedAppCheckHeader)
            assertTrue(capturedBody.contains("\"reasoningLevel\":\"medium\""))
            assertTrue(capturedBody.contains("\"userPrompt\":\"Test Qwen\""))

            assertEquals(
                listOf(
                    AiStreamEvent.Delta("Salut ", null),
                    AiStreamEvent.Delta("Salut din Qwen!", null),
                    AiStreamEvent.Completed("Salut din Qwen!", "Qwen3.8 27B (OpenRouter)", null)
                ),
                events
            )
        } finally {
            server.close()
            executor.shutdownNow()
        }
    }

    @Test
    fun `backend qwen provider maps MEDIUM_TIER_QUOTA_EXHAUSTED SSE error to quota failure`() = runTest {
        val server = ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).apply {
            soTimeout = 5_000
        }
        val executor = Executors.newSingleThreadExecutor()

        val acceptFuture = executor.submit<Unit> {
            server.accept().use { socket ->
                readHttpRequest(socket)
                val ssePayload = "event: error\ndata: {\"code\":\"MEDIUM_TIER_QUOTA_EXHAUSTED\",\"allQuotaExhausted\":true,\"message\":\"Limită atinsă\"}\n\n"
                val httpResponse = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n$ssePayload"
                socket.getOutputStream().write(httpResponse.toByteArray(StandardCharsets.UTF_8))
                socket.getOutputStream().flush()
            }
        }

        try {
            val provider = BackendQwenAiProvider(
                context = Application(),
                baseUrlProvider = { "http://127.0.0.1:${server.localPort}" },
                idTokenProvider = { "id-tok" },
                appCheckTokenProvider = { "app-tok" },
                stringResolver = ::testStringResolver
            )

            val thrown = runCatching {
                provider.streamReply(null, emptyList(), "Test", false, ReasoningLevel.MEDIUM).toList()
            }.exceptionOrNull() as? AiProviderException
            acceptFuture.get(5, TimeUnit.SECONDS)

            assertNotNull(thrown)
            assertTrue(thrown!!.isQuotaFailure)
            assertEquals(
                "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua.",
                thrown.message
            )
        } finally {
            server.close()
            executor.shutdownNow()
        }
    }

    @Test
    fun `routed provider enforces Google Sign-In for Medium and maps single vs all-plan quota messages`() = runTest {
        var now = 1_000L
        var signedIn = false
        val geminiCalls = mutableListOf<ReasoningLevel>()
        val qwenCalls = mutableListOf<ReasoningLevel>()
        val failingQuotaLevels = mutableSetOf<ReasoningLevel>()

        val fakeGemini = object : AiProvider {
            override fun supportsWebSearch(reasoningLevel: ReasoningLevel): Boolean =
                reasoningLevel != ReasoningLevel.MEDIUM

            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = streamReply(
                referenceContext, history, userPrompt, includeDeveloperIntroQuestion, ReasoningLevel.DEFAULT
            )

            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean,
                reasoningLevel: ReasoningLevel
            ): Flow<AiStreamEvent> = flow {
                geminiCalls.add(reasoningLevel)
                if (reasoningLevel in failingQuotaLevels) {
                    throw AiProviderException("quota", isQuotaFailure = true)
                }
                emit(AiStreamEvent.Delta("OK"))
                emit(AiStreamEvent.Completed("OK", reasoningLevel.name))
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        val fakeQwen = object : AiProvider {
            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = flow {
                qwenCalls.add(ReasoningLevel.MEDIUM)
                if (ReasoningLevel.MEDIUM in failingQuotaLevels) {
                    throw AiProviderException("medium quota", isQuotaFailure = true)
                }
                emit(AiStreamEvent.Delta("Qwen OK"))
                emit(AiStreamEvent.Completed("Qwen OK", "Qwen3.8 27B (Groq)"))
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        val tracker = QuotaExhaustionTracker(cooldownMs = 60_000L, nowMs = { now })
        val routed = RoutedQelionAiProvider(
            context = Application(),
            geminiProvider = fakeGemini,
            mediumQwenProvider = fakeQwen,
            isSignedInProvider = { signedIn },
            quotaTracker = tracker,
            stringResolver = ::testStringResolver
        )

        // Guest cannot access MEDIUM
        val guestMediumErr = runCatching {
            routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.MEDIUM).toList()
        }.exceptionOrNull() as? AiProviderException
        assertEquals("REQUIRES_GOOGLE_AUTH", guestMediumErr?.message)
        assertTrue(qwenCalls.isEmpty())

        // Guest quota on MAX while LOW/HIGH remain available -> specific message
        failingQuotaLevels.add(ReasoningLevel.MAX)
        val singleGuestQuotaErr = runCatching {
            routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.MAX).toList()
        }.exceptionOrNull() as? AiProviderException
        assertEquals(
            "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua.",
            singleGuestQuotaErr?.message
        )

        // Guest quota on ALL eligible Gemini levels -> all-plans message
        failingQuotaLevels.add(ReasoningLevel.HIGH)
        failingQuotaLevels.add(ReasoningLevel.LOW)
        runCatching { routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.HIGH).toList() }
        val allGuestQuotaErr = runCatching {
            routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.LOW).toList()
        }.exceptionOrNull() as? AiProviderException
        assertEquals(
            "Ai atins limita de utilizare a planului tău. Încearcă din nou mai târziu.",
            allGuestQuotaErr?.message
        )

        // Sign in with Google: now MEDIUM is eligible and works, and clearing quota works
        signedIn = true
        val mediumEvents = routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.MEDIUM).toList()
        assertEquals(listOf(ReasoningLevel.MEDIUM), qwenCalls)
        assertTrue(mediumEvents.last() is AiStreamEvent.Completed)

        // Once MEDIUM also hits quota -> all 4 signed-in levels exhausted -> all-plans message
        failingQuotaLevels.add(ReasoningLevel.MEDIUM)
        val allSignedInErr = runCatching {
            routed.streamReply(null, emptyList(), "Salut", false, ReasoningLevel.MEDIUM).toList()
        }.exceptionOrNull() as? AiProviderException
        assertEquals(
            "Ai atins limita de utilizare a planului tău. Încearcă din nou mai târziu.",
            allSignedInErr?.message
        )
    }

    @Test
    fun `viewModel persists reasoning level, blocks Medium for guest, and never downgrades on quota error`() = runTest {
        val prefs = InMemoryAppPreferences()
        val recordedLevels = mutableListOf<ReasoningLevel>()
        val quotaProvider = object : AiProvider {
            override fun supportsWebSearch(reasoningLevel: ReasoningLevel): Boolean =
                reasoningLevel != ReasoningLevel.MEDIUM

            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = streamReply(
                referenceContext, history, userPrompt, includeDeveloperIntroQuestion, ReasoningLevel.DEFAULT
            )

            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean,
                reasoningLevel: ReasoningLevel
            ): Flow<AiStreamEvent> = flow {
                recordedLevels.add(reasoningLevel)
                throw AiProviderException(
                    "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua.",
                    isQuotaFailure = true
                )
            }

            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }

        // Guest session
        val guestVm = ChatViewModel(
            application = Application(),
            repository = InMemoryRepo(),
            aiProvider = quotaProvider,
            documentExtractor = NoOpExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs,
            isSignedIn = false,
            stringResolver = ::testStringResolver
        )
        advanceUntilIdle()
        assertFalse(guestVm.uiState.value.isSignedIn)
        assertEquals(ReasoningLevel.MAX, guestVm.uiState.value.selectedReasoningLevel)

        // Guest cannot select MEDIUM
        guestVm.selectReasoningLevel(ReasoningLevel.MEDIUM)
        assertEquals(ReasoningLevel.MAX, guestVm.uiState.value.selectedReasoningLevel)

        // Guest selects HIGH, sends message, hits quota -> HIGH MUST NOT auto-downgrade
        guestVm.selectReasoningLevel(ReasoningLevel.HIGH)
        assertEquals(ReasoningLevel.HIGH, prefs.getSelectedReasoningLevel())
        guestVm.sendMessage(overridePrompt = "Test cotă")
        advanceUntilIdle()
        assertEquals(listOf(ReasoningLevel.HIGH), recordedLevels)
        assertEquals(ReasoningLevel.HIGH, guestVm.uiState.value.selectedReasoningLevel)
        assertEquals(
            "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua.",
            guestVm.uiState.value.generationError
        )

        // Signed-in session with configured backend can select & persist MEDIUM
        val signedInVm = ChatViewModel(
            application = Application(),
            repository = InMemoryRepo(),
            aiProvider = quotaProvider,
            documentExtractor = NoOpExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs,
            isSignedIn = true,
            isMediumBackendConfigured = true,
            stringResolver = ::testStringResolver
        )
        advanceUntilIdle()
        assertTrue(signedInVm.uiState.value.isSignedIn)
        signedInVm.selectReasoningLevel(ReasoningLevel.MEDIUM)
        assertEquals(ReasoningLevel.MEDIUM, signedInVm.uiState.value.selectedReasoningLevel)
        assertEquals(ReasoningLevel.MEDIUM, prefs.getSelectedReasoningLevel())

        // Signed-in session when Cloudflare backend URL is not configured resets stale MEDIUM -> MAX
        val unconfiguredVm = ChatViewModel(
            application = Application(),
            repository = InMemoryRepo(),
            aiProvider = quotaProvider,
            documentExtractor = NoOpExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs,
            isSignedIn = true,
            isMediumBackendConfigured = false,
            stringResolver = ::testStringResolver
        )
        advanceUntilIdle()
        assertFalse(unconfiguredVm.uiState.value.isMediumBackendConfigured)
        assertEquals(ReasoningLevel.MAX, unconfiguredVm.uiState.value.selectedReasoningLevel)
        assertEquals(ReasoningLevel.MAX, prefs.getSelectedReasoningLevel())
        unconfiguredVm.selectReasoningLevel(ReasoningLevel.MEDIUM)
        assertEquals(ReasoningLevel.MAX, unconfiguredVm.uiState.value.selectedReasoningLevel)
    }

    private class InMemoryAppPreferences : AppPreferences {
        private var startupDestination = StartupDestination.NEW_CHAT
        private var startupChoiceCompleted = true
        private var devIntroShown = true
        private var authScreenSeen = true
        private var requestsCount = 0
        private var askedNotif = false
        private var reasoningLevel = ReasoningLevel.DEFAULT

        override fun getStartupDestination() = startupDestination
        override fun setStartupDestination(destination: StartupDestination) { startupDestination = destination }
        override fun hasCompletedStartupChoice() = startupChoiceCompleted
        override fun markStartupChoiceCompleted() { startupChoiceCompleted = true }
        override fun hasShownDeveloperIntroPrompt() = devIntroShown
        override fun markDeveloperIntroPromptShown() { devIntroShown = true }
        override fun hasSeenAuthScreen() = authScreenSeen
        override fun markAuthScreenSeen() { authScreenSeen = true }
        override fun getSentRequestsCount() = requestsCount
        override fun incrementAndGetRequestCount() = ++requestsCount
        override fun hasAskedNotificationPermission() = askedNotif
        override fun markNotificationPermissionAsked() { askedNotif = true }
        override fun getSelectedReasoningLevel() = reasoningLevel
        override fun setSelectedReasoningLevel(level: ReasoningLevel) { reasoningLevel = level }
    }

    private class InMemoryRepo : ConversationRepository {
        private val conversations = MutableStateFlow<List<Conversation>>(emptyList())
        private val messages = MutableStateFlow<List<ChatMessage>>(emptyList())
        private val facts = MutableStateFlow<List<MemoryFact>>(emptyList())

        override fun observeConversations(): Flow<List<Conversation>> = conversations
        override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> =
            messages.map { list -> list.filter { it.conversationId == conversationId } }
        override fun observeMemoryFacts(): Flow<List<MemoryFact>> = facts

        override suspend fun createConversation(title: String): Result<Conversation> {
            val conv = Conversation(UUID.randomUUID().toString(), title, 1L, 1L)
            conversations.value = listOf(conv) + conversations.value
            return Result.success(conv)
        }

        override suspend fun getConversation(conversationId: String): Result<Conversation?> =
            Result.success(conversations.value.firstOrNull { it.id == conversationId })

        override suspend fun renameConversation(conversationId: String, newTitle: String) = Result.success(Unit)
        override suspend fun deleteConversation(conversationId: String) = Result.success(Unit)

        override suspend fun saveMessage(message: ChatMessage): Result<Unit> {
            messages.value = messages.value.filterNot { it.id == message.id } + message
            return Result.success(Unit)
        }

        override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> {
            messages.value = messages.value.filterNot { it.id == messageId }
            return Result.success(Unit)
        }

        override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> =
            Result.success(messages.value.filter { it.conversationId == conversationId })

        override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> = Result.success(facts.value)
        override suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?) = Result.success(Unit)
        override suspend fun deleteMemoryFact(factId: String) = Result.success(Unit)
        override suspend fun updateConversationSummary(conversationId: String, summary: String?) = Result.success(Unit)
    }

    private class NoOpExtractor : DocumentExtractor {
        override suspend fun extract(uri: Uri): DocumentExtractionResult =
            DocumentExtractionResult.Error("No-op")
    }
}
