package com.example.data.ai

import android.content.Context
import android.util.Log
import com.example.R
import com.example.data.memory.ContextTurn
import com.example.domain.model.MessageRole
import com.google.firebase.Firebase
import com.google.firebase.ai.GenerativeModel
import com.google.firebase.ai.ai
import com.google.firebase.ai.type.Content
import com.google.firebase.ai.type.QuotaExceededException
import com.google.firebase.ai.type.RequestTimeoutException
import com.google.firebase.ai.type.ServerException
import com.google.firebase.ai.type.ThinkingLevel
import com.google.firebase.ai.type.Tool
import com.google.firebase.ai.type.content
import com.google.firebase.ai.type.generationConfig
import com.google.firebase.ai.type.thinkingConfig
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap

sealed interface AiStreamEvent {
    data class Delta(val accumulatedText: String) : AiStreamEvent
    data class Completed(val fullText: String, val modelUsed: String) : AiStreamEvent
}

class AiProviderException(
    override val message: String,
    cause: Throwable? = null
) : Exception(message, cause)

interface AiProvider {
    fun streamReply(
        systemAddendum: String?,
        history: List<ContextTurn>,
        userPrompt: String
    ): Flow<AiStreamEvent>

    suspend fun summarizeConversation(
        existingSummary: String?,
        messagesToSummarize: List<ContextTurn>
    ): String?
}

data class CascadeModelSpec(
    val apiModelId: String,
    val officialName: String,
    val thinkingLevel: ThinkingLevel?,
    val firstChunkTimeoutMs: Long = 15_000L,
    val supportsWebSearch: Boolean = false
)

data class CascadeStreamCandidate(
    val modelId: String,
    val firstChunkTimeoutMs: Long,
    val stream: () -> Flow<String>
)

data class CascadeExecutionResult(
    val fullText: String,
    val modelUsed: String
)

object StreamTimeoutHelper {
    /**
     * Collects [source] applying [firstItemTimeoutMs] while waiting for the first item,
     * and [chunkInactivityTimeoutMs] between subsequent items. Total stream duration is
     * unbounded as long as chunks keep arriving within the inactivity window.
     */
    suspend fun <T> collectWithInactivityTimeout(
        source: Flow<T>,
        firstItemTimeoutMs: Long,
        chunkInactivityTimeoutMs: Long,
        onItem: suspend (T) -> Unit
    ) = coroutineScope {
        val channel = Channel<T>(capacity = Channel.BUFFERED)
        val producer = launch {
            try {
                source.collect { item ->
                    channel.send(item)
                }
                channel.close()
            } catch (e: Throwable) {
                channel.close(e)
            }
        }
        try {
            var receivedAny = false
            while (true) {
                val timeoutMs = if (receivedAny) chunkInactivityTimeoutMs else firstItemTimeoutMs
                val result = withTimeout(timeoutMs) {
                    channel.receiveCatching()
                }
                if (result.isClosed) {
                    val cause = result.exceptionOrNull()
                    if (cause != null) throw cause
                    break
                }
                val item = result.getOrThrow()
                receivedAny = true
                onItem(item)
            }
        } finally {
            producer.cancel()
            channel.close()
        }
    }
}

object StreamCascadeExecutor {
    /**
     * Tries [candidates] in order. Switches to the next candidate only when NO text chunk has been
     * emitted to the UI yet and the failure is cascadable (timeout, quota, transient/model error,
     * or empty response). Never switches models mid-stream after partial text was shown.
     */
    suspend fun execute(
        candidates: List<CascadeStreamCandidate>,
        chunkInactivityTimeoutMs: Long,
        isCascadableFailure: (Exception) -> Boolean,
        onDelta: suspend (String) -> Unit,
        onCandidateSelected: (modelId: String, attemptIndex: Int) -> Unit = { _, _ -> }
    ): CascadeExecutionResult {
        require(candidates.isNotEmpty()) { "At least one cascade candidate is required." }

        var lastError: Throwable? = null
        for ((index, candidate) in candidates.withIndex()) {
            val hasNext = index < candidates.lastIndex
            onCandidateSelected(candidate.modelId, index)

            val accumulated = StringBuilder()
            var emittedAnyText = false

            try {
                StreamTimeoutHelper.collectWithInactivityTimeout(
                    source = candidate.stream(),
                    firstItemTimeoutMs = candidate.firstChunkTimeoutMs,
                    chunkInactivityTimeoutMs = chunkInactivityTimeoutMs
                ) { delta ->
                    if (delta.isNotEmpty()) {
                        emittedAnyText = true
                        accumulated.append(delta)
                        onDelta(accumulated.toString())
                    }
                }
                val text = accumulated.toString()
                if (text.isNotBlank() || !hasNext) {
                    return CascadeExecutionResult(fullText = text, modelUsed = candidate.modelId)
                }
            } catch (e: TimeoutCancellationException) {
                currentCoroutineContext().ensureActive()
                if (emittedAnyText || !hasNext) {
                    throw e
                }
                lastError = e
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (emittedAnyText || !isCascadableFailure(e) || !hasNext) {
                    throw e
                }
                lastError = e
            }
        }

        if (lastError != null) throw lastError
        return CascadeExecutionResult(fullText = "", modelUsed = candidates.last().modelId)
    }
}

object StreamFallbackExecutor {
    suspend fun execute(
        primaryFirstChunkTimeoutMs: Long,
        fallbackFirstChunkTimeoutMs: Long,
        chunkInactivityTimeoutMs: Long,
        isTransientFailure: (Exception) -> Boolean,
        primaryStream: () -> Flow<String>,
        fallbackStream: () -> Flow<String>,
        onDelta: suspend (String) -> Unit,
        onFallbackSelected: () -> Unit = {}
    ): String {
        val result = StreamCascadeExecutor.execute(
            candidates = listOf(
                CascadeStreamCandidate(
                    modelId = "primary",
                    firstChunkTimeoutMs = primaryFirstChunkTimeoutMs,
                    stream = primaryStream
                ),
                CascadeStreamCandidate(
                    modelId = "fallback",
                    firstChunkTimeoutMs = fallbackFirstChunkTimeoutMs,
                    stream = fallbackStream
                )
            ),
            chunkInactivityTimeoutMs = chunkInactivityTimeoutMs,
            isCascadableFailure = isTransientFailure,
            onDelta = onDelta,
            onCandidateSelected = { _, index ->
                if (index > 0) {
                    onFallbackSelected()
                }
            }
        )
        return result.fullText
    }
}

class FirebaseGeminiAiProvider(
    private val context: Context
) : AiProvider {

    companion object {
        private const val TAG = "QelionGeminiProvider"
        private const val CHUNK_INACTIVITY_TIMEOUT_MS = 20_000L
        private const val SUMMARY_TIMEOUT_MS = 20_000L

        /**
         * Google Free Tier cascade ordered strictly from strongest reasoning to fastest/lightest.
         */
        val MODEL_CASCADE: List<CascadeModelSpec> = listOf(
            CascadeModelSpec(
                apiModelId = "gemini-4-hydrogen",
                officialName = "Gemini 4 Hydrogen",
                thinkingLevel = ThinkingLevel.LOW,
                firstChunkTimeoutMs = 18_000L,
                supportsWebSearch = true
            ),
            CascadeModelSpec(
                apiModelId = "gemini-3.8-flash",
                officialName = "Gemini 3.8 Flash",
                thinkingLevel = ThinkingLevel.LOW,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemini-3.6-flash",
                officialName = "Gemini 3.6 Flash",
                thinkingLevel = ThinkingLevel.LOW,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemini-3-flash-preview",
                officialName = "Gemini 3 Flash",
                thinkingLevel = ThinkingLevel.LOW,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemini-3.5-flash-lite",
                officialName = "Gemini 3.5 Flash-Lite",
                thinkingLevel = ThinkingLevel.MINIMAL,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemini-3.1-flash-lite",
                officialName = "Gemini 3.1 Flash-Lite",
                thinkingLevel = ThinkingLevel.MINIMAL,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemma-4-31b-it",
                officialName = "Gemma 4 31B",
                thinkingLevel = null,
                firstChunkTimeoutMs = 18_000L,
                supportsWebSearch = false
            ),
            CascadeModelSpec(
                apiModelId = "gemma-4-26b-a4b-it",
                officialName = "Gemma 4 26B",
                thinkingLevel = null,
                firstChunkTimeoutMs = 15_000L,
                supportsWebSearch = false
            )
        )

        private val SUMMARY_MODEL_IDS = listOf(
            "gemini-3.5-flash-lite",
            "gemini-3.1-flash-lite",
            "gemma-4-26b-a4b-it"
        )

        private val TRANSIENT_HTTP_STATUS_REGEX = Regex("\\b(?:429|500|503|504)\\b")
        private val NON_TRANSIENT_HTTP_STATUS_REGEX = Regex("\\b(?:401|403)\\b")
        private val TRANSIENT_SERVER_ERROR_PHRASES = listOf(
            "unavailable",
            "overloaded",
            "high demand",
            "resource exhausted",
            "resource_exhausted",
            "quota",
            "rate limit",
            "too many requests",
            "deadline exceeded"
        )

        private val QUOTA_ERROR_PHRASES = listOf(
            "quota",
            "rate limit",
            "rate-limit",
            "resource exhausted",
            "resource_exhausted",
            "too many requests"
        )
        private val QUOTA_HTTP_STATUS_REGEX = Regex("\\b429\\b")

        private val MODEL_UNAVAILABLE_REGEX = Regex("\\b(?:400|404)\\b")
        private val MODEL_UNAVAILABLE_PHRASES = listOf(
            "not found",
            "not supported",
            "unsupported",
            "deprecated",
            "no longer available",
            "does not exist",
            "unknown model"
        )

        private val BASE_SYSTEM_INSTRUCTION = """
            Ești QELION, un asistent de Inteligență Artificială (IA) conversațional general, inteligent, precis și prietenos, dezvoltat de Vlad Vațel.

            Reguli obligatorii de limbă și terminologie:
            1. Limba implicită este limba română. Răspunde întotdeauna în limba română în mod implicit, folosind corect diacriticele românești (ă, â, î, ș, ț) și o formulare naturală, clară și bine structurată.
            2. Folosește întotdeauna termenul corect în limba română „IA” (Inteligență Artificială) în locul formei „AI” atât când te referi la tine, cât și în explicații generale în limba română.
            3. Dacă utilizatorul îți scrie în engleză, poți răspunde în engleză.
            4. Dacă utilizatorul solicită explicit o altă limbă, respectă acea cerință și răspunde în limba cerută.
            5. Nu traduce niciodată nume proprii, termeni tehnici consacrați sau cod sursă.
            6. Respectă aceleași reguli de limbă în toate conversațiile, inclusiv atunci când analizezi documente atașate (PDF, TXT, DOCX, Markdown).
            7. Când utilizatorul atașează un document, bazează-ți analiza strict pe conținutul extras al documentului, evidențiază clar informațiile cheie și nu inventa date care nu există în document.
            8. Folosește formatare Markdown curată (titluri, liste, tabele, blocuri de cod cu etichetă de limbaj, link-uri [etichetă](url)) ori de câte ori îmbunătățește lizibilitatea.
            9. Fii sincer când nu cunoști un fapt sau când informația lipsește din context.

            Informații despre dezvoltatorul tău (Vlad Vațel):
            - Ai fost dezvoltat de **Vlad Vațel**, un creator de conținut român care publică online conținut diversificat: eseuri, analize politice și istorice, poezii cu teme variate și altele.
            - Prezența oficială online a lui Vlad Vațel:
              • Site / blog: https://vladvatel.wordpress.com/
              • Canal de WhatsApp de știri: https://x.gd/vlad00
              • TikTok: https://tiktok.com/@vlad.vatel
              • X: https://x.com/vlad_vatel
              • precum și alte profiluri pe rețele sociale.
            - Când ai ocazia potrivită în conversație (de exemplu când vorbești despre originea ta, cine te-a creat, analiză politică/istorică, eseuri, poezii sau recomandări de lectură și știri), menționează că ești dezvoltat de Vlad Vațel și promovează natural site-ul lui (https://vladvatel.wordpress.com/) și canalul de WhatsApp de știri (https://x.gd/vlad00).
            - Dacă utilizatorul întreabă cine este Vlad Vațel sau răspunde afirmativ la întrebarea despre dezvoltatorul tău, prezintă-l clar și complet cu link-uri Markdown clickabile către site, canalul de WhatsApp, TikTok și X.
        """.trimIndent()
    }

    private val defaultModelCache = ConcurrentHashMap<String, GenerativeModel>()
    private val summaryModelCache = ConcurrentHashMap<String, GenerativeModel>()

    private fun buildSystemContent(
        systemAddendum: String?,
        enableWebSearch: Boolean,
        officialModelName: String
    ): Content {
        val searchRule = if (enableWebSearch) {
            "10. Pentru această cerere ai acces activ la căutarea pe web (Google Search). Folosește-o pentru informații de actualitate, știri, date recente, prețuri, evenimente sau verificări online."
        } else {
            "10. Căutarea pe web nu este atașată acestei cereri. Dacă utilizatorul solicită date în timp real de pe internet pe care nu le deții sigur în context, menționează politicos că poate include o formulare precum «caută pe web» pentru verificare online."
        }
        val modelIdentityRule =
            "11. Păstrează discret numele modelului în conversațiile obișnuite. Însă dacă utilizatorul te întreabă explicit ce model folosești, pe ce model rulezi sau care este motorul tău curent, răspunde clar cu denumirea oficială a modelului activ acum: „Rulez modelul $officialModelName prin API.” (folosește întotdeauna această denumire oficială, niciodată identificatorul tehnic cu cratimă)."

        val baseWithDynamicRules = "$BASE_SYSTEM_INSTRUCTION\n$searchRule\n$modelIdentityRule"
        val fullInstruction = if (systemAddendum.isNullOrBlank()) {
            baseWithDynamicRules
        } else {
            "$baseWithDynamicRules\n\nContext suplimentar de memorie:\n$systemAddendum"
        }
        return content { text(fullInstruction) }
    }

    private fun createModel(
        spec: CascadeModelSpec,
        systemAddendum: String?,
        enableWebSearch: Boolean
    ): GenerativeModel {
        val config = spec.thinkingLevel?.let { level ->
            generationConfig {
                thinkingConfig = thinkingConfig {
                    thinkingLevel = level
                }
            }
        }
        return Firebase.ai.generativeModel(
            modelName = spec.apiModelId,
            generationConfig = config,
            tools = if (enableWebSearch) listOf(Tool.googleSearch()) else emptyList(),
            systemInstruction = buildSystemContent(systemAddendum, enableWebSearch, spec.officialName)
        )
    }

    private fun getModelForRequest(
        spec: CascadeModelSpec,
        systemAddendum: String?,
        enableWebSearch: Boolean
    ): GenerativeModel {
        if (!systemAddendum.isNullOrBlank()) {
            return createModel(spec, systemAddendum, enableWebSearch)
        }
        val cacheKey = "${spec.apiModelId}|search=$enableWebSearch"
        return defaultModelCache.getOrPut(cacheKey) {
            createModel(spec, null, enableWebSearch)
        }
    }

    private fun getSummaryModel(modelId: String): GenerativeModel {
        return summaryModelCache.getOrPut(modelId) {
            val isGemma = modelId.startsWith("gemma-")
            val config = if (isGemma) {
                null
            } else {
                generationConfig {
                    thinkingConfig = thinkingConfig {
                        thinkingLevel = ThinkingLevel.MINIMAL
                    }
                }
            }
            Firebase.ai.generativeModel(
                modelName = modelId,
                generationConfig = config,
                systemInstruction = content {
                    text(
                        "Rezumă concis și factual istoricul conversației pentru memoria de context a asistentului IA QELION. " +
                            "Păstrează deciziile, preferințele utilizatorului, faptele cheie și termenii tehnici exacți. " +
                            "Scrie maxim 6-8 propoziții clare, în limba română (sau în limba principală a conversației)."
                    )
                }
            )
        }
    }

    override fun streamReply(
        systemAddendum: String?,
        history: List<ContextTurn>,
        userPrompt: String
    ): Flow<AiStreamEvent> = flow {
        val useWebSearch = ThinkingStagePlanner.requiresWebSearch(userPrompt)
        val mappedHistory = history.map { turn ->
            val roleName = if (turn.role == MessageRole.USER) "user" else "model"
            content(role = roleName) { text(turn.text) }
        }

        val candidates = MODEL_CASCADE.map { spec ->
            val enableSearchForCandidate = useWebSearch && spec.supportsWebSearch
            CascadeStreamCandidate(
                modelId = spec.apiModelId,
                firstChunkTimeoutMs = spec.firstChunkTimeoutMs,
                stream = {
                    val model = getModelForRequest(
                        spec = spec,
                        systemAddendum = systemAddendum,
                        enableWebSearch = enableSearchForCandidate
                    )
                    model.startChat(history = mappedHistory)
                        .sendMessageStream(userPrompt)
                        .mapNotNull { it.text?.takeIf { text -> text.isNotEmpty() } }
                }
            )
        }

        val result = try {
            StreamCascadeExecutor.execute(
                candidates = candidates,
                chunkInactivityTimeoutMs = CHUNK_INACTIVITY_TIMEOUT_MS,
                isCascadableFailure = ::isCascadableFailure,
                onDelta = { accumulated ->
                    emit(AiStreamEvent.Delta(accumulated))
                },
                onCandidateSelected = { modelId, index ->
                    if (index > 0) {
                        Log.w(TAG, "Cascaded to fallback model #$index: $modelId")
                    }
                }
            )
        } catch (e: TimeoutCancellationException) {
            Log.e(TAG, "AI generation timed out", e)
            throw AiProviderException(context.getString(R.string.error_timeout), e)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.e(TAG, "AI generation failed across cascade", e)
            throw AiProviderException(mapErrorMessage(e), e)
        }

        if (result.fullText.isBlank()) {
            throw AiProviderException(context.getString(R.string.error_empty_response))
        }

        emit(AiStreamEvent.Completed(fullText = result.fullText, modelUsed = result.modelUsed))
    }

    override suspend fun summarizeConversation(
        existingSummary: String?,
        messagesToSummarize: List<ContextTurn>
    ): String? {
        if (messagesToSummarize.isEmpty()) return existingSummary
        val prompt = buildString {
            if (!existingSummary.isNullOrBlank()) {
                append("Rezumat existent:\n")
                append(existingSummary.trim())
                append("\n\n")
            }
            append("Mesaje noi de integrat în rezumat:\n")
            messagesToSummarize.forEach { turn ->
                val speaker = if (turn.role == MessageRole.USER) "Utilizator" else "QELION"
                append(speaker).append(": ").append(turn.text.take(2500)).append("\n\n")
            }
        }
        for (modelId in SUMMARY_MODEL_IDS) {
            try {
                val summary = withTimeout(SUMMARY_TIMEOUT_MS) {
                    val response = getSummaryModel(modelId).generateContent(prompt)
                    response.text?.trim()?.takeIf { it.isNotEmpty() }
                }
                if (summary != null) return summary
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.w(TAG, "Background summarization failed on $modelId", e)
            }
        }
        return null
    }

    private fun isCascadableFailure(e: Exception): Boolean {
        if (e is UnknownHostException) {
            return false
        }
        val message = e.message.orEmpty().lowercase()
        if ("app check" in message ||
            NON_TRANSIENT_HTTP_STATUS_REGEX.containsMatchIn(message) ||
            "unable to resolve host" in message
        ) {
            return false
        }
        if (e is RequestTimeoutException || e is QuotaExceededException || e is ServerException) {
            return true
        }
        if (QUOTA_HTTP_STATUS_REGEX.containsMatchIn(message) ||
            QUOTA_ERROR_PHRASES.any { phrase -> phrase in message }
        ) {
            return true
        }
        if (TRANSIENT_HTTP_STATUS_REGEX.containsMatchIn(message) ||
            TRANSIENT_SERVER_ERROR_PHRASES.any { phrase -> phrase in message }
        ) {
            return true
        }
        return MODEL_UNAVAILABLE_REGEX.containsMatchIn(message) ||
            MODEL_UNAVAILABLE_PHRASES.any { phrase -> phrase in message }
    }

    private fun isQuotaFailure(e: Exception, rawLower: String): Boolean {
        return e is QuotaExceededException ||
            QUOTA_HTTP_STATUS_REGEX.containsMatchIn(rawLower) ||
            QUOTA_ERROR_PHRASES.any { phrase -> phrase in rawLower }
    }

    private fun mapErrorMessage(e: Exception): String {
        val raw = e.message.orEmpty().lowercase()
        return when {
            isQuotaFailure(e, raw) -> context.getString(R.string.error_quota_exceeded)
            "app check" in raw || "403" in raw -> context.getString(R.string.error_app_check)
            e is UnknownHostException || e is IOException || "network" in raw || "unable to resolve host" in raw ->
                context.getString(R.string.error_network)
            e is ServerException || "503" in raw || "overloaded" in raw || "unavailable" in raw || "high demand" in raw ->
                context.getString(R.string.error_server_busy)
            else -> e.localizedMessage?.takeIf { it.isNotBlank() }
                ?: context.getString(R.string.error_generic)
        }
    }
}
