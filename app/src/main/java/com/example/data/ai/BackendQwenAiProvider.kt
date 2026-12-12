package com.example.data.ai

import android.content.Context
import android.util.Log
import com.example.R
import com.example.core.logging.LogRedactor
import com.example.data.memory.ContextTurn
import com.example.data.memory.PromptSecurityFormatter
import com.example.domain.model.MessageRole
import com.example.domain.model.ReasoningLevel
import com.google.android.gms.tasks.Task
import com.google.firebase.Firebase
import com.google.firebase.appcheck.FirebaseAppCheck
import com.google.firebase.auth.auth
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import okhttp3.Call
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.net.URI
import java.net.UnknownHostException
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Pure Kotlin RFC-8259 JSON utilities for [BackendQwenAiProvider] so both Android runtime and pure
 * JVM tests operate without relying on Android SDK `org.json` stubs or heavy reflection libraries.
 */
internal object QwenBackendJson {
    private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

    fun jsonMediaType() = JSON_MEDIA_TYPE

    fun escapeString(value: String): String {
        val sb = StringBuilder(value.length + 16)
        sb.append('"')
        for (ch in value) {
            when (ch) {
                '\\' -> sb.append("\\\\")
                '"' -> sb.append("\\\"")
                '\b' -> sb.append("\\b")
                '\u000C' -> sb.append("\\f")
                '\n' -> sb.append("\\n")
                '\r' -> sb.append("\\r")
                '\t' -> sb.append("\\t")
                else -> {
                    if (ch.code < 0x20) {
                        sb.append("\\u")
                        sb.append(ch.code.toString(16).padStart(4, '0'))
                    } else {
                        sb.append(ch)
                    }
                }
            }
        }
        sb.append('"')
        return sb.toString()
    }

    fun buildChatStreamBody(
        userPrompt: String,
        referenceContext: String?,
        history: List<ContextTurn>,
        includeDeveloperIntroQuestion: Boolean
    ): String {
        val sb = StringBuilder(512)
        sb.append('{')
        sb.append("\"reasoningLevel\":\"medium\",")
        sb.append("\"userPrompt\":").append(escapeString(userPrompt)).append(',')
        sb.append("\"referenceContext\":").append(escapeString(referenceContext.orEmpty())).append(',')
        sb.append("\"includeDeveloperIntroQuestion\":").append(includeDeveloperIntroQuestion).append(',')
        sb.append("\"history\":[")
        history.forEachIndexed { index, turn ->
            if (index > 0) sb.append(',')
            val role = if (turn.role == MessageRole.ASSISTANT) "assistant" else "user"
            sb.append("{\"role\":").append(escapeString(role))
            sb.append(",\"content\":").append(escapeString(turn.text)).append('}')
        }
        sb.append("]}")
        return sb.toString()
    }

    fun buildSummarizeBody(prompt: String): String {
        return "{\"prompt\":${escapeString(prompt)}}"
    }

    fun parseFlatObject(jsonText: String): Map<String, String> {
        val trimmed = jsonText.trim()
        if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) return emptyMap()
        val result = LinkedHashMap<String, String>()
        var idx = 1
        val len = trimmed.length - 1

        fun skipWhitespace() {
            while (idx < len && trimmed[idx].isWhitespace()) idx++
        }

        fun readJsonString(): String? {
            if (idx >= len || trimmed[idx] != '"') return null
            idx++
            val sb = StringBuilder()
            while (idx < len) {
                val ch = trimmed[idx++]
                when (ch) {
                    '"' -> return sb.toString()
                    '\\' -> {
                        if (idx >= len) return null
                        val esc = trimmed[idx++]
                        when (esc) {
                            '"' -> sb.append('"')
                            '\\' -> sb.append('\\')
                            '/' -> sb.append('/')
                            'b' -> sb.append('\b')
                            'f' -> sb.append('\u000C')
                            'n' -> sb.append('\n')
                            'r' -> sb.append('\r')
                            't' -> sb.append('\t')
                            'u' -> {
                                if (idx + 4 > len) return null
                                val hex = trimmed.substring(idx, idx + 4)
                                val code = hex.toIntOrNull(16) ?: return null
                                sb.append(code.toChar())
                                idx += 4
                            }
                            else -> sb.append(esc)
                        }
                    }
                    else -> sb.append(ch)
                }
            }
            return null
        }

        fun readScalarOrRawValue(): String {
            skipWhitespace()
            if (idx >= len) return ""
            return when (trimmed[idx]) {
                '"' -> readJsonString() ?: ""
                '{', '[' -> {
                    val start = idx
                    var depth = 0
                    var inStr = false
                    var escaping = false
                    while (idx < len) {
                        val c = trimmed[idx++]
                        if (escaping) {
                            escaping = false
                        } else if (c == '\\' && inStr) {
                            escaping = true
                        } else if (c == '"') {
                            inStr = !inStr
                        } else if (!inStr) {
                            if (c == '{' || c == '[') depth++
                            else if (c == '}' || c == ']') {
                                depth--
                                if (depth == 0) break
                            }
                        }
                    }
                    trimmed.substring(start, idx)
                }
                else -> {
                    val start = idx
                    while (idx < len && trimmed[idx] != ',' && trimmed[idx] != '}') idx++
                    trimmed.substring(start, idx).trim()
                }
            }
        }

        while (idx < len) {
            skipWhitespace()
            if (idx >= len) break
            if (trimmed[idx] == ',') {
                idx++
                continue
            }
            val key = readJsonString() ?: break
            skipWhitespace()
            if (idx >= len || trimmed[idx] != ':') break
            idx++
            val value = readScalarOrRawValue()
            result[key] = value
            skipWhitespace()
            if (idx < len && trimmed[idx] == ',') idx++
        }
        return result
    }
}

/**
 * Client for QELION's free Cloudflare Worker backend handling the **Medium** reasoning tier:
 * `Groq (qwen/qwen3.8-27b) -> OpenRouter (qwen/qwen3.8-27b:free) -> Workers AI (@cf/qwen/qwen2.5-coder-32b-instruct)`.
 *
 * Zero provider API keys live in this client. Every request is authenticated with the user's
 * Firebase Google ID token and Firebase App Check token over HTTPS.
 */
class BackendQwenAiProvider(
    private val context: Context,
    private val okHttpClient: OkHttpClient = defaultOkHttpClient(),
    private val baseUrlProvider: () -> String = {
        context.getString(R.string.qelion_qwen_backend_url).trim().trimEnd('/')
    },
    private val idTokenProvider: suspend () -> String? = { defaultFetchFirebaseIdToken() },
    private val appCheckTokenProvider: suspend () -> String? = { defaultFetchAppCheckToken() },
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val firstTextTimeoutMs: Long = DEFAULT_FIRST_TEXT_TIMEOUT_MS,
    private val chunkInactivityTimeoutMs: Long = DEFAULT_CHUNK_INACTIVITY_TIMEOUT_MS,
    private val summaryTimeoutMs: Long = DEFAULT_SUMMARY_TIMEOUT_MS,
    private val nowMs: () -> Long = { System.currentTimeMillis() },
    private val stringResolver: (Int) -> String = { resId -> context.getString(resId) }
) : AiProvider {

    companion object {
        private const val TAG = "QelionQwenBackend"
        const val DEFAULT_FIRST_TEXT_TIMEOUT_MS = 42_000L
        const val DEFAULT_CHUNK_INACTIVITY_TIMEOUT_MS = 25_000L
        const val DEFAULT_SUMMARY_TIMEOUT_MS = 20_000L

        fun defaultOkHttpClient(): OkHttpClient = OkHttpClient.Builder()
            .connectTimeout(15, TimeUnit.SECONDS)
            .readTimeout(0, TimeUnit.MILLISECONDS)
            .writeTimeout(15, TimeUnit.SECONDS)
            .build()

        fun isConfigured(context: Context): Boolean =
            runCatching {
                validateBaseUrl(context.getString(R.string.qelion_qwen_backend_url)) != null
            }.getOrDefault(false)

        internal fun validateBaseUrl(rawUrl: String): String? {
            val cleaned = rawUrl.trim().trimEnd('/')
            if (cleaned.isEmpty()) return null
            val uri = runCatching { URI(cleaned) }.getOrNull() ?: return null
            val scheme = uri.scheme?.lowercase() ?: return null
            val host = uri.host?.lowercase() ?: return null
            val isLoopback = host == "127.0.0.1" || host == "localhost" || host == "10.0.2.2"
            return if (scheme == "https" || (scheme == "http" && isLoopback)) cleaned else null
        }

        private suspend fun <T> awaitTask(task: Task<T>): T =
            suspendCancellableCoroutine { continuation ->
                task.addOnSuccessListener { result ->
                    if (continuation.isActive) continuation.resume(result)
                }.addOnFailureListener { error ->
                    if (continuation.isActive) continuation.resumeWithException(error)
                }.addOnCanceledListener {
                    if (continuation.isActive) continuation.cancel()
                }
            }

        suspend fun defaultFetchFirebaseIdToken(): String? {
            val user = Firebase.auth.currentUser ?: return null
            return runCatching { awaitTask(user.getIdToken(false)).token }.getOrNull()
        }

        suspend fun defaultFetchAppCheckToken(): String? {
            return runCatching {
                awaitTask(FirebaseAppCheck.getInstance().getAppCheckToken(false)).token
            }.getOrNull()
        }
    }

    private sealed interface BackendSseItem {
        data object Heartbeat : BackendSseItem
        data class Meta(val modelUsed: String?) : BackendSseItem
        data class Delta(val text: String) : BackendSseItem
        data class Done(val modelUsed: String?) : BackendSseItem
        data class Error(
            val code: String,
            val message: String,
            val allQuotaExhausted: Boolean
        ) : BackendSseItem
    }

    override val supportsWebSearch: Boolean = false

    override fun supportsWebSearch(reasoningLevel: ReasoningLevel): Boolean = false

    override fun streamReply(
        referenceContext: String?,
        history: List<ContextTurn>,
        userPrompt: String,
        includeDeveloperIntroQuestion: Boolean
    ): Flow<AiStreamEvent> = streamReply(
        referenceContext = referenceContext,
        history = history,
        userPrompt = userPrompt,
        includeDeveloperIntroQuestion = includeDeveloperIntroQuestion,
        reasoningLevel = ReasoningLevel.MEDIUM
    )

    override fun streamReply(
        referenceContext: String?,
        history: List<ContextTurn>,
        userPrompt: String,
        includeDeveloperIntroQuestion: Boolean,
        reasoningLevel: ReasoningLevel
    ): Flow<AiStreamEvent> = flow {
        val rawBaseUrl = baseUrlProvider()
        val validatedBaseUrl = validateBaseUrl(rawBaseUrl)
            ?: throw AiProviderException(stringResolver(R.string.error_qwen_backend_not_configured))

        val idToken = idTokenProvider()?.takeIf { it.isNotBlank() }
            ?: throw AiProviderException(stringResolver(R.string.error_qwen_requires_google_auth))

        val appCheckToken = appCheckTokenProvider()?.takeIf { it.isNotBlank() }
            ?: throw AiProviderException(stringResolver(R.string.error_app_check))

        val payload = QwenBackendJson.buildChatStreamBody(
            userPrompt = userPrompt,
            referenceContext = referenceContext,
            history = history,
            includeDeveloperIntroQuestion = includeDeveloperIntroQuestion
        )
        val request = Request.Builder()
            .url("$validatedBaseUrl/v1/chat/stream")
            .header("Authorization", "Bearer $idToken")
            .header("X-Firebase-AppCheck", appCheckToken)
            .header("Accept", "text/event-stream")
            .post(payload.toRequestBody(QwenBackendJson.jsonMediaType()))
            .build()

        val accumulated = StringBuilder()
        var modelUsed = "Qwen3.8 27B (Groq)"
        var completed = false
        val firstTextDeadline = nowMs() + firstTextTimeoutMs

        val sseFlow = openSseFlow(request)
        try {
            StreamTimeoutHelper.collectWithInactivityTimeout(
                source = sseFlow,
                firstItemTimeoutMs = firstTextTimeoutMs,
                chunkInactivityTimeoutMs = chunkInactivityTimeoutMs,
                countsAsPrimaryItem = { item -> item is BackendSseItem.Delta && item.text.isNotEmpty() }
            ) { item ->
                if (accumulated.isEmpty() && nowMs() > firstTextDeadline && item !is BackendSseItem.Delta) {
                    throw AiProviderException(stringResolver(R.string.error_timeout))
                }
                when (item) {
                    BackendSseItem.Heartbeat -> Unit
                    is BackendSseItem.Meta -> {
                        if (!item.modelUsed.isNullOrBlank()) {
                            modelUsed = item.modelUsed
                        }
                    }
                    is BackendSseItem.Delta -> {
                        accumulated.append(item.text)
                        emit(AiStreamEvent.Delta(accumulatedText = accumulated.toString(), grounding = null))
                    }
                    is BackendSseItem.Done -> {
                        completed = true
                        if (!item.modelUsed.isNullOrBlank()) {
                            modelUsed = item.modelUsed
                        }
                    }
                    is BackendSseItem.Error -> {
                        throw mapSseErrorToException(item)
                    }
                }
            }
        } catch (e: TimeoutCancellationException) {
            throw AiProviderException(stringResolver(R.string.error_timeout), e)
        } catch (e: CancellationException) {
            throw e
        } catch (e: AiProviderException) {
            throw e
        } catch (e: UnknownHostException) {
            throw AiProviderException(stringResolver(R.string.error_network), e)
        } catch (e: IOException) {
            runCatching { Log.e(TAG, "Backend Qwen I/O failure (${LogRedactor.summarizeThrowable(e)})") }
            throw AiProviderException(stringResolver(R.string.error_network), e)
        } catch (e: Exception) {
            runCatching { Log.e(TAG, "Backend Qwen unexpected failure (${LogRedactor.summarizeThrowable(e)})") }
            throw AiProviderException(stringResolver(R.string.error_generic), e)
        }

        val finalText = accumulated.toString()
        if (finalText.isBlank()) {
            throw AiProviderException(stringResolver(R.string.error_empty_response))
        }
        if (!completed) {
            runCatching { Log.w(TAG, "Backend Qwen SSE stream closed without explicit done event; returning accumulated text.") }
        }
        emit(
            AiStreamEvent.Completed(
                fullText = finalText,
                modelUsed = modelUsed,
                grounding = null
            )
        )
    }.flowOn(ioDispatcher)

    private fun openSseFlow(request: Request): Flow<BackendSseItem> = flow {
        var call: Call? = null
        try {
            val activeCall = okHttpClient.newCall(request)
            call = activeCall
            activeCall.execute().use { response ->
                if (!response.isSuccessful) {
                    val errorBody = runCatching { response.body?.string().orEmpty() }.getOrDefault("")
                    throw mapHttpStatusToException(response.code, errorBody)
                }
                val source = response.body?.source()
                    ?: throw AiProviderException(stringResolver(R.string.error_server_busy))

                var currentEventName = "message"
                val dataBuffer = StringBuilder()

                fun parseCurrentEvent(): BackendSseItem? {
                    if (dataBuffer.isEmpty()) {
                        currentEventName = "message"
                        return null
                    }
                    val rawData = dataBuffer.toString().trim()
                    dataBuffer.clear()
                    val event = currentEventName
                    currentEventName = "message"
                    if (rawData.isEmpty() || rawData == "[DONE]") return null

                    val fields = QwenBackendJson.parseFlatObject(rawData)
                    return when (event) {
                        "meta" -> BackendSseItem.Meta(
                            modelUsed = fields["officialName"] ?: fields["model"]
                        )
                        "delta" -> {
                            val text = fields["text"].orEmpty()
                            if (text.isNotEmpty()) BackendSseItem.Delta(text) else null
                        }
                        "done" -> BackendSseItem.Done(modelUsed = fields["modelUsed"])
                        "error" -> BackendSseItem.Error(
                            code = fields["code"].orEmpty(),
                            message = fields["message"].orEmpty(),
                            allQuotaExhausted = fields["allQuotaExhausted"].equals("true", ignoreCase = true)
                        )
                        else -> null
                    }
                }

                while (!source.exhausted()) {
                    val line = source.readUtf8Line() ?: break
                    if (line.isEmpty()) {
                        parseCurrentEvent()?.let { emit(it) }
                    } else if (line.startsWith(":")) {
                        emit(BackendSseItem.Heartbeat)
                    } else if (line.startsWith("event:")) {
                        currentEventName = line.substring(6).trim()
                    } else if (line.startsWith("data:")) {
                        if (dataBuffer.isNotEmpty()) dataBuffer.append('\n')
                        dataBuffer.append(line.substring(5).trimStart())
                    }
                }
                parseCurrentEvent()?.let { emit(it) }
            }
        } catch (e: CancellationException) {
            call?.cancel()
            throw e
        } finally {
            call?.cancel()
        }
    }

    override suspend fun summarizeConversation(
        existingSummary: String?,
        messagesToSummarize: List<ContextTurn>
    ): String? {
        if (messagesToSummarize.isEmpty()) return existingSummary
        val validatedBaseUrl = validateBaseUrl(baseUrlProvider()) ?: return null
        val idToken = idTokenProvider()?.takeIf { it.isNotBlank() } ?: return null
        val appCheckToken = appCheckTokenProvider()?.takeIf { it.isNotBlank() } ?: return null

        val prompt = PromptSecurityFormatter.formatTranscriptForSummarization(
            existingSummary = existingSummary,
            messagesToSummarize = messagesToSummarize
        )

        return withContext(ioDispatcher) {
            try {
                withTimeout(summaryTimeoutMs) {
                    val request = Request.Builder()
                        .url("$validatedBaseUrl/v1/chat/summarize")
                        .header("Authorization", "Bearer $idToken")
                        .header("X-Firebase-AppCheck", appCheckToken)
                        .post(
                            QwenBackendJson.buildSummarizeBody(prompt)
                                .toRequestBody(QwenBackendJson.jsonMediaType())
                        )
                        .build()

                    okHttpClient.newCall(request).execute().use { response ->
                        if (!response.isSuccessful) return@withTimeout null
                        val raw = response.body?.string().orEmpty()
                        val fields = QwenBackendJson.parseFlatObject(raw)
                        fields["summary"]?.trim()?.takeIf { it.isNotEmpty() }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                runCatching { Log.w(TAG, "Backend summary failed (${LogRedactor.summarizeThrowable(e)})") }
                null
            }
        }
    }

    private fun mapHttpStatusToException(statusCode: Int, errorBody: String): AiProviderException {
        val parsed = QwenBackendJson.parseFlatObject(errorBody)
        val errorCode = parsed["error"].orEmpty()
        val backendMessage = parsed["message"].orEmpty()

        return when (statusCode) {
            401 -> AiProviderException(
                message = stringResolver(R.string.error_qwen_requires_google_auth),
                isQuotaFailure = false
            )
            403 -> AiProviderException(
                message = stringResolver(R.string.error_app_check),
                isQuotaFailure = false
            )
            429 -> AiProviderException(
                message = stringResolver(R.string.error_quota_exceeded),
                isQuotaFailure = true
            )
            in 500..599 -> AiProviderException(
                message = if (errorCode == "MEDIUM_TIER_QUOTA_EXHAUSTED") {
                    stringResolver(R.string.error_current_tier_quota_exceeded)
                } else {
                    stringResolver(R.string.error_server_busy)
                },
                isQuotaFailure = errorCode == "MEDIUM_TIER_QUOTA_EXHAUSTED"
            )
            else -> AiProviderException(
                message = backendMessage.ifBlank { stringResolver(R.string.error_generic) },
                isQuotaFailure = false
            )
        }
    }

    private fun mapSseErrorToException(event: BackendSseItem.Error): AiProviderException {
        val isQuota = event.code == "MEDIUM_TIER_QUOTA_EXHAUSTED" || event.allQuotaExhausted
        return when {
            isQuota -> AiProviderException(
                message = stringResolver(R.string.error_current_tier_quota_exceeded),
                isQuotaFailure = true
            )
            event.code == "MEDIUM_TIER_UNAVAILABLE" -> AiProviderException(
                message = event.message.ifBlank { stringResolver(R.string.error_server_busy) },
                isQuotaFailure = false
            )
            event.code == "STREAM_INTERRUPTED" -> AiProviderException(
                message = event.message.ifBlank { stringResolver(R.string.error_network) },
                isQuotaFailure = false
            )
            else -> AiProviderException(
                message = event.message.ifBlank { stringResolver(R.string.error_generic) },
                isQuotaFailure = false
            )
        }
    }
}
