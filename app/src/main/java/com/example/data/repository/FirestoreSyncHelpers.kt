package com.example.data.repository

import com.example.domain.model.ChatMessage
import com.example.ui.components.CloudSyncStatus
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.retryWhen
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Deterministic message ordering: ascending creation timestamp with document ID tie-breaker
 * for messages created within the same millisecond.
 */
val MESSAGE_DETERMINISTIC_COMPARATOR: Comparator<ChatMessage> =
    compareBy<ChatMessage> { it.createdAt }.thenBy { it.id }

/**
 * Pure, thread-safe tracker for [CloudSyncStatus] combining Firestore `SnapshotMetadata`
 * (`isFromCache`, `hasPendingWrites`) with an exact count of in-flight write operations.
 *
 * Guarantees:
 * 1. Starting a new write immediately activates [CloudSyncStatus.SYNCING].
 * 2. Cache-only snapshots (`isFromCache == true`) NEVER activate [CloudSyncStatus.SYNCED].
 * 3. `hasPendingWrites == true` prevents [CloudSyncStatus.SYNCED].
 * 4. Completing a single write does NOT report [CloudSyncStatus.SYNCED] while other writes
 *    remain in flight (`pendingWrites > 0`).
 * 5. Write or stream errors surface [CloudSyncStatus.ERROR].
 * 6. [CloudSyncStatus.SYNCED] requires server confirmation (`!isFromCache && !hasPendingWrites`)
 *    and zero pending writes and zero active errors.
 * 7. `pendingWrites` never goes negative.
 * 8. Each [WriteToken] can be finalized at most once (`AtomicBoolean`).
 */
class CloudSyncStateTracker(
    initialStatus: CloudSyncStatus = CloudSyncStatus.SYNCING
) {
    class WriteToken internal constructor(val id: Long) {
        private val finished = AtomicBoolean(false)
        internal fun claimCompletion(): Boolean = finished.compareAndSet(false, true)
        fun isCompleted(): Boolean = finished.get()
    }

    private val lock = Any()
    private var nextTokenId: Long = 0L
    private var pendingWrites: Int = 0
    private var hasReceivedServerSnapshot: Boolean = false
    private var lastSnapshotFromCache: Boolean = true
    private var lastSnapshotHasPendingWrites: Boolean = false
    private var hasWriteError: Boolean = false
    private var hasStreamError: Boolean = false

    private val _status = MutableStateFlow(initialStatus)
    val status: StateFlow<CloudSyncStatus> = _status.asStateFlow()

    val pendingWriteCount: Int
        get() = synchronized(lock) { pendingWrites }

    fun beginWrite(): WriteToken = synchronized(lock) {
        pendingWrites += 1
        hasWriteError = false
        nextTokenId += 1L
        recomputeLocked()
        WriteToken(nextTokenId)
    }

    fun onWriteSuccess(token: WriteToken): Boolean {
        if (!token.claimCompletion()) return false
        synchronized(lock) {
            pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
            recomputeLocked()
        }
        return true
    }

    fun onWriteFailure(token: WriteToken): Boolean {
        if (!token.claimCompletion()) return false
        synchronized(lock) {
            pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
            hasWriteError = true
            recomputeLocked()
        }
        return true
    }

    fun onSnapshotMetadata(isFromCache: Boolean, hasPendingWrites: Boolean) {
        synchronized(lock) {
            lastSnapshotFromCache = isFromCache
            lastSnapshotHasPendingWrites = hasPendingWrites
            if (!isFromCache) {
                hasReceivedServerSnapshot = true
                hasStreamError = false
            }
            recomputeLocked()
        }
    }

    fun onStreamError() {
        synchronized(lock) {
            hasStreamError = true
            recomputeLocked()
        }
    }

    fun onSynchronousError() {
        synchronized(lock) {
            hasWriteError = true
            recomputeLocked()
        }
    }

    private fun recomputeLocked() {
        _status.value = when {
            hasWriteError || hasStreamError -> CloudSyncStatus.ERROR
            pendingWrites > 0 -> CloudSyncStatus.SYNCING
            !hasReceivedServerSnapshot -> CloudSyncStatus.SYNCING
            lastSnapshotFromCache || lastSnapshotHasPendingWrites -> CloudSyncStatus.SYNCING
            else -> CloudSyncStatus.SYNCED
        }
    }
}

/**
 * Progressive, bounded exponential backoff policy for reconnecting Firestore listener streams
 * after transient failures without infinitely retrying permanent errors (e.g. `PERMISSION_DENIED`).
 */
object FirestoreStreamRetryPolicy {
    const val INITIAL_BACKOFF_MS = 1_000L
    const val MAX_BACKOFF_MS = 30_000L
    const val MAX_CONSECUTIVE_RETRIES = 8

    private val RETRYABLE_CODE_NAMES = setOf(
        "UNAVAILABLE",
        "DEADLINE_EXCEEDED",
        "ABORTED",
        "RESOURCE_EXHAUSTED"
    )

    fun isTransientFirestoreCodeName(codeName: String): Boolean =
        codeName in RETRYABLE_CODE_NAMES

    fun extractFirestoreException(error: Throwable): FirebaseFirestoreException? =
        generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFirestoreException>()
            .firstOrNull()

    fun isTransientError(error: Throwable): Boolean {
        val firestoreError = extractFirestoreException(error)
        if (firestoreError != null) {
            return isTransientFirestoreCodeName(firestoreError.code.name)
        }
        if (error is CancellationException && error !is TimeoutCancellationException) {
            return false
        }
        return error is TimeoutCancellationException || error is IOException
    }

    /**
     * Computes progressive backoff for zero-based [consecutiveAttempt]:
     * `1s -> 2s -> 4s -> 8s -> 16s -> 30s (capped)`.
     */
    fun computeBackoffMs(
        consecutiveAttempt: Int,
        initialMs: Long = INITIAL_BACKOFF_MS,
        maxMs: Long = MAX_BACKOFF_MS
    ): Long {
        if (consecutiveAttempt <= 0) return initialMs.coerceAtMost(maxMs)
        val shift = consecutiveAttempt.coerceAtMost(10)
        val factor = 1L shl shift
        val raw = if (initialMs > Long.MAX_VALUE / factor) maxMs else initialMs * factor
        return raw.coerceAtMost(maxMs)
    }

    fun <T> Flow<T>.retryOnTransientFirestoreErrors(
        shouldContinue: () -> Boolean,
        onError: (Throwable, willRetry: Boolean) -> Unit,
        onRecovered: () -> Unit = {},
        maxConsecutiveRetries: Int = MAX_CONSECUTIVE_RETRIES,
        initialBackoffMs: Long = INITIAL_BACKOFF_MS,
        maxBackoffMs: Long = MAX_BACKOFF_MS,
        delayFn: suspend (Long) -> Unit = { delay(it) }
    ): Flow<T> {
        var consecutiveAttempts = 0
        var hadErrorSinceLastEmission = false
        return this
            .onEach {
                consecutiveAttempts = 0
                if (hadErrorSinceLastEmission) {
                    hadErrorSinceLastEmission = false
                    onRecovered()
                }
            }
            .retryWhen { cause, _ ->
                val firestoreError = extractFirestoreException(cause)
                if (firestoreError == null && cause is CancellationException && cause !is TimeoutCancellationException) {
                    throw cause
                }
                if (!shouldContinue()) {
                    false
                } else {
                    val canRetry = isTransientError(cause) && consecutiveAttempts < maxConsecutiveRetries
                    hadErrorSinceLastEmission = true
                    onError(cause, canRetry)
                    if (canRetry) {
                        val backoff = computeBackoffMs(
                            consecutiveAttempt = consecutiveAttempts,
                            initialMs = initialBackoffMs,
                            maxMs = maxBackoffMs
                        )
                        consecutiveAttempts += 1
                        delayFn(backoff)
                        currentCoroutineContext().ensureActive()
                        shouldContinue()
                    } else {
                        false
                    }
                }
            }
    }
}

/**
 * Pure paginated deletion helper used by `deleteConversation` and `deleteAllCloudData`.
 *
 * Reads pages directly from the server, deletes each page inside a confirmed batch,
 * re-queries until the collection returns empty, and guards against infinite loops if
 * the backend repeatedly returns identical document IDs.
 */
object PaginatedCloudDeleter {
    const val DEFAULT_MESSAGE_PAGE_SIZE = 400
    const val DEFAULT_CONVERSATION_PAGE_SIZE = 100
    const val DEFAULT_FACT_PAGE_SIZE = 400
    const val DEFAULT_PAGE_READ_TIMEOUT_MS = 15_000L
    const val DEFAULT_BATCH_COMMIT_TIMEOUT_MS = 20_000L

    suspend fun <T> deleteAllInPages(
        pageSize: Int,
        readTimeoutMs: Long = DEFAULT_PAGE_READ_TIMEOUT_MS,
        commitTimeoutMs: Long = DEFAULT_BATCH_COMMIT_TIMEOUT_MS,
        idOf: (T) -> String,
        fetchNextPage: suspend (limit: Int) -> List<T>,
        deleteBatch: suspend (List<T>) -> Unit
    ): Int {
        require(pageSize > 0) { "pageSize must be positive" }
        var totalDeleted = 0
        var previousPageIds: Set<String>? = null

        while (true) {
            currentCoroutineContext().ensureActive()
            val page = withTimeout(readTimeoutMs) { fetchNextPage(pageSize) }
            if (page.isEmpty()) {
                return totalDeleted
            }
            val currentIds = page.mapTo(HashSet(page.size), idOf)
            if (previousPageIds != null && currentIds == previousPageIds) {
                throw IllegalStateException("Paginated deletion made no progress; remaining documents could not be removed.")
            }
            withTimeout(commitTimeoutMs) { deleteBatch(page) }
            totalDeleted += page.size
            previousPageIds = currentIds
        }
    }
}

/**
 * Pure bulk-paginated Room -> Firestore migration helper that eliminates N+1 per-document
 * existence checks while preserving existing server documents and clearing local Room
 * ONLY after every single server batch write is confirmed.
 */
object PaginatedCloudMigrationRunner {
    const val DEFAULT_PAGE_SIZE = 400
    const val DEFAULT_BATCH_SIZE = 400
    const val DEFAULT_OP_TIMEOUT_MS = 15_000L
    const val DEFAULT_BATCH_TIMEOUT_MS = 20_000L

    suspend fun <K> collectAllPagedIds(
        pageSize: Int = DEFAULT_PAGE_SIZE,
        opTimeoutMs: Long = DEFAULT_OP_TIMEOUT_MS,
        fetchPage: suspend (cursor: K?, limit: Int) -> Pair<List<String>, K?>
    ): Set<String> {
        val result = HashSet<String>()
        var cursor: K? = null
        while (true) {
            currentCoroutineContext().ensureActive()
            val (ids, nextCursor) = withTimeout(opTimeoutMs) { fetchPage(cursor, pageSize) }
            if (ids.isEmpty()) break
            result.addAll(ids)
            if (ids.size < pageSize || nextCursor == null) break
            cursor = nextCursor
        }
        return result
    }

    suspend fun <C, M, F> migrateWithoutNPlusOne(
        conversations: List<C>,
        facts: List<F>,
        batchSize: Int = DEFAULT_BATCH_SIZE,
        opTimeoutMs: Long = DEFAULT_OP_TIMEOUT_MS,
        batchTimeoutMs: Long = DEFAULT_BATCH_TIMEOUT_MS,
        targetConversationIdOf: (C) -> String,
        targetMessageIdOf: (M) -> String,
        targetFactIdOf: (F) -> String,
        fetchExistingConversationIds: suspend () -> Set<String>,
        fetchExistingMessageIds: suspend (conversationId: String) -> Set<String>,
        fetchExistingFactIds: suspend () -> Set<String>,
        loadLocalMessages: suspend (C) -> List<M>,
        writeConversationBatch: suspend (List<Pair<String, C>>) -> Unit,
        writeMessageBatch: suspend (conversationId: String, List<Pair<String, M>>) -> Unit,
        writeFactBatch: suspend (List<Pair<String, F>>) -> Unit,
        clearLocalStorage: suspend () -> Unit
    ) {
        require(batchSize in 1..450) { "batchSize must stay below Firestore's 500-op WriteBatch limit" }
        if (conversations.isEmpty() && facts.isEmpty()) return

        val existingConvIds = if (conversations.isNotEmpty()) {
            fetchExistingConversationIds()
        } else {
            emptySet()
        }

        // Resolve deterministic target IDs once per conversation so parent & messages align.
        val resolvedConversations = conversations.map { conv -> targetConversationIdOf(conv) to conv }
        val missingConversations = resolvedConversations.filter { (targetId, _) ->
            targetId !in existingConvIds
        }

        for (chunk in missingConversations.chunked(batchSize)) {
            currentCoroutineContext().ensureActive()
            withTimeout(batchTimeoutMs) { writeConversationBatch(chunk) }
        }

        for ((targetConvId, conv) in resolvedConversations) {
            currentCoroutineContext().ensureActive()
            val localMessages = loadLocalMessages(conv)
            if (localMessages.isEmpty()) continue

            // If the conversation was just created above, no server messages exist yet — skip read!
            val existingMsgIds = if (targetConvId in existingConvIds) {
                fetchExistingMessageIds(targetConvId)
            } else {
                emptySet()
            }

            val missingMessages = localMessages
                .map { msg -> targetMessageIdOf(msg) to msg }
                .filter { (msgId, _) -> msgId !in existingMsgIds }

            for (chunk in missingMessages.chunked(batchSize)) {
                currentCoroutineContext().ensureActive()
                withTimeout(batchTimeoutMs) { writeMessageBatch(targetConvId, chunk) }
            }
        }

        if (facts.isNotEmpty()) {
            val existingFactIds = fetchExistingFactIds()
            val missingFacts = facts
                .map { fact -> targetFactIdOf(fact) to fact }
                .filter { (factId, _) -> factId !in existingFactIds }

            for (chunk in missingFacts.chunked(batchSize)) {
                currentCoroutineContext().ensureActive()
                withTimeout(batchTimeoutMs) { writeFactBatch(chunk) }
            }
        }

        // Reached ONLY after every single page read and server batch write succeeded.
        withTimeout(opTimeoutMs) { clearLocalStorage() }
    }
}
