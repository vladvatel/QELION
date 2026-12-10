package com.example.data.repository

import com.example.core.text.safeTruncate
import com.example.domain.model.ChatMessage
import com.example.domain.model.MessageRole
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
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.util.Locale
import java.util.concurrent.atomic.AtomicReference

/**
 * Deterministic message ordering: ascending creation timestamp with document ID tie-breaker
 * for messages created within the same millisecond.
 */
val MESSAGE_DETERMINISTIC_COMPARATOR: Comparator<ChatMessage> =
    compareBy<ChatMessage> { it.createdAt }.thenBy { it.id }

internal fun normalizeMemoryFactKey(rawKey: String): String =
    rawKey.trim().safeTruncate(200)

internal fun deterministicMemoryFactId(cleanKey: String): String =
    "kf_${ReconciliationHash.sha256Hex(cleanKey.trim().lowercase(Locale.ROOT))}"

internal data class MigrationLocalEligibility(
    val eligible: Boolean,
    val reason: String? = null
)

internal object CloudMigrationSafety {
    const val MAX_BATCH_OPS = 100
    const val MAX_BATCH_ESTIMATED_BYTES = 2 * 1024 * 1024 // 2 MiB (strictly below Firestore's 10 MiB limit)

    fun <T> chunkByCountAndBytes(
        items: List<T>,
        maxOps: Int = MAX_BATCH_OPS,
        maxBytes: Int = MAX_BATCH_ESTIMATED_BYTES,
        estimateBytes: (T) -> Int
    ): List<List<T>> {
        require(maxOps in 1..450) { "maxOps must stay below Firestore's 500-op WriteBatch limit" }
        require(maxBytes > 0) { "maxBytes must be positive" }
        if (items.isEmpty()) return emptyList()
        val batches = ArrayList<List<T>>()
        var current = ArrayList<T>()
        var currentBytes = 0
        for (item in items) {
            val itemBytes = estimateBytes(item).coerceAtLeast(1)
            if (current.isNotEmpty() &&
                (current.size >= maxOps || currentBytes + itemBytes > maxBytes)
            ) {
                batches.add(current)
                current = ArrayList()
                currentBytes = 0
            }
            current.add(item)
            currentBytes += itemBytes
        }
        if (current.isNotEmpty()) {
            batches.add(current)
        }
        return batches
    }

    fun checkConversationEligibility(title: String, summaryMemory: String?): MigrationLocalEligibility {
        if (title.trim().length > 200) {
            return MigrationLocalEligibility(false, "conversation_title_too_long")
        }
        if ((summaryMemory?.trim()?.length ?: 0) > 20_000) {
            return MigrationLocalEligibility(false, "conversation_summary_too_long")
        }
        return MigrationLocalEligibility(true)
    }

    fun checkMessageEligibility(
        role: String,
        content: String,
        attachmentName: String?,
        attachmentContent: String?
    ): MigrationLocalEligibility {
        if (enumValues<MessageRole>().none { it.name == role }) {
            return MigrationLocalEligibility(false, "unknown_message_role")
        }
        if (content.length > 250_000) {
            return MigrationLocalEligibility(false, "message_content_too_long")
        }
        if ((attachmentName?.length ?: 0) > 300) {
            return MigrationLocalEligibility(false, "attachment_name_too_long")
        }
        if ((attachmentContent?.length ?: 0) > 250_000) {
            return MigrationLocalEligibility(false, "attachment_content_too_long")
        }
        return MigrationLocalEligibility(true)
    }

    fun checkMemoryFactEligibility(key: String, value: String): MigrationLocalEligibility {
        val cleanKey = key.trim()
        val cleanValue = value.trim()
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) {
            return MigrationLocalEligibility(false, "empty_memory_fact_fields")
        }
        if (cleanKey.length > 200 || cleanValue.length > 4_000) {
            return MigrationLocalEligibility(false, "memory_fact_too_long")
        }
        return MigrationLocalEligibility(true)
    }
}

/**
 * Terminal or active lifecycle outcome for a single [CloudSyncStateTracker.WriteToken].
 */
enum class WriteOutcome {
    PENDING,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    TIMED_OUT
}

/**
 * Raised when a cloud operation is interrupted/cancelled externally while the calling coroutine
 * remains active, indicating that server-side state may be only partially applied.
 */
class CloudOperationInterruptedException(
    message: String,
    cause: Throwable? = null
) : IllegalStateException(message, cause)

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
 * 6. Cancelled writes ([onWriteCancelled]) decrement `pendingWrites` without recording success
 *    and register a distinct [ReconciliationRequirement] bound to the exact
 *    [CloudReconciliationScope] and `sessionId`. Generic snapshots ([onSnapshotMetadata]) MUST
 *    NEVER clear pending reconciliation requirements; each requirement can only be cleared by
 *    [markReconciled] / [markTokenReconciled] after authoritative server verification
 *    (`Source.SERVER`) of that exact resource, or by [markSupersededByConfirmedScope] when a
 *    later **server-confirmed** operation targeting the exact same resource finishes.
 * 7. [CloudSyncStatus.SYNCED] requires server confirmation (`!isFromCache && !hasPendingWrites`),
 *    zero pending writes, zero active errors, and zero unreconciled cancellations.
 * 8. `pendingWrites` never goes negative.
 * 9. Each [WriteToken] can be finalized at most once ([AtomicReference.compareAndSet]).
 * 10. Tokens and reconciliation confirmations bound to a previous session ID cannot mutate a
 *     newly switched session.
 */
class CloudSyncStateTracker(
    initialStatus: CloudSyncStatus = CloudSyncStatus.SYNCING,
    initialSessionId: String? = null
) {
    class WriteToken internal constructor(
        val id: Long,
        val sessionId: String?,
        val scope: CloudReconciliationScope
    ) {
        private val state = AtomicReference(WriteOutcome.PENDING)

        val outcome: WriteOutcome
            get() = state.get()

        internal fun claimCompletion(target: WriteOutcome): Boolean {
            require(target != WriteOutcome.PENDING) { "Target outcome must be terminal" }
            return state.compareAndSet(WriteOutcome.PENDING, target)
        }

        fun isCompleted(): Boolean = state.get() != WriteOutcome.PENDING
    }

    private val lock = Any()
    private var activeSessionId: String? = initialSessionId
    private var nextTokenId: Long = 0L
    private var nextRequirementId: Long = 0L
    private var pendingWrites: Int = 0
    private var hasReceivedServerSnapshot: Boolean = false
    private var lastSnapshotFromCache: Boolean = true
    private var lastSnapshotHasPendingWrites: Boolean = false
    private var hasWriteError: Boolean = false
    private var hasStreamError: Boolean = false
    private var hasJournalError: Boolean = false
    private val pendingReconciliations = LinkedHashMap<Long, ReconciliationRequirement>()

    private val _status = MutableStateFlow(initialStatus)
    val status: StateFlow<CloudSyncStatus> = _status.asStateFlow()

    private val _hasPendingReconciliations = MutableStateFlow(false)
    val hasPendingReconciliations: StateFlow<Boolean> = _hasPendingReconciliations.asStateFlow()

    private val _pendingReconciliationVersion = MutableStateFlow(0L)
    val pendingReconciliationVersion: StateFlow<Long> = _pendingReconciliationVersion.asStateFlow()

    val pendingWriteCount: Int
        get() = synchronized(lock) { pendingWrites }

    val hasUncertainCancellation: Boolean
        get() = synchronized(lock) { pendingReconciliations.isNotEmpty() }

    val hasJournalPersistenceError: Boolean
        get() = synchronized(lock) { hasJournalError }

    val pendingReconciliationRequirements: List<ReconciliationRequirement>
        get() = synchronized(lock) { pendingReconciliations.values.toList() }

    val currentSessionId: String?
        get() = synchronized(lock) { activeSessionId }

    /**
     * Resets tracker state for a new user session so any in-flight [WriteToken] or pending
     * [ReconciliationRequirement] created under the prior session becomes foreign and can never
     * alter the new session's counters or status.
     */
    fun switchSession(
        newSessionId: String?,
        initialStatus: CloudSyncStatus = CloudSyncStatus.SYNCING
    ) {
        synchronized(lock) {
            activeSessionId = newSessionId
            pendingWrites = 0
            hasReceivedServerSnapshot = false
            lastSnapshotFromCache = true
            lastSnapshotHasPendingWrites = false
            hasWriteError = false
            hasStreamError = false
            hasJournalError = false
            pendingReconciliations.clear()
            _hasPendingReconciliations.value = false
            _pendingReconciliationVersion.value = 0L
            _status.value = initialStatus
        }
    }

    fun beginWrite(
        scope: CloudReconciliationScope = CloudReconciliationScope.Unscoped()
    ): WriteToken = synchronized(lock) {
        pendingWrites += 1
        hasWriteError = false
        nextTokenId += 1L
        val session = activeSessionId
        recomputeLocked()
        WriteToken(id = nextTokenId, sessionId = session, scope = scope)
    }

    fun onWriteSuccess(token: WriteToken): Boolean = synchronized(lock) {
        if (token.sessionId != activeSessionId) {
            token.claimCompletion(WriteOutcome.CANCELLED)
            return false
        }
        if (!token.claimCompletion(WriteOutcome.SUCCEEDED)) return false
        pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
        recomputeLocked()
        true
    }

    fun onWriteFailure(token: WriteToken): Boolean = synchronized(lock) {
        if (token.sessionId != activeSessionId) {
            token.claimCompletion(WriteOutcome.CANCELLED)
            return false
        }
        if (!token.claimCompletion(WriteOutcome.FAILED)) return false
        pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
        hasWriteError = true
        recomputeLocked()
        true
    }

    /**
     * Finalizes a cancelled write without recording it as succeeded.
     *
     * Decrements `pendingWrites` immediately (preventing stuck counters), leaves the token
     * terminal with [WriteOutcome.CANCELLED] (preventing double finalization), and registers a
     * distinct [ReconciliationRequirement] bound to `token.scope` and `token.sessionId` so
     * [CloudSyncStatus.SYNCED] is NOT emitted until that exact operation is reconciled against
     * the server (`Source.SERVER`).
     */
    fun onWriteCancelled(token: WriteToken): Boolean = synchronized(lock) {
        if (token.sessionId != activeSessionId) {
            token.claimCompletion(WriteOutcome.CANCELLED)
            return false
        }
        if (!token.claimCompletion(WriteOutcome.CANCELLED)) return false
        pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
        nextRequirementId += 1L
        val requirement = ReconciliationRequirement(
            id = nextRequirementId,
            tokenId = token.id,
            sessionId = token.sessionId,
            scope = token.scope,
            origin = ReconciliationOrigin.CANCELLED
        )
        pendingReconciliations[requirement.id] = requirement
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        _pendingReconciliationVersion.value += 1L
        recomputeLocked()
        true
    }

    /**
     * Finalizes a timed-out mutating write whose server outcome is **uncertain** (the server may
     * have applied the change partially or completely even though confirmation did not arrive in
     * time).
     *
     * Claims [WriteOutcome.TIMED_OUT] once (preventing double finalization by delayed callbacks),
     * decrements `pendingWrites`, registers a distinct [ReconciliationRequirement] with
     * [ReconciliationOrigin.TIMED_OUT], increments [pendingReconciliationVersion], and blocks
     * [CloudSyncStatus.SYNCED] until authoritative `Source.SERVER` verification clears it.
     */
    fun onWriteTimedOut(token: WriteToken): Boolean = synchronized(lock) {
        if (token.sessionId != activeSessionId) {
            token.claimCompletion(WriteOutcome.CANCELLED)
            return false
        }
        if (!token.claimCompletion(WriteOutcome.TIMED_OUT)) return false
        pendingWrites = (pendingWrites - 1).coerceAtLeast(0)
        nextRequirementId += 1L
        val requirement = ReconciliationRequirement(
            id = nextRequirementId,
            tokenId = token.id,
            sessionId = token.sessionId,
            scope = token.scope,
            origin = ReconciliationOrigin.TIMED_OUT
        )
        pendingReconciliations[requirement.id] = requirement
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        _pendingReconciliationVersion.value += 1L
        recomputeLocked()
        true
    }

    /**
     * Restores a persisted pending [CloudReconciliationScope] (e.g. after app restart) strictly
     * for [sessionId]. Foreign session IDs and duplicate already-registered scopes are ignored.
     */
    fun registerRestoredReconciliation(
        scope: CloudReconciliationScope,
        sessionId: String?
    ): ReconciliationRequirement? = synchronized(lock) {
        if (sessionId != activeSessionId) return null
        if (pendingReconciliations.values.any { it.sessionId == sessionId && it.scope == scope }) {
            return null
        }
        nextRequirementId += 1L
        val requirement = ReconciliationRequirement(
            id = nextRequirementId,
            tokenId = -nextRequirementId,
            sessionId = sessionId,
            scope = scope,
            origin = ReconciliationOrigin.RESTORED
        )
        pendingReconciliations[requirement.id] = requirement
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        _pendingReconciliationVersion.value += 1L
        recomputeLocked()
        requirement
    }

    /**
     * Clears a single verified [ReconciliationRequirement] by its unique [requirementId],
     * strictly checking that [expectedSessionId] matches both the active session and the
     * requirement's originating session. Other pending requirements remain untouched.
     */
    fun markReconciled(requirementId: Long, expectedSessionId: String?): Boolean = synchronized(lock) {
        if (expectedSessionId != activeSessionId) return false
        val existing = pendingReconciliations[requirementId] ?: return false
        if (existing.sessionId != expectedSessionId) return false
        pendingReconciliations.remove(requirementId)
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        recomputeLocked()
        true
    }

    /**
     * Convenience wrapper clearing the requirement created for a cancelled [tokenId] within
     * [expectedSessionId].
     */
    fun markTokenReconciled(tokenId: Long, expectedSessionId: String?): Boolean = synchronized(lock) {
        if (expectedSessionId != activeSessionId) return false
        val match = pendingReconciliations.values.firstOrNull {
            it.tokenId == tokenId && it.sessionId == expectedSessionId
        } ?: return false
        pendingReconciliations.remove(match.id)
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        recomputeLocked()
        true
    }

    /**
     * Clears only those pending requirements in [expectedSessionId] that are explicitly
     * superseded by a **server-confirmed** execution of [confirmedScope] (via
     * [CloudReconciliationScope.supersedes]). Never touches unrelated operations or other sessions.
     */
    fun markSupersededByConfirmedScope(
        confirmedScope: CloudReconciliationScope,
        expectedSessionId: String?
    ): Int = synchronized(lock) {
        if (expectedSessionId != activeSessionId) return 0
        val toRemove = pendingReconciliations.values
            .filter { it.sessionId == expectedSessionId && confirmedScope.supersedes(it.scope) }
            .map { it.id }
        if (toRemove.isEmpty()) return 0
        toRemove.forEach { pendingReconciliations.remove(it) }
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        recomputeLocked()
        toRemove.size
    }

    /**
     * Clears only **older** pending requirements (`other.id < confirmedRequirement.id`) in the same
     * session that are explicitly superseded by [confirmedRequirement.scope]. Newer pending
     * requirements (`other.id > confirmedRequirement.id`) are NEVER cleared so an older reconciled
     * operation cannot drop a newer pending edit on the same resource.
     */
    fun markOlderSupersededByRequirement(
        confirmedRequirement: ReconciliationRequirement
    ): Int = synchronized(lock) {
        val expectedSessionId = confirmedRequirement.sessionId
        if (expectedSessionId != activeSessionId) return 0
        val toRemove = pendingReconciliations.values
            .filter { other ->
                other.sessionId == expectedSessionId &&
                    other.id < confirmedRequirement.id &&
                    confirmedRequirement.scope.supersedes(other.scope)
            }
            .map { it.id }
        if (toRemove.isEmpty()) return 0
        toRemove.forEach { pendingReconciliations.remove(it) }
        _hasPendingReconciliations.value = pendingReconciliations.isNotEmpty()
        recomputeLocked()
        toRemove.size
    }

    /**
     * Marks a token from a superseded/inactive session as [WriteOutcome.CANCELLED] without
     * mutating counters, error flags, pending reconciliations, or [status] on this tracker.
     */
    fun discardForeignToken(token: WriteToken): Boolean =
        token.claimCompletion(WriteOutcome.CANCELLED)

    /**
     * Records snapshot metadata from an active Firestore stream.
     *
     * IMPORTANT: Generic snapshot metadata MUST NEVER clear [pendingReconciliations], because
     * an authoritative snapshot of one collection (e.g. `conversations`) does not prove that an
     * interrupted operation on another collection or document (e.g. `memoryFacts`, `messages`,
     * or `users/{uid}` profile) completed on the server.
     */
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

    /**
     * Marks the durable reconciliation journal as unreadable or corrupt for [expectedSessionId].
     * Never cleared by generic snapshots ([onSnapshotMetadata]) or new writes ([beginWrite]);
     * cleared only by [onJournalRecovered] after a verified durable read or by [switchSession].
     */
    fun onJournalReadFailure(expectedSessionId: String?): Boolean = synchronized(lock) {
        if (expectedSessionId != activeSessionId) return false
        hasJournalError = true
        recomputeLocked()
        true
    }

    /** Clears the journal persistence error state after a verified durable read succeeds. */
    fun onJournalRecovered(expectedSessionId: String?): Boolean = synchronized(lock) {
        if (expectedSessionId != activeSessionId || !hasJournalError) return false
        hasJournalError = false
        recomputeLocked()
        true
    }

    private fun recomputeLocked() {
        _status.value = when {
            hasWriteError || hasStreamError || hasJournalError -> CloudSyncStatus.ERROR
            pendingWrites > 0 -> CloudSyncStatus.SYNCING
            pendingReconciliations.isNotEmpty() -> CloudSyncStatus.SYNCING
            !hasReceivedServerSnapshot -> CloudSyncStatus.SYNCING
            lastSnapshotFromCache || lastSnapshotHasPendingWrites -> CloudSyncStatus.SYNCING
            else -> CloudSyncStatus.SYNCED
        }
    }
}

/**
 * Runs a server-confirmed write/delete/migration [block] with strict [CloudSyncStateTracker]
 * accounting, operation-specific [CloudReconciliationScope] tracking, session-switch isolation,
 * and proper cancellation handling:
 * - Never calls [CloudSyncStateTracker.onWriteSuccess] when cancelled or after a session switch.
 * - On cancellation, registers a distinct [ReconciliationRequirement] for [scope] without running
 *   any network verification inside `NonCancellable`.
 * - On full server-confirmed completion of the active session, clears prior requirements explicitly
 *   superseded by [scope] (when [reconcileSupersededOnSuccess] is `true`).
 * - Rethrows [CancellationException] when the calling coroutine itself is cancelled.
 * - Converts an external Task cancellation on a still-active coroutine into
 *   `Result.failure(CloudOperationInterruptedException)` so callers never mistake an interrupted
 *   partial mutation for complete success.
 */
suspend fun <T> executeTrackedServerOperation(
    tracker: CloudSyncStateTracker,
    isSessionActive: () -> Boolean,
    scope: CloudReconciliationScope = CloudReconciliationScope.Unscoped(),
    mayMutateServerData: Boolean = true,
    reconcileSupersededOnSuccess: Boolean = true,
    onOperationStarted: suspend (CloudSyncStateTracker.WriteToken) -> Unit = {},
    onOperationSettled: suspend (CloudSyncStateTracker.WriteToken, WriteOutcome) -> Unit = { _, _ -> },
    onFailure: (Throwable) -> Unit = {},
    block: suspend () -> T
): Result<T> {
    if (!isSessionActive()) {
        val err = IllegalStateException("Sesiunea Google s-a schimbat.")
        onFailure(err)
        return Result.failure(err)
    }
    val token = tracker.beginWrite(scope)
    try {
        onOperationStarted(token)
    } catch (e: CancellationException) {
        if (isSessionActive()) tracker.onWriteCancelled(token) else tracker.discardForeignToken(token)
        throw e
    } catch (e: Exception) {
        onFailure(e)
        if (isSessionActive()) tracker.onWriteFailure(token) else tracker.discardForeignToken(token)
        return Result.failure(e)
    }
    return try {
        val value = block()
        if (!isSessionActive()) {
            tracker.discardForeignToken(token)
            onOperationSettled(token, WriteOutcome.CANCELLED)
            return Result.failure(IllegalStateException("Sesiunea Google s-a schimbat în timpul operației."))
        }
        val recorded = tracker.onWriteSuccess(token)
        if (recorded && reconcileSupersededOnSuccess) {
            tracker.markSupersededByConfirmedScope(scope, token.sessionId)
        }
        onOperationSettled(token, if (recorded) WriteOutcome.SUCCEEDED else WriteOutcome.CANCELLED)
        Result.success(value)
    } catch (e: TimeoutCancellationException) {
        if (!currentCoroutineContext().isActive) {
            // Caller coroutine itself was cancelled: treat as cancellation (NOT timeout) and rethrow.
            if (isSessionActive()) tracker.onWriteCancelled(token) else tracker.discardForeignToken(token)
            onOperationSettled(token, WriteOutcome.CANCELLED)
            throw e
        }
        // Internal operation timeout while caller coroutine remains active:
        // server may have already applied partial or complete mutations -> uncertain outcome!
        onFailure(e)
        val outcome = if (mayMutateServerData) {
            if (isSessionActive()) tracker.onWriteTimedOut(token) else tracker.discardForeignToken(token)
            WriteOutcome.TIMED_OUT
        } else {
            if (isSessionActive()) tracker.onWriteFailure(token) else tracker.discardForeignToken(token)
            WriteOutcome.FAILED
        }
        onOperationSettled(token, outcome)
        Result.failure(e)
    } catch (e: CancellationException) {
        if (isSessionActive()) {
            tracker.onWriteCancelled(token)
        } else {
            tracker.discardForeignToken(token)
        }
        onOperationSettled(token, WriteOutcome.CANCELLED)
        if (!currentCoroutineContext().isActive) {
            throw e
        }
        val interrupted = CloudOperationInterruptedException(
            message = "Operația cloud a fost întreruptă; modificările pot fi aplicate parțial pe server.",
            cause = e
        )
        onFailure(interrupted)
        Result.failure(interrupted)
    } catch (e: Exception) {
        onFailure(e)
        if (isSessionActive()) tracker.onWriteFailure(token) else tracker.discardForeignToken(token)
        onOperationSettled(token, WriteOutcome.FAILED)
        Result.failure(e)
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
 * Independent per-operation network timeouts for server-confirmed cloud deletions.
 *
 * Every individual read, batch commit, and document deletion enforces its own timeout;
 * no single short timeout is ever wrapped around an entire multi-conversation page loop.
 */
data class CloudDeletionTimeouts(
    val conversationPageReadTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_PAGE_READ_TIMEOUT_MS,
    val messagePageReadTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_PAGE_READ_TIMEOUT_MS,
    val messageBatchCommitTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_BATCH_COMMIT_TIMEOUT_MS,
    val conversationDeleteTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_DOC_DELETE_TIMEOUT_MS,
    val memoryFactPageReadTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_PAGE_READ_TIMEOUT_MS,
    val memoryFactBatchCommitTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_BATCH_COMMIT_TIMEOUT_MS,
    val profileDeleteTimeoutMs: Long = PaginatedCloudDeleter.DEFAULT_DOC_DELETE_TIMEOUT_MS
) {
    init {
        require(conversationPageReadTimeoutMs > 0) { "conversationPageReadTimeoutMs must be positive" }
        require(messagePageReadTimeoutMs > 0) { "messagePageReadTimeoutMs must be positive" }
        require(messageBatchCommitTimeoutMs > 0) { "messageBatchCommitTimeoutMs must be positive" }
        require(conversationDeleteTimeoutMs > 0) { "conversationDeleteTimeoutMs must be positive" }
        require(memoryFactPageReadTimeoutMs > 0) { "memoryFactPageReadTimeoutMs must be positive" }
        require(memoryFactBatchCommitTimeoutMs > 0) { "memoryFactBatchCommitTimeoutMs must be positive" }
        require(profileDeleteTimeoutMs > 0) { "profileDeleteTimeoutMs must be positive" }
    }
}

data class CloudDeletionSummary(
    val conversationsDeleted: Int,
    val messagesDeleted: Int,
    val memoryFactsDeleted: Int,
    val profileDeleted: Boolean,
    val orphanMessagesDeleted: Int = 0
) {
    val totalMessagesDeleted: Int
        get() = messagesDeleted + orphanMessagesDeleted
}

/**
 * Pure paginated deletion helper used by `deleteConversation` and `deleteAllCloudData`.
 *
 * Reads pages directly from the server, deletes each page inside a confirmed batch with its own
 * individual timeout, re-queries until the collection returns empty on the server, and guards
 * against infinite loops if the backend repeatedly returns identical document IDs.
 */
object PaginatedCloudDeleter {
    const val MAX_FIRESTORE_BATCH_WRITES = 500
    const val DEFAULT_MESSAGE_PAGE_SIZE = 400
    const val DEFAULT_CONVERSATION_PAGE_SIZE = 100
    const val DEFAULT_FACT_PAGE_SIZE = 400
    const val DEFAULT_PAGE_READ_TIMEOUT_MS = 15_000L
    const val DEFAULT_BATCH_COMMIT_TIMEOUT_MS = 20_000L
    const val DEFAULT_DOC_DELETE_TIMEOUT_MS = 15_000L

    private val VALID_PATH_ID_REGEX = Regex("^[a-zA-Z0-9_\\-]{1,128}$")

    /**
     * Defense-in-depth validator ensuring a Firestore document path returned by a
     * `collectionGroup("messages")` query strictly belongs to
     * `users/{uid}/conversations/{conversationId}/messages/{messageId}` with valid ID segments.
     */
    fun isOwnedMessageDocumentPath(uid: String, documentPath: String): Boolean {
        if (!VALID_PATH_ID_REGEX.matches(uid) || documentPath.isBlank()) return false
        if (documentPath.startsWith("/") || documentPath.endsWith("/")) return false
        val segments = documentPath.split('/')
        if (segments.size != 6) return false
        return segments[0] == "users" &&
            segments[1] == uid &&
            segments[2] == "conversations" &&
            VALID_PATH_ID_REGEX.matches(segments[3]) &&
            segments[4] == "messages" &&
            VALID_PATH_ID_REGEX.matches(segments[5])
    }

    /**
     * Verifies every document in a `collectionGroup("messages")` batch strictly belongs to [uid]
     * by both document path namespace and `userId` field before adding it to a delete batch.
     *
     * Throws [SecurityException] (without leaking raw UIDs/paths) if any foreign or unexpected
     * document is encountered so the batch is aborted rather than deleting foreign data or
     * silently masking an inconsistent query result.
     */
    fun <M> requireAllOwnedMessages(
        uid: String,
        page: List<M>,
        pathOf: (M) -> String,
        ownerUidOf: (M) -> String?
    ): List<M> {
        for (item in page) {
            val path = pathOf(item)
            val owner = ownerUidOf(item)
            if (!isOwnedMessageDocumentPath(uid, path) || owner != uid) {
                throw SecurityException(
                    "Refused to delete message outside authenticated owner namespace during bulk cloud deletion."
                )
            }
        }
        return page
    }

    /**
     * Deletes a single flat collection in pages where [deleteBatch] performs ONE batch commit.
     * After deleting a page, always re-queries [fetchNextPage] and exits ONLY when an empty page
     * is returned (verifying on the server that no documents remain).
     *
     * Do NOT nest multi-page subcollection loops inside [deleteBatch]; use
     * [deleteAllCloudUserData] for parent-child hierarchical deletions so each network call gets
     * its own independent timeout.
     */
    suspend fun <T> deleteAllInPages(
        pageSize: Int,
        readTimeoutMs: Long = DEFAULT_PAGE_READ_TIMEOUT_MS,
        commitTimeoutMs: Long = DEFAULT_BATCH_COMMIT_TIMEOUT_MS,
        ensureActiveSession: () -> Unit = {},
        idOf: (T) -> String,
        fetchNextPage: suspend (limit: Int) -> List<T>,
        deleteBatch: suspend (List<T>) -> Unit
    ): Int {
        require(pageSize in 1..MAX_FIRESTORE_BATCH_WRITES) {
            "pageSize must be between 1 and $MAX_FIRESTORE_BATCH_WRITES"
        }
        var totalDeleted = 0
        var previousPageIds: Set<String>? = null

        while (true) {
            currentCoroutineContext().ensureActive()
            ensureActiveSession()
            val page = withTimeout(readTimeoutMs) { fetchNextPage(pageSize) }
            if (page.isEmpty()) {
                return totalDeleted
            }
            val currentIds = page.mapTo(HashSet(page.size), idOf)
            if (previousPageIds != null && currentIds == previousPageIds) {
                throw IllegalStateException("Paginated deletion made no progress; remaining documents could not be removed.")
            }
            currentCoroutineContext().ensureActive()
            ensureActiveSession()
            withTimeout(commitTimeoutMs) { deleteBatch(page) }
            totalDeleted += page.size
            previousPageIds = currentIds
        }
    }

    /**
     * Deletes all cloud user data with **strict per-operation timeouts** (no outer timeout across
     * multiple conversations or message pages) and **mandatory parent-child ordering**:
     *
     * 1. Fetch a page of conversations from the server (`conversationPageReadTimeoutMs`).
     * 2. For each conversation in the page:
     *    a. Delete all its messages in pages (`messagePageReadTimeoutMs` / `messageBatchCommitTimeoutMs`)
     *       and confirm on the server that the `messages` subcollection returns empty.
     *    b. Delete that conversation's parent document (`conversationDeleteTimeoutMs`).
     *    c. Proceed to the next conversation.
     * 3. Repeat step 1 until the conversations collection returns empty (with duplicate-page progress guard).
     * 4. When [fetchOrphanMessagePage] and [deleteOrphanMessageBatch] are provided, drain any
     *    remaining orphan messages (whose parent conversation documents were already deleted) via
     *    owner-scoped `collectionGroup("messages")` pagination using [orphanMessageIdOf] (which
     *    SHOULD return the full document path so identical message IDs across different deleted
     *    conversations never collide in the progress guard).
     * 5. Delete all memory facts in pages (`memoryFactPageReadTimeoutMs` / `memoryFactBatchCommitTimeoutMs`).
     * 6. Delete the user profile document last (`profileDeleteTimeoutMs`).
     *
     * Safe to resume after any failure or cancellation: previously deleted messages, orphan
     * messages, and conversations are already absent on the server, and the user profile document
     * is never deleted until all conversations, orphan messages, and memory facts are confirmed empty.
     */
    suspend fun <C, M, F> deleteAllCloudUserData(
        conversationPageSize: Int = DEFAULT_CONVERSATION_PAGE_SIZE,
        messagePageSize: Int = DEFAULT_MESSAGE_PAGE_SIZE,
        memoryFactPageSize: Int = DEFAULT_FACT_PAGE_SIZE,
        timeouts: CloudDeletionTimeouts = CloudDeletionTimeouts(),
        ensureActiveSession: () -> Unit = {},
        conversationIdOf: (C) -> String,
        messageIdOf: (M) -> String,
        memoryFactIdOf: (F) -> String,
        fetchConversationPage: suspend (limit: Int) -> List<C>,
        fetchMessagePage: suspend (conversation: C, limit: Int) -> List<M>,
        deleteMessageBatch: suspend (conversation: C, page: List<M>) -> Unit,
        deleteConversationDoc: suspend (conversation: C) -> Unit,
        fetchMemoryFactPage: suspend (limit: Int) -> List<F>,
        deleteMemoryFactBatch: suspend (page: List<F>) -> Unit,
        deleteProfileDoc: suspend () -> Unit,
        orphanMessageIdOf: (M) -> String = messageIdOf,
        fetchOrphanMessagePage: (suspend (limit: Int) -> List<M>)? = null,
        deleteOrphanMessageBatch: (suspend (page: List<M>) -> Unit)? = null
    ): CloudDeletionSummary {
        require(conversationPageSize > 0) { "conversationPageSize must be positive" }
        require((fetchOrphanMessagePage == null) == (deleteOrphanMessageBatch == null)) {
            "fetchOrphanMessagePage and deleteOrphanMessageBatch must both be provided or both be null"
        }
        var totalConversationsDeleted = 0
        var totalMessagesDeleted = 0
        var previousConversationPageIds: Set<String>? = null

        while (true) {
            currentCoroutineContext().ensureActive()
            ensureActiveSession()
            val convPage = withTimeout(timeouts.conversationPageReadTimeoutMs) {
                fetchConversationPage(conversationPageSize)
            }
            if (convPage.isEmpty()) {
                break
            }
            val currentConvIds = convPage.mapTo(HashSet(convPage.size), conversationIdOf)
            if (previousConversationPageIds != null && currentConvIds == previousConversationPageIds) {
                throw IllegalStateException("Paginated conversation deletion made no progress; remaining conversations could not be removed.")
            }

            for (conv in convPage) {
                currentCoroutineContext().ensureActive()
                ensureActiveSession()

                // 1) Drain every message page & re-verify empty subcollection on server.
                totalMessagesDeleted += deleteAllInPages(
                    pageSize = messagePageSize,
                    readTimeoutMs = timeouts.messagePageReadTimeoutMs,
                    commitTimeoutMs = timeouts.messageBatchCommitTimeoutMs,
                    ensureActiveSession = ensureActiveSession,
                    idOf = messageIdOf,
                    fetchNextPage = { limit -> fetchMessagePage(conv, limit) },
                    deleteBatch = { msgPage -> deleteMessageBatch(conv, msgPage) }
                )

                // 2) Only after server confirms messages subcollection is empty, delete parent doc.
                currentCoroutineContext().ensureActive()
                ensureActiveSession()
                withTimeout(timeouts.conversationDeleteTimeoutMs) {
                    deleteConversationDoc(conv)
                }
                totalConversationsDeleted += 1
            }

            previousConversationPageIds = currentConvIds
        }

        // 3) Drain any orphan messages left behind under deleted conversation parent documents.
        val totalOrphanMessagesDeleted = if (fetchOrphanMessagePage != null && deleteOrphanMessageBatch != null) {
            deleteAllInPages(
                pageSize = messagePageSize,
                readTimeoutMs = timeouts.messagePageReadTimeoutMs,
                commitTimeoutMs = timeouts.messageBatchCommitTimeoutMs,
                ensureActiveSession = ensureActiveSession,
                idOf = orphanMessageIdOf,
                fetchNextPage = fetchOrphanMessagePage,
                deleteBatch = deleteOrphanMessageBatch
            )
        } else {
            0
        }

        // 4) Drain memory facts in pages with their own independent read/commit timeouts.
        val totalFactsDeleted = deleteAllInPages(
            pageSize = memoryFactPageSize,
            readTimeoutMs = timeouts.memoryFactPageReadTimeoutMs,
            commitTimeoutMs = timeouts.memoryFactBatchCommitTimeoutMs,
            ensureActiveSession = ensureActiveSession,
            idOf = memoryFactIdOf,
            fetchNextPage = fetchMemoryFactPage,
            deleteBatch = deleteMemoryFactBatch
        )

        // 5) Delete the user profile document last.
        currentCoroutineContext().ensureActive()
        ensureActiveSession()
        withTimeout(timeouts.profileDeleteTimeoutMs) {
            deleteProfileDoc()
        }

        return CloudDeletionSummary(
            conversationsDeleted = totalConversationsDeleted,
            messagesDeleted = totalMessagesDeleted,
            memoryFactsDeleted = totalFactsDeleted,
            profileDeleted = true,
            orphanMessagesDeleted = totalOrphanMessagesDeleted
        )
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
        clearLocalStorage: suspend () -> Unit,
        chunkConversations: (List<Pair<String, C>>) -> List<List<Pair<String, C>>> = { it.chunked(batchSize) },
        chunkMessages: (List<Pair<String, M>>) -> List<List<Pair<String, M>>> = { it.chunked(batchSize) },
        chunkFacts: (List<Pair<String, F>>) -> List<List<Pair<String, F>>> = { it.chunked(batchSize) }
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

        for (chunk in chunkConversations(missingConversations)) {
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

            for (chunk in chunkMessages(missingMessages)) {
                currentCoroutineContext().ensureActive()
                withTimeout(batchTimeoutMs) { writeMessageBatch(targetConvId, chunk) }
            }
        }

        if (facts.isNotEmpty()) {
            val existingFactIds = fetchExistingFactIds()
            val missingFacts = facts
                .map { fact -> targetFactIdOf(fact) to fact }
                .filter { (factId, _) -> factId !in existingFactIds }

            for (chunk in chunkFacts(missingFacts)) {
                currentCoroutineContext().ensureActive()
                withTimeout(batchTimeoutMs) { writeFactBatch(chunk) }
            }
        }

        // Reached ONLY after every single page read and server batch write succeeded.
        withTimeout(opTimeoutMs) { clearLocalStorage() }
    }
}
