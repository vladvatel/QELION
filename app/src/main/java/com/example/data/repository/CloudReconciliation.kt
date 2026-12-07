package com.example.data.repository

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withTimeout
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
 * Computes compact, privacy-preserving SHA-256 hex digests for field-equality verification
 * so user text (titles, summaries, memory fact keys/values) is never written in plaintext
 * to pending reconciliation metadata on disk.
 */
object ReconciliationHash {
    fun sha256Hex(value: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(value.toByteArray(StandardCharsets.UTF_8))
        val out = StringBuilder(digest.size * 2)
        for (byte in digest) {
            val v = byte.toInt() and 0xFF
            out.append(HEX_CHARS[v ushr 4])
            out.append(HEX_CHARS[v and 0x0F])
        }
        return out.toString()
    }

    private const val HEX_CHARS = "0123456789abcdef"
}

/**
 * Identifies the exact cloud resource(s) affected by a tracked write, deletion, or migration.
 *
 * A cancelled operation may ONLY clear its uncertainty once its specific [CloudReconciliationScope]
 * is verified on the server (`Source.SERVER`) or explicitly superseded by a server-confirmed
 * operation targeting the exact same resource.
 */
sealed interface CloudReconciliationScope {

    /**
     * Returns `true` iff a **server-confirmed** completion of `this` scope guarantees that any
     * earlier uncertain cancellation of [older] is resolved or intentionally overwritten.
     *
     * Unrelated resources MUST always return `false`.
     */
    fun supersedes(older: CloudReconciliationScope): Boolean

    /** Serializes this scope to a compact, versioned string with zero plaintext user content. */
    fun serialize(): String

    data class DeleteConversation(
        val conversationId: String
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean = when (older) {
            is DeleteConversation -> older.conversationId == conversationId
            is CreateConversation -> older.conversationId == conversationId
            is RenameConversation -> older.conversationId == conversationId
            is UpdateConversationSummary -> older.conversationId == conversationId
            is SaveMessage -> older.conversationId == conversationId
            is DeleteMessage -> older.conversationId == conversationId
            else -> false
        }

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_DELETE_CONV|${encode(conversationId)}"
    }

    data object DeleteAllCloudData : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean = when (older) {
            is DeleteAllCloudData,
            is DeleteConversation,
            is CreateConversation,
            is RenameConversation,
            is UpdateConversationSummary,
            is SaveMessage,
            is DeleteMessage,
            is SaveMemoryFact,
            is DeleteMemoryFact,
            is SyncUserPreferences -> true
            // Local Room records remain independent of wiping existing cloud records.
            is LocalToCloudMigration,
            is Unscoped -> false
        }

        override fun serialize(): String = "$FORMAT_VERSION|$TYPE_DELETE_ALL"
    }

    data object LocalToCloudMigration : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is LocalToCloudMigration

        override fun serialize(): String = "$FORMAT_VERSION|$TYPE_MIGRATION"
    }

    data class CreateConversation(
        val conversationId: String,
        val expectedClientCreatedAt: Long
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is CreateConversation && older.conversationId == conversationId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_CREATE_CONV|${encode(conversationId)}|$expectedClientCreatedAt"
    }

    data class RenameConversation(
        val conversationId: String,
        val expectedTitleHash: String,
        val expectedClientUpdatedAt: Long
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is RenameConversation && older.conversationId == conversationId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_RENAME_CONV|${encode(conversationId)}|$expectedTitleHash|$expectedClientUpdatedAt"
    }

    data class UpdateConversationSummary(
        val conversationId: String,
        val expectedSummaryHash: String?
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is UpdateConversationSummary && older.conversationId == conversationId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_UPDATE_SUMMARY|${encode(conversationId)}|${expectedSummaryHash ?: NULL_SENTINEL}"
    }

    data class SaveMessage(
        val conversationId: String,
        val messageId: String,
        val expectedClientCreatedAt: Long
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            (older is SaveMessage || older is DeleteMessage) &&
                older.conversationIdOrNull() == conversationId &&
                older.messageIdOrNull() == messageId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SAVE_MSG|${encode(conversationId)}|${encode(messageId)}|$expectedClientCreatedAt"
    }

    data class DeleteMessage(
        val conversationId: String,
        val messageId: String
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            (older is DeleteMessage || older is SaveMessage) &&
                older.conversationIdOrNull() == conversationId &&
                older.messageIdOrNull() == messageId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_DELETE_MSG|${encode(conversationId)}|${encode(messageId)}"
    }

    data class SaveMemoryFact(
        val factId: String,
        val expectedKeyHash: String,
        val expectedValueHash: String,
        val expectedClientUpdatedAt: Long
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            (older is SaveMemoryFact || older is DeleteMemoryFact) &&
                older.factIdOrNull() == factId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SAVE_FACT|${encode(factId)}|$expectedKeyHash|$expectedValueHash|$expectedClientUpdatedAt"
    }

    data class DeleteMemoryFact(
        val factId: String
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            (older is DeleteMemoryFact || older is SaveMemoryFact) &&
                older.factIdOrNull() == factId

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_DELETE_FACT|${encode(factId)}"
    }

    data class SyncUserPreferences(
        val expectedStartupDestination: String,
        val expectedDeveloperIntroShown: Boolean
    ) : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is SyncUserPreferences

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SYNC_PREFS|${encode(expectedStartupDestination)}|$expectedDeveloperIntroShown"
    }

    /**
     * Fallback scope used only by default test signatures where no concrete resource scope is passed.
     * NEVER supersedes any other operation and NEVER gets cleared by generic snapshots.
     */
    data class Unscoped(val label: String = "unscoped") : CloudReconciliationScope {
        override fun supersedes(older: CloudReconciliationScope): Boolean = false

        override fun serialize(): String = "$FORMAT_VERSION|$TYPE_UNSCOPED|${encode(label)}"
    }

    companion object {
        private const val FORMAT_VERSION = "v1"
        private const val NULL_SENTINEL = "-"
        private const val TYPE_DELETE_CONV = "del_conv"
        private const val TYPE_DELETE_ALL = "del_all"
        private const val TYPE_MIGRATION = "migration"
        private const val TYPE_CREATE_CONV = "create_conv"
        private const val TYPE_RENAME_CONV = "rename_conv"
        private const val TYPE_UPDATE_SUMMARY = "upd_summary"
        private const val TYPE_SAVE_MSG = "save_msg"
        private const val TYPE_DELETE_MSG = "del_msg"
        private const val TYPE_SAVE_FACT = "save_fact"
        private const val TYPE_DELETE_FACT = "del_fact"
        private const val TYPE_SYNC_PREFS = "sync_prefs"
        private const val TYPE_UNSCOPED = "unscoped"

        private val SHA256_REGEX = Regex("^[0-9a-f]{64}$")

        private fun encode(raw: String): String =
            URLEncoder.encode(raw, StandardCharsets.UTF_8.name())

        private fun decode(encoded: String): String? = runCatching {
            URLDecoder.decode(encoded, StandardCharsets.UTF_8.name())
        }.getOrNull()

        private fun parseHash(raw: String): String? = raw.takeIf { SHA256_REGEX.matches(it) }

        fun deserialize(raw: String): CloudReconciliationScope? {
            val parts = raw.split('|')
            if (parts.size < 2 || parts[0] != FORMAT_VERSION) return null
            return when (parts[1]) {
                TYPE_DELETE_CONV -> {
                    if (parts.size != 3) return null
                    val id = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    DeleteConversation(id)
                }
                TYPE_DELETE_ALL -> {
                    if (parts.size != 2) return null
                    DeleteAllCloudData
                }
                TYPE_MIGRATION -> {
                    if (parts.size != 2) return null
                    LocalToCloudMigration
                }
                TYPE_CREATE_CONV -> {
                    if (parts.size != 4) return null
                    val id = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val ts = parts[3].toLongOrNull() ?: return null
                    CreateConversation(id, ts)
                }
                TYPE_RENAME_CONV -> {
                    if (parts.size != 5) return null
                    val id = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val hash = parseHash(parts[3]) ?: return null
                    val ts = parts[4].toLongOrNull() ?: return null
                    RenameConversation(id, hash, ts)
                }
                TYPE_UPDATE_SUMMARY -> {
                    if (parts.size != 4) return null
                    val id = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val hash = if (parts[3] == NULL_SENTINEL) null else (parseHash(parts[3]) ?: return null)
                    UpdateConversationSummary(id, hash)
                }
                TYPE_SAVE_MSG -> {
                    if (parts.size != 5) return null
                    val convId = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val msgId = decode(parts[3])?.takeIf { it.isNotEmpty() } ?: return null
                    val ts = parts[4].toLongOrNull() ?: return null
                    SaveMessage(convId, msgId, ts)
                }
                TYPE_DELETE_MSG -> {
                    if (parts.size != 4) return null
                    val convId = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val msgId = decode(parts[3])?.takeIf { it.isNotEmpty() } ?: return null
                    DeleteMessage(convId, msgId)
                }
                TYPE_SAVE_FACT -> {
                    if (parts.size != 6) return null
                    val factId = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val keyHash = parseHash(parts[3]) ?: return null
                    val valHash = parseHash(parts[4]) ?: return null
                    val ts = parts[5].toLongOrNull() ?: return null
                    SaveMemoryFact(factId, keyHash, valHash, ts)
                }
                TYPE_DELETE_FACT -> {
                    if (parts.size != 3) return null
                    val factId = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    DeleteMemoryFact(factId)
                }
                TYPE_SYNC_PREFS -> {
                    if (parts.size != 4) return null
                    val dest = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    val intro = parts[3].toBooleanStrictOrNull() ?: return null
                    SyncUserPreferences(dest, intro)
                }
                TYPE_UNSCOPED -> {
                    if (parts.size != 3) return null
                    val label = decode(parts[2])?.takeIf { it.isNotEmpty() } ?: return null
                    Unscoped(label)
                }
                else -> null
            }
        }
    }
}

private fun CloudReconciliationScope.conversationIdOrNull(): String? = when (this) {
    is CloudReconciliationScope.SaveMessage -> conversationId
    is CloudReconciliationScope.DeleteMessage -> conversationId
    else -> null
}

private fun CloudReconciliationScope.messageIdOrNull(): String? = when (this) {
    is CloudReconciliationScope.SaveMessage -> messageId
    is CloudReconciliationScope.DeleteMessage -> messageId
    else -> null
}

private fun CloudReconciliationScope.factIdOrNull(): String? = when (this) {
    is CloudReconciliationScope.SaveMemoryFact -> factId
    is CloudReconciliationScope.DeleteMemoryFact -> factId
    else -> null
}

/**
 * Distinct requirement tracked for each cancelled/interrupted cloud operation.
 * Bound strictly to the [sessionId] that originated the operation.
 */
data class ReconciliationRequirement(
    val id: Long,
    val tokenId: Long,
    val sessionId: String?,
    val scope: CloudReconciliationScope
)

/**
 * Result of verifying a single [ReconciliationRequirement] directly against the server (`Source.SERVER`).
 */
sealed interface ReconciliationOutcome {
    /** Authoritative server check proved the exact resource matches the completed operation. */
    data object Reconciled : ReconciliationOutcome

    /** Authoritative server check succeeded, but the resource is still incomplete or mismatched. */
    data class StillPending(val reason: String) : ReconciliationOutcome

    /**
     * Verification failed due to network error, timeout, permission error, or external cancellation.
     * NEVER treated as [Reconciled].
     */
    data class Failed(
        val error: Throwable,
        val isPermissionError: Boolean = false
    ) : ReconciliationOutcome

    /** Active user session changed before or during verification; result discarded without mutation. */
    data object StaleSession : ReconciliationOutcome
}

data class ReconciliationBatchReport(
    val reconciledCount: Int = 0,
    val stillPendingCount: Int = 0,
    val failedCount: Int = 0,
    val staleSession: Boolean = false
)

/**
 * Optional per-UID persistence store so interrupted operations survive app restart without
 * leaking pending requirements across different user accounts.
 */
interface PendingReconciliationStore {
    fun loadScopes(uid: String): List<CloudReconciliationScope>
    fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>)
    fun clear(uid: String)
}

/**
 * Thread-safe in-memory [PendingReconciliationStore] for unit tests and non-Android callers.
 */
class InMemoryPendingReconciliationStore : PendingReconciliationStore {
    private val lock = Any()
    private val byUid = HashMap<String, List<String>>()

    override fun loadScopes(uid: String): List<CloudReconciliationScope> = synchronized(lock) {
        byUid[uid].orEmpty().mapNotNull(CloudReconciliationScope::deserialize)
    }

    override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
        synchronized(lock) {
            if (scopes.isEmpty()) {
                byUid.remove(uid)
            } else {
                byUid[uid] = scopes.map(CloudReconciliationScope::serialize).distinct()
            }
        }
    }

    override fun clear(uid: String) {
        synchronized(lock) {
            byUid.remove(uid)
        }
    }
}

/**
 * Pure, cancellable authoritative server reconciler for interrupted cloud operations.
 *
 * Guarantees:
 * - Never executes network checks inside `NonCancellable` during coroutine cancellation.
 * - Re-validates `isSessionActive()` before and after every server read.
 * - Applies independent `withTimeout(timeoutMs)` bounds to each server call.
 * - Never confuses `PERMISSION_DENIED`, timeouts, or network errors with a deleted/absent resource.
 * - Never clears local Room storage during migration reconciliation until every local record
 *   is confirmed present on the server.
 */
object CloudOperationReconciler {
    const val DEFAULT_VERIFY_TIMEOUT_MS = 15_000L

    /**
     * Detects `PERMISSION_DENIED` without eagerly touching `FirebaseFirestoreException.Code`
     * (which calls stubbed `android.util.SparseArray` on pure JVM unit tests).
     */
    fun isPermissionDeniedError(error: Throwable): Boolean {
        val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
        if (firestoreError != null) {
            return firestoreError.code.name == "PERMISSION_DENIED"
        }
        return generateSequence(error) { it.cause }.any { cause ->
            cause is SecurityException ||
                cause.message?.contains("PERMISSION_DENIED", ignoreCase = true) == true
        }
    }

    /**
     * Verifies a cancelled `deleteConversation(id)` against the server:
     * BOTH the `messages` subcollection MUST be empty AND the parent conversation doc MUST be absent.
     */
    suspend fun reconcileDeleteConversation(
        hasMessagesOnServer: suspend () -> Boolean,
        conversationExistsOnServer: suspend () -> Boolean,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val hasMessages = runStep(timeoutMs, isSessionActive, hasMessagesOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (hasMessages) {
            return@guardVerification ReconciliationOutcome.StillPending("messages_remaining")
        }

        val docExists = runStep(timeoutMs, isSessionActive, conversationExistsOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (docExists) {
            return@guardVerification ReconciliationOutcome.StillPending("conversation_doc_exists")
        }

        ReconciliationOutcome.Reconciled
    }

    /**
     * Verifies a cancelled `deleteAllCloudData()` against the server in strict order:
     * 1. `conversations` collection empty (and if any conversation remains, returns [StillPending]
     *    without touching the profile check).
     * 2. `memoryFacts` collection empty.
     * 3. **Only after** all prior collections are confirmed empty, verifies `users/{uid}` profile
     *    document no longer exists.
     */
    suspend fun reconcileDeleteAllCloudData(
        hasAnyConversationOnServer: suspend () -> Boolean,
        hasAnyMemoryFactOnServer: suspend () -> Boolean,
        profileExistsOnServer: suspend () -> Boolean,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val hasConversations = runStep(timeoutMs, isSessionActive, hasAnyConversationOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (hasConversations) {
            return@guardVerification ReconciliationOutcome.StillPending("conversations_remaining")
        }

        val hasFacts = runStep(timeoutMs, isSessionActive, hasAnyMemoryFactOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (hasFacts) {
            return@guardVerification ReconciliationOutcome.StillPending("memory_facts_remaining")
        }

        val profileExists = runStep(timeoutMs, isSessionActive, profileExistsOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (profileExists) {
            return@guardVerification ReconciliationOutcome.StillPending("profile_doc_exists")
        }

        ReconciliationOutcome.Reconciled
    }

    /**
     * Verifies a cancelled Room -> Firestore migration against the server using bulk paginated
     * ID lookups (zero N+1 per-document checks).
     *
     * Local Room data is cleared via [clearLocalStorage] ONLY after the profile document AND
     * every local conversation, message, and memory fact are confirmed present on the server.
     */
    suspend fun <C, M, F> reconcileLocalToCloudMigration(
        profileExistsOnServer: suspend () -> Boolean,
        loadLocalConversations: suspend () -> List<C>,
        loadLocalMessages: suspend (C) -> List<M>,
        loadLocalFacts: suspend () -> List<F>,
        conversationIdOf: (C) -> String,
        messageIdOf: (M) -> String,
        factIdOf: (F) -> String,
        isValidServerId: (String) -> Boolean = { LocalMigrationCoordinator.isValidFirestoreId(it) },
        fetchServerConversationIds: suspend () -> Set<String>,
        fetchServerMessageIds: suspend (conversationId: String) -> Set<String>,
        fetchServerFactIds: suspend () -> Set<String>,
        clearLocalStorage: suspend () -> Unit,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val profileExists = runStep(timeoutMs, isSessionActive, profileExistsOnServer)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (!profileExists) {
            return@guardVerification ReconciliationOutcome.StillPending("profile_doc_missing")
        }

        val localConversations = runStep(timeoutMs, isSessionActive, loadLocalConversations)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        val localFacts = runStep(timeoutMs, isSessionActive, loadLocalFacts)
            ?: return@guardVerification ReconciliationOutcome.StaleSession

        if (localConversations.isEmpty() && localFacts.isEmpty()) {
            return@guardVerification ReconciliationOutcome.Reconciled
        }

        if (localConversations.isNotEmpty()) {
            val localConvIds = localConversations.map(conversationIdOf)
            if (localConvIds.any { !isValidServerId(it) }) {
                return@guardVerification ReconciliationOutcome.StillPending("non_deterministic_conversation_id")
            }
            // fetchServerConversationIds already applies per-page timeouts inside collectAllPagedIds.
            currentCoroutineContext().ensureActive()
            if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
            val serverConvIds = fetchServerConversationIds()
            if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

            if (localConvIds.any { it !in serverConvIds }) {
                return@guardVerification ReconciliationOutcome.StillPending("conversations_missing_on_server")
            }

            for (conv in localConversations) {
                val convId = conversationIdOf(conv)
                val localMessages = runStep(timeoutMs, isSessionActive) { loadLocalMessages(conv) }
                    ?: return@guardVerification ReconciliationOutcome.StaleSession
                if (localMessages.isEmpty()) continue

                val localMsgIds = localMessages.map(messageIdOf)
                if (localMsgIds.any { !isValidServerId(it) }) {
                    return@guardVerification ReconciliationOutcome.StillPending("non_deterministic_message_id")
                }

                currentCoroutineContext().ensureActive()
                if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
                val serverMsgIds = fetchServerMessageIds(convId)
                if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

                if (localMsgIds.any { it !in serverMsgIds }) {
                    return@guardVerification ReconciliationOutcome.StillPending("messages_missing_on_server")
                }
            }
        }

        if (localFacts.isNotEmpty()) {
            val localFactIds = localFacts.map(factIdOf)
            if (localFactIds.any { !isValidServerId(it) }) {
                return@guardVerification ReconciliationOutcome.StillPending("non_deterministic_fact_id")
            }
            currentCoroutineContext().ensureActive()
            if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
            val serverFactIds = fetchServerFactIds()
            if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

            if (localFactIds.any { it !in serverFactIds }) {
                return@guardVerification ReconciliationOutcome.StillPending("memory_facts_missing_on_server")
            }
        }

        // Every single local conversation, message, and fact is now confirmed on Source.SERVER.
        runStep(timeoutMs, isSessionActive) { clearLocalStorage() }
            ?: return@guardVerification ReconciliationOutcome.StaleSession

        ReconciliationOutcome.Reconciled
    }

    /**
     * Verifies an interrupted asynchronous document write `Task` directly against the server.
     * [verifyResourceMatchesExpected] must read with `Source.SERVER` and return `true` ONLY when
     * the authoritative document state matches the requested write (`!exists` for deletes,
     * `exists` + expected fields/hashes for creates/updates).
     */
    suspend fun reconcileAsyncDocumentWrite(
        verifyResourceMatchesExpected: suspend () -> Boolean,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val matches = runStep(timeoutMs, isSessionActive, verifyResourceMatchesExpected)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (matches) {
            ReconciliationOutcome.Reconciled
        } else {
            ReconciliationOutcome.StillPending("server_document_state_mismatch")
        }
    }

    /**
     * Executes [verifier] for [requirement] and removes ONLY that [requirement] from [tracker]
     * if and only if the outcome is [ReconciliationOutcome.Reconciled] AND the session bound to
     * [requirement] is still active both before and after the server verification completes.
     */
    suspend fun verifyAndApplyToTracker(
        tracker: CloudSyncStateTracker,
        requirement: ReconciliationRequirement,
        isSessionActive: () -> Boolean,
        onReconciled: (ReconciliationRequirement) -> Unit = {},
        verifier: suspend (ReconciliationRequirement) -> ReconciliationOutcome
    ): ReconciliationOutcome {
        if (!isSessionActive() || tracker.currentSessionId != requirement.sessionId) {
            return ReconciliationOutcome.StaleSession
        }
        val outcome = verifier(requirement)
        if (!isSessionActive() || tracker.currentSessionId != requirement.sessionId) {
            return ReconciliationOutcome.StaleSession
        }
        if (outcome is ReconciliationOutcome.Reconciled) {
            val removed = tracker.markReconciled(
                requirementId = requirement.id,
                expectedSessionId = requirement.sessionId
            )
            if (!removed) {
                return ReconciliationOutcome.StaleSession
            }
            onReconciled(requirement)
        }
        return outcome
    }

    private suspend fun <T> runStep(
        timeoutMs: Long,
        isSessionActive: () -> Boolean,
        block: suspend () -> T
    ): T? {
        currentCoroutineContext().ensureActive()
        if (!isSessionActive()) return null
        val value = withTimeout(timeoutMs) { block() }
        if (!isSessionActive()) return null
        return value
    }

    private suspend fun guardVerification(
        isSessionActive: () -> Boolean,
        block: suspend () -> ReconciliationOutcome
    ): ReconciliationOutcome {
        currentCoroutineContext().ensureActive()
        if (!isSessionActive()) return ReconciliationOutcome.StaleSession
        return try {
            block()
        } catch (e: TimeoutCancellationException) {
            if (!currentCoroutineContext().isActive) {
                throw e
            }
            if (!isSessionActive()) {
                ReconciliationOutcome.StaleSession
            } else {
                ReconciliationOutcome.Failed(e, isPermissionError = false)
            }
        } catch (e: CancellationException) {
            if (!currentCoroutineContext().isActive) {
                throw e
            }
            if (!isSessionActive()) {
                ReconciliationOutcome.StaleSession
            } else {
                ReconciliationOutcome.Failed(
                    CloudOperationInterruptedException(
                        message = "Verificarea stării pe server a fost întreruptă.",
                        cause = e
                    ),
                    isPermissionError = false
                )
            }
        } catch (e: Exception) {
            if (!isSessionActive()) {
                ReconciliationOutcome.StaleSession
            } else {
                ReconciliationOutcome.Failed(
                    error = e,
                    isPermissionError = isPermissionDeniedError(e)
                )
            }
        }
    }
}
