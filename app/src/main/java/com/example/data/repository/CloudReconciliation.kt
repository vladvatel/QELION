package com.example.data.repository

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import java.io.IOException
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
 * Defines whether an interrupted/uncertain [CloudReconciliationScope] may be safely resumed
 * automatically during reconciliation, followed by an authoritative `Source.SERVER` check.
 */
enum class ReconciliationResumePolicy {
    /**
     * Multi-step operation reflecting explicit user intent whose remaining steps can be safely
     * continued idempotently from authoritative server state and/or durable local Room tables
     * (e.g. `DeleteConversation`, `DeleteAllCloudData`, `LocalToCloudMigration`).
     */
    SAFE_IDEMPOTENT_RESUME,

    /**
     * Single-document deletion identified by exact resource ID from explicit user intent.
     * Deleting an already-deleted Firestore document is an idempotent no-op.
     */
    SAFE_IDEMPOTENT_DELETE,

    /**
     * Content-mutating write whose original payload is NOT persisted in plaintext (only SHA-256
     * hashes/metadata are saved). MUST NEVER reconstruct text from hashes or auto-replay guessed
     * data; stays [ReconciliationOutcome.StillPending] with `requiresSourcePayload = true` until
     * server verification matches or the caller re-issues the write from the original source.
     */
    VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD
}

/**
 * Records why a [ReconciliationRequirement] was registered.
 */
enum class ReconciliationOrigin {
    CANCELLED,
    TIMED_OUT,
    RESTORED
}

/**
 * Identifies the exact cloud resource(s) affected by a tracked write, deletion, or migration.
 *
 * A cancelled or timed-out operation may ONLY clear its uncertainty once its specific
 * [CloudReconciliationScope] is verified on the server (`Source.SERVER`) or explicitly superseded
 * by a server-confirmed operation targeting the exact same resource.
 */
sealed interface CloudReconciliationScope {

    /** Whether reconciliation may automatically resume remaining incomplete work for this scope. */
    val resumePolicy: ReconciliationResumePolicy

    /**
     * Returns `true` iff a **server-confirmed** completion of `this` scope guarantees that any
     * earlier uncertain cancellation or timeout of [older] is resolved or intentionally overwritten.
     *
     * Unrelated resources MUST always return `false`.
     */
    fun supersedes(older: CloudReconciliationScope): Boolean

    /** Serializes this scope to a compact, versioned string with zero plaintext user content. */
    fun serialize(): String

    data class DeleteConversation(
        val conversationId: String
    ) : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME

        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is LocalToCloudMigration

        override fun serialize(): String = "$FORMAT_VERSION|$TYPE_MIGRATION"
    }

    data class CreateConversation(
        val conversationId: String,
        val expectedClientCreatedAt: Long
    ) : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is RenameConversation &&
                older.conversationId == conversationId &&
                expectedClientUpdatedAt >= older.expectedClientUpdatedAt

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_RENAME_CONV|${encode(conversationId)}|$expectedTitleHash|$expectedClientUpdatedAt"
    }

    data class UpdateConversationSummary(
        val conversationId: String,
        val expectedSummaryHash: String?
    ) : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

        override fun supersedes(older: CloudReconciliationScope): Boolean = when (older) {
            is SaveMessage -> older.conversationId == conversationId &&
                older.messageId == messageId &&
                expectedClientCreatedAt >= older.expectedClientCreatedAt
            is DeleteMessage -> older.conversationId == conversationId &&
                older.messageId == messageId
            else -> false
        }

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SAVE_MSG|${encode(conversationId)}|${encode(messageId)}|$expectedClientCreatedAt"
    }

    data class DeleteMessage(
        val conversationId: String,
        val messageId: String
    ) : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.SAFE_IDEMPOTENT_DELETE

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

        override fun supersedes(older: CloudReconciliationScope): Boolean = when (older) {
            is SaveMemoryFact -> older.factId == factId &&
                expectedClientUpdatedAt >= older.expectedClientUpdatedAt
            is DeleteMemoryFact -> older.factId == factId
            else -> false
        }

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SAVE_FACT|${encode(factId)}|$expectedKeyHash|$expectedValueHash|$expectedClientUpdatedAt"
    }

    data class DeleteMemoryFact(
        val factId: String
    ) : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.SAFE_IDEMPOTENT_DELETE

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
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

        override fun supersedes(older: CloudReconciliationScope): Boolean =
            older is SyncUserPreferences

        override fun serialize(): String =
            "$FORMAT_VERSION|$TYPE_SYNC_PREFS|${encode(expectedStartupDestination)}|$expectedDeveloperIntroShown"
    }

    /**
     * Fallback scope used only by default test signatures where no concrete resource scope is passed.
     * NEVER supersedes any other operation, NEVER auto-resumes, and NEVER clears from snapshots.
     */
    data class Unscoped(val label: String = "unscoped") : CloudReconciliationScope {
        override val resumePolicy: ReconciliationResumePolicy
            get() = ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD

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
 * Distinct requirement tracked for each cancelled, timed-out, or restored cloud operation.
 * Bound strictly to the [sessionId] that originated the operation.
 */
data class ReconciliationRequirement(
    val id: Long,
    val tokenId: Long,
    val sessionId: String?,
    val scope: CloudReconciliationScope,
    val origin: ReconciliationOrigin = ReconciliationOrigin.CANCELLED
)

/**
 * Result of verifying (and optionally resuming idempotently) a single [ReconciliationRequirement]
 * directly against the server (`Source.SERVER`).
 */
sealed interface ReconciliationOutcome {
    /** Authoritative server check proved the exact resource matches the completed operation. */
    data object Reconciled : ReconciliationOutcome

    /**
     * Authoritative server check succeeded, but the resource is still incomplete or mismatched.
     * When [requiresSourcePayload] is `true`, the original plaintext payload cannot be reconstructed
     * from hashes; callers must re-issue the write from the original source.
     */
    data class StillPending(
        val reason: String,
        val requiresSourcePayload: Boolean = false,
        val resumeAttempted: Boolean = false
    ) : ReconciliationOutcome

    /**
     * Verification or controlled resume failed due to network error, timeout, permission error,
     * or external cancellation. NEVER treated as [Reconciled].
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
    val manualRetryRequiredCount: Int = 0,
    val staleSession: Boolean = false
)

/**
 * Optional per-UID persistence store so in-flight and interrupted operations survive process death
 * and app restart without leaking pending requirements across different user accounts.
 */
interface PendingReconciliationStore {
    fun loadScopes(uid: String): List<CloudReconciliationScope>
    fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>)
    fun clear(uid: String)
    fun quarantineCorrupt(uid: String): Boolean = false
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
 * Pure, thread-safe preventive persistence journal coordinating [CloudSyncStateTracker] and
 * [PendingReconciliationStore] for **both** server-confirmed operations and asynchronous `Task`
 * writes.
 *
 * Guarantees:
 * 1. [beginPreventiveWrite] records the [CloudSyncStateTracker.WriteToken] AND persists its
 *    [CloudReconciliationScope] **before** the write is handed off to Firebase.
 * 2. Deduplicates scopes across `inFlightScopes` and `tracker.pendingReconciliationRequirements`
 *    so the persistent store never contains duplicate entries.
 * 3. On confirmed success ([completeSuccess]), updates [CloudSyncStateTracker] **first**, then
 *    removes ONLY that token's in-flight record, preserving all other in-flight or pending scopes.
 * 4. On cancellation ([completeCancelled]) or uncertain timeout/network failure ([completeTimedOut]),
 *    converts the token into a [ReconciliationRequirement] first, removes its `inFlightScopes` entry,
 *    and retains the scope persisted once for authoritative verification.
 * 5. On account switch (`isSessionActive == false`), never mutates the new session's tracker or
 *    store, while preserving interrupted/uncertain scopes under the originating UID.
 */
class PendingReconciliationJournal(
    private val tracker: CloudSyncStateTracker,
    private val store: PendingReconciliationStore?
) {
    private val lock = Any()
    private val inFlightScopes = LinkedHashMap<Long, Pair<String, CloudReconciliationScope>>()
    private val restoredUids = HashSet<String>()
    private val unreadableUids = HashMap<String, Throwable>()

    val inFlightCount: Int
        get() = synchronized(lock) { inFlightScopes.size }

    fun isJournalUnreadable(uid: String): Boolean =
        synchronized(lock) { uid in unreadableUids }

    fun lastReadError(uid: String): Throwable? =
        synchronized(lock) { unreadableUids[uid] }

    /**
     * Loads any persisted scopes for [uid] from [store] and registers them as
     * [ReconciliationOrigin.RESTORED], skipping scopes that are currently active in
     * [inFlightScopes] for [uid] so a live write is never prematurely duplicated as restored.
     *
     * On read/corruption failure, marks the journal unreadable (moving [tracker] to
     * [CloudSyncStatus.ERROR]), leaves existing files untouched, and rethrows the exception.
     */
    fun restoreForSession(uid: String) {
        val backingStore = store ?: return
        synchronized(lock) {
            restoreFromStoreLocked(uid, backingStore)
            restoredUids.add(uid)
            unreadableUids.remove(uid)
            tracker.onJournalRecovered(uid)
        }
    }

    /**
     * Idempotent startup restore that loads persisted scopes for [uid] once per journal instance.
     * Safe to invoke concurrently from background initialization and before the first write.
     * Retries loading if a previous attempt failed with a read/corruption error.
     */
    fun ensureRestoredForSession(uid: String) {
        synchronized(lock) {
            ensureRestoredLocked(uid)
        }
    }

    /**
     * Registers [scope] in [tracker] AND persists it durably under [uid] strictly BEFORE the
     * caller submits the write to Firebase.
     *
     * If reading an existing journal fails (corrupt/unreadable), refuses to overwrite disk,
     * leaves `pendingWriteCount` unchanged, notifies [tracker], and rethrows so Firebase is never
     * called. If durable persistence fails (throws), rolls back the in-flight entry and finalizes
     * the token as [WriteOutcome.FAILED].
     */
    fun beginPreventiveWrite(
        uid: String,
        scope: CloudReconciliationScope
    ): CloudSyncStateTracker.WriteToken {
        synchronized(lock) {
            ensureRestoredLocked(uid)
            val token = tracker.beginWrite(scope)
            inFlightScopes[token.id] = uid to scope
            try {
                persistLocked(uid)
            } catch (t: Throwable) {
                inFlightScopes.remove(token.id)
                tracker.onWriteFailure(token)
                throw t
            }
            return token
        }
    }

    /**
     * Records an already-created [token] (e.g. from `executeTrackedServerOperation`) in the
     * preventive journal and persists it durably before the server operation's body begins.
     *
     * On read or persistence failure, removes the in-flight entry and rethrows so the server
     * operation never starts without a durable journal record and existing files stay intact.
     */
    fun recordInFlightToken(token: CloudSyncStateTracker.WriteToken) {
        val uid = token.sessionId ?: return
        synchronized(lock) {
            ensureRestoredLocked(uid)
            inFlightScopes[token.id] = uid to token.scope
            try {
                persistLocked(uid)
            } catch (t: Throwable) {
                inFlightScopes.remove(token.id)
                throw t
            }
        }
    }

    private fun ensureRestoredLocked(uid: String) {
        val backingStore = store ?: return
        if (uid in restoredUids && uid !in unreadableUids) return
        if (tracker.currentSessionId != uid) return
        restoreFromStoreLocked(uid, backingStore)
        restoredUids.add(uid)
        unreadableUids.remove(uid)
        tracker.onJournalRecovered(uid)
    }

    private fun restoreFromStoreLocked(uid: String, backingStore: PendingReconciliationStore) {
        val activeForUid = inFlightScopes.values
            .asSequence()
            .filter { it.first == uid }
            .map { it.second }
            .toSet()
        val loaded = try {
            backingStore.loadScopes(uid)
        } catch (e: SyncPersistenceCorruptException) {
            val quarantined = runCatching { backingStore.quarantineCorrupt(uid) }.getOrDefault(false)
            if (quarantined) {
                unreadableUids.remove(uid)
                tracker.onJournalRecovered(uid)
                emptyList()
            } else {
                unreadableUids[uid] = e
                tracker.onJournalReadFailure(uid)
                throw e
            }
        } catch (t: Throwable) {
            unreadableUids[uid] = t
            tracker.onJournalReadFailure(uid)
            throw t
        }
        loaded.forEach { restoredScope ->
            if (restoredScope !in activeForUid) {
                tracker.registerRestoredReconciliation(restoredScope, uid)
            }
        }
    }

    /**
     * Settles a token previously recorded via [recordInFlightToken] after
     * `executeTrackedServerOperation` has already updated [tracker].
     */
    fun settleTrackedServerToken(
        token: CloudSyncStateTracker.WriteToken,
        outcome: WriteOutcome,
        sessionStillActive: Boolean
    ) {
        val uid = token.sessionId ?: return
        synchronized(lock) {
            if ((outcome == WriteOutcome.CANCELLED || outcome == WriteOutcome.TIMED_OUT) && !sessionStillActive) {
                // Keep the interrupted/timed-out scope persisted under the originating UID
                // so a future login of that same user verifies it without affecting the new user.
                persistMergedForForeignUidLocked(uid, token.scope)
                inFlightScopes.remove(token.id)
                return
            }
            inFlightScopes.remove(token.id)
            persistLocked(uid)
        }
    }

    /**
     * Completes an async write after authoritative **server confirmation**.
     * Updates [tracker] FIRST (including targeted superseding of same-resource requirements),
     * then removes ONLY `token.id` from `inFlightScopes` and persists any remaining scopes.
     */
    fun completeSuccess(
        token: CloudSyncStateTracker.WriteToken,
        isSessionActive: Boolean
    ): Boolean {
        val uid = token.sessionId
        synchronized(lock) {
            if (isSessionActive && uid != null) {
                val recorded = tracker.onWriteSuccess(token)
                if (recorded) {
                    tracker.markSupersededByConfirmedScope(token.scope, uid)
                }
                inFlightScopes.remove(token.id)
                persistLocked(uid)
                return recorded
            } else {
                tracker.discardForeignToken(token)
                inFlightScopes.remove(token.id)
                if (uid != null && store != null) {
                    // Remove only this token's in-flight copy; never clear other scopes for uid
                    // and never touch the newly active session's tracker or store.
                    val stillTrackedForUid = inFlightScopes.values
                        .filter { it.first == uid }
                        .map { it.second }
                        .toSet()
                    val persisted = store.loadScopes(uid)
                    val remaining = persisted.filter { it != token.scope || it in stillTrackedForUid }
                    if (remaining.isEmpty()) store.clear(uid) else store.saveScopes(uid, remaining)
                }
                return false
            }
        }
    }

    /**
     * Converts a cancelled async write into a [ReconciliationRequirement] (when session active),
     * removes its in-flight entry, and keeps the scope persisted once (no duplicates).
     */
    fun completeCancelled(
        token: CloudSyncStateTracker.WriteToken,
        isSessionActive: Boolean
    ): Boolean {
        val uid = token.sessionId
        synchronized(lock) {
            if (isSessionActive && uid != null) {
                val recorded = tracker.onWriteCancelled(token)
                inFlightScopes.remove(token.id)
                persistLocked(uid)
                return recorded
            } else {
                tracker.discardForeignToken(token)
                inFlightScopes.remove(token.id)
                if (uid != null) {
                    persistMergedForForeignUidLocked(uid, token.scope)
                }
                return false
            }
        }
    }

    /**
     * Handles an uncertain timeout or transient network failure where the server may have already
     * applied the async write. Registers a [ReconciliationRequirement] with
     * [ReconciliationOrigin.TIMED_OUT] and retains the scope persisted once.
     */
    fun completeTimedOut(
        token: CloudSyncStateTracker.WriteToken,
        isSessionActive: Boolean
    ): Boolean {
        val uid = token.sessionId
        synchronized(lock) {
            if (isSessionActive && uid != null) {
                val recorded = tracker.onWriteTimedOut(token)
                inFlightScopes.remove(token.id)
                persistLocked(uid)
                return recorded
            } else {
                tracker.discardForeignToken(token)
                inFlightScopes.remove(token.id)
                if (uid != null) {
                    persistMergedForForeignUidLocked(uid, token.scope)
                }
                return false
            }
        }
    }

    /**
     * Handles a definitive rejection (e.g. `PERMISSION_DENIED`, `INVALID_ARGUMENT`) or a
     * synchronous exception thrown *before* Firebase dispatched the write.
     */
    fun completeDefinitiveFailure(
        token: CloudSyncStateTracker.WriteToken,
        isSessionActive: Boolean
    ): Boolean {
        val uid = token.sessionId
        synchronized(lock) {
            if (isSessionActive && uid != null) {
                val recorded = tracker.onWriteFailure(token)
                inFlightScopes.remove(token.id)
                persistLocked(uid)
                return recorded
            } else {
                tracker.discardForeignToken(token)
                inFlightScopes.remove(token.id)
                return false
            }
        }
    }

    /** Re-syncs the persistent store for [uid] after a requirement is reconciled. */
    fun syncAfterReconciled(uid: String) {
        synchronized(lock) {
            persistLocked(uid)
        }
    }

    private fun persistLocked(uid: String) {
        val backingStore = store ?: return
        val activeReadFailure = unreadableUids[uid]
        if (activeReadFailure != null) {
            throw SyncPersistenceReadException(
                "Refusing to overwrite unreadable/corrupt reconciliation journal",
                activeReadFailure
            )
        }
        if (uid !in restoredUids && tracker.currentSessionId == uid) {
            ensureRestoredLocked(uid)
        }
        val combined = LinkedHashSet<CloudReconciliationScope>()
        for ((entryUid, scope) in inFlightScopes.values) {
            if (entryUid == uid) {
                combined.add(scope)
            }
        }
        tracker.pendingReconciliationRequirements
            .filter { it.sessionId == uid }
            .forEach { combined.add(it.scope) }
        try {
            if (combined.isEmpty()) {
                backingStore.clear(uid)
            } else {
                backingStore.saveScopes(uid, combined.toList())
            }
        } catch (e: SyncPersistenceException) {
            unreadableUids[uid] = e
            tracker.onJournalReadFailure(uid)
            throw e
        }
    }

    private fun persistMergedForForeignUidLocked(uid: String, scope: CloudReconciliationScope) {
        val backingStore = store ?: return
        val combined = LinkedHashSet<CloudReconciliationScope>()
        combined.addAll(backingStore.loadScopes(uid))
        for ((entryUid, entryScope) in inFlightScopes.values) {
            if (entryUid == uid) {
                combined.add(entryScope)
            }
        }
        combined.add(scope)
        backingStore.saveScopes(uid, combined.toList())
    }

    companion object {
        private val UNCERTAIN_FIRESTORE_CODE_NAMES = setOf(
            "DEADLINE_EXCEEDED",
            "UNAVAILABLE",
            "ABORTED",
            "INTERNAL",
            "UNKNOWN"
        )

        /**
         * Returns `true` when [error] represents an uncertain outcome where the server may have
         * applied the write before the response timed out or dropped. Avoids eager access to
         * `FirebaseFirestoreException.Code` (pure JVM test safe).
         */
        fun isUncertainWriteFailure(error: Throwable): Boolean {
            if (error is TimeoutCancellationException || error is IOException) return true
            val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
            if (firestoreError != null) {
                return firestoreError.code.name in UNCERTAIN_FIRESTORE_CODE_NAMES
            }
            return generateSequence(error.cause) { it.cause }.any {
                it is TimeoutCancellationException || it is IOException
            }
        }
    }
}

/**
 * Single-flight, race-free coordinator for automatic reconciliation rounds.
 *
 * Guarantees:
 * - At most ONE reconciliation pass executes concurrently.
 * - Any new requirement arriving while a pass is active triggers a follow-up pass once the
 *   current pass finishes (zero lost requirements).
 * - Deduplicates simultaneous `hasPendingReconciliations(true)` and `pendingReconciliationVersion(v)`
 *   emissions for the exact same version `v > 0L`.
 * - Bounded by [maxChainedPasses] per burst and NEVER loops infinitely when an existing
 *   requirement stays `StillPending` or `Failed` without new requirements/signals.
 * - [cancel] immediately stops the active job on sign-out / account switch without using
 *   `NonCancellable`.
 */
class ReconciliationTriggerCoordinator(
    private val isSessionActive: () -> Boolean,
    private val hasPending: () -> Boolean,
    private val currentVersion: () -> Long,
    private val maxChainedPasses: Int = DEFAULT_MAX_CHAINED_PASSES,
    private val runPass: suspend () -> Unit
) {
    private val lock = Any()
    private var isRunning = false
    private var rerunRequested = false
    private var activeRunId = 0L
    private var activePassVersion = -1L
    private var lastCompletedVersion = -1L
    private var activeJob: Job? = null

    val isPassRunning: Boolean
        get() = synchronized(lock) { isRunning }

    /**
     * Requests a reconciliation pass on [scope].
     *
     * @param forceRerunIfRunning When `true` (e.g. external connectivity recovery or manual retry),
     *   runs immediately if idle and queues a follow-up pass if active even when [currentVersion]
     *   has not changed.
     *   When `false` (automatic state-flow signal), deduplicates simultaneous or back-to-back
     *   sibling emissions (`hasPendingReconciliations` + `pendingReconciliationVersion`) for the
     *   exact same version `v > 0L` (while still supporting version-less fakes with `v == 0L`).
     */
    fun requestReconciliation(
        scope: CoroutineScope,
        forceRerunIfRunning: Boolean = false
    ): Boolean {
        if (!isSessionActive() || !hasPending()) return false
        val observedVersion = currentVersion()
        val runId: Long
        synchronized(lock) {
            if (observedVersion == 0L) {
                lastCompletedVersion = -1L
            }
            if (isRunning) {
                val versionChanged = observedVersion != activePassVersion
                val isVersionlessSignal = observedVersion == 0L && activePassVersion == 0L
                if (forceRerunIfRunning || versionChanged || isVersionlessSignal) {
                    rerunRequested = true
                }
                return false
            }
            if (!forceRerunIfRunning && observedVersion > 0L && observedVersion == lastCompletedVersion) {
                return false
            }
            isRunning = true
            rerunRequested = false
            activeRunId += 1L
            runId = activeRunId
            activePassVersion = observedVersion
        }

        val job = scope.launch {
            var passes = 0
            try {
                while (passes < maxChainedPasses) {
                    currentCoroutineContext().ensureActive()
                    if (!isSessionActive() || !hasPending()) break
                    val versionBefore = currentVersion()
                    synchronized(lock) {
                        if (activeRunId != runId) return@launch
                        activePassVersion = versionBefore
                        rerunRequested = false
                    }

                    runPass()
                    passes += 1

                    val versionAfter = currentVersion()
                    val shouldContinue = synchronized(lock) {
                        if (activeRunId != runId) {
                            false
                        } else {
                            if (versionBefore > 0L) {
                                lastCompletedVersion = versionBefore
                            }
                            val newRequirementArrived = versionAfter != versionBefore
                            val followUpNeeded = (newRequirementArrived || rerunRequested) &&
                                isSessionActive() &&
                                hasPending() &&
                                passes < maxChainedPasses
                            if (followUpNeeded) {
                                rerunRequested = false
                                true
                            } else {
                                isRunning = false
                                rerunRequested = false
                                false
                            }
                        }
                    }
                    if (!shouldContinue) break
                }
            } finally {
                synchronized(lock) {
                    if (activeRunId == runId) {
                        isRunning = false
                        rerunRequested = false
                        activeJob = null
                    }
                }
            }
        }
        synchronized(lock) {
            if (activeRunId == runId && isRunning) {
                activeJob = job
            }
        }
        return true
    }

    fun cancel() {
        val jobToCancel: Job?
        synchronized(lock) {
            activeRunId += 1L
            isRunning = false
            rerunRequested = false
            activePassVersion = -1L
            lastCompletedVersion = -1L
            jobToCancel = activeJob
            activeJob = null
        }
        jobToCancel?.cancel()
    }

    companion object {
        const val DEFAULT_MAX_CHAINED_PASSES = 8
    }
}

/**
 * Pure, cancellable authoritative server reconciler for interrupted/timed-out cloud operations,
 * with controlled, idempotent resumption for safe scopes followed by fresh `Source.SERVER`
 * verification.
 *
 * Guarantees:
 * - Never executes network checks or resumes inside `NonCancellable` during coroutine cancellation.
 * - Re-validates `isSessionActive()` before and after every server read/write.
 * - Applies independent `withTimeout(timeoutMs)` bounds to each single-step server call.
 * - Never confuses `PERMISSION_DENIED`, timeouts, or network errors with a deleted/absent resource.
 * - Never reconstructs private text payloads from SHA-256 hashes.
 * - Never clears local Room storage during migration reconciliation until every local record
 *   is confirmed present on the server via post-resume `Source.SERVER` verification.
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
     * Verifies a cancelled/timed-out `deleteConversation(id)` against the server:
     * BOTH the `messages` subcollection MUST be empty AND the parent conversation doc MUST be absent.
     *
     * If incomplete and [resumeDeletion] is provided, executes [resumeDeletion] once (which must
     * drain remaining messages FIRST, then delete the parent doc using its own per-op timeouts),
     * then performs a **fresh authoritative `Source.SERVER` verification** before returning
     * [ReconciliationOutcome.Reconciled].
     */
    suspend fun reconcileDeleteConversation(
        hasMessagesOnServer: suspend () -> Boolean,
        conversationExistsOnServer: suspend () -> Boolean,
        resumeDeletion: (suspend () -> Unit)? = null,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val initialCheck = checkConversationDeleted(
            hasMessagesOnServer = hasMessagesOnServer,
            conversationExistsOnServer = conversationExistsOnServer,
            timeoutMs = timeoutMs,
            isSessionActive = isSessionActive,
            resumeAttempted = false
        )
        if (initialCheck !is ReconciliationOutcome.StillPending || resumeDeletion == null) {
            return@guardVerification initialCheck
        }

        currentCoroutineContext().ensureActive()
        if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
        // resumeDeletion manages its own independent per-page/per-batch timeouts (never one outer timeout).
        resumeDeletion()
        if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

        checkConversationDeleted(
            hasMessagesOnServer = hasMessagesOnServer,
            conversationExistsOnServer = conversationExistsOnServer,
            timeoutMs = timeoutMs,
            isSessionActive = isSessionActive,
            resumeAttempted = true
        )
    }

    private suspend fun checkConversationDeleted(
        hasMessagesOnServer: suspend () -> Boolean,
        conversationExistsOnServer: suspend () -> Boolean,
        timeoutMs: Long,
        isSessionActive: () -> Boolean,
        resumeAttempted: Boolean
    ): ReconciliationOutcome {
        val hasMessages = runStep(timeoutMs, isSessionActive, hasMessagesOnServer)
            ?: return ReconciliationOutcome.StaleSession
        if (hasMessages) {
            return ReconciliationOutcome.StillPending(
                reason = "messages_remaining",
                resumeAttempted = resumeAttempted
            )
        }

        val docExists = runStep(timeoutMs, isSessionActive, conversationExistsOnServer)
            ?: return ReconciliationOutcome.StaleSession
        if (docExists) {
            return ReconciliationOutcome.StillPending(
                reason = "conversation_doc_exists",
                resumeAttempted = resumeAttempted
            )
        }

        return ReconciliationOutcome.Reconciled
    }

    /**
     * Verifies a cancelled/timed-out `deleteAllCloudData()` against the server in strict order:
     * 1. `conversations` collection empty.
     * 2. No orphan `messages` documents remain (when [hasAnyOrphanMessageOnServer] is supplied).
     * 3. `memoryFacts` collection empty.
     * 4. **Only after** all collections above are confirmed empty, verifies `users/{uid}` profile
     *    doc no longer exists.
     *
     * If incomplete and [resumeDeletion] is provided, resumes deletion from the incomplete stage
     * (keeping strict ordering so the profile doc is deleted last), then re-runs the full
     * authoritative `Source.SERVER` verification before returning [ReconciliationOutcome.Reconciled].
     */
    suspend fun reconcileDeleteAllCloudData(
        hasAnyConversationOnServer: suspend () -> Boolean,
        hasAnyMemoryFactOnServer: suspend () -> Boolean,
        profileExistsOnServer: suspend () -> Boolean,
        resumeDeletion: (suspend () -> Unit)? = null,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean,
        hasAnyOrphanMessageOnServer: (suspend () -> Boolean)? = null
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val initialCheck = checkAllCloudDataDeleted(
            hasAnyConversationOnServer = hasAnyConversationOnServer,
            hasAnyOrphanMessageOnServer = hasAnyOrphanMessageOnServer,
            hasAnyMemoryFactOnServer = hasAnyMemoryFactOnServer,
            profileExistsOnServer = profileExistsOnServer,
            timeoutMs = timeoutMs,
            isSessionActive = isSessionActive,
            resumeAttempted = false
        )
        if (initialCheck !is ReconciliationOutcome.StillPending || resumeDeletion == null) {
            return@guardVerification initialCheck
        }

        currentCoroutineContext().ensureActive()
        if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
        // resumeDeletion uses PaginatedCloudDeleter per-operation timeouts and strict parent-child order.
        resumeDeletion()
        if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

        checkAllCloudDataDeleted(
            hasAnyConversationOnServer = hasAnyConversationOnServer,
            hasAnyOrphanMessageOnServer = hasAnyOrphanMessageOnServer,
            hasAnyMemoryFactOnServer = hasAnyMemoryFactOnServer,
            profileExistsOnServer = profileExistsOnServer,
            timeoutMs = timeoutMs,
            isSessionActive = isSessionActive,
            resumeAttempted = true
        )
    }

    private suspend fun checkAllCloudDataDeleted(
        hasAnyConversationOnServer: suspend () -> Boolean,
        hasAnyOrphanMessageOnServer: (suspend () -> Boolean)?,
        hasAnyMemoryFactOnServer: suspend () -> Boolean,
        profileExistsOnServer: suspend () -> Boolean,
        timeoutMs: Long,
        isSessionActive: () -> Boolean,
        resumeAttempted: Boolean
    ): ReconciliationOutcome {
        val hasConversations = runStep(timeoutMs, isSessionActive, hasAnyConversationOnServer)
            ?: return ReconciliationOutcome.StaleSession
        if (hasConversations) {
            return ReconciliationOutcome.StillPending(
                reason = "conversations_remaining",
                resumeAttempted = resumeAttempted
            )
        }

        if (hasAnyOrphanMessageOnServer != null) {
            val hasOrphanMessages = runStep(timeoutMs, isSessionActive, hasAnyOrphanMessageOnServer)
                ?: return ReconciliationOutcome.StaleSession
            if (hasOrphanMessages) {
                return ReconciliationOutcome.StillPending(
                    reason = "orphan_messages_remaining",
                    resumeAttempted = resumeAttempted
                )
            }
        }

        val hasFacts = runStep(timeoutMs, isSessionActive, hasAnyMemoryFactOnServer)
            ?: return ReconciliationOutcome.StaleSession
        if (hasFacts) {
            return ReconciliationOutcome.StillPending(
                reason = "memory_facts_remaining",
                resumeAttempted = resumeAttempted
            )
        }

        val profileExists = runStep(timeoutMs, isSessionActive, profileExistsOnServer)
            ?: return ReconciliationOutcome.StaleSession
        if (profileExists) {
            return ReconciliationOutcome.StillPending(
                reason = "profile_doc_exists",
                resumeAttempted = resumeAttempted
            )
        }

        return ReconciliationOutcome.Reconciled
    }

    /**
     * Verifies a cancelled/timed-out Room -> Firestore migration against the server using bulk
     * paginated ID lookups (zero N+1 per-document checks).
     *
     * If records (or profile) are still missing and [resumeMigration] is provided, uploads ONLY
     * missing records idempotently (without clearing local Room inside [resumeMigration]), then
     * performs a **fresh authoritative `Source.SERVER` verification** of every local record, and
     * clears local Room via [clearLocalStorage] ONLY after all records are confirmed present.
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
        resumeMigration: (suspend () -> Unit)? = null,
        canResumeUnmappedIds: Boolean = false,
        clearLocalStorage: suspend () -> Unit,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean,
        validateLocalIntegrity: suspend () -> Boolean = { true },
        verifyServerContentMatches: suspend () -> Boolean = { true },
        verifyNoLocalMutationsSinceSnapshot: suspend () -> Boolean = { true }
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val initialCheck = verifyAllLocalRecordsOnServer(
            profileExistsOnServer = profileExistsOnServer,
            loadLocalConversations = loadLocalConversations,
            loadLocalMessages = loadLocalMessages,
            loadLocalFacts = loadLocalFacts,
            conversationIdOf = conversationIdOf,
            messageIdOf = messageIdOf,
            factIdOf = factIdOf,
            isValidServerId = isValidServerId,
            canResumeUnmappedIds = canResumeUnmappedIds,
            fetchServerConversationIds = fetchServerConversationIds,
            fetchServerMessageIds = fetchServerMessageIds,
            fetchServerFactIds = fetchServerFactIds,
            validateLocalIntegrity = validateLocalIntegrity,
            verifyServerContentMatches = verifyServerContentMatches,
            verifyNoLocalMutationsSinceSnapshot = verifyNoLocalMutationsSinceSnapshot,
            timeoutMs = timeoutMs,
            isSessionActive = isSessionActive,
            resumeAttempted = false
        )

        val finalCheck = when (initialCheck) {
            is MigrationVerifyState.AllConfirmed -> initialCheck
            is MigrationVerifyState.StaleSession -> {
                return@guardVerification ReconciliationOutcome.StaleSession
            }
            is MigrationVerifyState.Missing -> {
                if (initialCheck.canResume && resumeMigration != null) {
                    currentCoroutineContext().ensureActive()
                    if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession
                    resumeMigration()
                    if (!isSessionActive()) return@guardVerification ReconciliationOutcome.StaleSession

                    verifyAllLocalRecordsOnServer(
                        profileExistsOnServer = profileExistsOnServer,
                        loadLocalConversations = loadLocalConversations,
                        loadLocalMessages = loadLocalMessages,
                        loadLocalFacts = loadLocalFacts,
                        conversationIdOf = conversationIdOf,
                        messageIdOf = messageIdOf,
                        factIdOf = factIdOf,
                        isValidServerId = isValidServerId,
                        canResumeUnmappedIds = false,
                        fetchServerConversationIds = fetchServerConversationIds,
                        fetchServerMessageIds = fetchServerMessageIds,
                        fetchServerFactIds = fetchServerFactIds,
                        validateLocalIntegrity = validateLocalIntegrity,
                        verifyServerContentMatches = verifyServerContentMatches,
                        verifyNoLocalMutationsSinceSnapshot = verifyNoLocalMutationsSinceSnapshot,
                        timeoutMs = timeoutMs,
                        isSessionActive = isSessionActive,
                        resumeAttempted = true
                    )
                } else {
                    initialCheck
                }
            }
        }

        when (finalCheck) {
            MigrationVerifyState.StaleSession -> ReconciliationOutcome.StaleSession
            is MigrationVerifyState.Missing -> ReconciliationOutcome.StillPending(
                reason = finalCheck.reason,
                resumeAttempted = finalCheck.resumeAttempted
            )
            is MigrationVerifyState.AllConfirmed -> {
                if (finalCheck.hasLocalDataToClear) {
                    runStep(timeoutMs, isSessionActive) { clearLocalStorage() }
                        ?: return@guardVerification ReconciliationOutcome.StaleSession
                }
                ReconciliationOutcome.Reconciled
            }
        }
    }

    private sealed interface MigrationVerifyState {
        data class AllConfirmed(val hasLocalDataToClear: Boolean) : MigrationVerifyState
        data class Missing(
            val reason: String,
            val canResume: Boolean,
            val resumeAttempted: Boolean
        ) : MigrationVerifyState
        data object StaleSession : MigrationVerifyState
    }

    private suspend fun <C, M, F> verifyAllLocalRecordsOnServer(
        profileExistsOnServer: suspend () -> Boolean,
        loadLocalConversations: suspend () -> List<C>,
        loadLocalMessages: suspend (C) -> List<M>,
        loadLocalFacts: suspend () -> List<F>,
        conversationIdOf: (C) -> String,
        messageIdOf: (M) -> String,
        factIdOf: (F) -> String,
        isValidServerId: (String) -> Boolean,
        canResumeUnmappedIds: Boolean,
        fetchServerConversationIds: suspend () -> Set<String>,
        fetchServerMessageIds: suspend (conversationId: String) -> Set<String>,
        fetchServerFactIds: suspend () -> Set<String>,
        validateLocalIntegrity: suspend () -> Boolean,
        verifyServerContentMatches: suspend () -> Boolean,
        verifyNoLocalMutationsSinceSnapshot: suspend () -> Boolean,
        timeoutMs: Long,
        isSessionActive: () -> Boolean,
        resumeAttempted: Boolean
    ): MigrationVerifyState {
        val profileExists = runStep(timeoutMs, isSessionActive, profileExistsOnServer)
            ?: return MigrationVerifyState.StaleSession
        if (!profileExists) {
            return MigrationVerifyState.Missing(
                reason = "profile_doc_missing",
                canResume = true,
                resumeAttempted = resumeAttempted
            )
        }

        val localConversations = runStep(timeoutMs, isSessionActive, loadLocalConversations)
            ?: return MigrationVerifyState.StaleSession
        val localFacts = runStep(timeoutMs, isSessionActive, loadLocalFacts)
            ?: return MigrationVerifyState.StaleSession

        if (localConversations.isEmpty() && localFacts.isEmpty()) {
            return MigrationVerifyState.AllConfirmed(hasLocalDataToClear = false)
        }

        val integrityValid = runStep(timeoutMs, isSessionActive, validateLocalIntegrity)
            ?: return MigrationVerifyState.StaleSession
        if (!integrityValid) {
            return MigrationVerifyState.Missing(
                reason = "local_records_require_preservation",
                canResume = false,
                resumeAttempted = resumeAttempted
            )
        }

        if (localConversations.isNotEmpty()) {
            val localConvIds = localConversations.map(conversationIdOf)
            if (localConvIds.any { !isValidServerId(it) }) {
                return MigrationVerifyState.Missing(
                    reason = "non_deterministic_conversation_id",
                    canResume = canResumeUnmappedIds,
                    resumeAttempted = resumeAttempted
                )
            }
            currentCoroutineContext().ensureActive()
            if (!isSessionActive()) return MigrationVerifyState.StaleSession
            val serverConvIds = fetchServerConversationIds()
            if (!isSessionActive()) return MigrationVerifyState.StaleSession

            if (localConvIds.any { it !in serverConvIds }) {
                return MigrationVerifyState.Missing(
                    reason = "conversations_missing_on_server",
                    canResume = true,
                    resumeAttempted = resumeAttempted
                )
            }

            for (conv in localConversations) {
                val convId = conversationIdOf(conv)
                val localMessages = runStep(timeoutMs, isSessionActive) { loadLocalMessages(conv) }
                    ?: return MigrationVerifyState.StaleSession
                if (localMessages.isEmpty()) continue

                val localMsgIds = localMessages.map(messageIdOf)
                if (localMsgIds.any { !isValidServerId(it) }) {
                    return MigrationVerifyState.Missing(
                        reason = "non_deterministic_message_id",
                        canResume = canResumeUnmappedIds,
                        resumeAttempted = resumeAttempted
                    )
                }

                currentCoroutineContext().ensureActive()
                if (!isSessionActive()) return MigrationVerifyState.StaleSession
                val serverMsgIds = fetchServerMessageIds(convId)
                if (!isSessionActive()) return MigrationVerifyState.StaleSession

                if (localMsgIds.any { it !in serverMsgIds }) {
                    return MigrationVerifyState.Missing(
                        reason = "messages_missing_on_server",
                        canResume = true,
                        resumeAttempted = resumeAttempted
                    )
                }
            }
        }

        if (localFacts.isNotEmpty()) {
            val localFactIds = localFacts.map(factIdOf)
            if (localFactIds.any { !isValidServerId(it) }) {
                return MigrationVerifyState.Missing(
                    reason = "non_deterministic_fact_id",
                    canResume = canResumeUnmappedIds,
                    resumeAttempted = resumeAttempted
                )
            }
            currentCoroutineContext().ensureActive()
            if (!isSessionActive()) return MigrationVerifyState.StaleSession
            val serverFactIds = fetchServerFactIds()
            if (!isSessionActive()) return MigrationVerifyState.StaleSession

            if (localFactIds.any { it !in serverFactIds }) {
                return MigrationVerifyState.Missing(
                    reason = "memory_facts_missing_on_server",
                    canResume = true,
                    resumeAttempted = resumeAttempted
                )
            }
        }

        val contentMatches = runStep(timeoutMs, isSessionActive, verifyServerContentMatches)
            ?: return MigrationVerifyState.StaleSession
        if (!contentMatches) {
            return MigrationVerifyState.Missing(
                reason = "server_content_mismatch",
                canResume = false,
                resumeAttempted = resumeAttempted
            )
        }

        val noLocalMutations = runStep(timeoutMs, isSessionActive, verifyNoLocalMutationsSinceSnapshot)
            ?: return MigrationVerifyState.StaleSession
        if (!noLocalMutations) {
            return MigrationVerifyState.Missing(
                reason = "local_storage_mutated_during_migration",
                canResume = !resumeAttempted,
                resumeAttempted = resumeAttempted
            )
        }

        return MigrationVerifyState.AllConfirmed(hasLocalDataToClear = true)
    }

    /**
     * Verifies an interrupted/timed-out asynchronous document write `Task` directly against the
     * server (`Source.SERVER`).
     *
     * - When [requiresSourcePayload] is `true` (content writes whose original text is only stored
     *   as a SHA-256 hash), [resumeIdempotentAction] is **NEVER** called; if the server does not
     *   already match, returns [ReconciliationOutcome.StillPending] with
     *   `requiresSourcePayload = true` without modifying server data.
     * - When [requiresSourcePayload] is `false` and [resumeIdempotentAction] is provided (e.g.
     *   idempotent single-document deletes `DeleteMessage` / `DeleteMemoryFact`), executes the
     *   action once within [timeoutMs] and immediately re-verifies on `Source.SERVER`.
     */
    suspend fun reconcileAsyncDocumentWrite(
        verifyResourceMatchesExpected: suspend () -> Boolean,
        requiresSourcePayload: Boolean = false,
        resumeIdempotentAction: (suspend () -> Unit)? = null,
        timeoutMs: Long = DEFAULT_VERIFY_TIMEOUT_MS,
        isSessionActive: () -> Boolean
    ): ReconciliationOutcome = guardVerification(isSessionActive) {
        val matches = runStep(timeoutMs, isSessionActive, verifyResourceMatchesExpected)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (matches) {
            return@guardVerification ReconciliationOutcome.Reconciled
        }

        if (requiresSourcePayload || resumeIdempotentAction == null) {
            return@guardVerification ReconciliationOutcome.StillPending(
                reason = if (requiresSourcePayload) {
                    "source_payload_unavailable"
                } else {
                    "server_document_state_mismatch"
                },
                requiresSourcePayload = requiresSourcePayload,
                resumeAttempted = false
            )
        }

        runStep(timeoutMs, isSessionActive, resumeIdempotentAction)
            ?: return@guardVerification ReconciliationOutcome.StaleSession

        val postResumeMatches = runStep(timeoutMs, isSessionActive, verifyResourceMatchesExpected)
            ?: return@guardVerification ReconciliationOutcome.StaleSession
        if (postResumeMatches) {
            ReconciliationOutcome.Reconciled
        } else {
            ReconciliationOutcome.StillPending(
                reason = "server_document_state_mismatch",
                requiresSourcePayload = false,
                resumeAttempted = true
            )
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
        onReconciled: suspend (ReconciliationRequirement) -> Unit = {},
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
            tracker.markOlderSupersededByRequirement(requirement)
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
