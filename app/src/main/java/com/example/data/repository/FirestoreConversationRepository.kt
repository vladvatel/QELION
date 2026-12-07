package com.example.data.repository

import android.content.Context
import androidx.annotation.Keep
import com.example.R
import com.example.data.local.AppPreferences
import com.example.data.local.QelionDatabase
import com.example.data.local.StartupDestination
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.DocumentFormat
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole
import com.example.ui.components.CloudSyncStatus
import com.google.android.gms.tasks.Task
import com.google.firebase.Firebase
import com.google.firebase.Timestamp
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.auth.auth
import com.google.firebase.firestore.DocumentId
import com.google.firebase.firestore.DocumentReference
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldPath
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.IgnoreExtraProperties
import com.google.firebase.firestore.MetadataChanges
import com.google.firebase.firestore.Query
import com.google.firebase.firestore.QuerySnapshot
import com.google.firebase.firestore.ServerTimestamp
import com.google.firebase.firestore.Source
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.UUID

@Keep
@IgnoreExtraProperties
data class CloudUserProfileDto(
    @DocumentId val id: String = "",
    val userId: String = "",
    val displayName: String? = null,
    val email: String? = null,
    val photoUrl: String? = null,
    val startupDestination: String = StartupDestination.NEW_CHAT.name,
    val developerIntroShown: Boolean = false,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class CloudConversationDto(
    @DocumentId val id: String = "",
    val userId: String = "",
    val title: String = "",
    val summaryMemory: String? = null,
    val clientCreatedAt: Long = 0L,
    val clientUpdatedAt: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
) {
    fun toDomain(): Conversation = Conversation(
        id = id,
        title = title.ifBlank { "Conversație nouă" },
        createdAt = clientCreatedAt,
        updatedAt = clientUpdatedAt,
        summaryMemory = summaryMemory?.takeIf { it.isNotBlank() }
    )
}

@Keep
@IgnoreExtraProperties
data class CloudMessageDto(
    @DocumentId val id: String = "",
    val userId: String = "",
    val conversationId: String = "",
    val role: String = MessageRole.USER.name,
    val content: String = "",
    val attachmentName: String? = null,
    val attachmentFormat: String? = null,
    val attachmentContent: String? = null,
    val clientCreatedAt: Long = 0L,
    val failed: Boolean = false,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
) {
    fun toDomain(): ChatMessage = ChatMessage(
        id = id,
        conversationId = conversationId,
        role = enumValues<MessageRole>().firstOrNull { it.name == role } ?: MessageRole.USER,
        content = content,
        attachmentName = attachmentName?.takeIf { it.isNotBlank() },
        attachmentFormat = attachmentFormat?.let { fmt ->
            enumValues<DocumentFormat>().firstOrNull { it.name == fmt }
        },
        attachmentContent = attachmentContent?.takeIf { it.isNotBlank() },
        createdAt = clientCreatedAt,
        isError = failed
    )
}

@Keep
@IgnoreExtraProperties
data class CloudMemoryFactDto(
    @DocumentId val id: String = "",
    val userId: String = "",
    val factKey: String = "",
    val factValue: String = "",
    val sourceConversationId: String? = null,
    val clientUpdatedAt: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
) {
    fun toDomain(): MemoryFact = MemoryFact(
        id = id,
        key = factKey,
        value = factValue,
        sourceConversationId = sourceConversationId?.takeIf { it.isNotBlank() },
        updatedAt = clientUpdatedAt
    )
}

data class FirestoreAsyncWriteError(
    val operationType: OperationType,
    val throwable: Throwable
)

/**
 * Pure helper executing a primary Firestore read with a bounded timeout and falling back
 * to the local cache on timeout or transient offline errors (`UNAVAILABLE` / `DEADLINE_EXCEEDED`).
 * Non-transient failures (e.g. `PERMISSION_DENIED`) and coroutine cancellation are always rethrown.
 */
object FirestoreReadFallback {
    suspend fun <T> executeWithCacheFallback(
        timeoutMs: Long,
        fetchPrimary: suspend () -> T,
        fetchCache: suspend () -> T,
        isFallbackEligible: (Throwable) -> Boolean
    ): T {
        return try {
            withTimeout(timeoutMs) {
                fetchPrimary()
            }
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            fetchCache()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (isFallbackEligible(e)) {
                fetchCache()
            } else {
                throw e
            }
        }
    }

    fun isOfflineOrTimeoutError(error: Throwable): Boolean {
        if (error is TimeoutCancellationException) return true
        val firestoreError = generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFirestoreException>()
            .firstOrNull()
        return firestoreError?.code == FirebaseFirestoreException.Code.UNAVAILABLE ||
            firestoreError?.code == FirebaseFirestoreException.Code.DEADLINE_EXCEEDED
    }
}

private val EMPTY_SERVER_CONFIRMED_IDS: StateFlow<Set<String>?> = MutableStateFlow(null)
private val EMPTY_HAS_PENDING_RECONCILIATIONS: StateFlow<Boolean> = MutableStateFlow(false)

interface CloudSyncCapable {
    val syncStatus: StateFlow<CloudSyncStatus>
    val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError>

    /**
     * Emits the authoritative set of conversation IDs ONLY when a Firestore snapshot is confirmed
     * by the server (`!metadata.isFromCache && !metadata.hasPendingWrites()`). Remains `null`
     * until the first authoritative server snapshot arrives.
     */
    val serverConfirmedConversationIds: StateFlow<Set<String>?>
        get() = EMPTY_SERVER_CONFIRMED_IDS

    /**
     * `true` while one or more interrupted/cancelled cloud operations for the current user session
     * still await authoritative server verification (`Source.SERVER`).
     */
    val hasPendingReconciliations: StateFlow<Boolean>
        get() = EMPTY_HAS_PENDING_RECONCILIATIONS

    suspend fun initializeAndMigrateFromLocal(
        user: FirebaseUser,
        appPreferences: AppPreferences,
        localDatabase: QelionDatabase
    ): Result<Unit>
    suspend fun syncPreferencesToCloud(
        startupDestination: StartupDestination,
        developerIntroShown: Boolean
    ): Result<Unit>
    suspend fun deleteAllCloudData(): Result<Unit>

    /**
     * Verifies all pending cancelled/interrupted operations for the current user directly against
     * the server (`Source.SERVER`). Never performs network calls inside `NonCancellable`.
     */
    suspend fun reconcilePendingOperations(
        localDatabase: QelionDatabase? = null
    ): Result<ReconciliationBatchReport> = Result.success(ReconciliationBatchReport())
}

/**
 * Per-UID private SharedPreferences store for serialized [CloudReconciliationScope] entries.
 * Never persists plaintext user titles, summaries, or memory fact contents (only IDs, timestamps,
 * booleans, enum names, and SHA-256 digests).
 */
internal class SharedPrefsPendingReconciliationStore(
    context: Context
) : PendingReconciliationStore {
    private val prefs = context.applicationContext.getSharedPreferences(
        PREFS_NAME,
        Context.MODE_PRIVATE
    )

    override fun loadScopes(uid: String): List<CloudReconciliationScope> {
        val stored = prefs.getStringSet(keyFor(uid), null)?.toList().orEmpty()
        return stored.mapNotNull(CloudReconciliationScope::deserialize)
    }

    override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
        val key = keyFor(uid)
        if (scopes.isEmpty()) {
            prefs.edit().remove(key).apply()
        } else {
            val copy = HashSet<String>(scopes.size)
            scopes.forEach { copy.add(it.serialize()) }
            prefs.edit().putStringSet(key, copy).apply()
        }
    }

    override fun clear(uid: String) {
        prefs.edit().remove(keyFor(uid)).apply()
    }

    private fun keyFor(uid: String): String = "$KEY_PREFIX$uid"

    private companion object {
        const val PREFS_NAME = "qelion_sync_reconciliation"
        const val KEY_PREFIX = "pending_scopes_"
    }
}

/**
 * Pure coordination helper that guarantees local Room tables are cleared ONLY after
 * every conversation, message chunk, and memory fact has been confirmed written to cloud.
 */
object LocalMigrationCoordinator {
    private val VALID_DOC_ID_REGEX = Regex("^[a-zA-Z0-9_\\-]{1,128}$")

    fun isValidFirestoreId(id: String?): Boolean =
        id != null && VALID_DOC_ID_REGEX.matches(id)

    suspend fun <C, M, F> migrateAndClearOnSuccess(
        conversations: List<C>,
        facts: List<F>,
        loadMessages: suspend (C) -> List<M>,
        uploadConversation: suspend (C, List<M>) -> Unit,
        uploadFact: suspend (F) -> Unit,
        clearLocalStorage: suspend () -> Unit
    ) {
        if (conversations.isEmpty() && facts.isEmpty()) return

        for (conversation in conversations) {
            val messages = loadMessages(conversation)
            uploadConversation(conversation, messages)
        }
        for (fact in facts) {
            uploadFact(fact)
        }
        // Only reached when every single cloud write succeeded without throwing.
        clearLocalStorage()
    }
}

class FirestoreConversationRepository(
    private val db: FirebaseFirestore,
    private val userId: String,
    private val auth: FirebaseAuth = Firebase.auth,
    private val reconciliationStore: PendingReconciliationStore? = null
) : ConversationRepository, CloudSyncCapable {

    constructor(context: Context, userId: String) : this(
        db = FirebaseFirestore.getInstance(
            context.applicationContext.getString(R.string.firestore_database_id)
        ),
        userId = userId,
        reconciliationStore = SharedPrefsPendingReconciliationStore(context)
    )

    companion object {
        private const val READ_SERVER_TIMEOUT_MS = 4_000L
        private const val SERVER_OP_TIMEOUT_MS = 15_000L
        private const val SERVER_BATCH_TIMEOUT_MS = 20_000L
        private const val MESSAGE_PAGE_SIZE = 400
        private const val CONVERSATION_PAGE_SIZE = 100
        private const val FACT_PAGE_SIZE = 400
        private val DEFAULT_DELETION_TIMEOUTS = CloudDeletionTimeouts(
            conversationPageReadTimeoutMs = SERVER_OP_TIMEOUT_MS,
            messagePageReadTimeoutMs = SERVER_OP_TIMEOUT_MS,
            messageBatchCommitTimeoutMs = SERVER_BATCH_TIMEOUT_MS,
            conversationDeleteTimeoutMs = SERVER_OP_TIMEOUT_MS,
            memoryFactPageReadTimeoutMs = SERVER_OP_TIMEOUT_MS,
            memoryFactBatchCommitTimeoutMs = SERVER_BATCH_TIMEOUT_MS,
            profileDeleteTimeoutMs = SERVER_OP_TIMEOUT_MS
        )
    }

    private val syncTracker = CloudSyncStateTracker(
        initialStatus = CloudSyncStatus.SYNCING,
        initialSessionId = userId
    )
    override val syncStatus: StateFlow<CloudSyncStatus> = syncTracker.status
    override val hasPendingReconciliations: StateFlow<Boolean> = syncTracker.hasPendingReconciliations

    private val persistenceLock = Any()
    private val inFlightServerScopes = LinkedHashMap<Long, CloudReconciliationScope>()
    private val reconciliationMutex = Mutex()

    private val _asyncWriteErrors = MutableSharedFlow<FirestoreAsyncWriteError>(extraBufferCapacity = 16)
    override val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError> = _asyncWriteErrors.asSharedFlow()

    private val _serverConfirmedConversationIds = MutableStateFlow<Set<String>?>(null)
    override val serverConfirmedConversationIds: StateFlow<Set<String>?> =
        _serverConfirmedConversationIds.asStateFlow()

    init {
        reconciliationStore?.loadScopes(userId)?.forEach { restoredScope ->
            syncTracker.registerRestoredReconciliation(restoredScope, userId)
        }
    }

    private fun recordInFlightServerScope(token: CloudSyncStateTracker.WriteToken) {
        val store = reconciliationStore ?: return
        val uid = token.sessionId ?: return
        synchronized(persistenceLock) {
            inFlightServerScopes[token.id] = token.scope
            saveScopesLocked(store, uid)
        }
    }

    private fun settleInFlightServerScope(
        token: CloudSyncStateTracker.WriteToken,
        outcome: WriteOutcome,
        sessionStillActive: Boolean
    ) {
        val store = reconciliationStore ?: return
        val uid = token.sessionId ?: return
        synchronized(persistenceLock) {
            if (outcome == WriteOutcome.CANCELLED && !sessionStillActive) {
                // Keep the interrupted scope persisted under the originating UID so that when
                // that user signs back in, it will be verified on Source.SERVER without ever
                // affecting the newly signed-in user.
                saveScopesLocked(store, uid)
                return
            }
            inFlightServerScopes.remove(token.id)
            saveScopesLocked(store, uid)
        }
    }

    private fun persistPendingReconciliations(uid: String) {
        val store = reconciliationStore ?: return
        synchronized(persistenceLock) {
            saveScopesLocked(store, uid)
        }
    }

    private fun saveScopesLocked(store: PendingReconciliationStore, uid: String) {
        val combined = LinkedHashSet<CloudReconciliationScope>()
        combined.addAll(inFlightServerScopes.values)
        syncTracker.pendingReconciliationRequirements
            .filter { it.sessionId == uid }
            .forEach { combined.add(it.scope) }
        if (combined.isEmpty()) {
            store.clear(uid)
        } else {
            store.saveScopes(uid, combined.toList())
        }
    }

    private fun isActiveSession(uid: String = userId): Boolean =
        auth.currentUser?.uid == uid && uid == userId

    private fun requireActiveUid(): String {
        val current = auth.currentUser?.uid
        check(!current.isNullOrBlank()) { "Utilizatorul trebuie să fie conectat cu Google." }
        check(current == userId) { "Sesiunea Google s-a schimbat." }
        return current
    }

    /**
     * Attaches asynchronous success/failure/cancellation listeners to a regular Firestore write task
     * without calling `.await()`, so offline writes complete immediately against the local
     * Firestore cache and never block the UI or message composer.
     *
     * Each enqueued write receives a single-use [CloudSyncStateTracker.WriteToken] bound to its
     * exact [CloudReconciliationScope]. If the Play Services `Task` is cancelled, the exact target
     * resource is registered for authoritative `Source.SERVER` verification (never cleared by
     * unrelated collection snapshots).
     */
    private fun enqueueWriteTask(
        uid: String,
        task: Task<*>,
        operationType: OperationType,
        path: String,
        scope: CloudReconciliationScope
    ) {
        val token = syncTracker.beginWrite(scope)
        task.addOnSuccessListener {
            if (isActiveSession(uid)) {
                val recorded = syncTracker.onWriteSuccess(token)
                if (recorded) {
                    val superseded = syncTracker.markSupersededByConfirmedScope(scope, uid)
                    if (superseded > 0) {
                        persistPendingReconciliations(uid)
                    }
                }
            } else {
                syncTracker.discardForeignToken(token)
            }
        }
        task.addOnFailureListener { error ->
            if (isActiveSession(uid)) {
                handleFirestoreError(error, operationType, path)
                syncTracker.onWriteFailure(token)
                _asyncWriteErrors.tryEmit(FirestoreAsyncWriteError(operationType, error))
            } else {
                syncTracker.discardForeignToken(token)
            }
        }
        task.addOnCanceledListener {
            if (isActiveSession(uid)) {
                if (syncTracker.onWriteCancelled(token)) {
                    persistPendingReconciliations(uid)
                }
            } else {
                syncTracker.discardForeignToken(token)
                val store = reconciliationStore
                if (store != null) {
                    synchronized(persistenceLock) {
                        val existing = store.loadScopes(uid)
                        store.saveScopes(uid, existing + scope)
                    }
                }
            }
        }
    }

    private suspend fun DocumentReference.getWithCacheFallback(
        timeoutMs: Long = READ_SERVER_TIMEOUT_MS
    ): DocumentSnapshot = FirestoreReadFallback.executeWithCacheFallback(
        timeoutMs = timeoutMs,
        fetchPrimary = { get(Source.DEFAULT).await() },
        fetchCache = { get(Source.CACHE).await() },
        isFallbackEligible = FirestoreReadFallback::isOfflineOrTimeoutError
    )

    private suspend fun Query.getWithCacheFallback(
        timeoutMs: Long = READ_SERVER_TIMEOUT_MS
    ): QuerySnapshot = FirestoreReadFallback.executeWithCacheFallback(
        timeoutMs = timeoutMs,
        fetchPrimary = { get(Source.DEFAULT).await() },
        fetchCache = { get(Source.CACHE).await() },
        isFallbackEligible = FirestoreReadFallback::isOfflineOrTimeoutError
    )

    private fun userDocRef(uid: String) = db.collection("users").document(uid)
    private fun conversationsCol(uid: String) = userDocRef(uid).collection("conversations")
    private fun messagesCol(uid: String, conversationId: String) =
        conversationsCol(uid).document(conversationId).collection("messages")
    private fun memoryFactsCol(uid: String) = userDocRef(uid).collection("memoryFacts")

    override fun observeConversations(): Flow<List<Conversation>> = flow {
        val uid = requireActiveUid()
        val path = "users/{uid}/conversations"
        emitAll(
            conversationsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .snapshots(MetadataChanges.INCLUDE)
                .map { snapshot ->
                    if (isActiveSession(uid)) {
                        val isFromCache = snapshot.metadata.isFromCache
                        val hasPendingWrites = snapshot.metadata.hasPendingWrites()
                        syncTracker.onSnapshotMetadata(
                            isFromCache = isFromCache,
                            hasPendingWrites = hasPendingWrites
                        )
                        if (!isFromCache && !hasPendingWrites) {
                            _serverConfirmedConversationIds.value =
                                snapshot.documents.mapTo(HashSet(snapshot.size())) { it.id }
                        }
                    }
                    snapshot.toObjects(
                        CloudConversationDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    ).map { it.toDomain() }
                }
                .catch { error ->
                    val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
                    if (firestoreError == null && error is CancellationException) throw error
                    if (isActiveSession(uid)) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        syncTracker.onStreamError()
                    }
                    throw error
                }
        )
    }

    override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> = flow {
        val uid = requireActiveUid()
        val path = "users/{uid}/conversations/{conversationId}/messages"
        emitAll(
            messagesCol(uid, conversationId)
                .orderBy("clientCreatedAt", Query.Direction.ASCENDING)
                .orderBy(FieldPath.documentId(), Query.Direction.ASCENDING)
                .snapshots(MetadataChanges.INCLUDE)
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudMessageDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                        .map { it.toDomain() }
                        .sortedWith(MESSAGE_DETERMINISTIC_COMPARATOR)
                }
                .catch { error ->
                    val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
                    if (firestoreError == null && error is CancellationException) throw error
                    if (isActiveSession(uid)) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        syncTracker.onStreamError()
                    }
                    throw error
                }
        )
    }

    override fun observeMemoryFacts(): Flow<List<MemoryFact>> = flow {
        val uid = requireActiveUid()
        val path = "users/{uid}/memoryFacts"
        emitAll(
            memoryFactsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .snapshots(MetadataChanges.INCLUDE)
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudMemoryFactDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    ).map { it.toDomain() }
                }
                .catch { error ->
                    val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
                    if (firestoreError == null && error is CancellationException) throw error
                    if (isActiveSession(uid)) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        syncTracker.onStreamError()
                    }
                    throw error
                }
        )
    }

    override suspend fun createConversation(title: String): Result<Conversation> {
        val convId = UUID.randomUUID().toString()
        val now = System.currentTimeMillis()
        val cleanTitle = title.trim().ifEmpty { "Conversație nouă" }.take(200)
        val path = "users/{uid}/conversations/{conversationId}"
        return try {
            val uid = requireActiveUid()
            val payload = mapOf(
                "userId" to uid,
                "title" to cleanTitle,
                "clientCreatedAt" to now,
                "clientUpdatedAt" to now,
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            // Firestore SDK dispatches mutations on the same instance in strict FIFO order,
            // ensuring the parent conversation exists when a subsequent saveMessage() batch runs.
            val writeTask = conversationsCol(uid).document(convId).set(payload)
            enqueueWriteTask(
                uid = uid,
                task = writeTask,
                operationType = OperationType.CREATE,
                path = path,
                scope = CloudReconciliationScope.CreateConversation(
                    conversationId = convId,
                    expectedClientCreatedAt = now
                )
            )
            Result.success(
                Conversation(
                    id = convId,
                    title = cleanTitle,
                    createdAt = now,
                    updatedAt = now
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.CREATE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun getConversation(conversationId: String): Result<Conversation?> {
        val path = "users/{uid}/conversations/{conversationId}"
        return try {
            val uid = requireActiveUid()
            val snapshot = conversationsCol(uid).document(conversationId).getWithCacheFallback()
            val conversation = if (!snapshot.exists()) {
                null
            } else {
                snapshot.toObject(
                    CloudConversationDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )?.toDomain()
            }
            Result.success(conversation)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit> {
        val sanitized = newTitle.trim().take(200)
        if (sanitized.isEmpty()) return Result.success(Unit)
        val path = "users/{uid}/conversations/{conversationId}"
        return try {
            val uid = requireActiveUid()
            val now = System.currentTimeMillis()
            val writeTask = conversationsCol(uid).document(conversationId).update(
                mapOf(
                    "title" to sanitized,
                    "clientUpdatedAt" to now,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            enqueueWriteTask(
                uid = uid,
                task = writeTask,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.RenameConversation(
                    conversationId = conversationId,
                    expectedTitleHash = ReconciliationHash.sha256Hex(sanitized),
                    expectedClientUpdatedAt = now
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    /**
     * Deletes a conversation and ALL its messages on the server using paginated `Source.SERVER`
     * reads (max 400 messages per batch) and server-confirmed `WriteBatch` commits.
     *
     * Never deletes from an incomplete local cache and never deletes the parent conversation
     * until its `messages` subcollection is re-verified empty on the server.
     */
    override suspend fun deleteConversation(conversationId: String): Result<Unit> {
        val path = "users/{uid}/conversations/{conversationId}"
        val expectedUid = userId
        return executeTrackedServerOperation(
            tracker = syncTracker,
            isSessionActive = { isActiveSession(expectedUid) },
            scope = CloudReconciliationScope.DeleteConversation(conversationId),
            onOperationStarted = { token -> recordInFlightServerScope(token) },
            onOperationSettled = { token, outcome ->
                settleInFlightServerScope(token, outcome, isActiveSession(expectedUid))
            },
            onFailure = { error -> handleFirestoreError(error, OperationType.DELETE, path) }
        ) {
            val uid = requireActiveUid()
            deleteMessagesSubcollectionFromServer(uid, conversationId)
            requireActiveUid()
            withTimeout(DEFAULT_DELETION_TIMEOUTS.conversationDeleteTimeoutMs) {
                conversationsCol(uid).document(conversationId).delete().await()
            }
        }
    }

    private suspend fun deleteMessagesSubcollectionFromServer(uid: String, conversationId: String) {
        val col = messagesCol(uid, conversationId)
        PaginatedCloudDeleter.deleteAllInPages(
            pageSize = MESSAGE_PAGE_SIZE,
            readTimeoutMs = DEFAULT_DELETION_TIMEOUTS.messagePageReadTimeoutMs,
            commitTimeoutMs = DEFAULT_DELETION_TIMEOUTS.messageBatchCommitTimeoutMs,
            ensureActiveSession = { requireActiveUid() },
            idOf = { it.id },
            fetchNextPage = { limit ->
                col.orderBy(FieldPath.documentId())
                    .limit(limit.toLong())
                    .get(Source.SERVER)
                    .await()
                    .documents
            },
            deleteBatch = { page ->
                val batch = db.batch()
                page.forEach { doc -> batch.delete(doc.reference) }
                batch.commit().await()
            }
        )
    }

    /**
     * Atomically saves [message] and updates its parent conversation's `clientUpdatedAt`/`updatedAt`
     * metadata inside a single Firestore [com.google.firebase.firestore.WriteBatch].
     */
    override suspend fun saveMessage(message: ChatMessage): Result<Unit> {
        val path = "users/{uid}/conversations/{conversationId}/messages/{messageId}"
        return try {
            val uid = requireActiveUid()
            val msgRef = messagesCol(uid, message.conversationId).document(message.id)
            val convRef = conversationsCol(uid).document(message.conversationId)
            val msgPayload = buildMessageMap(uid, message)

            val messageTimestamp = message.createdAt.coerceAtLeast(0L)
            val batch = db.batch()
            batch.set(msgRef, msgPayload)
            batch.update(
                convRef,
                mapOf(
                    "clientUpdatedAt" to messageTimestamp,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            enqueueWriteTask(
                uid = uid,
                task = batch.commit(),
                operationType = OperationType.WRITE,
                path = path,
                scope = CloudReconciliationScope.SaveMessage(
                    conversationId = message.conversationId,
                    messageId = message.id,
                    expectedClientCreatedAt = messageTimestamp
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> {
        val path = "users/{uid}/conversations/{conversationId}/messages/{messageId}"
        return try {
            val uid = requireActiveUid()
            val deleteTask = messagesCol(uid, conversationId).document(messageId).delete()
            enqueueWriteTask(
                uid = uid,
                task = deleteTask,
                operationType = OperationType.DELETE,
                path = path,
                scope = CloudReconciliationScope.DeleteMessage(
                    conversationId = conversationId,
                    messageId = messageId
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> {
        val path = "users/{uid}/conversations/{conversationId}/messages"
        return try {
            val uid = requireActiveUid()
            val list = messagesCol(uid, conversationId)
                .orderBy("clientCreatedAt", Query.Direction.ASCENDING)
                .orderBy(FieldPath.documentId(), Query.Direction.ASCENDING)
                .getWithCacheFallback()
                .toObjects(
                    CloudMessageDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                .map { it.toDomain() }
                .sortedWith(MESSAGE_DETERMINISTIC_COMPARATOR)
            Result.success(list)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> {
        val path = "users/{uid}/memoryFacts"
        return try {
            val uid = requireActiveUid()
            val list = memoryFactsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .getWithCacheFallback()
                .toObjects(
                    CloudMemoryFactDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                .map { it.toDomain() }
            Result.success(list)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun saveMemoryFact(
        key: String,
        value: String,
        sourceConversationId: String?
    ): Result<Unit> {
        val cleanKey = key.trim().take(200)
        val cleanValue = value.trim().take(4000)
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return Result.success(Unit)

        val validSource = sourceConversationId?.trim()?.takeIf {
            LocalMigrationCoordinator.isValidFirestoreId(it)
        }
        val path = "users/{uid}/memoryFacts/{factId}"
        return try {
            val uid = requireActiveUid()
            val existingQuery = memoryFactsCol(uid)
                .whereEqualTo("factKey", cleanKey)
                .limit(1)
                .getWithCacheFallback()

            val existingDoc = existingQuery.documents.firstOrNull()
            val now = System.currentTimeMillis()
            val targetFactId: String
            val writeTask = if (existingDoc != null) {
                targetFactId = existingDoc.id
                val updateMap = mutableMapOf<String, Any>(
                    "factKey" to cleanKey,
                    "factValue" to cleanValue,
                    "clientUpdatedAt" to now,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
                if (validSource != null) {
                    updateMap["sourceConversationId"] = validSource
                }
                existingDoc.reference.update(updateMap)
            } else {
                targetFactId = UUID.randomUUID().toString()
                val docRef = memoryFactsCol(uid).document(targetFactId)
                val createMap = buildMap<String, Any?> {
                    put("userId", uid)
                    put("factKey", cleanKey)
                    put("factValue", cleanValue)
                    put("sourceConversationId", validSource)
                    put("clientUpdatedAt", now)
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                docRef.set(createMap)
            }
            enqueueWriteTask(
                uid = uid,
                task = writeTask,
                operationType = OperationType.WRITE,
                path = path,
                scope = CloudReconciliationScope.SaveMemoryFact(
                    factId = targetFactId,
                    expectedKeyHash = ReconciliationHash.sha256Hex(cleanKey),
                    expectedValueHash = ReconciliationHash.sha256Hex(cleanValue),
                    expectedClientUpdatedAt = now
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun deleteMemoryFact(factId: String): Result<Unit> {
        val path = "users/{uid}/memoryFacts/{factId}"
        return try {
            val uid = requireActiveUid()
            val deleteTask = memoryFactsCol(uid).document(factId).delete()
            enqueueWriteTask(
                uid = uid,
                task = deleteTask,
                operationType = OperationType.DELETE,
                path = path,
                scope = CloudReconciliationScope.DeleteMemoryFact(factId = factId)
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> {
        val path = "users/{uid}/conversations/{conversationId}"
        return try {
            val uid = requireActiveUid()
            val cleanSummary = summary?.trim()?.takeIf { it.isNotEmpty() }?.take(20_000)
            val updateMap = mapOf<String, Any>(
                "summaryMemory" to (cleanSummary ?: FieldValue.delete()),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            val updateTask = conversationsCol(uid).document(conversationId).update(updateMap)
            enqueueWriteTask(
                uid = uid,
                task = updateTask,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.UpdateConversationSummary(
                    conversationId = conversationId,
                    expectedSummaryHash = cleanSummary?.let(ReconciliationHash::sha256Hex)
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            if (isActiveSession()) syncTracker.onSynchronousError()
            Result.failure(e)
        }
    }

    override suspend fun initializeAndMigrateFromLocal(
        user: FirebaseUser,
        appPreferences: AppPreferences,
        localDatabase: QelionDatabase
    ): Result<Unit> {
        val path = "users/{uid}"
        val expectedUid = userId
        return executeTrackedServerOperation(
            tracker = syncTracker,
            isSessionActive = { isActiveSession(expectedUid) },
            scope = CloudReconciliationScope.LocalToCloudMigration,
            onOperationStarted = { token -> recordInFlightServerScope(token) },
            onOperationSettled = { token, outcome ->
                settleInFlightServerScope(token, outcome, isActiveSession(expectedUid))
            },
            onFailure = { error -> handleFirestoreError(error, OperationType.WRITE, path) }
        ) {
            val uid = requireActiveUid()
            val docRef = userDocRef(uid)
            val profileSnap = withTimeout(SERVER_OP_TIMEOUT_MS) {
                docRef.get(Source.SERVER).await()
            }

            if (!profileSnap.exists()) {
                val createProfile = buildMap<String, Any?> {
                    put("userId", uid)
                    put("displayName", user.displayName?.take(120))
                    put("email", user.email?.take(254))
                    put("photoUrl", user.photoUrl?.toString()?.take(1024))
                    put("startupDestination", appPreferences.getStartupDestination().name)
                    put("developerIntroShown", appPreferences.hasShownDeveloperIntroPrompt())
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                withTimeout(SERVER_OP_TIMEOUT_MS) {
                    docRef.set(createProfile).await()
                }
            } else {
                val remoteProfile = profileSnap.toObject(
                    CloudUserProfileDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                if (remoteProfile != null && isActiveSession(uid)) {
                    val remoteDest = enumValues<StartupDestination>()
                        .firstOrNull { it.name == remoteProfile.startupDestination }
                    if (remoteDest != null) {
                        appPreferences.setStartupDestination(remoteDest)
                        appPreferences.markStartupChoiceCompleted()
                    }
                    if (remoteProfile.developerIntroShown) {
                        appPreferences.markDeveloperIntroPromptShown()
                    }
                }
                val updateProfile = buildMap<String, Any?> {
                    put("displayName", user.displayName?.take(120))
                    put("email", user.email?.take(254))
                    put("photoUrl", user.photoUrl?.toString()?.take(1024))
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                withTimeout(SERVER_OP_TIMEOUT_MS) {
                    docRef.update(updateProfile).await()
                }
            }

            // Paginated N+1-free migration with per-page / per-batch timeouts;
            // local Room tables are cleared ONLY after every single batch confirms on the server.
            migrateLocalRoomRecords(uid, localDatabase)
        }
    }

    private suspend fun collectServerDocumentIds(
        baseQuery: Query,
        pageSize: Int
    ): Set<String> = PaginatedCloudMigrationRunner.collectAllPagedIds<DocumentSnapshot>(
        pageSize = pageSize,
        opTimeoutMs = SERVER_OP_TIMEOUT_MS,
        fetchPage = { cursor, limit ->
            var query = baseQuery
                .orderBy(FieldPath.documentId())
                .limit(limit.toLong())
            if (cursor != null) {
                query = query.startAfter(cursor)
            }
            val docs = query.get(Source.SERVER).await().documents
            docs.map { it.id } to docs.lastOrNull()
        }
    )

    private suspend fun migrateLocalRoomRecords(uid: String, localDatabase: QelionDatabase) {
        val convDao = localDatabase.conversationDao()
        val factDao = localDatabase.memoryFactDao()

        val localConversations = withContext(Dispatchers.IO) {
            convDao.getConversationsSnapshot()
        }
        val localFacts = withContext(Dispatchers.IO) {
            factDao.getMemoryFactsSnapshot()
        }
            .filter { it.factKey.trim().isNotEmpty() && it.factValue.trim().isNotEmpty() }

        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = localConversations,
            facts = localFacts,
            batchSize = MESSAGE_PAGE_SIZE,
            opTimeoutMs = SERVER_OP_TIMEOUT_MS,
            batchTimeoutMs = SERVER_BATCH_TIMEOUT_MS,
            targetConversationIdOf = { conv ->
                if (LocalMigrationCoordinator.isValidFirestoreId(conv.id)) conv.id else UUID.randomUUID().toString()
            },
            targetMessageIdOf = { msg ->
                if (LocalMigrationCoordinator.isValidFirestoreId(msg.id)) msg.id else UUID.randomUUID().toString()
            },
            targetFactIdOf = { fact ->
                if (LocalMigrationCoordinator.isValidFirestoreId(fact.id)) fact.id else UUID.randomUUID().toString()
            },
            fetchExistingConversationIds = {
                collectServerDocumentIds(conversationsCol(uid), pageSize = MESSAGE_PAGE_SIZE)
            },
            fetchExistingMessageIds = { targetConvId ->
                collectServerDocumentIds(messagesCol(uid, targetConvId), pageSize = MESSAGE_PAGE_SIZE)
            },
            fetchExistingFactIds = {
                collectServerDocumentIds(memoryFactsCol(uid), pageSize = FACT_PAGE_SIZE)
            },
            loadLocalMessages = { conv ->
                withContext(Dispatchers.IO) {
                    convDao.getMessagesSnapshot(conv.id)
                }
            },
            writeConversationBatch = { chunk ->
                val batch = db.batch()
                for ((targetConvId, conv) in chunk) {
                    val convMap = buildMap<String, Any?> {
                        put("userId", uid)
                        put("title", conv.title.trim().ifEmpty { "Conversație nouă" }.take(200))
                        put(
                            "summaryMemory",
                            conv.summaryMemory?.trim()?.takeIf { it.isNotEmpty() }?.take(20_000)
                        )
                        put("clientCreatedAt", conv.createdAt.coerceAtLeast(0L))
                        put("clientUpdatedAt", conv.updatedAt.coerceAtLeast(0L))
                        put("createdAt", FieldValue.serverTimestamp())
                        put("updatedAt", FieldValue.serverTimestamp())
                    }.filterValues { it != null } as Map<String, Any>
                    batch.set(conversationsCol(uid).document(targetConvId), convMap)
                }
                batch.commit().await()
            },
            writeMessageBatch = { targetConvId, chunk ->
                val batch = db.batch()
                for ((targetMsgId, msg) in chunk) {
                    val domainMsg = ChatMessage(
                        id = targetMsgId,
                        conversationId = targetConvId,
                        role = enumValues<MessageRole>().firstOrNull { it.name == msg.role }
                            ?: MessageRole.USER,
                        content = msg.content,
                        attachmentName = msg.attachmentName,
                        attachmentFormat = msg.attachmentFormat?.let { fmt ->
                            enumValues<DocumentFormat>().firstOrNull { it.name == fmt }
                        },
                        attachmentContent = msg.attachmentContent,
                        createdAt = msg.createdAt,
                        isError = msg.isError
                    )
                    batch.set(
                        messagesCol(uid, targetConvId).document(targetMsgId),
                        buildMessageMap(uid, domainMsg)
                    )
                }
                batch.commit().await()
            },
            writeFactBatch = { chunk ->
                val batch = db.batch()
                for ((targetFactId, fact) in chunk) {
                    val cleanKey = fact.factKey.trim().take(200)
                    val cleanValue = fact.factValue.trim().take(4000)
                    val validSource = fact.sourceConversationId?.trim()?.takeIf {
                        LocalMigrationCoordinator.isValidFirestoreId(it)
                    }
                    val factMap = buildMap<String, Any?> {
                        put("userId", uid)
                        put("factKey", cleanKey)
                        put("factValue", cleanValue)
                        put("sourceConversationId", validSource)
                        put("clientUpdatedAt", fact.updatedAt.coerceAtLeast(0L))
                        put("createdAt", FieldValue.serverTimestamp())
                        put("updatedAt", FieldValue.serverTimestamp())
                    }.filterValues { it != null } as Map<String, Any>
                    batch.set(memoryFactsCol(uid).document(targetFactId), factMap)
                }
                batch.commit().await()
            },
            clearLocalStorage = {
                currentCoroutineContext().ensureActive()
                requireActiveUid()
                withContext(Dispatchers.IO) {
                    localDatabase.clearAllTables()
                }
            }
        )
    }

    override suspend fun syncPreferencesToCloud(
        startupDestination: StartupDestination,
        developerIntroShown: Boolean
    ): Result<Unit> {
        val path = "users/{uid}"
        return try {
            val uid = requireActiveUid()
            val docRef = userDocRef(uid)
            val snap = try {
                docRef.getWithCacheFallback()
            } catch (e: Exception) {
                if (FirestoreReadFallback.isOfflineOrTimeoutError(e)) {
                    null
                } else {
                    throw e
                }
            }
            if (snap == null) {
                // Offline without cached profile yet; skip queuing a potentially schema-mismatched create/update.
                return Result.success(Unit)
            }
            val writeTask = if (!snap.exists()) {
                val user = auth.currentUser
                val createProfile = buildMap<String, Any?> {
                    put("userId", uid)
                    put("displayName", user?.displayName?.take(120))
                    put("email", user?.email?.take(254))
                    put("photoUrl", user?.photoUrl?.toString()?.take(1024))
                    put("startupDestination", startupDestination.name)
                    put("developerIntroShown", developerIntroShown)
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                docRef.set(createProfile)
            } else {
                docRef.update(
                    mapOf(
                        "startupDestination" to startupDestination.name,
                        "developerIntroShown" to developerIntroShown,
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
            }
            enqueueWriteTask(
                uid = uid,
                task = writeTask,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.SyncUserPreferences(
                    expectedStartupDestination = startupDestination.name,
                    expectedDeveloperIntroShown = developerIntroShown
                )
            )
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            Result.failure(e)
        }
    }

    /**
     * Deletes all Firestore user data (messages, conversations, memory facts, and profile doc)
     * in paginated, server-confirmed batches with per-page and per-batch timeouts.
     *
     * Does NOT delete the Firebase Authentication user account.
     */
    override suspend fun deleteAllCloudData(): Result<Unit> {
        val path = "users/{uid}"
        val expectedUid = userId
        return executeTrackedServerOperation(
            tracker = syncTracker,
            isSessionActive = { isActiveSession(expectedUid) },
            scope = CloudReconciliationScope.DeleteAllCloudData,
            onOperationStarted = { token -> recordInFlightServerScope(token) },
            onOperationSettled = { token, outcome ->
                settleInFlightServerScope(token, outcome, isActiveSession(expectedUid))
            },
            onFailure = { error -> handleFirestoreError(error, OperationType.DELETE, path) }
        ) {
            val uid = requireActiveUid()
            PaginatedCloudDeleter.deleteAllCloudUserData<DocumentSnapshot, DocumentSnapshot, DocumentSnapshot>(
                conversationPageSize = CONVERSATION_PAGE_SIZE,
                messagePageSize = MESSAGE_PAGE_SIZE,
                memoryFactPageSize = FACT_PAGE_SIZE,
                timeouts = DEFAULT_DELETION_TIMEOUTS,
                ensureActiveSession = { requireActiveUid() },
                conversationIdOf = { it.id },
                messageIdOf = { it.id },
                memoryFactIdOf = { it.id },
                fetchConversationPage = { limit ->
                    conversationsCol(uid)
                        .orderBy(FieldPath.documentId())
                        .limit(limit.toLong())
                        .get(Source.SERVER)
                        .await()
                        .documents
                },
                fetchMessagePage = { convDoc, limit ->
                    messagesCol(uid, convDoc.id)
                        .orderBy(FieldPath.documentId())
                        .limit(limit.toLong())
                        .get(Source.SERVER)
                        .await()
                        .documents
                },
                deleteMessageBatch = { _, msgPage ->
                    val batch = db.batch()
                    msgPage.forEach { doc -> batch.delete(doc.reference) }
                    batch.commit().await()
                },
                deleteConversationDoc = { convDoc ->
                    convDoc.reference.delete().await()
                },
                fetchMemoryFactPage = { limit ->
                    memoryFactsCol(uid)
                        .orderBy(FieldPath.documentId())
                        .limit(limit.toLong())
                        .get(Source.SERVER)
                        .await()
                        .documents
                },
                deleteMemoryFactBatch = { factPage ->
                    val batch = db.batch()
                    factPage.forEach { factDoc -> batch.delete(factDoc.reference) }
                    batch.commit().await()
                },
                deleteProfileDoc = {
                    userDocRef(uid).delete().await()
                }
            )
            if (isActiveSession(uid)) {
                _serverConfirmedConversationIds.value = emptySet()
            }
        }
    }

    /**
     * Authoritatively verifies each pending cancelled/interrupted operation directly against
     * `Source.SERVER` (never local cache, never inside `NonCancellable`).
     *
     * Each [ReconciliationRequirement] is resolved individually only when the exact resource(s)
     * of its [CloudReconciliationScope] match the completed state on the server and the same user
     * session remains active before and after every server read.
     */
    override suspend fun reconcilePendingOperations(
        localDatabase: QelionDatabase?
    ): Result<ReconciliationBatchReport> {
        val expectedUid = userId
        if (!isActiveSession(expectedUid)) {
            return Result.success(ReconciliationBatchReport(staleSession = true))
        }
        if (!reconciliationMutex.tryLock()) {
            return Result.success(ReconciliationBatchReport())
        }
        return try {
            val requirements = syncTracker.pendingReconciliationRequirements
            if (requirements.isEmpty()) {
                return Result.success(ReconciliationBatchReport())
            }
            var reconciledCount = 0
            var stillPendingCount = 0
            var failedCount = 0
            var staleSession = false

            for (requirement in requirements) {
                currentCoroutineContext().ensureActive()
                if (!isActiveSession(expectedUid)) {
                    staleSession = true
                    break
                }
                val outcome = CloudOperationReconciler.verifyAndApplyToTracker(
                    tracker = syncTracker,
                    requirement = requirement,
                    isSessionActive = { isActiveSession(expectedUid) },
                    onReconciled = { persistPendingReconciliations(expectedUid) },
                    verifier = { req ->
                        verifyScopeOnServer(expectedUid, req.scope, localDatabase)
                    }
                )
                when (outcome) {
                    ReconciliationOutcome.Reconciled -> reconciledCount += 1
                    is ReconciliationOutcome.StillPending -> stillPendingCount += 1
                    is ReconciliationOutcome.Failed -> {
                        failedCount += 1
                        handleFirestoreError(outcome.error, OperationType.GET, "users/{uid}")
                    }
                    ReconciliationOutcome.StaleSession -> {
                        staleSession = true
                        break
                    }
                }
            }

            Result.success(
                ReconciliationBatchReport(
                    reconciledCount = reconciledCount,
                    stillPendingCount = stillPendingCount,
                    failedCount = failedCount,
                    staleSession = staleSession
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, "users/{uid}")
            Result.failure(e)
        } finally {
            reconciliationMutex.unlock()
        }
    }

    private suspend fun verifyScopeOnServer(
        uid: String,
        scope: CloudReconciliationScope,
        localDatabase: QelionDatabase?
    ): ReconciliationOutcome = when (scope) {
        is CloudReconciliationScope.DeleteConversation -> {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = {
                    !messagesCol(uid, scope.conversationId)
                        .orderBy(FieldPath.documentId())
                        .limit(1)
                        .get(Source.SERVER)
                        .await()
                        .isEmpty
                },
                conversationExistsOnServer = {
                    conversationsCol(uid)
                        .document(scope.conversationId)
                        .get(Source.SERVER)
                        .await()
                        .exists()
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        CloudReconciliationScope.DeleteAllCloudData -> {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = {
                    !conversationsCol(uid)
                        .orderBy(FieldPath.documentId())
                        .limit(1)
                        .get(Source.SERVER)
                        .await()
                        .isEmpty
                },
                hasAnyMemoryFactOnServer = {
                    !memoryFactsCol(uid)
                        .orderBy(FieldPath.documentId())
                        .limit(1)
                        .get(Source.SERVER)
                        .await()
                        .isEmpty
                },
                profileExistsOnServer = {
                    userDocRef(uid)
                        .get(Source.SERVER)
                        .await()
                        .exists()
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        CloudReconciliationScope.LocalToCloudMigration -> {
            if (localDatabase == null) {
                ReconciliationOutcome.StillPending("local_database_unavailable")
            } else {
                val convDao = localDatabase.conversationDao()
                val factDao = localDatabase.memoryFactDao()
                CloudOperationReconciler.reconcileLocalToCloudMigration(
                    profileExistsOnServer = {
                        userDocRef(uid).get(Source.SERVER).await().exists()
                    },
                    loadLocalConversations = {
                        withContext(Dispatchers.IO) { convDao.getConversationsSnapshot() }
                    },
                    loadLocalMessages = { conv ->
                        withContext(Dispatchers.IO) { convDao.getMessagesSnapshot(conv.id) }
                    },
                    loadLocalFacts = {
                        withContext(Dispatchers.IO) { factDao.getMemoryFactsSnapshot() }
                            .filter { it.factKey.trim().isNotEmpty() && it.factValue.trim().isNotEmpty() }
                    },
                    conversationIdOf = { it.id },
                    messageIdOf = { it.id },
                    factIdOf = { it.id },
                    fetchServerConversationIds = {
                        collectServerDocumentIds(conversationsCol(uid), pageSize = MESSAGE_PAGE_SIZE)
                    },
                    fetchServerMessageIds = { convId ->
                        collectServerDocumentIds(messagesCol(uid, convId), pageSize = MESSAGE_PAGE_SIZE)
                    },
                    fetchServerFactIds = {
                        collectServerDocumentIds(memoryFactsCol(uid), pageSize = FACT_PAGE_SIZE)
                    },
                    clearLocalStorage = {
                        currentCoroutineContext().ensureActive()
                        requireActiveUid()
                        withContext(Dispatchers.IO) { localDatabase.clearAllTables() }
                    },
                    timeoutMs = SERVER_OP_TIMEOUT_MS,
                    isSessionActive = { isActiveSession(uid) }
                )
            }
        }

        is CloudReconciliationScope.CreateConversation -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = conversationsCol(uid)
                        .document(scope.conversationId)
                        .get(Source.SERVER)
                        .await()
                    snap.exists() && snap.getLong("clientCreatedAt") == scope.expectedClientCreatedAt
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.RenameConversation -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = conversationsCol(uid)
                        .document(scope.conversationId)
                        .get(Source.SERVER)
                        .await()
                    val remoteTitleHash = snap.getString("title")?.let(ReconciliationHash::sha256Hex)
                    val remoteUpdatedAt = snap.getLong("clientUpdatedAt") ?: -1L
                    snap.exists() &&
                        remoteTitleHash == scope.expectedTitleHash &&
                        remoteUpdatedAt >= scope.expectedClientUpdatedAt
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.UpdateConversationSummary -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = conversationsCol(uid)
                        .document(scope.conversationId)
                        .get(Source.SERVER)
                        .await()
                    val remoteSummaryHash = snap.getString("summaryMemory")
                        ?.trim()
                        ?.takeIf { it.isNotEmpty() }
                        ?.let(ReconciliationHash::sha256Hex)
                    snap.exists() && remoteSummaryHash == scope.expectedSummaryHash
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.SaveMessage -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = messagesCol(uid, scope.conversationId)
                        .document(scope.messageId)
                        .get(Source.SERVER)
                        .await()
                    snap.exists() && snap.getLong("clientCreatedAt") == scope.expectedClientCreatedAt
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.DeleteMessage -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    !messagesCol(uid, scope.conversationId)
                        .document(scope.messageId)
                        .get(Source.SERVER)
                        .await()
                        .exists()
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.SaveMemoryFact -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = memoryFactsCol(uid)
                        .document(scope.factId)
                        .get(Source.SERVER)
                        .await()
                    val remoteKeyHash = snap.getString("factKey")?.let(ReconciliationHash::sha256Hex)
                    val remoteValHash = snap.getString("factValue")?.let(ReconciliationHash::sha256Hex)
                    val remoteUpdatedAt = snap.getLong("clientUpdatedAt") ?: -1L
                    snap.exists() &&
                        remoteKeyHash == scope.expectedKeyHash &&
                        remoteValHash == scope.expectedValueHash &&
                        remoteUpdatedAt >= scope.expectedClientUpdatedAt
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.DeleteMemoryFact -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    !memoryFactsCol(uid)
                        .document(scope.factId)
                        .get(Source.SERVER)
                        .await()
                        .exists()
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.SyncUserPreferences -> {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    val snap = userDocRef(uid)
                        .get(Source.SERVER)
                        .await()
                    snap.exists() &&
                        snap.getString("startupDestination") == scope.expectedStartupDestination &&
                        snap.getBoolean("developerIntroShown") == scope.expectedDeveloperIntroShown
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.Unscoped -> {
            ReconciliationOutcome.StillPending("unscoped_requires_explicit_verification")
        }
    }

    private fun buildMessageMap(uid: String, message: ChatMessage): Map<String, Any> {
        return buildMap<String, Any?> {
            put("userId", uid)
            put("conversationId", message.conversationId)
            put("role", message.role.name)
            put("content", message.content.take(250_000))
            put("attachmentName", message.attachmentName?.take(300))
            put("attachmentFormat", message.attachmentFormat?.name)
            put("attachmentContent", message.attachmentContent?.take(250_000))
            put("clientCreatedAt", message.createdAt.coerceAtLeast(0L))
            put("failed", message.isError)
            put("createdAt", FieldValue.serverTimestamp())
            put("updatedAt", FieldValue.serverTimestamp())
        }.filterValues { it != null } as Map<String, Any>
    }
}
