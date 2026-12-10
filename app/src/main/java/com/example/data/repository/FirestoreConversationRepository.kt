package com.example.data.repository

import android.content.Context
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import androidx.annotation.Keep
import com.example.R
import com.example.core.text.safeTruncate
import com.example.data.local.AppPreferences
import com.example.data.local.ConversationEntity
import com.example.data.local.MemoryFactEntity
import com.example.data.local.MessageEntity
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
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.asExecutor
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
import kotlinx.coroutines.isActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.util.UUID
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicBoolean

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

    enum class CloudDeleteErrorCategory {
        OFFLINE_OR_TIMEOUT,
        MISSING_INDEX,
        PERMISSION_DENIED,
        GENERIC
    }

    internal fun classifyFirestoreCodeName(codeName: String?): CloudDeleteErrorCategory = when (codeName) {
        "UNAVAILABLE", "DEADLINE_EXCEEDED" -> CloudDeleteErrorCategory.OFFLINE_OR_TIMEOUT
        "FAILED_PRECONDITION" -> CloudDeleteErrorCategory.MISSING_INDEX
        "PERMISSION_DENIED" -> CloudDeleteErrorCategory.PERMISSION_DENIED
        else -> CloudDeleteErrorCategory.GENERIC
    }

    fun isOfflineOrTimeoutError(error: Throwable): Boolean {
        if (error is TimeoutCancellationException) return true
        val firestoreError = findFirestoreException(error) ?: return false
        return classifyFirestoreCodeName(firestoreError.code.name) == CloudDeleteErrorCategory.OFFLINE_OR_TIMEOUT
    }

    fun isMissingIndexError(error: Throwable): Boolean {
        val firestoreError = findFirestoreException(error) ?: return false
        return classifyFirestoreCodeName(firestoreError.code.name) == CloudDeleteErrorCategory.MISSING_INDEX
    }

    fun isPermissionDeniedError(error: Throwable): Boolean {
        if (generateSequence(error) { it.cause }.any { it is SecurityException }) return true
        val firestoreError = findFirestoreException(error) ?: return false
        return classifyFirestoreCodeName(firestoreError.code.name) == CloudDeleteErrorCategory.PERMISSION_DENIED
    }

    private fun findFirestoreException(error: Throwable): FirebaseFirestoreException? =
        generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFirestoreException>()
            .firstOrNull()
}

private val EMPTY_SERVER_CONFIRMED_IDS: StateFlow<Set<String>?> = MutableStateFlow(null)
private val EMPTY_HAS_PENDING_RECONCILIATIONS: StateFlow<Boolean> = MutableStateFlow(false)
private val EMPTY_PENDING_RECONCILIATION_VERSION: StateFlow<Long> = MutableStateFlow(0L)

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
     * `true` while one or more interrupted/cancelled/timed-out cloud operations for the current
     * user session still await authoritative server verification (`Source.SERVER`).
     */
    val hasPendingReconciliations: StateFlow<Boolean>
        get() = EMPTY_HAS_PENDING_RECONCILIATIONS

    /**
     * Monotonic version incremented whenever a new [ReconciliationRequirement] is registered
     * (even when [hasPendingReconciliations] is already `true`), ensuring newly arriving
     * requirements are never conflated or missed by collectors.
     */
    val pendingReconciliationVersion: StateFlow<Long>
        get() = EMPTY_PENDING_RECONCILIATION_VERSION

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
     * Verifies (and safely resumes idempotent deletes/migrations for) pending operations of the
     * current user directly against the server (`Source.SERVER`). Never performs network calls
     * inside `NonCancellable`.
     */
    suspend fun reconcilePendingOperations(
        localDatabase: QelionDatabase? = null,
        appPreferences: AppPreferences? = null
    ): Result<ReconciliationBatchReport> = Result.success(ReconciliationBatchReport())
}

private const val RECONCILIATION_STORAGE_DIR = "qelion_sync_reconciliation"
private const val LEGACY_RECONCILIATION_PREFS = "qelion_sync_reconciliation"
private const val LEGACY_RECONCILIATION_KEY_PREFIX = "pending_scopes_"

private fun syncDirectoryBestEffort(directory: File) {
    runCatching {
        val fd = Os.open(directory.path, OsConstants.O_RDONLY, 0)
        try {
            Os.fsync(fd)
        } finally {
            Os.close(fd)
        }
    }
}

/**
 * Native Android POSIX (API 21+) [DurableFileSystem] backed by `android.system.Os` syscalls so
 * `ENOENT` (confirmed absent), `EACCES`/`EPERM` (inaccessible), and other `errno` values (`EIO`,
 * `ENOTDIR`, `ELOOP`, `ENOSPC`) are distinguished directly from kernel results without relying on
 * `java.io.File.exists()`.
 */
private object AndroidPosixDurableFileSystem : DurableFileSystem {
    private const val PRIVATE_FILE_MODE = 0x180 // 0600 (owner read/write only)

    override fun probe(file: File): FileProbeResult = try {
        val st = Os.lstat(file.path)
        if (OsConstants.S_ISLNK(st.st_mode)) {
            try {
                classifyMode(Os.stat(file.path).st_mode)
            } catch (e: ErrnoException) {
                mapErrno(file, e, brokenLinkOnEnoent = true)
            }
        } else {
            classifyMode(st.st_mode)
        }
    } catch (e: ErrnoException) {
        mapErrno(file, e, brokenLinkOnEnoent = false)
    } catch (e: SecurityException) {
        FileProbeResult.Inaccessible(e)
    }

    override fun readBytes(file: File): ByteArray {
        val fd = try {
            Os.open(file.path, OsConstants.O_RDONLY, 0)
        } catch (e: ErrnoException) {
            throw toPersistenceException("reading", file, e)
        } catch (e: SecurityException) {
            throw SyncPersistenceAccessException("Access denied reading ${file.name}", e)
        }
        return try {
            FileInputStream(fd).readBytes()
        } catch (e: IOException) {
            throw SyncPersistenceReadException("I/O error reading ${file.name}", e)
        } finally {
            runCatching { Os.close(fd) }
        }
    }

    override fun writeBytesSynced(file: File, bytes: ByteArray) {
        val fd = try {
            Os.open(
                file.path,
                OsConstants.O_WRONLY or OsConstants.O_CREAT or OsConstants.O_TRUNC,
                PRIVATE_FILE_MODE
            )
        } catch (e: ErrnoException) {
            throw toPersistenceException("writing", file, e)
        } catch (e: SecurityException) {
            throw SyncPersistenceAccessException("Access denied writing ${file.name}", e)
        }
        var succeeded = false
        try {
            val fos = FileOutputStream(fd)
            fos.write(bytes)
            fos.flush()
            Os.fsync(fd)
            succeeded = true
        } catch (e: ErrnoException) {
            throw toPersistenceException("syncing", file, e)
        } catch (e: IOException) {
            throw e
        } catch (t: Throwable) {
            throw IOException("Failed to durably write temp file: ${file.name}", t)
        } finally {
            runCatching { Os.close(fd) }
            if (!succeeded) {
                runCatching { Os.remove(file.path) }
            }
        }
    }

    override fun createDirectories(directory: File) {
        try {
            directory.mkdirs()
        } catch (e: SecurityException) {
            throw SyncPersistenceAccessException(
                "Access denied creating durable sync directory: ${directory.name}",
                e
            )
        }
        when (val after = probe(directory)) {
            FileProbeResult.Directory -> return
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "Durable sync directory is inaccessible: ${directory.name}",
                after.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "Could not verify durable sync directory: ${directory.name}",
                after.cause
            )
            FileProbeResult.RegularFile,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "Durable sync path is not a directory: ${directory.name}"
            )
            FileProbeResult.ConfirmedAbsent -> throw SyncPersistenceReadException(
                "Could not create durable sync directory: ${directory.name}"
            )
        }
    }

    override fun rename(source: File, target: File): Boolean = try {
        Os.rename(source.path, target.path)
        true
    } catch (e: ErrnoException) {
        when (e.errno) {
            OsConstants.EACCES, OsConstants.EPERM -> throw SyncPersistenceAccessException(
                "Access denied renaming ${source.name} to ${target.name} (errno=${e.errno})",
                e
            )
            else -> throw IOException(
                "Failed to atomically rename ${source.name} to ${target.name} (errno=${e.errno})",
                e
            )
        }
    } catch (e: SecurityException) {
        throw SyncPersistenceAccessException(
            "Access denied renaming ${source.name} to ${target.name}",
            e
        )
    }

    override fun delete(file: File): Boolean = try {
        Os.remove(file.path)
        true
    } catch (e: ErrnoException) {
        if (e.errno == OsConstants.ENOENT) {
            false
        } else {
            throw toPersistenceException("deleting", file, e)
        }
    } catch (e: SecurityException) {
        throw SyncPersistenceAccessException("Access denied deleting ${file.name}", e)
    }

    private fun classifyMode(mode: Int): FileProbeResult = when {
        OsConstants.S_ISREG(mode) -> FileProbeResult.RegularFile
        OsConstants.S_ISDIR(mode) -> FileProbeResult.Directory
        else -> FileProbeResult.OtherNonRegular
    }

    private fun mapErrno(file: File, e: ErrnoException, brokenLinkOnEnoent: Boolean): FileProbeResult =
        when (e.errno) {
            OsConstants.ENOENT ->
                if (brokenLinkOnEnoent) FileProbeResult.OtherNonRegular else FileProbeResult.ConfirmedAbsent
            OsConstants.EACCES, OsConstants.EPERM -> FileProbeResult.Inaccessible(e)
            else -> FileProbeResult.IoError(
                IOException("stat failed for ${file.name} (errno=${e.errno})", e)
            )
        }

    private fun toPersistenceException(op: String, file: File, e: ErrnoException): SyncPersistenceException =
        when (e.errno) {
            OsConstants.EACCES, OsConstants.EPERM -> SyncPersistenceAccessException(
                "Access denied $op ${file.name} (errno=${e.errno})",
                e
            )
            else -> SyncPersistenceReadException(
                "I/O error $op ${file.name} (errno=${e.errno})",
                e
            )
        }
}

private fun reconciliationStorageDir(context: Context): File =
    File(context.applicationContext.noBackupFilesDir, RECONCILIATION_STORAGE_DIR)

/**
 * Creates the production per-UID durable [PendingReconciliationStore] backed by atomic `fsync()`
 * files in `noBackupFilesDir`, transparently migrating any legacy `SharedPreferences` entries
 * (saved by previous versions) and clearing the legacy key synchronously via `.commit()` only
 * after the atomic file is durably written.
 *
 * Never uses `SharedPreferences.Editor.apply()` and never stores plaintext conversation content.
 */
private fun createAndroidDurableReconciliationStore(
    context: Context,
    directory: File
): PendingReconciliationStore {
    val appContext = context.applicationContext
    val primary = AtomicFilePendingReconciliationStore(
        directory = directory,
        syncDirectory = ::syncDirectoryBestEffort,
        fileSystem = AndroidPosixDurableFileSystem
    )
    return MigratingPendingReconciliationStore(
        primary = primary,
        loadLegacyScopes = { uid ->
            val prefs = appContext.getSharedPreferences(
                LEGACY_RECONCILIATION_PREFS,
                Context.MODE_PRIVATE
            )
            val rawSet = prefs.getStringSet("$LEGACY_RECONCILIATION_KEY_PREFIX$uid", null)
                ?: return@MigratingPendingReconciliationStore emptyList()
            val parsed = ArrayList<CloudReconciliationScope>(rawSet.size)
            for (raw in rawSet) {
                val scope = CloudReconciliationScope.deserialize(raw)
                    ?: throw SyncPersistenceCorruptException(
                        "Legacy SharedPreferences reconciliation entry is corrupt"
                    )
                parsed.add(scope)
            }
            parsed
        },
        clearLegacyScopes = { uid ->
            val prefs = appContext.getSharedPreferences(
                LEGACY_RECONCILIATION_PREFS,
                Context.MODE_PRIVATE
            )
            val key = "$LEGACY_RECONCILIATION_KEY_PREFIX$uid"
            if (prefs.contains(key)) {
                prefs.edit().remove(key).commit()
            }
        }
    )
}

/**
 * Pure coordination helper that guarantees local Room tables are cleared ONLY after
 * every conversation, message chunk, and memory fact has been confirmed written to cloud.
 */
object LocalMigrationCoordinator {
    private val VALID_DOC_ID_REGEX = Regex("^[a-zA-Z0-9_\\-]{1,128}$")

    /**
     * Validates Firestore document ID constraints: non-empty ASCII alphanumeric/`_`/`-` up to 128
     * chars, excluding reserved `.` / `..` (blocked by regex) and Firestore-reserved `__.*__`.
     */
    fun isValidFirestoreId(id: String?): Boolean =
        id != null &&
            VALID_DOC_ID_REGEX.matches(id) &&
            !(id.length >= 4 && id.startsWith("__") && id.endsWith("__"))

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
    private val reconciliationStore: PendingReconciliationStore? = null,
    private val migrationIdMapStore: MigrationIdMapStore? = null,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) : ConversationRepository, CloudSyncCapable {

    constructor(context: Context, userId: String) : this(
        db = FirebaseFirestore.getInstance(
            context.applicationContext.getString(R.string.firestore_database_id)
        ),
        userId = userId,
        reconciliationStore = createAndroidDurableReconciliationStore(
            context = context,
            directory = reconciliationStorageDir(context)
        ),
        migrationIdMapStore = AtomicFileMigrationIdMapStore(
            directory = reconciliationStorageDir(context),
            syncDirectory = ::syncDirectoryBestEffort,
            fileSystem = AndroidPosixDurableFileSystem
        )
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

    private val ioExecutor: Executor = ioDispatcher.asExecutor()
    private val syncTracker = CloudSyncStateTracker(
        initialStatus = CloudSyncStatus.SYNCING,
        initialSessionId = userId
    )
    override val syncStatus: StateFlow<CloudSyncStatus> = syncTracker.status
    override val hasPendingReconciliations: StateFlow<Boolean> = syncTracker.hasPendingReconciliations
    override val pendingReconciliationVersion: StateFlow<Long> = syncTracker.pendingReconciliationVersion

    private val journal = PendingReconciliationJournal(syncTracker, reconciliationStore)
    private val migrationIdResolver = StableMigrationIdResolver(userId, migrationIdMapStore)
    private val reconciliationMutex = Mutex()
    private val recheckPendingAfterPass = AtomicBoolean(false)

    private val _asyncWriteErrors = MutableSharedFlow<FirestoreAsyncWriteError>(extraBufferCapacity = 16)
    override val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError> = _asyncWriteErrors.asSharedFlow()

    private val _serverConfirmedConversationIds = MutableStateFlow<Set<String>?>(null)
    override val serverConfirmedConversationIds: StateFlow<Set<String>?> =
        _serverConfirmedConversationIds.asStateFlow()

    init {
        if (reconciliationStore != null) {
            // Load persisted entries off the main thread; beginPreventiveWrite/recordInFlightToken
            // also invoke ensureRestoredLocked under the same monitor so no write can overwrite
            // unrestored entries if it arrives before this background task executes.
            ioExecutor.execute {
                runCatching { journal.ensureRestoredForSession(userId) }
            }
        }
    }

    private suspend fun recordInFlightServerScope(token: CloudSyncStateTracker.WriteToken) {
        withContext(ioDispatcher) {
            journal.recordInFlightToken(token)
        }
    }

    private suspend fun settleInFlightServerScope(
        token: CloudSyncStateTracker.WriteToken,
        outcome: WriteOutcome,
        sessionStillActive: Boolean
    ) {
        if (currentCoroutineContext().isActive) {
            withContext(ioDispatcher) {
                runCatching { journal.settleTrackedServerToken(token, outcome, sessionStillActive) }
            }
        } else {
            // When the caller coroutine is already cancelled, the scope is ALREADY durably fsync'd
            // on disk from recordInFlightServerScope; schedule local cleanup on the IO executor
            // without blocking the calling thread or invoking NonCancellable network work.
            ioExecutor.execute {
                runCatching { journal.settleTrackedServerToken(token, outcome, sessionStillActive) }
            }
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
     * Preventively registers the [CloudSyncStateTracker.WriteToken] AND durably persists its
     * [CloudReconciliationScope] on [ioDispatcher] (`fsync` + atomic rename) **strictly BEFORE**
     * calling [submitWrite] to dispatch the mutation to Firebase.
     *
     * Attaches asynchronous success/failure/cancellation listeners on [ioExecutor] (never blocking
     * the main thread) without `.await()`, so offline writes return immediately against the local
     * cache and never block the UI composer:
     * - On server-confirmed success: updates tracker & supersedes same-resource entries FIRST,
     *   then removes ONLY this token's preventive record on disk.
     * - On cancellation: converts into a [ReconciliationRequirement] and keeps persisted once.
     * - On uncertain timeout/network failure: registers a [ReconciliationOrigin.TIMED_OUT]
     *   requirement and retains persistence so a later `Source.SERVER` pass verifies real state.
     * - On definitive rejection (`PERMISSION_DENIED`, `INVALID_ARGUMENT`, etc.): records write
     *   failure (`ERROR`) and removes ONLY this token's in-flight entry.
     */
    private suspend fun enqueueWriteTask(
        uid: String,
        operationType: OperationType,
        path: String,
        scope: CloudReconciliationScope,
        submitWrite: () -> Task<*>
    ) {
        currentCoroutineContext().ensureActive()
        var token: CloudSyncStateTracker.WriteToken? = null
        val task = try {
            val acquired = withContext(NonCancellable + ioDispatcher) {
                journal.beginPreventiveWrite(uid, scope)
            }
            token = acquired
            currentCoroutineContext().ensureActive()
            submitWrite()
        } catch (e: CancellationException) {
            token?.let { acquired ->
                val active = isActiveSession(uid)
                if (currentCoroutineContext().isActive) {
                    withContext(ioDispatcher) {
                        runCatching { journal.completeCancelled(acquired, active) }
                    }
                } else {
                    ioExecutor.execute {
                        runCatching { journal.completeCancelled(acquired, active) }
                    }
                }
            }
            throw e
        } catch (e: Throwable) {
            token?.let { acquired ->
                val active = isActiveSession(uid)
                if (currentCoroutineContext().isActive) {
                    withContext(ioDispatcher) {
                        runCatching { journal.completeDefinitiveFailure(acquired, active) }
                    }
                } else {
                    ioExecutor.execute {
                        runCatching { journal.completeDefinitiveFailure(acquired, active) }
                    }
                }
            }
            throw e
        }
        val activeToken = token ?: return

        task.addOnSuccessListener(ioExecutor) {
            runCatching { journal.completeSuccess(activeToken, isActiveSession(uid)) }
        }
        task.addOnFailureListener(ioExecutor) { error ->
            val active = isActiveSession(uid)
            if (active) {
                handleFirestoreError(error, operationType, path)
                if (PendingReconciliationJournal.isUncertainWriteFailure(error)) {
                    runCatching { journal.completeTimedOut(activeToken, isSessionActive = true) }
                } else {
                    runCatching { journal.completeDefinitiveFailure(activeToken, isSessionActive = true) }
                }
                _asyncWriteErrors.tryEmit(FirestoreAsyncWriteError(operationType, error))
            } else if (PendingReconciliationJournal.isUncertainWriteFailure(error)) {
                runCatching { journal.completeTimedOut(activeToken, isSessionActive = false) }
            } else {
                runCatching { journal.completeDefinitiveFailure(activeToken, isSessionActive = false) }
            }
        }
        task.addOnCanceledListener(ioExecutor) {
            runCatching { journal.completeCancelled(activeToken, isActiveSession(uid)) }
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
                    if (isActiveSession(uid)) {
                        syncTracker.onSnapshotMetadata(
                            isFromCache = snapshot.metadata.isFromCache,
                            hasPendingWrites = snapshot.metadata.hasPendingWrites()
                        )
                    }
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
                    if (isActiveSession(uid)) {
                        syncTracker.onSnapshotMetadata(
                            isFromCache = snapshot.metadata.isFromCache,
                            hasPendingWrites = snapshot.metadata.hasPendingWrites()
                        )
                    }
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
        val cleanTitle = title.trim().ifEmpty { "Conversație nouă" }.safeTruncate(200)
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
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.CREATE,
                path = path,
                scope = CloudReconciliationScope.CreateConversation(
                    conversationId = convId,
                    expectedClientCreatedAt = now
                )
            ) {
                conversationsCol(uid).document(convId).set(payload)
            }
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
        val sanitized = newTitle.trim().safeTruncate(200)
        if (sanitized.isEmpty()) return Result.success(Unit)
        val path = "users/{uid}/conversations/{conversationId}"
        return try {
            val uid = requireActiveUid()
            val now = System.currentTimeMillis()
            val updatePayload = mapOf(
                "title" to sanitized,
                "clientUpdatedAt" to now,
                "updatedAt" to FieldValue.serverTimestamp()
            )
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.RenameConversation(
                    conversationId = conversationId,
                    expectedTitleHash = ReconciliationHash.sha256Hex(sanitized),
                    expectedClientUpdatedAt = now
                )
            ) {
                conversationsCol(uid).document(conversationId).update(updatePayload)
            }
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
            executeSingleConversationDeletion(uid, conversationId)
        }
    }

    private suspend fun executeSingleConversationDeletion(uid: String, conversationId: String) {
        deleteMessagesSubcollectionFromServer(uid, conversationId)
        requireActiveUid()
        withTimeout(DEFAULT_DELETION_TIMEOUTS.conversationDeleteTimeoutMs) {
            conversationsCol(uid).document(conversationId).delete().await()
        }
        // Drain any message created in the race window between the subcollection drain and
        // parent conversation deletion so no orphan message remains under this conversationId.
        requireActiveUid()
        deleteMessagesSubcollectionFromServer(uid, conversationId)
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
                operationType = OperationType.WRITE,
                path = path,
                scope = CloudReconciliationScope.SaveMessage(
                    conversationId = message.conversationId,
                    messageId = message.id,
                    expectedClientCreatedAt = messageTimestamp
                )
            ) {
                batch.commit()
            }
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
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.DELETE,
                path = path,
                scope = CloudReconciliationScope.DeleteMessage(
                    conversationId = conversationId,
                    messageId = messageId
                )
            ) {
                messagesCol(uid, conversationId).document(messageId).delete()
            }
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
        val cleanKey = normalizeMemoryFactKey(key)
        val cleanValue = value.trim().safeTruncate(4000)
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return Result.success(Unit)

        val validSource = sourceConversationId?.trim()?.takeIf {
            LocalMigrationCoordinator.isValidFirestoreId(it)
        }
        val path = "users/{uid}/memoryFacts/{factId}"
        return try {
            val uid = requireActiveUid()
            val deterministicId = deterministicMemoryFactId(cleanKey)
            val existingFacts = memoryFactsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .limit(200)
                .getWithCacheFallback()
            val matchingDocs = existingFacts.documents.filter { doc ->
                doc.getString("factKey")?.trim()?.equals(cleanKey, ignoreCase = true) == true
            }
            val existingDoc = matchingDocs.firstOrNull { it.id == deterministicId }
                ?: matchingDocs.firstOrNull()
            val targetRef = existingDoc?.reference ?: memoryFactsCol(uid).document(deterministicId)
            val targetFactId = targetRef.id
            val now = System.currentTimeMillis()
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.WRITE,
                path = path,
                scope = CloudReconciliationScope.SaveMemoryFact(
                    factId = targetFactId,
                    expectedKeyHash = ReconciliationHash.sha256Hex(cleanKey),
                    expectedValueHash = ReconciliationHash.sha256Hex(cleanValue),
                    expectedClientUpdatedAt = now
                )
            ) {
                db.runTransaction { tx ->
                    val snap = tx.get(targetRef)
                    if (snap.exists()) {
                        val updateMap = mutableMapOf<String, Any>(
                            "factKey" to cleanKey,
                            "factValue" to cleanValue,
                            "clientUpdatedAt" to now,
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                        if (validSource != null) {
                            updateMap["sourceConversationId"] = validSource
                        }
                        tx.update(targetRef, updateMap)
                    } else {
                        val createMap = buildMap<String, Any?> {
                            put("userId", uid)
                            put("factKey", cleanKey)
                            put("factValue", cleanValue)
                            put("sourceConversationId", validSource)
                            put("clientUpdatedAt", now)
                            put("createdAt", FieldValue.serverTimestamp())
                            put("updatedAt", FieldValue.serverTimestamp())
                        }.filterValues { it != null } as Map<String, Any>
                        tx.set(targetRef, createMap)
                    }
                    null
                }
            }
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
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.DELETE,
                path = path,
                scope = CloudReconciliationScope.DeleteMemoryFact(factId = factId)
            ) {
                memoryFactsCol(uid).document(factId).delete()
            }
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
            val cleanSummary = summary?.trim()?.takeIf { it.isNotEmpty() }?.safeTruncate(20_000)
            val updateMap = mapOf<String, Any>(
                "summaryMemory" to (cleanSummary ?: FieldValue.delete()),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.UpdateConversationSummary(
                    conversationId = conversationId,
                    expectedSummaryHash = cleanSummary?.let(ReconciliationHash::sha256Hex)
                )
            ) {
                conversationsCol(uid).document(conversationId).update(updateMap)
            }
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
                    put("displayName", user.displayName?.safeTruncate(120))
                    put("email", user.email?.safeTruncate(254))
                    put("photoUrl", user.photoUrl?.toString()?.safeTruncate(1024))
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
                    put("displayName", user.displayName?.safeTruncate(120))
                    put("email", user.email?.safeTruncate(254))
                    put("photoUrl", user.photoUrl?.toString()?.safeTruncate(1024))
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

    private data class LocalMigrationSnapshot(
        val conversations: List<ConversationEntity>,
        val messagesByConvId: Map<String, List<MessageEntity>>,
        val facts: List<MemoryFactEntity>,
        val eligibility: MigrationLocalEligibility,
        val fingerprint: String
    )

    private suspend fun captureLocalMigrationSnapshot(
        localDatabase: QelionDatabase
    ): LocalMigrationSnapshot = withContext(ioDispatcher) {
        val convDao = localDatabase.conversationDao()
        val factDao = localDatabase.memoryFactDao()
        val conversations = convDao.getConversationsSnapshot()
        val messagesByConvId = LinkedHashMap<String, List<MessageEntity>>(conversations.size)
        var failure: MigrationLocalEligibility? = null
        val sb = StringBuilder()

        for (conv in conversations.sortedBy { it.id }) {
            if (failure == null) {
                val convEligibility = CloudMigrationSafety.checkConversationEligibility(
                    conv.title,
                    conv.summaryMemory
                )
                if (!convEligibility.eligible) failure = convEligibility
            }
            val messages = convDao.getMessagesSnapshot(conv.id)
            messagesByConvId[conv.id] = messages
            sb.append("C:").append(conv.id)
                .append(':').append(conv.updatedAt)
                .append(':').append(conv.title.length)
                .append(':').append(conv.summaryMemory?.length ?: -1)
                .append('\n')
            for (msg in messages.sortedBy { it.id }) {
                if (failure == null) {
                    val msgEligibility = CloudMigrationSafety.checkMessageEligibility(
                        role = msg.role,
                        content = msg.content,
                        attachmentName = msg.attachmentName,
                        attachmentContent = msg.attachmentContent
                    )
                    if (!msgEligibility.eligible) failure = msgEligibility
                }
                sb.append("M:").append(msg.id)
                    .append(':').append(msg.createdAt)
                    .append(':').append(msg.content.length)
                    .append(':').append(msg.attachmentContent?.length ?: -1)
                    .append('\n')
            }
        }

        val facts = factDao.getMemoryFactsSnapshot()
        for (fact in facts.sortedBy { it.id }) {
            if (failure == null) {
                val factEligibility = CloudMigrationSafety.checkMemoryFactEligibility(
                    key = fact.factKey,
                    value = fact.factValue
                )
                if (!factEligibility.eligible) failure = factEligibility
            }
            sb.append("F:").append(fact.id)
                .append(':').append(fact.updatedAt)
                .append(':').append(fact.factKey.length)
                .append(':').append(fact.factValue.length)
                .append('\n')
        }

        LocalMigrationSnapshot(
            conversations = conversations,
            messagesByConvId = messagesByConvId,
            facts = facts,
            eligibility = failure ?: MigrationLocalEligibility(eligible = true),
            fingerprint = ReconciliationHash.sha256Hex(sb.toString())
        )
    }

    private fun localConversationDigest(conv: ConversationEntity): String {
        val cleanTitle = conv.title.trim().ifEmpty { "Conversație nouă" }
        val cleanSummary = conv.summaryMemory?.trim()?.takeIf { it.isNotEmpty() }.orEmpty()
        return ReconciliationHash.sha256Hex("$cleanTitle|$cleanSummary")
    }

    private fun serverConversationDigest(doc: DocumentSnapshot): String {
        val cleanTitle = doc.getString("title")?.trim().orEmpty()
        val cleanSummary = doc.getString("summaryMemory")?.trim()?.takeIf { it.isNotEmpty() }.orEmpty()
        return ReconciliationHash.sha256Hex("$cleanTitle|$cleanSummary")
    }

    private fun localMessageDigest(msg: MessageEntity): String {
        val role = enumValues<MessageRole>().firstOrNull { it.name == msg.role }?.name ?: MessageRole.USER.name
        val attachmentName = msg.attachmentName.orEmpty()
        val attachmentFormat = msg.attachmentFormat?.let { fmt ->
            enumValues<DocumentFormat>().firstOrNull { it.name == fmt }?.name
        }.orEmpty()
        val attachmentContent = msg.attachmentContent.orEmpty()
        return ReconciliationHash.sha256Hex(
            "$role|${msg.content.length}:${ReconciliationHash.sha256Hex(msg.content)}|" +
                "$attachmentName|$attachmentFormat|" +
                "${attachmentContent.length}:${ReconciliationHash.sha256Hex(attachmentContent)}|${msg.isError}"
        )
    }

    private fun serverMessageDigest(doc: DocumentSnapshot): String {
        val role = doc.getString("role") ?: MessageRole.USER.name
        val content = doc.getString("content").orEmpty()
        val attachmentName = doc.getString("attachmentName").orEmpty()
        val attachmentFormat = doc.getString("attachmentFormat").orEmpty()
        val attachmentContent = doc.getString("attachmentContent").orEmpty()
        val failed = doc.getBoolean("failed") ?: false
        return ReconciliationHash.sha256Hex(
            "$role|${content.length}:${ReconciliationHash.sha256Hex(content)}|" +
                "$attachmentName|$attachmentFormat|" +
                "${attachmentContent.length}:${ReconciliationHash.sha256Hex(attachmentContent)}|$failed"
        )
    }

    private fun localFactDigest(fact: MemoryFactEntity): String {
        val cleanKey = fact.factKey.trim()
        val cleanValue = fact.factValue.trim()
        return ReconciliationHash.sha256Hex(
            "${ReconciliationHash.sha256Hex(cleanKey)}|${ReconciliationHash.sha256Hex(cleanValue)}"
        )
    }

    private fun serverFactDigest(doc: DocumentSnapshot): String {
        val cleanKey = doc.getString("factKey")?.trim().orEmpty()
        val cleanValue = doc.getString("factValue")?.trim().orEmpty()
        return ReconciliationHash.sha256Hex(
            "${ReconciliationHash.sha256Hex(cleanKey)}|${ReconciliationHash.sha256Hex(cleanValue)}"
        )
    }

    private fun estimateConversationBytes(conv: ConversationEntity): Int =
        256 + conv.title.toByteArray(Charsets.UTF_8).size +
            (conv.summaryMemory?.toByteArray(Charsets.UTF_8)?.size ?: 0)

    private fun estimateMessageBytes(msg: MessageEntity): Int =
        512 + msg.content.toByteArray(Charsets.UTF_8).size +
            (msg.attachmentName?.toByteArray(Charsets.UTF_8)?.size ?: 0) +
            (msg.attachmentContent?.toByteArray(Charsets.UTF_8)?.size ?: 0)

    private fun estimateFactBytes(fact: MemoryFactEntity): Int =
        256 + fact.factKey.toByteArray(Charsets.UTF_8).size +
            fact.factValue.toByteArray(Charsets.UTF_8).size

    private suspend fun collectServerDocumentDigests(
        baseQuery: Query,
        pageSize: Int,
        digestOf: (DocumentSnapshot) -> String
    ): Map<String, String> {
        val result = HashMap<String, String>()
        var cursor: DocumentSnapshot? = null
        while (true) {
            currentCoroutineContext().ensureActive()
            val docs = withTimeout(SERVER_OP_TIMEOUT_MS) {
                var query = baseQuery
                    .orderBy(FieldPath.documentId())
                    .limit(pageSize.toLong())
                if (cursor != null) {
                    query = query.startAfter(cursor)
                }
                query.get(Source.SERVER).await().documents
            }
            if (docs.isEmpty()) break
            for (doc in docs) {
                result[doc.id] = digestOf(doc)
            }
            if (docs.size < pageSize) break
            cursor = docs.lastOrNull() ?: break
        }
        return result
    }

    private fun verifySnapshotContentMatchesServer(
        snapshot: LocalMigrationSnapshot,
        idResolver: StableMigrationIdResolver,
        serverConvDigests: Map<String, String>,
        serverMsgDigestsByConvId: Map<String, Map<String, String>>,
        serverFactDigests: Map<String, String>
    ): Boolean {
        for (conv in snapshot.conversations) {
            val targetConvId = idResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, conv.id)
            if (serverConvDigests[targetConvId] != localConversationDigest(conv)) return false
            val localMessages = snapshot.messagesByConvId[conv.id].orEmpty()
            if (localMessages.isNotEmpty()) {
                val serverMsgDigests = serverMsgDigestsByConvId[targetConvId] ?: return false
                for (msg in localMessages) {
                    val targetMsgId = idResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, msg.id)
                    if (serverMsgDigests[targetMsgId] != localMessageDigest(msg)) return false
                }
            }
        }
        for (fact in snapshot.facts) {
            val targetFactId = idResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, fact.id)
            if (serverFactDigests[targetFactId] != localFactDigest(fact)) return false
        }
        return true
    }

    private fun resolverFor(uid: String): StableMigrationIdResolver =
        if (uid == userId) migrationIdResolver else StableMigrationIdResolver(uid, migrationIdMapStore)

    private suspend fun migrateLocalRoomRecords(
        uid: String,
        localDatabase: QelionDatabase,
        clearLocalOnComplete: Boolean = true
    ) {
        val idResolver = resolverFor(uid)
        val initialSnapshot = captureLocalMigrationSnapshot(localDatabase)
        if (!initialSnapshot.eligibility.eligible) {
            throw IllegalStateException(
                "Local records failed migration eligibility (${initialSnapshot.eligibility.reason}); preserving Room intact."
            )
        }
        val localConversations = initialSnapshot.conversations
        val localFacts = initialSnapshot.facts
        if (localConversations.isEmpty() && localFacts.isEmpty()) return

        // Durably allocate & fsync stable Firestore document IDs for any invalid local
        // conversation/fact IDs BEFORE issuing any Firestore batch write. Original Room keys
        // remain completely untouched.
        withContext(ioDispatcher) {
            idResolver.prepareMappings(
                conversationIds = localConversations.map { it.id },
                messageIds = emptyList(),
                factIds = localFacts.map { it.id }
            )
        }

        val verifiedServerConvDigests = HashMap<String, String>()
        val verifiedServerMsgDigests = HashMap<String, Map<String, String>>()
        val verifiedServerFactDigests = HashMap<String, String>()

        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = localConversations,
            facts = localFacts,
            batchSize = CloudMigrationSafety.MAX_BATCH_OPS,
            opTimeoutMs = SERVER_OP_TIMEOUT_MS,
            batchTimeoutMs = SERVER_BATCH_TIMEOUT_MS,
            targetConversationIdOf = { conv ->
                idResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, conv.id)
            },
            targetMessageIdOf = { msg ->
                idResolver.resolveOrAllocate(MigrationEntityKind.MESSAGE, msg.id)
            },
            targetFactIdOf = { fact ->
                idResolver.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, fact.id)
            },
            fetchExistingConversationIds = {
                val digests = collectServerDocumentDigests(
                    conversationsCol(uid),
                    pageSize = MESSAGE_PAGE_SIZE,
                    digestOf = ::serverConversationDigest
                )
                verifiedServerConvDigests.clear()
                verifiedServerConvDigests.putAll(digests)
                digests.keys
            },
            fetchExistingMessageIds = { targetConvId ->
                val digests = collectServerDocumentDigests(
                    messagesCol(uid, targetConvId),
                    pageSize = MESSAGE_PAGE_SIZE,
                    digestOf = ::serverMessageDigest
                )
                verifiedServerMsgDigests[targetConvId] = digests
                digests.keys
            },
            fetchExistingFactIds = {
                val digests = collectServerDocumentDigests(
                    memoryFactsCol(uid),
                    pageSize = FACT_PAGE_SIZE,
                    digestOf = ::serverFactDigest
                )
                verifiedServerFactDigests.clear()
                verifiedServerFactDigests.putAll(digests)
                digests.keys
            },
            loadLocalMessages = { conv ->
                val messages = initialSnapshot.messagesByConvId[conv.id].orEmpty()
                withContext(ioDispatcher) {
                    // Persist mapped IDs for this conversation's invalid message keys durably
                    // in one atomic fsync strictly BEFORE writeMessageBatch executes.
                    idResolver.prepareMappings(
                        conversationIds = emptyList(),
                        messageIds = messages.map { it.id },
                        factIds = emptyList()
                    )
                }
                messages
            },
            chunkConversations = { items ->
                CloudMigrationSafety.chunkByCountAndBytes(items) { (_, conv) ->
                    estimateConversationBytes(conv)
                }
            },
            chunkMessages = { items ->
                CloudMigrationSafety.chunkByCountAndBytes(items) { (_, msg) ->
                    estimateMessageBytes(msg)
                }
            },
            chunkFacts = { items ->
                CloudMigrationSafety.chunkByCountAndBytes(items) { (_, fact) ->
                    estimateFactBytes(fact)
                }
            },
            writeConversationBatch = { chunk ->
                val batch = db.batch()
                for ((targetConvId, conv) in chunk) {
                    val convMap = buildMap<String, Any?> {
                        put("userId", uid)
                        put("title", conv.title.trim().ifEmpty { "Conversație nouă" }.safeTruncate(200))
                        put(
                            "summaryMemory",
                            conv.summaryMemory?.trim()?.takeIf { it.isNotEmpty() }?.safeTruncate(20_000)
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
                    val cleanKey = normalizeMemoryFactKey(fact.factKey)
                    val cleanValue = fact.factValue.trim().safeTruncate(4000)
                    val validSource = fact.sourceConversationId?.let { raw ->
                        when {
                            raw.isEmpty() -> null
                            LocalMigrationCoordinator.isValidFirestoreId(raw) -> raw
                            else -> idResolver.lookupExisting(MigrationEntityKind.CONVERSATION, raw)
                                ?: raw.trim().takeIf { LocalMigrationCoordinator.isValidFirestoreId(it) }
                        }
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
                if (clearLocalOnComplete) {
                    currentCoroutineContext().ensureActive()
                    requireActiveUid()
                    val serverConvDigests = if (localConversations.isNotEmpty()) {
                        collectServerDocumentDigests(
                            conversationsCol(uid),
                            pageSize = MESSAGE_PAGE_SIZE,
                            digestOf = ::serverConversationDigest
                        )
                    } else {
                        emptyMap()
                    }
                    val serverMsgDigestsByConvId = HashMap<String, Map<String, String>>(localConversations.size)
                    for (conv in localConversations) {
                        val msgs = initialSnapshot.messagesByConvId[conv.id].orEmpty()
                        if (msgs.isNotEmpty()) {
                            val targetConvId = idResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, conv.id)
                            serverMsgDigestsByConvId[targetConvId] = collectServerDocumentDigests(
                                messagesCol(uid, targetConvId),
                                pageSize = MESSAGE_PAGE_SIZE,
                                digestOf = ::serverMessageDigest
                            )
                        }
                    }
                    val serverFactDigests = if (localFacts.isNotEmpty()) {
                        collectServerDocumentDigests(
                            memoryFactsCol(uid),
                            pageSize = FACT_PAGE_SIZE,
                            digestOf = ::serverFactDigest
                        )
                    } else {
                        emptyMap()
                    }
                    check(
                        verifySnapshotContentMatchesServer(
                            snapshot = initialSnapshot,
                            idResolver = idResolver,
                            serverConvDigests = serverConvDigests,
                            serverMsgDigestsByConvId = serverMsgDigestsByConvId,
                            serverFactDigests = serverFactDigests
                        )
                    ) {
                        "Server verification mismatch after migration; preserving Room intact."
                    }
                    val currentSnapshot = captureLocalMigrationSnapshot(localDatabase)
                    check(currentSnapshot.eligibility.eligible && currentSnapshot.fingerprint == initialSnapshot.fingerprint) {
                        "Local Room state mutated concurrently during migration; preserving Room intact."
                    }
                    withContext(ioDispatcher) {
                        localDatabase.clearAllTables()
                        runCatching { idResolver.clear() }
                    }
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
            val submitPrefsWrite: () -> Task<*> = if (!snap.exists()) {
                val user = auth.currentUser
                val createProfile = buildMap<String, Any> {
                    put("userId", uid)
                    user?.displayName?.safeTruncate(120)?.let { put("displayName", it) }
                    user?.email?.safeTruncate(254)?.let { put("email", it) }
                    user?.photoUrl?.toString()?.safeTruncate(1024)?.let { put("photoUrl", it) }
                    put("startupDestination", startupDestination.name)
                    put("developerIntroShown", developerIntroShown)
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }
                val action: () -> Task<*> = { docRef.set(createProfile) }
                action
            } else {
                val updateProfile = mapOf(
                    "startupDestination" to startupDestination.name,
                    "developerIntroShown" to developerIntroShown,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
                val action: () -> Task<*> = { docRef.update(updateProfile) }
                action
            }
            enqueueWriteTask(
                uid = uid,
                operationType = OperationType.UPDATE,
                path = path,
                scope = CloudReconciliationScope.SyncUserPreferences(
                    expectedStartupDestination = startupDestination.name,
                    expectedDeveloperIntroShown = developerIntroShown
                ),
                submitWrite = submitPrefsWrite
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
            executeBulkCloudDeletion(uid)
        }
    }

    private suspend fun executeBulkCloudDeletion(uid: String) {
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
            },
            orphanMessageIdOf = { it.reference.path },
            fetchOrphanMessagePage = { limit ->
                db.collectionGroup("messages")
                    .whereEqualTo("userId", uid)
                    .limit(limit.toLong())
                    .get(Source.SERVER)
                    .await()
                    .documents
            },
            deleteOrphanMessageBatch = { orphanPage ->
                val verified = PaginatedCloudDeleter.requireAllOwnedMessages(
                    uid = uid,
                    page = orphanPage,
                    pathOf = { it.reference.path },
                    ownerUidOf = { it.getString("userId") }
                )
                val batch = db.batch()
                verified.forEach { doc -> batch.delete(doc.reference) }
                batch.commit().await()
            }
        )
        if (isActiveSession(uid)) {
            _serverConfirmedConversationIds.value = emptySet()
        }
    }

    /**
     * Authoritatively verifies (and safely resumes idempotent deletes/migrations for) each pending
     * cancelled, timed-out, or restored operation directly against `Source.SERVER` (never local
     * cache, never inside `NonCancellable`).
     *
     * Single-flight via [reconciliationMutex]: if another caller enters while a pass is active,
     * [recheckPendingAfterPass] marks a bounded follow-up pass so newly added requirements are
     * never dropped. Non-reconstructible content writes remain `StillPending(requiresSourcePayload = true)`
     * without fabricating data from SHA-256 hashes.
     */
    override suspend fun reconcilePendingOperations(
        localDatabase: QelionDatabase?,
        appPreferences: AppPreferences?
    ): Result<ReconciliationBatchReport> {
        val expectedUid = userId
        if (!isActiveSession(expectedUid)) {
            return Result.success(ReconciliationBatchReport(staleSession = true))
        }
        if (!reconciliationMutex.tryLock()) {
            recheckPendingAfterPass.set(true)
            return Result.success(ReconciliationBatchReport())
        }
        return try {
            var totalReconciled = 0
            var lastStillPending = 0
            var lastFailed = 0
            var lastManualRetry = 0
            var staleSession = false
            var passes = 0

            while (passes < ReconciliationTriggerCoordinator.DEFAULT_MAX_CHAINED_PASSES) {
                currentCoroutineContext().ensureActive()
                if (!isActiveSession(expectedUid)) {
                    staleSession = true
                    break
                }
                recheckPendingAfterPass.set(false)
                // Propagate read/corruption errors so an unreadable journal is never mistaken for
                // a completed reconciliation with zero pending entries.
                withContext(ioDispatcher) {
                    journal.ensureRestoredForSession(expectedUid)
                }
                val versionBefore = syncTracker.pendingReconciliationVersion.value
                val requirements = syncTracker.pendingReconciliationRequirements
                if (requirements.isEmpty()) {
                    lastStillPending = 0
                    lastFailed = 0
                    lastManualRetry = 0
                    break
                }

                val passStillPendingIds = HashSet<Long>()
                var passFailed = 0
                val passManualRetryIds = HashSet<Long>()

                for (requirement in requirements) {
                    currentCoroutineContext().ensureActive()
                    if (!isActiveSession(expectedUid)) {
                        staleSession = true
                        break
                    }
                    val stillInTracker = syncTracker.pendingReconciliationRequirements.any {
                        it.id == requirement.id
                    }
                    if (!stillInTracker) continue

                    val outcome = CloudOperationReconciler.verifyAndApplyToTracker(
                        tracker = syncTracker,
                        requirement = requirement,
                        isSessionActive = { isActiveSession(expectedUid) },
                        onReconciled = {
                            withContext(ioDispatcher) {
                                runCatching { journal.syncAfterReconciled(expectedUid) }
                            }
                        },
                        verifier = { req ->
                            verifyScopeOnServer(expectedUid, req.scope, localDatabase, appPreferences)
                        }
                    )
                    when (outcome) {
                        ReconciliationOutcome.Reconciled -> totalReconciled += 1
                        is ReconciliationOutcome.StillPending -> {
                            passStillPendingIds.add(requirement.id)
                            if (outcome.requiresSourcePayload) {
                                passManualRetryIds.add(requirement.id)
                            }
                        }
                        is ReconciliationOutcome.Failed -> {
                            passFailed += 1
                            handleFirestoreError(outcome.error, OperationType.GET, "users/{uid}")
                        }
                        ReconciliationOutcome.StaleSession -> {
                            staleSession = true
                            break
                        }
                    }
                }

                val remainingIds = syncTracker.pendingReconciliationRequirements.mapTo(HashSet()) { it.id }
                lastStillPending = passStillPendingIds.count { it in remainingIds }
                lastFailed = passFailed
                lastManualRetry = passManualRetryIds.count { it in remainingIds }
                passes += 1

                if (staleSession) break
                val newRequirementArrived = syncTracker.pendingReconciliationVersion.value != versionBefore
                val externalRecheck = recheckPendingAfterPass.getAndSet(false)
                if (!newRequirementArrived && !externalRecheck) {
                    break
                }
            }

            Result.success(
                ReconciliationBatchReport(
                    reconciledCount = totalReconciled,
                    stillPendingCount = lastStillPending,
                    failedCount = lastFailed,
                    manualRetryRequiredCount = lastManualRetry,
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
        localDatabase: QelionDatabase?,
        appPreferences: AppPreferences?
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
                resumeDeletion = {
                    requireActiveUid()
                    executeSingleConversationDeletion(uid, scope.conversationId)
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
                resumeDeletion = {
                    requireActiveUid()
                    executeBulkCloudDeletion(uid)
                },
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) },
                hasAnyOrphanMessageOnServer = {
                    !db.collectionGroup("messages")
                        .whereEqualTo("userId", uid)
                        .limit(1)
                        .get(Source.SERVER)
                        .await()
                        .isEmpty
                }
            )
        }

        CloudReconciliationScope.LocalToCloudMigration -> {
            if (localDatabase == null) {
                ReconciliationOutcome.StillPending("local_database_unavailable")
            } else {
                val idResolver = resolverFor(uid)
                val initialSnapshot = try {
                    withContext(ioDispatcher) { idResolver.ensureLoaded() }
                    captureLocalMigrationSnapshot(localDatabase)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    return ReconciliationOutcome.Failed(error = e, isPermissionError = false)
                }
                val latestServerConvDigests = HashMap<String, String>()
                val latestServerMsgDigests = HashMap<String, Map<String, String>>()
                val latestServerFactDigests = HashMap<String, String>()
                CloudOperationReconciler.reconcileLocalToCloudMigration(
                    profileExistsOnServer = {
                        userDocRef(uid).get(Source.SERVER).await().exists()
                    },
                    loadLocalConversations = {
                        initialSnapshot.conversations
                    },
                    loadLocalMessages = { conv ->
                        initialSnapshot.messagesByConvId[conv.id].orEmpty()
                    },
                    loadLocalFacts = {
                        initialSnapshot.facts
                    },
                    conversationIdOf = { idResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
                    messageIdOf = { idResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
                    factIdOf = { idResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
                    fetchServerConversationIds = {
                        val digests = collectServerDocumentDigests(
                            conversationsCol(uid),
                            pageSize = MESSAGE_PAGE_SIZE,
                            digestOf = ::serverConversationDigest
                        )
                        latestServerConvDigests.clear()
                        latestServerConvDigests.putAll(digests)
                        digests.keys
                    },
                    fetchServerMessageIds = { convId ->
                        val digests = collectServerDocumentDigests(
                            messagesCol(uid, convId),
                            pageSize = MESSAGE_PAGE_SIZE,
                            digestOf = ::serverMessageDigest
                        )
                        latestServerMsgDigests[convId] = digests
                        digests.keys
                    },
                    fetchServerFactIds = {
                        val digests = collectServerDocumentDigests(
                            memoryFactsCol(uid),
                            pageSize = FACT_PAGE_SIZE,
                            digestOf = ::serverFactDigest
                        )
                        latestServerFactDigests.clear()
                        latestServerFactDigests.putAll(digests)
                        digests.keys
                    },
                    validateLocalIntegrity = {
                        initialSnapshot.eligibility.eligible
                    },
                    verifyServerContentMatches = {
                        verifySnapshotContentMatchesServer(
                            snapshot = initialSnapshot,
                            idResolver = idResolver,
                            serverConvDigests = latestServerConvDigests,
                            serverMsgDigestsByConvId = latestServerMsgDigests,
                            serverFactDigests = latestServerFactDigests
                        )
                    },
                    verifyNoLocalMutationsSinceSnapshot = {
                        val postSnapshot = captureLocalMigrationSnapshot(localDatabase)
                        postSnapshot.eligibility.eligible &&
                            postSnapshot.fingerprint == initialSnapshot.fingerprint
                    },
                    resumeMigration = {
                        val activeUid = requireActiveUid()
                        val docRef = userDocRef(activeUid)
                        val profileSnap = withTimeout(SERVER_OP_TIMEOUT_MS) {
                            docRef.get(Source.SERVER).await()
                        }
                        if (!profileSnap.exists() && appPreferences != null) {
                            val currentUser = auth.currentUser
                            if (currentUser != null && currentUser.uid == activeUid) {
                                val createProfile = buildMap<String, Any> {
                                    put("userId", activeUid)
                                    currentUser.displayName?.safeTruncate(120)?.let { put("displayName", it) }
                                    currentUser.email?.safeTruncate(254)?.let { put("email", it) }
                                    currentUser.photoUrl?.toString()?.safeTruncate(1024)?.let { put("photoUrl", it) }
                                    put("startupDestination", appPreferences.getStartupDestination().name)
                                    put("developerIntroShown", appPreferences.hasShownDeveloperIntroPrompt())
                                    put("createdAt", FieldValue.serverTimestamp())
                                    put("updatedAt", FieldValue.serverTimestamp())
                                }
                                withTimeout(SERVER_OP_TIMEOUT_MS) {
                                    docRef.set(createProfile).await()
                                }
                            }
                        }
                        // Upload ONLY missing records without clearing Room yet;
                        // reconcileLocalToCloudMigration re-verifies every mapped ID & digest on Source.SERVER first.
                        migrateLocalRoomRecords(
                            uid = activeUid,
                            localDatabase = localDatabase,
                            clearLocalOnComplete = false
                        )
                    },
                    canResumeUnmappedIds = migrationIdMapStore != null,
                    clearLocalStorage = {
                        currentCoroutineContext().ensureActive()
                        requireActiveUid()
                        withContext(ioDispatcher) {
                            localDatabase.clearAllTables()
                            runCatching { idResolver.clear() }
                        }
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
                requiresSourcePayload = true,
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
                requiresSourcePayload = true,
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
                requiresSourcePayload = true,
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
                requiresSourcePayload = true,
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
                requiresSourcePayload = false,
                resumeIdempotentAction = {
                    requireActiveUid()
                    messagesCol(uid, scope.conversationId)
                        .document(scope.messageId)
                        .delete()
                        .await()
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
                requiresSourcePayload = true,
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
                requiresSourcePayload = false,
                resumeIdempotentAction = {
                    requireActiveUid()
                    memoryFactsCol(uid)
                        .document(scope.factId)
                        .delete()
                        .await()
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
                requiresSourcePayload = true,
                timeoutMs = SERVER_OP_TIMEOUT_MS,
                isSessionActive = { isActiveSession(uid) }
            )
        }

        is CloudReconciliationScope.Unscoped -> {
            ReconciliationOutcome.StillPending(
                reason = "unscoped_requires_explicit_verification",
                requiresSourcePayload = true
            )
        }
    }

    private fun buildMessageMap(uid: String, message: ChatMessage): Map<String, Any> {
        return buildMap<String, Any?> {
            put("userId", uid)
            put("conversationId", message.conversationId)
            put("role", message.role.name)
            put("content", message.content.safeTruncate(250_000))
            put("attachmentName", message.attachmentName?.safeTruncate(300))
            put("attachmentFormat", message.attachmentFormat?.name)
            put("attachmentContent", message.attachmentContent?.safeTruncate(250_000))
            put("clientCreatedAt", message.createdAt.coerceAtLeast(0L))
            put("failed", message.isError)
            put("createdAt", FieldValue.serverTimestamp())
            put("updatedAt", FieldValue.serverTimestamp())
        }.filterValues { it != null } as Map<String, Any>
    }
}
