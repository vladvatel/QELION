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
import com.google.firebase.Firebase
import com.google.firebase.Timestamp
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.auth.auth
import com.google.firebase.firestore.DocumentId
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.IgnoreExtraProperties
import com.google.firebase.firestore.Query
import com.google.firebase.firestore.ServerTimestamp
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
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

interface CloudSyncCapable {
    val syncStatus: StateFlow<CloudSyncStatus>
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
}

class FirestoreConversationRepository(
    private val db: FirebaseFirestore,
    private val userId: String,
    private val auth: FirebaseAuth = Firebase.auth
) : ConversationRepository, CloudSyncCapable {

    constructor(context: Context, userId: String) : this(
        db = FirebaseFirestore.getInstance(
            context.applicationContext.getString(R.string.firestore_database_id)
        ),
        userId = userId
    )

    private val _syncStatus = MutableStateFlow(CloudSyncStatus.SYNCING)
    override val syncStatus: StateFlow<CloudSyncStatus> = _syncStatus.asStateFlow()

    private fun requireActiveUid(): String {
        val current = auth.currentUser?.uid
        check(!current.isNullOrBlank()) { "Utilizatorul trebuie să fie conectat cu Google." }
        check(current == userId) { "Sesiunea Google s-a schimbat." }
        return current
    }

    private fun userDocRef(uid: String) = db.collection("users").document(uid)
    private fun conversationsCol(uid: String) = userDocRef(uid).collection("conversations")
    private fun messagesCol(uid: String, conversationId: String) =
        conversationsCol(uid).document(conversationId).collection("messages")
    private fun memoryFactsCol(uid: String) = userDocRef(uid).collection("memoryFacts")

    override fun observeConversations(): Flow<List<Conversation>> = flow {
        val uid = requireActiveUid()
        val path = "users/$uid/conversations"
        emitAll(
            conversationsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .snapshots()
                .map { snapshot ->
                    _syncStatus.value = CloudSyncStatus.SYNCED
                    snapshot.toObjects(
                        CloudConversationDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    ).map { it.toDomain() }
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    if (auth.currentUser?.uid == uid) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        _syncStatus.value = CloudSyncStatus.ERROR
                    }
                    throw error
                }
        )
    }

    override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> = flow {
        val uid = requireActiveUid()
        val path = "users/$uid/conversations/$conversationId/messages"
        emitAll(
            messagesCol(uid, conversationId)
                .orderBy("clientCreatedAt", Query.Direction.ASCENDING)
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudMessageDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    ).map { it.toDomain() }
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    if (auth.currentUser?.uid == uid) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        _syncStatus.value = CloudSyncStatus.ERROR
                    }
                    throw error
                }
        )
    }

    override fun observeMemoryFacts(): Flow<List<MemoryFact>> = flow {
        val uid = requireActiveUid()
        val path = "users/$uid/memoryFacts"
        emitAll(
            memoryFactsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudMemoryFactDto::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    ).map { it.toDomain() }
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    if (auth.currentUser?.uid == uid) {
                        handleFirestoreError(firestoreError ?: error, OperationType.LIST, path)
                        _syncStatus.value = CloudSyncStatus.ERROR
                    }
                    throw error
                }
        )
    }

    override suspend fun createConversation(title: String): Conversation {
        val convId = UUID.randomUUID().toString()
        val now = System.currentTimeMillis()
        val cleanTitle = title.trim().ifEmpty { "Conversație nouă" }.take(200)
        val path = "users/$userId/conversations/$convId"
        try {
            val uid = requireActiveUid()
            val payload = mapOf(
                "userId" to uid,
                "title" to cleanTitle,
                "clientCreatedAt" to now,
                "clientUpdatedAt" to now,
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            conversationsCol(uid).document(convId).set(payload).await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.CREATE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
        return Conversation(
            id = convId,
            title = cleanTitle,
            createdAt = now,
            updatedAt = now
        )
    }

    override suspend fun getConversation(conversationId: String): Conversation? {
        val path = "users/$userId/conversations/$conversationId"
        return try {
            val uid = requireActiveUid()
            conversationsCol(uid).document(conversationId)
                .get()
                .await()
                .toObject(
                    CloudConversationDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                ?.toDomain()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, path)
            null
        }
    }

    override suspend fun renameConversation(conversationId: String, newTitle: String) {
        val sanitized = newTitle.trim().take(200)
        if (sanitized.isEmpty()) return
        val path = "users/$userId/conversations/$conversationId"
        try {
            val uid = requireActiveUid()
            conversationsCol(uid).document(conversationId).update(
                mapOf(
                    "title" to sanitized,
                    "clientUpdatedAt" to System.currentTimeMillis(),
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            ).await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun deleteConversation(conversationId: String) {
        val path = "users/$userId/conversations/$conversationId"
        try {
            val uid = requireActiveUid()
            val msgsSnap = messagesCol(uid, conversationId).get().await()
            val chunks = msgsSnap.documents.chunked(400)
            for (chunk in chunks) {
                val batch = db.batch()
                chunk.forEach { doc -> batch.delete(doc.reference) }
                batch.commit().await()
            }
            conversationsCol(uid).document(conversationId).delete().await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun saveMessage(message: ChatMessage) {
        val path = "users/$userId/conversations/${message.conversationId}/messages/${message.id}"
        try {
            val uid = requireActiveUid()
            val msgPayload = buildMessageMap(uid, message)
            messagesCol(uid, message.conversationId)
                .document(message.id)
                .set(msgPayload)
                .await()

            conversationsCol(uid)
                .document(message.conversationId)
                .update(
                    mapOf(
                        "clientUpdatedAt" to message.createdAt.coerceAtLeast(0L),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
                .await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun deleteMessage(messageId: String) {
        // Requires conversationId; query via active conversations only if needed,
        // or locate across user's conversations safely.
        try {
            val uid = requireActiveUid()
            val convDocs = conversationsCol(uid).get().await().documents
            for (convDoc in convDocs) {
                val msgRef = convDoc.reference.collection("messages").document(messageId)
                val snap = msgRef.get().await()
                if (snap.exists()) {
                    msgRef.delete().await()
                    break
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, "users/$userId/conversations/*/messages/$messageId")
        }
    }

    override suspend fun getMessagesSnapshot(conversationId: String): List<ChatMessage> {
        val path = "users/$userId/conversations/$conversationId/messages"
        return try {
            val uid = requireActiveUid()
            messagesCol(uid, conversationId)
                .orderBy("clientCreatedAt", Query.Direction.ASCENDING)
                .get()
                .await()
                .toObjects(
                    CloudMessageDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                .map { it.toDomain() }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            emptyList()
        }
    }

    override suspend fun getMemoryFactsSnapshot(): List<MemoryFact> {
        val path = "users/$userId/memoryFacts"
        return try {
            val uid = requireActiveUid()
            memoryFactsCol(uid)
                .orderBy("clientUpdatedAt", Query.Direction.DESCENDING)
                .get()
                .await()
                .toObjects(
                    CloudMemoryFactDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                .map { it.toDomain() }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            emptyList()
        }
    }

    override suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?) {
        val cleanKey = key.trim().take(200)
        val cleanValue = value.trim().take(4000)
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return

        var path = "users/$userId/memoryFacts"
        try {
            val uid = requireActiveUid()
            val existingQuery = memoryFactsCol(uid)
                .whereEqualTo("factKey", cleanKey)
                .limit(1)
                .get()
                .await()

            val existingDoc = existingQuery.documents.firstOrNull()
            val now = System.currentTimeMillis()
            if (existingDoc != null) {
                path = existingDoc.reference.path
                val updateMap = mutableMapOf<String, Any>(
                    "factKey" to cleanKey,
                    "factValue" to cleanValue,
                    "clientUpdatedAt" to now,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
                val validSource = sourceConversationId?.takeIf { it.isNotBlank() }
                if (validSource != null) {
                    updateMap["sourceConversationId"] = validSource
                }
                existingDoc.reference.update(updateMap).await()
            } else {
                val factId = UUID.randomUUID().toString()
                val docRef = memoryFactsCol(uid).document(factId)
                path = docRef.path
                val createMap = buildMap<String, Any?> {
                    put("userId", uid)
                    put("factKey", cleanKey)
                    put("factValue", cleanValue)
                    put("sourceConversationId", sourceConversationId?.takeIf { it.isNotBlank() })
                    put("clientUpdatedAt", now)
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                docRef.set(createMap).await()
            }
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun deleteMemoryFact(factId: String) {
        val path = "users/$userId/memoryFacts/$factId"
        try {
            val uid = requireActiveUid()
            memoryFactsCol(uid).document(factId).delete().await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun updateConversationSummary(conversationId: String, summary: String?) {
        val path = "users/$userId/conversations/$conversationId"
        try {
            val uid = requireActiveUid()
            val cleanSummary = summary?.trim()?.takeIf { it.isNotEmpty() }?.take(20_000)
            val updateMap = mapOf<String, Any>(
                "summaryMemory" to (cleanSummary ?: FieldValue.delete()),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            conversationsCol(uid).document(conversationId).update(updateMap).await()
            _syncStatus.value = CloudSyncStatus.SYNCED
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
        }
    }

    override suspend fun initializeAndMigrateFromLocal(
        user: FirebaseUser,
        appPreferences: AppPreferences,
        localDatabase: QelionDatabase
    ): Result<Unit> {
        val path = "users/$userId"
        _syncStatus.value = CloudSyncStatus.SYNCING
        return try {
            val uid = requireActiveUid()
            val docRef = userDocRef(uid)
            val profileSnap = docRef.get().await()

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
                docRef.set(createProfile).await()
            } else {
                val remoteProfile = profileSnap.toObject(
                    CloudUserProfileDto::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                if (remoteProfile != null) {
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
                docRef.update(updateProfile).await()
            }

            // Migrate any local guest Room conversations, messages, and facts to this cloud account
            migrateLocalRoomRecords(uid, localDatabase)

            _syncStatus.value = CloudSyncStatus.SYNCED
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, path)
            _syncStatus.value = CloudSyncStatus.ERROR
            Result.failure(e)
        }
    }

    private suspend fun migrateLocalRoomRecords(uid: String, localDatabase: QelionDatabase) {
        val convDao = localDatabase.conversationDao()
        val factDao = localDatabase.memoryFactDao()

        val localConversations = withContext(Dispatchers.IO) {
            convDao.getConversationsSnapshot()
        }
        val localFacts = withContext(Dispatchers.IO) {
            factDao.getMemoryFactsSnapshot()
        }

        if (localConversations.isEmpty() && localFacts.isEmpty()) return

        for (conv in localConversations) {
            val convRef = conversationsCol(uid).document(conv.id)
            if (!convRef.get().await().exists()) {
                val convMap = buildMap<String, Any?> {
                    put("userId", uid)
                    put("title", conv.title.trim().ifEmpty { "Conversație nouă" }.take(200))
                    put("summaryMemory", conv.summaryMemory?.trim()?.takeIf { it.isNotEmpty() }?.take(20_000))
                    put("clientCreatedAt", conv.createdAt.coerceAtLeast(0L))
                    put("clientUpdatedAt", conv.updatedAt.coerceAtLeast(0L))
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                convRef.set(convMap).await()
            }

            val localMessages = withContext(Dispatchers.IO) {
                convDao.getMessagesSnapshot(conv.id)
            }
            for (chunk in localMessages.chunked(250)) {
                val batch = db.batch()
                var hasWrites = false
                for (msg in chunk) {
                    val msgRef = messagesCol(uid, conv.id).document(msg.id)
                    if (!msgRef.get().await().exists()) {
                        val domainMsg = ChatMessage(
                            id = msg.id,
                            conversationId = msg.conversationId,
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
                        batch.set(msgRef, buildMessageMap(uid, domainMsg))
                        hasWrites = true
                    }
                }
                if (hasWrites) {
                    batch.commit().await()
                }
            }
        }

        for (fact in localFacts) {
            val factRef = memoryFactsCol(uid).document(fact.id)
            if (!factRef.get().await().exists()) {
                val factMap = buildMap<String, Any?> {
                    put("userId", uid)
                    put("factKey", fact.factKey.trim().take(200))
                    put("factValue", fact.factValue.trim().take(4000))
                    put("sourceConversationId", fact.sourceConversationId?.takeIf { it.isNotBlank() })
                    put("clientUpdatedAt", fact.updatedAt.coerceAtLeast(0L))
                    put("createdAt", FieldValue.serverTimestamp())
                    put("updatedAt", FieldValue.serverTimestamp())
                }.filterValues { it != null } as Map<String, Any>
                factRef.set(factMap).await()
            }
        }

        // Clear local guest tables once migrated so switching accounts cannot leak prior user's guest data
        withContext(Dispatchers.IO) {
            localDatabase.clearAllTables()
        }
    }

    override suspend fun syncPreferencesToCloud(
        startupDestination: StartupDestination,
        developerIntroShown: Boolean
    ): Result<Unit> {
        val path = "users/$userId"
        return try {
            val uid = requireActiveUid()
            val docRef = userDocRef(uid)
            val snap = docRef.get().await()
            if (!snap.exists()) {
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
                docRef.set(createProfile).await()
            } else {
                docRef.update(
                    mapOf(
                        "startupDestination" to startupDestination.name,
                        "developerIntroShown" to developerIntroShown,
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            }
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, path)
            Result.failure(e)
        }
    }

    override suspend fun deleteAllCloudData(): Result<Unit> {
        val path = "users/$userId"
        return try {
            val uid = requireActiveUid()
            val convDocs = conversationsCol(uid).get().await().documents
            for (convDoc in convDocs) {
                val msgDocs = convDoc.reference.collection("messages").get().await().documents
                for (chunk in msgDocs.chunked(400)) {
                    val batch = db.batch()
                    chunk.forEach { batch.delete(it.reference) }
                    batch.commit().await()
                }
                convDoc.reference.delete().await()
            }

            val factDocs = memoryFactsCol(uid).get().await().documents
            for (chunk in factDocs.chunked(400)) {
                val batch = db.batch()
                chunk.forEach { batch.delete(it.reference) }
                batch.commit().await()
            }

            userDocRef(uid).delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, path)
            Result.failure(e)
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
