package com.example.data.repository

import com.example.data.local.ConversationDao
import com.example.data.local.ConversationEntity
import com.example.data.local.MemoryFactDao
import com.example.data.local.MemoryFactEntity
import com.example.data.local.MessageEntity
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.DocumentFormat
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import java.util.UUID

/**
 * Contract for conversation, message, and long-term memory persistence.
 *
 * Every one-shot read and write returns [Result] so failures are never conflated
 * with empty results (`Result.success(null)` / `Result.success(emptyList())`) or
 * silently treated as successful writes.
 */
interface ConversationRepository {
    fun observeConversations(): Flow<List<Conversation>>
    fun observeMessages(conversationId: String): Flow<List<ChatMessage>>
    fun observeMemoryFacts(): Flow<List<MemoryFact>>
    suspend fun createConversation(title: String): Result<Conversation>
    suspend fun getConversation(conversationId: String): Result<Conversation?>
    suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit>
    suspend fun deleteConversation(conversationId: String): Result<Unit>
    suspend fun saveMessage(message: ChatMessage): Result<Unit>
    suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit>
    suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>>
    suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>>
    suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?): Result<Unit>
    suspend fun deleteMemoryFact(factId: String): Result<Unit>
    suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit>
}

internal suspend inline fun <T> runRepositoryCatching(block: () -> T): Result<T> {
    return try {
        Result.success(block())
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        Result.failure(e)
    }
}

class RoomConversationRepository(
    private val conversationDao: ConversationDao,
    private val memoryFactDao: MemoryFactDao
) : ConversationRepository {

    override fun observeConversations(): Flow<List<Conversation>> =
        conversationDao.observeConversations().map { list -> list.map { it.toDomain() } }

    override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> =
        conversationDao.observeMessages(conversationId).map { list -> list.map { it.toDomain() } }

    override fun observeMemoryFacts(): Flow<List<MemoryFact>> =
        memoryFactDao.observeMemoryFacts().map { list -> list.map { it.toDomain() } }

    override suspend fun createConversation(title: String): Result<Conversation> = runRepositoryCatching {
        val now = System.currentTimeMillis()
        val cleanTitle = title.trim().ifEmpty { "Conversație nouă" }
        val entity = ConversationEntity(
            id = UUID.randomUUID().toString(),
            title = cleanTitle,
            createdAt = now,
            updatedAt = now
        )
        conversationDao.upsertConversation(entity)
        entity.toDomain()
    }

    override suspend fun getConversation(conversationId: String): Result<Conversation?> = runRepositoryCatching {
        conversationDao.getConversationById(conversationId)?.toDomain()
    }

    override suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit> =
        runRepositoryCatching {
            val sanitized = newTitle.trim()
            if (sanitized.isNotEmpty()) {
                conversationDao.renameConversation(conversationId, sanitized, System.currentTimeMillis())
            }
        }

    override suspend fun deleteConversation(conversationId: String): Result<Unit> = runRepositoryCatching {
        conversationDao.deleteConversation(conversationId)
    }

    override suspend fun saveMessage(message: ChatMessage): Result<Unit> = runRepositoryCatching {
        conversationDao.saveMessageAndTouchConversation(message.toEntity())
    }

    override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> =
        runRepositoryCatching {
            conversationDao.deleteMessageInConversation(conversationId, messageId)
        }

    override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> =
        runRepositoryCatching {
            conversationDao.getMessagesSnapshot(conversationId).map { it.toDomain() }
        }

    override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> = runRepositoryCatching {
        memoryFactDao.getMemoryFactsSnapshot().map { it.toDomain() }
    }

    override suspend fun saveMemoryFact(
        key: String,
        value: String,
        sourceConversationId: String?
    ): Result<Unit> = runRepositoryCatching {
        val cleanKey = key.trim()
        val cleanValue = value.trim()
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return@runRepositoryCatching

        val existing = memoryFactDao.getMemoryFactByKeyIgnoreCase(cleanKey)
            ?: memoryFactDao.getMemoryFactsSnapshot()
                .firstOrNull { it.factKey.trim().equals(cleanKey, ignoreCase = true) }
        val entity = MemoryFactEntity(
            id = existing?.id ?: UUID.randomUUID().toString(),
            factKey = cleanKey,
            factValue = cleanValue,
            sourceConversationId = sourceConversationId ?: existing?.sourceConversationId,
            updatedAt = System.currentTimeMillis()
        )
        memoryFactDao.upsertMemoryFact(entity)
        memoryFactDao.deleteDuplicateMemoryFactsByKeyIgnoreCase(cleanKey, entity.id)
    }

    override suspend fun deleteMemoryFact(factId: String): Result<Unit> = runRepositoryCatching {
        memoryFactDao.deleteMemoryFact(factId)
    }

    override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> =
        runRepositoryCatching {
            conversationDao.updateConversationMemory(
                conversationId,
                summary?.trim()?.takeIf { it.isNotEmpty() }
            )
        }
}

private fun ConversationEntity.toDomain() = Conversation(
    id = id,
    title = title,
    createdAt = createdAt,
    updatedAt = updatedAt,
    summaryMemory = summaryMemory
)

private fun MessageEntity.toDomain() = ChatMessage(
    id = id,
    conversationId = conversationId,
    role = runCatching { MessageRole.valueOf(role) }.getOrDefault(MessageRole.USER),
    content = content,
    attachmentName = attachmentName,
    attachmentFormat = attachmentFormat?.let { fmt ->
        runCatching { DocumentFormat.valueOf(fmt) }.getOrNull()
    },
    attachmentContent = attachmentContent,
    createdAt = createdAt,
    isError = isError
)

private fun ChatMessage.toEntity() = MessageEntity(
    id = id,
    conversationId = conversationId,
    role = role.name,
    content = content,
    attachmentName = attachmentName,
    attachmentFormat = attachmentFormat?.name,
    attachmentContent = attachmentContent,
    createdAt = createdAt,
    isError = isError
)

private fun MemoryFactEntity.toDomain() = MemoryFact(
    id = id,
    key = factKey,
    value = factValue,
    sourceConversationId = sourceConversationId,
    updatedAt = updatedAt
)
