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
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import java.util.UUID

interface ConversationRepository {
    fun observeConversations(): Flow<List<Conversation>>
    fun observeMessages(conversationId: String): Flow<List<ChatMessage>>
    fun observeMemoryFacts(): Flow<List<MemoryFact>>
    suspend fun createConversation(title: String): Conversation
    suspend fun getConversation(conversationId: String): Conversation?
    suspend fun renameConversation(conversationId: String, newTitle: String)
    suspend fun deleteConversation(conversationId: String)
    suspend fun saveMessage(message: ChatMessage)
    suspend fun deleteMessage(messageId: String)
    suspend fun getMessagesSnapshot(conversationId: String): List<ChatMessage>
    suspend fun getMemoryFactsSnapshot(): List<MemoryFact>
    suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?)
    suspend fun deleteMemoryFact(factId: String)
    suspend fun updateConversationSummary(conversationId: String, summary: String?)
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

    override suspend fun createConversation(title: String): Conversation {
        val now = System.currentTimeMillis()
        val entity = ConversationEntity(
            id = UUID.randomUUID().toString(),
            title = title,
            createdAt = now,
            updatedAt = now
        )
        conversationDao.upsertConversation(entity)
        return entity.toDomain()
    }

    override suspend fun getConversation(conversationId: String): Conversation? =
        conversationDao.getConversationById(conversationId)?.toDomain()

    override suspend fun renameConversation(conversationId: String, newTitle: String) {
        val sanitized = newTitle.trim()
        if (sanitized.isNotEmpty()) {
            conversationDao.renameConversation(conversationId, sanitized, System.currentTimeMillis())
        }
    }

    override suspend fun deleteConversation(conversationId: String) {
        conversationDao.deleteConversation(conversationId)
    }

    override suspend fun saveMessage(message: ChatMessage) {
        conversationDao.upsertMessage(message.toEntity())
        conversationDao.touchConversation(message.conversationId, message.createdAt)
    }

    override suspend fun deleteMessage(messageId: String) {
        conversationDao.deleteMessage(messageId)
    }

    override suspend fun getMessagesSnapshot(conversationId: String): List<ChatMessage> =
        conversationDao.getMessagesSnapshot(conversationId).map { it.toDomain() }

    override suspend fun getMemoryFactsSnapshot(): List<MemoryFact> =
        memoryFactDao.getMemoryFactsSnapshot().map { it.toDomain() }

    override suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?) {
        val cleanKey = key.trim()
        val cleanValue = value.trim()
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return

        val existing = memoryFactDao.getMemoryFactByKey(cleanKey)
        val entity = MemoryFactEntity(
            id = existing?.id ?: UUID.randomUUID().toString(),
            factKey = cleanKey,
            factValue = cleanValue,
            sourceConversationId = sourceConversationId ?: existing?.sourceConversationId,
            updatedAt = System.currentTimeMillis()
        )
        memoryFactDao.upsertMemoryFact(entity)
    }

    override suspend fun deleteMemoryFact(factId: String) {
        memoryFactDao.deleteMemoryFact(factId)
    }

    override suspend fun updateConversationSummary(conversationId: String, summary: String?) {
        conversationDao.updateConversationMemory(conversationId, summary?.trim()?.takeIf { it.isNotEmpty() })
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
