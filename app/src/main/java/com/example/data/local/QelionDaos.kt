package com.example.data.local

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import androidx.room.Transaction
import kotlinx.coroutines.flow.Flow

@Dao
interface ConversationDao {
    @Query("SELECT * FROM conversations ORDER BY updatedAt DESC, id ASC")
    fun observeConversations(): Flow<List<ConversationEntity>>

    @Query("SELECT * FROM conversations ORDER BY updatedAt DESC, id ASC")
    suspend fun getConversationsSnapshot(): List<ConversationEntity>

    @Query("SELECT * FROM conversations WHERE id = :conversationId LIMIT 1")
    suspend fun getConversationById(conversationId: String): ConversationEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertConversation(conversation: ConversationEntity)

    @Query("UPDATE conversations SET title = :newTitle, updatedAt = :updatedAt WHERE id = :conversationId")
    suspend fun renameConversation(conversationId: String, newTitle: String, updatedAt: Long)

    @Query("UPDATE conversations SET updatedAt = :updatedAt WHERE id = :conversationId")
    suspend fun touchConversation(conversationId: String, updatedAt: Long)

    @Query("UPDATE conversations SET summaryMemory = :summaryMemory WHERE id = :conversationId")
    suspend fun updateConversationMemory(conversationId: String, summaryMemory: String?)

    @Query("DELETE FROM conversations WHERE id = :conversationId")
    suspend fun deleteConversation(conversationId: String)

    @Query("SELECT * FROM messages WHERE conversationId = :conversationId ORDER BY createdAt ASC, id ASC")
    fun observeMessages(conversationId: String): Flow<List<MessageEntity>>

    @Query("SELECT * FROM messages WHERE conversationId = :conversationId ORDER BY createdAt ASC, id ASC")
    suspend fun getMessagesSnapshot(conversationId: String): List<MessageEntity>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertMessage(message: MessageEntity)

    @Transaction
    suspend fun saveMessageAndTouchConversation(message: MessageEntity) {
        upsertMessage(message)
        touchConversation(message.conversationId, message.createdAt)
    }

    @Query("DELETE FROM messages WHERE id = :messageId")
    suspend fun deleteMessage(messageId: String)

    @Query("DELETE FROM messages WHERE conversationId = :conversationId AND id = :messageId")
    suspend fun deleteMessageInConversation(conversationId: String, messageId: String)
}

@Dao
interface MemoryFactDao {
    @Query("SELECT * FROM memory_facts ORDER BY updatedAt DESC")
    fun observeMemoryFacts(): Flow<List<MemoryFactEntity>>

    @Query("SELECT * FROM memory_facts ORDER BY updatedAt DESC")
    suspend fun getMemoryFactsSnapshot(): List<MemoryFactEntity>

    @Query("SELECT * FROM memory_facts WHERE factKey = :factKey LIMIT 1")
    suspend fun getMemoryFactByKey(factKey: String): MemoryFactEntity?

    @Query("SELECT * FROM memory_facts WHERE LOWER(TRIM(factKey)) = LOWER(TRIM(:factKey)) ORDER BY updatedAt DESC LIMIT 1")
    suspend fun getMemoryFactByKeyIgnoreCase(factKey: String): MemoryFactEntity?

    @Query("DELETE FROM memory_facts WHERE LOWER(TRIM(factKey)) = LOWER(TRIM(:factKey)) AND id != :keepId")
    suspend fun deleteDuplicateMemoryFactsByKeyIgnoreCase(factKey: String, keepId: String)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertMemoryFact(fact: MemoryFactEntity)

    @Query("DELETE FROM memory_facts WHERE id = :factId")
    suspend fun deleteMemoryFact(factId: String)
}
