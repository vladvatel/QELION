package com.example.domain.model

enum class MessageRole {
    USER,
    ASSISTANT
}

enum class DocumentFormat(val label: String) {
    PDF("PDF"),
    TXT("TXT"),
    DOCX("DOCX"),
    MARKDOWN("MD")
}

data class AttachedDocument(
    val id: String,
    val fileName: String,
    val mimeType: String,
    val format: DocumentFormat,
    val extractedText: String,
    val charCount: Int,
    val wasTruncated: Boolean
)

data class ChatMessage(
    val id: String,
    val conversationId: String,
    val role: MessageRole,
    val content: String,
    val attachmentName: String? = null,
    val attachmentFormat: DocumentFormat? = null,
    val attachmentContent: String? = null,
    val createdAt: Long,
    val isError: Boolean = false
)

data class Conversation(
    val id: String,
    val title: String,
    val createdAt: Long,
    val updatedAt: Long,
    val summaryMemory: String? = null
)

/**
 * Future-ready entity representation for persistent long-term AI memory facts across conversations.
 */
data class MemoryFact(
    val id: String,
    val key: String,
    val value: String,
    val sourceConversationId: String?,
    val updatedAt: Long
)

/**
 * In-memory, session-only representation of a single web source returned by
 * Gemini Grounding with Google Search (`groundingChunks[].web`).
 * Never persisted to Room or Firestore.
 */
data class WebGroundingSource(
    val title: String,
    val uri: String
)

/**
 * In-memory, session-only Google Search grounding metadata attached to an assistant reply.
 * Never persisted to Room or Firestore; links are opened directly without click tracking.
 */
data class WebGroundingInfo(
    val sources: List<WebGroundingSource> = emptyList(),
    val searchEntryPointHtml: String? = null,
    val webSearchQueries: List<String> = emptyList()
) {
    val hasVisibleContent: Boolean
        get() = sources.isNotEmpty() || !searchEntryPointHtml.isNullOrBlank()

    val hasUsedWebSearch: Boolean
        get() = hasVisibleContent || webSearchQueries.isNotEmpty()
}
