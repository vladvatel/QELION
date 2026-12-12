package com.example.ui.chat

import com.example.data.local.StartupDestination
import com.example.domain.model.AttachedDocument
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.domain.model.ReasoningLevel
import com.example.domain.model.WebGroundingInfo
import com.example.ui.components.CloudSyncStatus

data class ChatUiState(
    val conversations: List<Conversation> = emptyList(),
    val activeConversationId: String? = null,
    val activeConversationTitle: String? = null,
    val activeConversationSummary: String? = null,
    val messages: List<ChatMessage> = emptyList(),
    val memoryFacts: List<MemoryFact> = emptyList(),
    val memoryFactsCount: Int = 0,
    val isSummarizingMemory: Boolean = false,
    val startupDestination: StartupDestination = StartupDestination.NEW_CHAT,
    val showStartupChoicePrompt: Boolean = false,
    val syncStatus: CloudSyncStatus = CloudSyncStatus.LOCAL_ONLY,
    val syncError: String? = null,
    val isDeletingCloudData: Boolean = false,
    val inputText: String = "",
    val attachedDocument: AttachedDocument? = null,
    val isProcessingDocument: Boolean = false,
    val documentError: String? = null,
    val isSending: Boolean = false,
    val isGenerating: Boolean = false,
    val streamingText: String = "",
    val streamingGrounding: WebGroundingInfo? = null,
    val sessionGroundingByMessageId: Map<String, WebGroundingInfo> = emptyMap(),
    val thinkingStages: List<String> = emptyList(),
    val generationError: String? = null,
    val showNotificationPromptBar: Boolean = false,
    val searchQuery: String = "",
    val selectedReasoningLevel: ReasoningLevel = ReasoningLevel.DEFAULT,
    val isSignedIn: Boolean = false,
    val isMediumBackendConfigured: Boolean = true
)
