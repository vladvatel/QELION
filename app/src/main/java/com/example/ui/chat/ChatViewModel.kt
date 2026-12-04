package com.example.ui.chat

import android.app.Application
import android.net.Uri
import android.util.Log
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.viewModelScope
import com.example.R
import com.example.core.logging.LogRedactor
import com.example.core.notifications.QelionNotificationHelper
import com.example.data.ai.AiProvider
import com.example.data.ai.AiProviderException
import com.example.data.ai.AiStreamEvent
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.ThinkingStagePlanner
import com.example.data.document.AndroidDocumentExtractor
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractor
import com.example.data.local.AppPreferences
import com.example.data.local.QelionDatabase
import com.example.data.local.SharedPrefsAppPreferences
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextManager
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.repository.CloudSyncCapable
import com.example.data.repository.ConversationRepository
import com.example.data.repository.FirestoreConversationRepository
import com.example.data.repository.RoomConversationRepository
import com.example.domain.model.ChatMessage
import com.example.domain.model.MessageRole
import com.example.ui.components.CloudSyncStatus
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

@OptIn(ExperimentalCoroutinesApi::class)
class ChatViewModel(
    private val application: Application,
    private val repository: ConversationRepository,
    private val aiProvider: AiProvider,
    private val documentExtractor: DocumentExtractor,
    private val contextManager: ContextManager,
    private val appPreferences: AppPreferences,
    private val currentFirebaseUser: FirebaseUser? = null,
    private val localDatabase: QelionDatabase? = null,
    private val stringResolver: (Int) -> String = { resId -> application.getString(resId) },
    private val hasNotificationPermissionProvider: () -> Boolean = {
        QelionNotificationHelper.hasNotificationPermission(application)
    },
    private val replyNotifier: () -> Unit = {
        QelionNotificationHelper.showReplyNotificationIfNeeded(application)
    },
    private val errorLogger: (String) -> Unit = { message ->
        runCatching { Log.e(TAG, message) }
    }
) : ViewModel() {

    companion object {
        private const val TAG = "ChatViewModel"
        private const val AUTO_SUMMARIZE_MIN_MESSAGES = 8
        private const val AUTO_SUMMARIZE_CHAR_THRESHOLD = 14_000
    }

    private val syncCapable: CloudSyncCapable? = repository as? CloudSyncCapable
    private var isSigningOut = false
    private val submissionLock = AtomicBoolean(false)

    private val _uiState = MutableStateFlow(
        ChatUiState(
            startupDestination = appPreferences.getStartupDestination(),
            showStartupChoicePrompt = !appPreferences.hasCompletedStartupChoice(),
            syncStatus = syncCapable?.syncStatus?.value ?: CloudSyncStatus.LOCAL_ONLY
        )
    )
    val uiState: StateFlow<ChatUiState> = _uiState.asStateFlow()

    private val activeConversationIdFlow = MutableStateFlow<String?>(null)
    private var generationJob: Job? = null
    private var summarizationJob: Job? = null
    private var initializedDefaultConversation = false

    init {
        val cloudInitJob: Job? = if (syncCapable != null && currentFirebaseUser != null && localDatabase != null) {
            viewModelScope.launch {
                syncCapable.syncStatus.collect { status ->
                    _uiState.update { it.copy(syncStatus = status) }
                }
            }
            viewModelScope.launch {
                val result = syncCapable.initializeAndMigrateFromLocal(
                    user = currentFirebaseUser,
                    appPreferences = appPreferences,
                    localDatabase = localDatabase
                )
                if (result.isSuccess) {
                    _uiState.update {
                        it.copy(
                            startupDestination = appPreferences.getStartupDestination(),
                            showStartupChoicePrompt = !appPreferences.hasCompletedStartupChoice(),
                            syncError = null
                        )
                    }
                } else {
                    result.exceptionOrNull()?.let { err ->
                        errorLogger("Cloud initialization/migration failed (${LogRedactor.summarizeThrowable(err)})")
                    }
                    _uiState.update {
                        it.copy(syncError = stringResolver(R.string.sync_error_generic))
                    }
                }
            }
        } else {
            null
        }

        viewModelScope.launch {
            cloudInitJob?.join()
            repository.observeConversations()
                .catch { error -> handleRepositoryFlowError(error) }
                .collect { conversations ->
                    if (!initializedDefaultConversation) {
                        initializedDefaultConversation = true
                        val shouldResumeLast =
                            appPreferences.getStartupDestination() == StartupDestination.LAST_CONVERSATION &&
                                conversations.isNotEmpty() &&
                                activeConversationIdFlow.value == null

                        if (shouldResumeLast) {
                            val latest = conversations.first()
                            activeConversationIdFlow.value = latest.id
                            _uiState.update {
                                it.copy(
                                    conversations = conversations,
                                    activeConversationId = latest.id,
                                    activeConversationTitle = latest.title,
                                    activeConversationSummary = latest.summaryMemory
                                )
                            }
                        } else {
                            _uiState.update {
                                it.copy(conversations = conversations)
                            }
                        }
                    } else {
                        val currentId = activeConversationIdFlow.value
                        val currentConv = conversations.firstOrNull { it.id == currentId }
                        _uiState.update {
                            it.copy(
                                conversations = conversations,
                                activeConversationTitle = currentConv?.title ?: it.activeConversationTitle,
                                activeConversationSummary = currentConv?.summaryMemory
                            )
                        }
                    }
                }
        }

        viewModelScope.launch {
            activeConversationIdFlow
                .flatMapLatest { convId ->
                    if (convId == null) {
                        flowOf(emptyList())
                    } else {
                        repository.observeMessages(convId)
                            .catch { error ->
                                handleRepositoryFlowError(error)
                            }
                    }
                }
                .collect { messages ->
                    _uiState.update { it.copy(messages = messages) }
                }
        }

        viewModelScope.launch {
            cloudInitJob?.join()
            repository.observeMemoryFacts()
                .catch { error -> handleRepositoryFlowError(error) }
                .collect { facts ->
                    _uiState.update {
                        it.copy(
                            memoryFacts = facts,
                            memoryFactsCount = facts.size
                        )
                    }
                }
        }
    }

    private fun handleRepositoryFlowError(error: Throwable) {
        val firestoreError = generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFirestoreException>()
            .firstOrNull()
        if (firestoreError == null && error is CancellationException) {
            throw error
        }
        if (isSigningOut) return
        errorLogger("Repository stream error (${LogRedactor.summarizeThrowable(firestoreError ?: error)})")
        _uiState.update {
            it.copy(
                syncStatus = if (syncCapable != null) CloudSyncStatus.ERROR else it.syncStatus,
                syncError = stringResolver(R.string.sync_error_generic)
            )
        }
    }

    private fun reportStorageFailure(messageResId: Int, error: Throwable?) {
        if (error != null) {
            errorLogger("Storage operation failed (${LogRedactor.summarizeThrowable(error)})")
        }
        _uiState.update {
            it.copy(
                syncStatus = if (syncCapable != null) CloudSyncStatus.ERROR else it.syncStatus,
                syncError = stringResolver(messageResId)
            )
        }
    }

    private fun releaseSubmissionLock() {
        submissionLock.set(false)
        _uiState.update { state ->
            if (state.isSending) state.copy(isSending = false) else state
        }
    }

    fun dismissSyncError() {
        _uiState.update { it.copy(syncError = null) }
    }

    fun prepareForSignOut() {
        isSigningOut = true
        cancelActiveGeneration()
        summarizationJob?.cancel()
        summarizationJob = null
        _uiState.update {
            it.copy(
                isSending = false,
                isGenerating = false,
                streamingText = "",
                thinkingStages = emptyList(),
                isSummarizingMemory = false
            )
        }
    }

    fun deleteAllCloudData(onComplete: () -> Unit) {
        val cloud = syncCapable ?: run {
            onComplete()
            return
        }
        if (_uiState.value.isDeletingCloudData) return
        cancelActiveGeneration()
        summarizationJob?.cancel()
        viewModelScope.launch {
            _uiState.update { it.copy(isDeletingCloudData = true, syncError = null) }
            val result = cloud.deleteAllCloudData()
            if (result.isSuccess) {
                activeConversationIdFlow.value = null
                _uiState.update {
                    it.copy(
                        isDeletingCloudData = false,
                        activeConversationId = null,
                        activeConversationTitle = null,
                        activeConversationSummary = null,
                        messages = emptyList(),
                        conversations = emptyList(),
                        memoryFacts = emptyList(),
                        memoryFactsCount = 0,
                        streamingText = "",
                        isSending = false,
                        isGenerating = false
                    )
                }
                onComplete()
            } else {
                result.exceptionOrNull()?.let { err ->
                    errorLogger("Delete all cloud data failed (${LogRedactor.summarizeThrowable(err)})")
                }
                _uiState.update {
                    it.copy(
                        isDeletingCloudData = false,
                        syncStatus = CloudSyncStatus.ERROR,
                        syncError = stringResolver(R.string.sync_error_generic)
                    )
                }
            }
        }
    }

    fun confirmInitialStartupChoice(destination: StartupDestination) {
        appPreferences.setStartupDestination(destination)
        appPreferences.markStartupChoiceCompleted()
        syncCapable?.let { cloud ->
            viewModelScope.launch {
                val res = cloud.syncPreferencesToCloud(
                    startupDestination = destination,
                    developerIntroShown = appPreferences.hasShownDeveloperIntroPrompt()
                )
                if (res.isFailure) {
                    reportStorageFailure(R.string.sync_error_generic, res.exceptionOrNull())
                }
            }
        }
        val shouldOpenLast = destination == StartupDestination.LAST_CONVERSATION &&
            activeConversationIdFlow.value == null &&
            _uiState.value.conversations.isNotEmpty()

        if (shouldOpenLast) {
            val latest = _uiState.value.conversations.first()
            activeConversationIdFlow.value = latest.id
            _uiState.update {
                it.copy(
                    startupDestination = destination,
                    showStartupChoicePrompt = false,
                    activeConversationId = latest.id,
                    activeConversationTitle = latest.title,
                    activeConversationSummary = latest.summaryMemory
                )
            }
        } else {
            _uiState.update {
                it.copy(
                    startupDestination = destination,
                    showStartupChoicePrompt = false
                )
            }
        }
    }

    fun setStartupDestination(destination: StartupDestination) {
        appPreferences.setStartupDestination(destination)
        appPreferences.markStartupChoiceCompleted()
        syncCapable?.let { cloud ->
            viewModelScope.launch {
                val res = cloud.syncPreferencesToCloud(
                    startupDestination = destination,
                    developerIntroShown = appPreferences.hasShownDeveloperIntroPrompt()
                )
                if (res.isFailure) {
                    reportStorageFailure(R.string.sync_error_generic, res.exceptionOrNull())
                }
            }
        }
        _uiState.update { it.copy(startupDestination = destination) }
    }

    fun startNewConversation() {
        cancelActiveGeneration()
        activeConversationIdFlow.value = null
        _uiState.update {
            it.copy(
                activeConversationId = null,
                activeConversationTitle = null,
                activeConversationSummary = null,
                messages = emptyList(),
                generationError = null,
                streamingText = "",
                thinkingStages = emptyList(),
                isSending = false,
                isGenerating = false
            )
        }
    }

    fun selectConversation(conversationId: String) {
        if (conversationId == activeConversationIdFlow.value) return
        cancelActiveGeneration()
        val selected = _uiState.value.conversations.firstOrNull { it.id == conversationId }
        activeConversationIdFlow.value = conversationId
        _uiState.update {
            it.copy(
                activeConversationId = conversationId,
                activeConversationTitle = selected?.title,
                activeConversationSummary = selected?.summaryMemory,
                generationError = null,
                streamingText = "",
                thinkingStages = emptyList(),
                isSending = false,
                isGenerating = false
            )
        }
    }

    fun renameConversation(conversationId: String, newTitle: String) {
        viewModelScope.launch {
            val result = repository.renameConversation(conversationId, newTitle)
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_rename, result.exceptionOrNull())
            }
        }
    }

    fun deleteConversation(conversationId: String) {
        viewModelScope.launch {
            val wasActive = activeConversationIdFlow.value == conversationId
            if (wasActive) {
                cancelActiveGeneration()
            }
            val result = repository.deleteConversation(conversationId)
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_delete_conversation, result.exceptionOrNull())
                return@launch
            }
            if (wasActive) {
                activeConversationIdFlow.value = null
                _uiState.update {
                    it.copy(
                        activeConversationId = null,
                        activeConversationTitle = null,
                        activeConversationSummary = null,
                        messages = emptyList(),
                        generationError = null,
                        streamingText = "",
                        thinkingStages = emptyList(),
                        isSending = false,
                        isGenerating = false
                    )
                }
            }
        }
    }

    fun addMemoryFact(key: String, value: String) {
        val cleanKey = key.trim()
        val cleanValue = value.trim()
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return
        viewModelScope.launch {
            val result = repository.saveMemoryFact(
                key = cleanKey,
                value = cleanValue,
                sourceConversationId = activeConversationIdFlow.value
            )
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_memory_save, result.exceptionOrNull())
            }
        }
    }

    fun deleteMemoryFact(factId: String) {
        viewModelScope.launch {
            val result = repository.deleteMemoryFact(factId)
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_memory_delete, result.exceptionOrNull())
            }
        }
    }

    fun summarizeActiveConversation() {
        val conversationId = activeConversationIdFlow.value ?: return
        if (_uiState.value.isSummarizingMemory) return
        summarizationJob?.cancel()
        summarizationJob = viewModelScope.launch {
            runSummarization(conversationId, force = true)
        }
    }

    fun clearActiveConversationSummary() {
        val conversationId = activeConversationIdFlow.value ?: return
        viewModelScope.launch {
            val result = repository.updateConversationSummary(conversationId, null)
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_summary_update, result.exceptionOrNull())
                return@launch
            }
            _uiState.update {
                if (it.activeConversationId == conversationId) {
                    it.copy(activeConversationSummary = null)
                } else {
                    it
                }
            }
        }
    }

    fun updateInputText(text: String) {
        _uiState.update { it.copy(inputText = text) }
    }

    fun updateSearchQuery(query: String) {
        _uiState.update { it.copy(searchQuery = query) }
    }

    fun attachDocument(uri: Uri) {
        if (_uiState.value.isSending || _uiState.value.isGenerating) return
        viewModelScope.launch {
            _uiState.update { it.copy(isProcessingDocument = true, documentError = null) }
            when (val result = documentExtractor.extract(uri)) {
                is DocumentExtractionResult.Success -> {
                    _uiState.update {
                        it.copy(
                            attachedDocument = result.document,
                            isProcessingDocument = false,
                            documentError = null
                        )
                    }
                }
                is DocumentExtractionResult.Error -> {
                    _uiState.update {
                        it.copy(
                            isProcessingDocument = false,
                            documentError = result.message
                        )
                    }
                }
            }
        }
    }

    fun removeAttachedDocument() {
        if (_uiState.value.isSending || _uiState.value.isGenerating) return
        _uiState.update { it.copy(attachedDocument = null, documentError = null) }
    }

    fun dismissDocumentError() {
        _uiState.update { it.copy(documentError = null) }
    }

    fun dismissGenerationError() {
        _uiState.update { it.copy(generationError = null) }
    }

    fun dismissNotificationPrompt() {
        _uiState.update { it.copy(showNotificationPromptBar = false) }
    }

    fun hasAskedNotificationPermission(): Boolean =
        appPreferences.hasAskedNotificationPermission()

    fun markNotificationPermissionAsked() {
        appPreferences.markNotificationPermissionAsked()
    }

    fun sendMessage(overridePrompt: String? = null) {
        val snapshotState = _uiState.value
        if (snapshotState.isGenerating || snapshotState.isSending || snapshotState.isProcessingDocument) {
            return
        }

        val rawText = (overridePrompt ?: snapshotState.inputText).trim()
        val pendingDoc = snapshotState.attachedDocument
        if (rawText.isEmpty() && pendingDoc == null) return

        // Synchronous atomic lock prevents rapid double-taps before the first suspension point.
        if (!submissionLock.compareAndSet(false, true)) return

        val effectiveUserText = rawText.ifEmpty {
            "Analizează documentul atașat și oferă un rezumat clar al punctelor principale."
        }

        _uiState.update {
            it.copy(
                isSending = true,
                syncError = null,
                generationError = null
            )
        }

        generationJob = viewModelScope.launch {
            try {
                val existingConvId = activeConversationIdFlow.value
                var createdNewConversation = false
                val conversation = if (existingConvId == null) {
                    val derivedTitle = contextManager.deriveConversationTitle(effectiveUserText, pendingDoc)
                    val createdResult = repository.createConversation(derivedTitle)
                    if (createdResult.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_create_conversation,
                            createdResult.exceptionOrNull()
                        )
                        return@launch
                    }
                    createdNewConversation = true
                    createdResult.getOrThrow()
                } else {
                    val existingResult = repository.getConversation(existingConvId)
                    if (existingResult.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_read_conversation,
                            existingResult.exceptionOrNull()
                        )
                        return@launch
                    }
                    val found = existingResult.getOrNull()
                    if (found == null) {
                        reportStorageFailure(R.string.error_storage_conversation_not_found, null)
                        return@launch
                    }
                    found
                }

                val conversationId = conversation.id

                val priorMessages = if (createdNewConversation) {
                    emptyList()
                } else {
                    val historyResult = repository.getMessagesSnapshot(conversationId)
                    if (historyResult.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_read_history,
                            historyResult.exceptionOrNull()
                        )
                        return@launch
                    }
                    historyResult.getOrThrow()
                }

                val memoryFactsResult = repository.getMemoryFactsSnapshot()
                if (memoryFactsResult.isFailure) {
                    if (createdNewConversation) {
                        runCatching { repository.deleteConversation(conversationId) }
                    }
                    reportStorageFailure(
                        R.string.error_storage_read_memory,
                        memoryFactsResult.exceptionOrNull()
                    )
                    return@launch
                }
                val memoryFacts = memoryFactsResult.getOrThrow()

                val userMessage = ChatMessage(
                    id = UUID.randomUUID().toString(),
                    conversationId = conversationId,
                    role = MessageRole.USER,
                    content = effectiveUserText,
                    attachmentName = pendingDoc?.fileName,
                    attachmentFormat = pendingDoc?.format,
                    attachmentContent = pendingDoc?.extractedText,
                    createdAt = System.currentTimeMillis()
                )
                val saveUserResult = repository.saveMessage(userMessage)
                if (saveUserResult.isFailure) {
                    if (createdNewConversation) {
                        runCatching { repository.deleteConversation(conversationId) }
                    }
                    // Keep inputText and attachedDocument intact so user draft is never lost!
                    reportStorageFailure(
                        R.string.error_storage_save_message,
                        saveUserResult.exceptionOrNull()
                    )
                    return@launch
                }

                if (createdNewConversation) {
                    activeConversationIdFlow.value = conversation.id
                }

                val shouldIncludeDevIntro = !appPreferences.hasShownDeveloperIntroPrompt()
                val requestCount = appPreferences.incrementAndGetRequestCount()
                val shouldPromptNotifications = requestCount > 0 &&
                    requestCount % 10 == 0 &&
                    !hasNotificationPermissionProvider()

                val plannedStages = ThinkingStagePlanner.planStages(
                    userPrompt = effectiveUserText,
                    attachedDocument = pendingDoc,
                    hasContextMemory = memoryFacts.isNotEmpty() || priorMessages.size >= 4,
                    webSearchAvailable = aiProvider.supportsWebSearch
                )

                _uiState.update {
                    it.copy(
                        activeConversationId = conversation.id,
                        activeConversationTitle = if (createdNewConversation) conversation.title else it.activeConversationTitle,
                        activeConversationSummary = if (createdNewConversation) conversation.summaryMemory else it.activeConversationSummary,
                        inputText = if (overridePrompt == null) "" else it.inputText,
                        attachedDocument = null,
                        documentError = null,
                        generationError = null,
                        isSending = false,
                        isGenerating = true,
                        streamingText = "",
                        thinkingStages = plannedStages,
                        showNotificationPromptBar = it.showNotificationPromptBar || shouldPromptNotifications
                    )
                }

                val contextWindow = contextManager.buildContextWindow(
                    conversation = conversation,
                    messages = priorMessages,
                    memoryFacts = memoryFacts,
                    pendingUserText = effectiveUserText,
                    pendingDocument = pendingDoc,
                    includeDeveloperIntroQuestion = shouldIncludeDevIntro
                )

                streamAssistantReply(
                    conversationId = conversationId,
                    referenceContext = contextWindow.untrustedReferenceContext,
                    includeDeveloperIntroQuestion = contextWindow.includeDeveloperIntroQuestion,
                    history = contextWindow.history,
                    prompt = contextWindow.currentPrompt
                )
            } finally {
                releaseSubmissionLock()
            }
        }
    }

    fun retryLastTurn() {
        val snapshotState = _uiState.value
        if (snapshotState.isGenerating || snapshotState.isSending) return
        val conversationId = activeConversationIdFlow.value ?: return

        if (!submissionLock.compareAndSet(false, true)) return

        _uiState.update { it.copy(isSending = true, syncError = null) }

        generationJob = viewModelScope.launch {
            try {
                val snapshotResult = repository.getMessagesSnapshot(conversationId)
                if (snapshotResult.isFailure) {
                    reportStorageFailure(
                        R.string.error_storage_read_history,
                        snapshotResult.exceptionOrNull()
                    )
                    return@launch
                }
                val snapshot = snapshotResult.getOrThrow()
                val lastMessage = snapshot.lastOrNull()
                if (lastMessage != null && lastMessage.isError) {
                    val delRes = repository.deleteMessage(conversationId, lastMessage.id)
                    if (delRes.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_delete_message,
                            delRes.exceptionOrNull()
                        )
                        return@launch
                    }
                }

                val cleanResult = repository.getMessagesSnapshot(conversationId)
                if (cleanResult.isFailure) {
                    reportStorageFailure(
                        R.string.error_storage_read_history,
                        cleanResult.exceptionOrNull()
                    )
                    return@launch
                }
                val cleanMessages = cleanResult.getOrThrow()
                val lastUserIndex = cleanMessages.indexOfLast { it.role == MessageRole.USER }
                if (lastUserIndex < 0) {
                    _uiState.update { it.copy(generationError = null) }
                    return@launch
                }

                for (i in (lastUserIndex + 1) until cleanMessages.size) {
                    val delRes = repository.deleteMessage(conversationId, cleanMessages[i].id)
                    if (delRes.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_delete_message,
                            delRes.exceptionOrNull()
                        )
                        return@launch
                    }
                }

                val targetUserMsg = cleanMessages[lastUserIndex]
                val priorMessages = cleanMessages.subList(0, lastUserIndex)

                val convResult = repository.getConversation(conversationId)
                if (convResult.isFailure) {
                    reportStorageFailure(
                        R.string.error_storage_read_conversation,
                        convResult.exceptionOrNull()
                    )
                    return@launch
                }
                val conversation = convResult.getOrNull()
                if (conversation == null) {
                    reportStorageFailure(R.string.error_storage_conversation_not_found, null)
                    return@launch
                }

                val factsResult = repository.getMemoryFactsSnapshot()
                if (factsResult.isFailure) {
                    reportStorageFailure(
                        R.string.error_storage_read_memory,
                        factsResult.exceptionOrNull()
                    )
                    return@launch
                }
                val memoryFacts = factsResult.getOrThrow()
                val shouldIncludeDevIntro = !appPreferences.hasShownDeveloperIntroPrompt()

                val prompt = contextManager.buildPromptForMessage(
                    userText = targetUserMsg.content,
                    attachmentName = targetUserMsg.attachmentName,
                    attachmentFormatLabel = targetUserMsg.attachmentFormat?.label,
                    attachmentContent = targetUserMsg.attachmentContent
                )

                val contextWindow = contextManager.buildContextWindow(
                    conversation = conversation,
                    messages = priorMessages,
                    memoryFacts = memoryFacts,
                    pendingUserText = targetUserMsg.content,
                    pendingDocument = null,
                    includeDeveloperIntroQuestion = shouldIncludeDevIntro
                )

                val plannedStages = ThinkingStagePlanner.planStages(
                    userPrompt = targetUserMsg.content,
                    attachedDocument = null,
                    hasContextMemory = memoryFacts.isNotEmpty() || priorMessages.size >= 4,
                    hasAttachment = targetUserMsg.attachmentName != null,
                    webSearchAvailable = aiProvider.supportsWebSearch
                )

                _uiState.update {
                    it.copy(
                        generationError = null,
                        isSending = false,
                        isGenerating = true,
                        streamingText = "",
                        thinkingStages = plannedStages
                    )
                }

                streamAssistantReply(
                    conversationId = conversationId,
                    referenceContext = contextWindow.untrustedReferenceContext,
                    includeDeveloperIntroQuestion = contextWindow.includeDeveloperIntroQuestion,
                    history = contextWindow.history,
                    prompt = prompt
                )
            } finally {
                releaseSubmissionLock()
            }
        }
    }

    fun stopGeneration() {
        val partialText = _uiState.value.streamingText
        val conversationId = activeConversationIdFlow.value
        cancelActiveGeneration()
        if (partialText.isNotBlank() && conversationId != null) {
            viewModelScope.launch {
                val res = repository.saveMessage(
                    ChatMessage(
                        id = UUID.randomUUID().toString(),
                        conversationId = conversationId,
                        role = MessageRole.ASSISTANT,
                        content = partialText,
                        createdAt = System.currentTimeMillis()
                    )
                )
                if (res.isFailure) {
                    reportStorageFailure(R.string.error_storage_save_reply, res.exceptionOrNull())
                }
            }
        }
        _uiState.update {
            it.copy(
                isSending = false,
                isGenerating = false,
                streamingText = "",
                thinkingStages = emptyList()
            )
        }
    }

    private fun cancelActiveGeneration() {
        generationJob?.cancel()
        generationJob = null
        submissionLock.set(false)
    }

    private suspend fun streamAssistantReply(
        conversationId: String,
        referenceContext: String?,
        includeDeveloperIntroQuestion: Boolean,
        history: List<ContextTurn>,
        prompt: String
    ) {
        try {
            var completedText: String? = null
            aiProvider.streamReply(
                referenceContext = referenceContext,
                history = history,
                userPrompt = prompt,
                includeDeveloperIntroQuestion = includeDeveloperIntroQuestion
            ).collect { event ->
                when (event) {
                    is AiStreamEvent.Delta -> {
                        _uiState.update { state ->
                            if (state.activeConversationId == conversationId) {
                                state.copy(streamingText = event.accumulatedText)
                            } else {
                                state
                            }
                        }
                    }
                    is AiStreamEvent.Completed -> {
                        completedText = event.fullText
                    }
                }
            }

            val rawFinal = (completedText ?: _uiState.value.streamingText).trim()
            if (rawFinal.isNotBlank()) {
                val finalText = if (includeDeveloperIntroQuestion) {
                    if (rawFinal.contains(DefaultContextManager.DEVELOPER_INTRO_QUESTION, ignoreCase = true)) {
                        rawFinal
                    } else {
                        "$rawFinal\n\n${DefaultContextManager.DEVELOPER_INTRO_QUESTION}"
                    }
                } else {
                    rawFinal
                }

                val saveReplyResult = repository.saveMessage(
                    ChatMessage(
                        id = UUID.randomUUID().toString(),
                        conversationId = conversationId,
                        role = MessageRole.ASSISTANT,
                        content = finalText,
                        createdAt = System.currentTimeMillis()
                    )
                )
                if (saveReplyResult.isFailure) {
                    reportStorageFailure(R.string.error_storage_save_reply, saveReplyResult.exceptionOrNull())
                } else {
                    if (includeDeveloperIntroQuestion) {
                        appPreferences.markDeveloperIntroPromptShown()
                        syncCapable?.syncPreferencesToCloud(
                            startupDestination = appPreferences.getStartupDestination(),
                            developerIntroShown = true
                        )
                    }
                    replyNotifier()
                    scheduleAutoSummarization(conversationId)
                }
            }
            _uiState.update {
                it.copy(
                    isSending = false,
                    isGenerating = false,
                    streamingText = "",
                    thinkingStages = emptyList(),
                    generationError = null
                )
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: AiProviderException) {
            errorLogger("AI provider error (${LogRedactor.summarizeThrowable(e)})")
            handleGenerationFailure(conversationId, e.message)
        } catch (e: Exception) {
            errorLogger("Unexpected generation error (${LogRedactor.summarizeThrowable(e)})")
            handleGenerationFailure(conversationId, stringResolver(R.string.error_generic))
        }
    }

    private fun scheduleAutoSummarization(conversationId: String) {
        summarizationJob?.cancel()
        summarizationJob = viewModelScope.launch {
            runSummarization(conversationId, force = false)
        }
    }

    private suspend fun runSummarization(conversationId: String, force: Boolean) {
        val convResult = repository.getConversation(conversationId)
        if (convResult.isFailure) {
            if (force) {
                reportStorageFailure(R.string.error_storage_read_conversation, convResult.exceptionOrNull())
            }
            return
        }
        val conversation = convResult.getOrNull() ?: return

        val messagesResult = repository.getMessagesSnapshot(conversationId)
        if (messagesResult.isFailure) {
            if (force) {
                reportStorageFailure(R.string.error_storage_read_history, messagesResult.exceptionOrNull())
            }
            return
        }
        val validMessages = messagesResult.getOrThrow()
            .filter { !it.isError && it.content.isNotBlank() }

        val totalChars = validMessages.sumOf { it.content.length + (it.attachmentContent?.length ?: 0) }
        val isLongConversation = validMessages.size >= AUTO_SUMMARIZE_MIN_MESSAGES ||
            totalChars >= AUTO_SUMMARIZE_CHAR_THRESHOLD

        if (!force && !isLongConversation) return
        if (!force && !conversation.summaryMemory.isNullOrBlank() && validMessages.size % 6 != 0) return
        if (validMessages.size < 2) return

        _uiState.update { it.copy(isSummarizingMemory = true) }
        try {
            val turnsToSummarize = validMessages.takeLast(16).map { msg ->
                ContextTurn(role = msg.role, text = msg.content)
            }
            val summary = aiProvider.summarizeConversation(
                existingSummary = conversation.summaryMemory,
                messagesToSummarize = turnsToSummarize
            )
            if (!summary.isNullOrBlank()) {
                val updateRes = repository.updateConversationSummary(conversationId, summary)
                if (updateRes.isFailure) {
                    if (force) {
                        reportStorageFailure(R.string.error_storage_summary_update, updateRes.exceptionOrNull())
                    }
                    return
                }
                _uiState.update { state ->
                    if (state.activeConversationId == conversationId) {
                        state.copy(activeConversationSummary = summary)
                    } else {
                        state
                    }
                }
            }
        } finally {
            _uiState.update { it.copy(isSummarizingMemory = false) }
        }
    }

    private suspend fun handleGenerationFailure(conversationId: String, errorMessage: String) {
        val saveErrRes = repository.saveMessage(
            ChatMessage(
                id = UUID.randomUUID().toString(),
                conversationId = conversationId,
                role = MessageRole.ASSISTANT,
                content = errorMessage,
                createdAt = System.currentTimeMillis(),
                isError = true
            )
        )
        if (saveErrRes.isFailure) {
            reportStorageFailure(R.string.error_storage_save_reply, saveErrRes.exceptionOrNull())
        }
        _uiState.update {
            it.copy(
                isSending = false,
                isGenerating = false,
                streamingText = "",
                thinkingStages = emptyList(),
                generationError = errorMessage
            )
        }
    }
}

class ChatViewModelFactory(
    private val application: Application,
    private val currentUser: FirebaseUser? = null
) : ViewModelProvider.Factory {
    @Suppress("UNCHECKED_CAST")
    override fun <T : ViewModel> create(modelClass: Class<T>): T {
        val db = QelionDatabase.getInstance(application)
        val repository: ConversationRepository = if (currentUser != null) {
            FirestoreConversationRepository(application, currentUser.uid)
        } else {
            RoomConversationRepository(db.conversationDao(), db.memoryFactDao())
        }
        val aiProvider = FirebaseGeminiAiProvider(application)
        val documentExtractor = AndroidDocumentExtractor(application)
        val contextManager = DefaultContextManager()
        val appPreferences = SharedPrefsAppPreferences(application)
        return ChatViewModel(
            application = application,
            repository = repository,
            aiProvider = aiProvider,
            documentExtractor = documentExtractor,
            contextManager = contextManager,
            appPreferences = appPreferences,
            currentFirebaseUser = currentUser,
            localDatabase = db
        ) as T
    }
}
