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
import com.example.data.ai.BackendQwenAiProvider
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.GroundingMetadataMerger
import com.example.data.ai.RoutedQelionAiProvider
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
import com.example.data.memory.PromptSecurityFormatter
import com.example.data.repository.CloudSyncCapable
import com.example.data.repository.ConversationRepository
import com.example.data.repository.FirestoreConversationRepository
import com.example.data.repository.ReconciliationTriggerCoordinator
import com.example.data.repository.FirestoreReadFallback
import com.example.data.repository.FirestoreStreamRetryPolicy
import com.example.data.repository.FirestoreStreamRetryPolicy.retryOnTransientFirestoreErrors
import com.example.data.repository.OperationType
import com.example.data.repository.RoomConversationRepository
import com.example.domain.model.ChatMessage
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole
import com.example.domain.model.ReasoningLevel
import com.example.domain.model.WebGroundingInfo
import com.example.ui.components.CloudSyncStatus
import com.google.firebase.auth.FirebaseUser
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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Ownership-token concurrency gate for generation/submission operations.
 *
 * Each operation receives a monotonically increasing unique token. A delayed `finally`
 * block from a cancelled operation cannot release the lock or mutate UI state belonging
 * to a newer operation.
 */
class GenerationOperationGate {
    private val sequence = AtomicLong(0L)
    private val activeToken = AtomicLong(0L)

    fun tryAcquire(): Long? {
        val candidate = sequence.incrementAndGet()
        return if (activeToken.compareAndSet(0L, candidate)) candidate else null
    }

    fun isOwner(token: Long): Boolean = token > 0L && activeToken.get() == token

    fun releaseIfOwner(token: Long): Boolean {
        if (token <= 0L) return false
        return activeToken.compareAndSet(token, 0L)
    }

    fun forceInvalidate(): Long = activeToken.getAndSet(0L)

    fun currentToken(): Long = activeToken.get()
}

/**
 * Pure helper enforcing the active memory facts cap while permitting updates to existing keys.
 */
internal fun canAddOrUpdateMemoryFact(
    existingFacts: List<MemoryFact>,
    candidateKey: String,
    maxFacts: Int = PromptSecurityFormatter.MAX_MEMORY_FACTS
): Boolean {
    val cleanKey = candidateKey.trim()
    if (cleanKey.isEmpty()) return false
    if (existingFacts.size < maxFacts) return true
    return existingFacts.any { it.key.trim().equals(cleanKey, ignoreCase = true) }
}

internal const val AUTO_SUMMARIZE_STEP_MESSAGES = 6

internal fun shouldAutoSummarizeConversation(
    validMessageCount: Int,
    totalChars: Int,
    hasExistingSummary: Boolean,
    lastSummarizedValidCount: Int?,
    minMessages: Int = 8,
    charThreshold: Int = 14_000,
    force: Boolean
): Boolean {
    if (validMessageCount < 2) return false
    if (force) return true
    val isLongConversation = validMessageCount >= minMessages || totalChars >= charThreshold
    if (!isLongConversation) return false
    if (!hasExistingSummary) return true
    return if (lastSummarizedValidCount != null) {
        (validMessageCount - lastSummarizedValidCount) >= AUTO_SUMMARIZE_STEP_MESSAGES
    } else {
        validMessageCount % AUTO_SUMMARIZE_STEP_MESSAGES == 0 || validMessageCount >= minMessages + 4
    }
}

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
    private val localDatabaseProvider: () -> QelionDatabase? = { localDatabase },
    private val isSignedIn: Boolean = currentFirebaseUser != null,
    private val isMediumBackendConfigured: Boolean = true,
    private val stringResolver: (Int) -> String = { resId -> application.getString(resId) },
    private val hasNotificationPermissionProvider: () -> Boolean = {
        QelionNotificationHelper.hasNotificationPermission(application)
    },
    private val replyNotifier: () -> Unit = {
        QelionNotificationHelper.showReplyNotificationIfNeeded(application)
    },
    private val errorLogger: (String) -> Unit = { message ->
        runCatching { Log.e(TAG, message) }
    },
    private val retryDelayFn: suspend (Long) -> Unit = { kotlinx.coroutines.delay(it) },
    private val cloudInitializer: (suspend () -> Result<Unit>)? =
        if (repository is CloudSyncCapable && currentFirebaseUser != null) {
            {
                val resolvedLocalDb = localDatabaseProvider()
                if (resolvedLocalDb == null) {
                    Result.success(Unit)
                } else {
                    repository.initializeAndMigrateFromLocal(
                        user = currentFirebaseUser,
                        appPreferences = appPreferences,
                        localDatabase = resolvedLocalDb
                    )
                }
            }
        } else {
            null
        }
) : ViewModel() {

    companion object {
        private const val TAG = "ChatViewModel"
        private const val AUTO_SUMMARIZE_MIN_MESSAGES = 8
        private const val AUTO_SUMMARIZE_CHAR_THRESHOLD = 14_000
    }

    private val syncCapable: CloudSyncCapable? = repository as? CloudSyncCapable

    @Volatile
    private var isSigningOut = false
    private val operationGate = GenerationOperationGate()
    private val pendingPartialSavesByConversation = ConcurrentHashMap<String, Job>()
    private val pendingLocalConversationIds = ConcurrentHashMap.newKeySet<String>()
    private val persistedCompletedReplyTokens = ConcurrentHashMap.newKeySet<Long>()
    private val lastAutoSummarizedCountByConv = ConcurrentHashMap<String, Int>()

    private val storedInitialReasoningLevel = appPreferences.getSelectedReasoningLevel()
    private val normalizedInitialReasoningLevel = ReasoningLevel.effectiveForAvailability(
        selected = storedInitialReasoningLevel,
        isSignedIn = isSignedIn,
        isMediumBackendConfigured = isMediumBackendConfigured
    )

    private val _uiState = MutableStateFlow(
        ChatUiState(
            startupDestination = appPreferences.getStartupDestination(),
            showStartupChoicePrompt = !appPreferences.hasCompletedStartupChoice(),
            syncStatus = syncCapable?.syncStatus?.value ?: CloudSyncStatus.LOCAL_ONLY,
            selectedReasoningLevel = normalizedInitialReasoningLevel,
            isSignedIn = isSignedIn,
            isMediumBackendConfigured = isMediumBackendConfigured
        )
    )
    val uiState: StateFlow<ChatUiState> = _uiState.asStateFlow()

    private val activeConversationIdFlow = MutableStateFlow<String?>(null)
    private var generationJob: Job? = null
    private var summarizationJob: Job? = null
    private var initializedDefaultConversation = false
    private val reconciliationCoordinator: ReconciliationTriggerCoordinator? = syncCapable?.let { cloud ->
        ReconciliationTriggerCoordinator(
            isSessionActive = { !isSigningOut },
            hasPending = { cloud.hasPendingReconciliations.value },
            currentVersion = { cloud.pendingReconciliationVersion.value },
            runPass = {
                val resolvedLocalDb = localDatabaseProvider()
                val result = cloud.reconcilePendingOperations(
                    localDatabase = resolvedLocalDb,
                    appPreferences = appPreferences
                )
                if (result.isFailure && !isSigningOut) {
                    val err = result.exceptionOrNull()
                    if (err != null) {
                        errorLogger("Cloud reconciliation failed (${LogRedactor.summarizeThrowable(err)})")
                    }
                }
            }
        )
    }

    init {
        if (storedInitialReasoningLevel != normalizedInitialReasoningLevel) {
            appPreferences.setSelectedReasoningLevel(normalizedInitialReasoningLevel)
        }
        if (syncCapable != null) {
            viewModelScope.launch {
                syncCapable.syncStatus.collect { status ->
                    if (!isSigningOut) {
                        _uiState.update { it.copy(syncStatus = status) }
                    }
                }
            }
            viewModelScope.launch {
                syncCapable.asyncWriteErrors.collect { writeError ->
                    if (!isSigningOut) {
                        reportStorageFailure(
                            mapAsyncWriteErrorResId(writeError.operationType),
                            writeError.throwable
                        )
                    }
                }
            }
            viewModelScope.launch {
                syncCapable.serverConfirmedConversationIds.collect { confirmedIds ->
                    if (confirmedIds == null || isSigningOut) return@collect
                    pendingLocalConversationIds.removeAll(confirmedIds)
                    val activeId = activeConversationIdFlow.value
                    if (activeId != null &&
                        activeId !in confirmedIds &&
                        activeId !in pendingLocalConversationIds
                    ) {
                        resetDeletedActiveConversation(activeId)
                    }
                    if (syncCapable.hasPendingReconciliations.value) {
                        reconcilePendingCloudOperations(forceRerunIfRunning = true)
                    }
                }
            }
            viewModelScope.launch {
                syncCapable.hasPendingReconciliations.collect { hasPending ->
                    if (hasPending && !isSigningOut) {
                        reconcilePendingCloudOperations(forceRerunIfRunning = false)
                    }
                }
            }
            viewModelScope.launch {
                syncCapable.pendingReconciliationVersion.collect { version ->
                    if (version > 0L && !isSigningOut && syncCapable.hasPendingReconciliations.value) {
                        reconcilePendingCloudOperations(forceRerunIfRunning = false)
                    }
                }
            }
        }

        // Run cloud profile initialization & Room migration in the background so local cached
        // conversations and memory facts appear immediately even when offline.
        if (cloudInitializer != null) {
            viewModelScope.launch {
                val result = cloudInitializer.invoke()
                if (result.isSuccess) {
                    _uiState.update {
                        it.copy(
                            startupDestination = appPreferences.getStartupDestination(),
                            showStartupChoicePrompt = !appPreferences.hasCompletedStartupChoice(),
                            syncError = null
                        )
                    }
                } else if (!isSigningOut) {
                    val err = result.exceptionOrNull()
                    if (err != null) {
                        errorLogger("Cloud initialization/migration failed (${LogRedactor.summarizeThrowable(err)})")
                    }
                    val messageRes = if (err != null && FirestoreReadFallback.isOfflineOrTimeoutError(err)) {
                        R.string.sync_error_offline_migration
                    } else {
                        R.string.sync_error_generic
                    }
                    _uiState.update {
                        it.copy(syncError = stringResolver(messageRes))
                    }
                }
            }
        }

        viewModelScope.launch {
            repository.observeConversations()
                .retryOnTransientFirestoreErrors(
                    shouldContinue = { !isSigningOut },
                    onError = { error, _ -> handleRepositoryFlowError(error) },
                    onRecovered = { clearTransientStreamError() },
                    delayFn = retryDelayFn
                )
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
                                activeConversationSummary = if (currentConv != null) {
                                    currentConv.summaryMemory
                                } else {
                                    it.activeConversationSummary
                                }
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
                            .retryOnTransientFirestoreErrors(
                                shouldContinue = { !isSigningOut && activeConversationIdFlow.value == convId },
                                onError = { error, _ -> handleRepositoryFlowError(error) },
                                onRecovered = { clearTransientStreamError() },
                                delayFn = retryDelayFn
                            )
                            .catch { error -> handleRepositoryFlowError(error) }
                    }
                }
                .collect { messages ->
                    _uiState.update { it.copy(messages = messages) }
                }
        }

        viewModelScope.launch {
            repository.observeMemoryFacts()
                .retryOnTransientFirestoreErrors(
                    shouldContinue = { !isSigningOut },
                    onError = { error, _ -> handleRepositoryFlowError(error) },
                    onRecovered = { clearTransientStreamError() },
                    delayFn = retryDelayFn
                )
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

    private fun resetDeletedActiveConversation(deletedConversationId: String) {
        if (activeConversationIdFlow.value != deletedConversationId) return
        val activeMessageIds = _uiState.value.messages.mapTo(HashSet()) { it.id }
        cancelActiveGeneration()
        summarizationJob?.cancel()
        summarizationJob = null
        activeConversationIdFlow.value = null
        _uiState.update { state ->
            if (state.activeConversationId != deletedConversationId) {
                state
            } else {
                state.copy(
                    activeConversationId = null,
                    activeConversationTitle = null,
                    activeConversationSummary = null,
                    messages = emptyList(),
                    generationError = null,
                    streamingText = "",
                    streamingGrounding = null,
                    sessionGroundingByMessageId = state.sessionGroundingByMessageId - activeMessageIds,
                    thinkingStages = emptyList(),
                    isSending = false,
                    isGenerating = false,
                    isSummarizingMemory = false
                )
            }
        }
    }

    private fun clearTransientStreamError() {
        val genericMsg = stringResolver(R.string.sync_error_generic)
        _uiState.update { state ->
            if (state.syncError == genericMsg) state.copy(syncError = null) else state
        }
        reconcilePendingCloudOperations(forceRerunIfRunning = true)
    }

    /**
     * Triggers a single-flight, cancellable, non-blocking `Source.SERVER` verification/resume
     * pass for any pending cloud operations of the active session.
     *
     * Never executes inside `NonCancellable`, never runs concurrent rounds, queues a follow-up
     * pass if a new requirement arrives mid-round, and stops cleanly on sign-out.
     */
    fun reconcilePendingCloudOperations(forceRerunIfRunning: Boolean = false) {
        if (isSigningOut) return
        reconciliationCoordinator?.requestReconciliation(
            scope = viewModelScope,
            forceRerunIfRunning = forceRerunIfRunning
        )
    }

    private fun mapAsyncWriteErrorResId(operationType: OperationType): Int = when (operationType) {
        OperationType.CREATE -> R.string.error_storage_create_conversation
        OperationType.DELETE -> R.string.sync_error_async_write_failed
        OperationType.UPDATE -> R.string.sync_error_async_write_failed
        OperationType.WRITE -> R.string.sync_error_async_write_failed
        else -> R.string.sync_error_generic
    }

    private fun handleRepositoryFlowError(error: Throwable) {
        val firestoreError = FirestoreStreamRetryPolicy.extractFirestoreException(error)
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

    private fun releaseSubmissionLock(token: Long) {
        persistedCompletedReplyTokens.remove(token)
        if (operationGate.releaseIfOwner(token)) {
            _uiState.update { state ->
                if (state.isSending || state.isGenerating) {
                    state.copy(isSending = false, isGenerating = false)
                } else {
                    state
                }
            }
        }
    }

    private suspend fun awaitPendingPartialSave(conversationId: String?) {
        if (conversationId == null) return
        val pending = pendingPartialSavesByConversation[conversationId] ?: return
        pending.join()
    }

    fun dismissSyncError() {
        _uiState.update { it.copy(syncError = null) }
    }

    fun prepareForSignOut() {
        isSigningOut = true
        cancelActiveGeneration()
        summarizationJob?.cancel()
        summarizationJob = null
        reconciliationCoordinator?.cancel()
        pendingPartialSavesByConversation.values.forEach { it.cancel() }
        pendingPartialSavesByConversation.clear()
        pendingLocalConversationIds.clear()
        persistedCompletedReplyTokens.clear()
        lastAutoSummarizedCountByConv.clear()
        _uiState.update {
            it.copy(
                isSending = false,
                isGenerating = false,
                streamingText = "",
                streamingGrounding = null,
                sessionGroundingByMessageId = emptyMap(),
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
        _uiState.update {
            it.copy(
                isDeletingCloudData = true,
                syncError = null,
                isSending = false,
                isGenerating = false,
                streamingText = "",
                streamingGrounding = null,
                thinkingStages = emptyList()
            )
        }
        viewModelScope.launch {
            try {
                val result = cloud.deleteAllCloudData()
                if (result.isSuccess) {
                    pendingLocalConversationIds.clear()
                    persistedCompletedReplyTokens.clear()
                    lastAutoSummarizedCountByConv.clear()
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
                            streamingGrounding = null,
                            sessionGroundingByMessageId = emptyMap(),
                            isSending = false,
                            isGenerating = false
                        )
                    }
                    onComplete()
                } else {
                    val err = result.exceptionOrNull()
                    if (err != null) {
                        errorLogger("Delete all cloud data failed (${LogRedactor.summarizeThrowable(err)})")
                    }
                    val errorRes = when {
                        err != null && FirestoreReadFallback.isOfflineOrTimeoutError(err) ->
                            R.string.error_cloud_delete_offline
                        err != null && FirestoreReadFallback.isMissingIndexError(err) ->
                            R.string.error_cloud_delete_index_required
                        err != null && FirestoreReadFallback.isPermissionDeniedError(err) ->
                            R.string.error_cloud_delete_permission
                        else ->
                            R.string.sync_error_generic
                    }
                    _uiState.update {
                        it.copy(
                            isDeletingCloudData = false,
                            isSending = false,
                            isGenerating = false,
                            syncStatus = CloudSyncStatus.ERROR,
                            syncError = stringResolver(errorRes)
                        )
                    }
                }
            } finally {
                _uiState.update { state ->
                    if (state.isDeletingCloudData) {
                        state.copy(isDeletingCloudData = false, isSending = false, isGenerating = false)
                    } else {
                        state
                    }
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
                streamingGrounding = null,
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
                messages = emptyList(),
                generationError = null,
                streamingText = "",
                streamingGrounding = null,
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
            val activeMessageIds = if (wasActive) {
                _uiState.value.messages.mapTo(HashSet()) { it.id }
            } else {
                emptySet()
            }
            if (wasActive) {
                cancelActiveGeneration()
                _uiState.update {
                    it.copy(
                        isSending = false,
                        isGenerating = false,
                        streamingText = "",
                        streamingGrounding = null,
                        thinkingStages = emptyList()
                    )
                }
            }
            awaitPendingPartialSave(conversationId)
            val result = repository.deleteConversation(conversationId)
            if (result.isFailure) {
                if (wasActive) {
                    _uiState.update {
                        it.copy(
                            isSending = false,
                            isGenerating = false,
                            streamingText = "",
                            streamingGrounding = null,
                            thinkingStages = emptyList()
                        )
                    }
                }
                val err = result.exceptionOrNull()
                val errRes = if (syncCapable != null && err != null && FirestoreReadFallback.isOfflineOrTimeoutError(err)) {
                    R.string.error_cloud_delete_offline
                } else {
                    R.string.error_storage_delete_conversation
                }
                reportStorageFailure(errRes, err)
                return@launch
            }
            pendingLocalConversationIds.remove(conversationId)
            lastAutoSummarizedCountByConv.remove(conversationId)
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
                        streamingGrounding = null,
                        sessionGroundingByMessageId = it.sessionGroundingByMessageId - activeMessageIds,
                        thinkingStages = emptyList(),
                        isSending = false,
                        isGenerating = false
                    )
                }
            }
        }
    }

    fun addMemoryFact(key: String, value: String, onSuccess: () -> Unit = {}) {
        val cleanKey = key.trim()
        val cleanValue = value.trim()
        if (cleanKey.isEmpty() || cleanValue.isEmpty()) return
        if (!canAddOrUpdateMemoryFact(_uiState.value.memoryFacts, cleanKey)) return
        viewModelScope.launch {
            val result = repository.saveMemoryFact(
                key = cleanKey,
                value = cleanValue,
                sourceConversationId = activeConversationIdFlow.value
            )
            if (result.isFailure) {
                reportStorageFailure(R.string.error_storage_memory_save, result.exceptionOrNull())
            } else {
                onSuccess()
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
            lastAutoSummarizedCountByConv.remove(conversationId)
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

    fun selectReasoningLevel(level: ReasoningLevel) {
        if (level.requiresGoogleSignIn && (!isSignedIn || !isMediumBackendConfigured)) {
            return
        }
        appPreferences.setSelectedReasoningLevel(level)
        _uiState.update { it.copy(selectedReasoningLevel = level) }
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

    /**
     * Dismisses the notification opt-in bar after the user taps "Da" and completes or defers
     * the system permission dialog, without recording an explicit opt-out refusal.
     */
    fun dismissNotificationPrompt() {
        _uiState.update { it.copy(showNotificationPromptBar = false) }
    }

    /**
     * Records a persistent refusal when the user explicitly taps "Nu" on `NotificationOptInBar`,
     * preventing automatic reappearance across restarts while remaining independent of Android's
     * `POST_NOTIFICATIONS` permission state.
     */
    fun declineNotificationPrompt() {
        appPreferences.markNotificationPromptDeclined()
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

        // Synchronous token-owned atomic lock prevents rapid double-taps and stale finally races.
        val token = operationGate.tryAcquire() ?: return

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
            var createdConversationIdForCleanup: String? = null
            try {
                val existingConvId = activeConversationIdFlow.value
                awaitPendingPartialSave(existingConvId)
                if (!operationGate.isOwner(token)) return@launch

                var createdNewConversation = false
                val conversation = if (existingConvId == null) {
                    val derivedTitle = contextManager.deriveConversationTitle(rawText, pendingDoc)
                    val createdResult = repository.createConversation(derivedTitle)
                    if (createdResult.isFailure) {
                        if (operationGate.isOwner(token)) {
                            reportStorageFailure(
                                R.string.error_storage_create_conversation,
                                createdResult.exceptionOrNull()
                            )
                        }
                        return@launch
                    }
                    val created = createdResult.getOrThrow()
                    createdConversationIdForCleanup = created.id
                    if (!operationGate.isOwner(token)) return@launch
                    createdNewConversation = true
                    created.also {
                        pendingLocalConversationIds.add(it.id)
                    }
                } else {
                    val existingResult = repository.getConversation(existingConvId)
                    if (!operationGate.isOwner(token)) return@launch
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
                    if (!operationGate.isOwner(token)) return@launch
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
                if (!operationGate.isOwner(token)) return@launch
                if (memoryFactsResult.isFailure) {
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
                if (saveUserResult.isSuccess) {
                    createdConversationIdForCleanup = null
                }
                if (!operationGate.isOwner(token)) return@launch
                if (saveUserResult.isFailure) {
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
                    !appPreferences.hasDeclinedNotificationPrompt() &&
                    !hasNotificationPermissionProvider()

                val effectiveLevel = ReasoningLevel.effectiveForAvailability(
                    selected = _uiState.value.selectedReasoningLevel,
                    isSignedIn = isSignedIn,
                    isMediumBackendConfigured = isMediumBackendConfigured
                )

                val plannedStages = ThinkingStagePlanner.planStages(
                    userPrompt = effectiveUserText,
                    attachedDocument = pendingDoc,
                    hasContextMemory = memoryFacts.isNotEmpty() || priorMessages.size >= 4,
                    webSearchAvailable = aiProvider.supportsWebSearch(effectiveLevel)
                )

                _uiState.update {
                    if (!operationGate.isOwner(token)) {
                        it
                    } else {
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
                            streamingGrounding = null,
                            thinkingStages = plannedStages,
                            showNotificationPromptBar = it.showNotificationPromptBar || shouldPromptNotifications
                        )
                    }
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
                    token = token,
                    conversationId = conversationId,
                    referenceContext = contextWindow.untrustedReferenceContext,
                    includeDeveloperIntroQuestion = contextWindow.includeDeveloperIntroQuestion,
                    history = contextWindow.history,
                    prompt = contextWindow.currentPrompt,
                    reasoningLevel = effectiveLevel
                )
            } finally {
                val orphanId = createdConversationIdForCleanup
                if (orphanId != null) {
                    pendingLocalConversationIds.remove(orphanId)
                    if (!isSigningOut) {
                        viewModelScope.launch {
                            runCatching { repository.deleteConversation(orphanId) }
                        }
                    }
                }
                releaseSubmissionLock(token)
            }
        }
    }

    fun retryLastTurn() {
        val snapshotState = _uiState.value
        if (snapshotState.isGenerating || snapshotState.isSending) return
        val conversationId = activeConversationIdFlow.value ?: return

        val token = operationGate.tryAcquire() ?: return

        _uiState.update { it.copy(isSending = true, syncError = null) }

        generationJob = viewModelScope.launch {
            try {
                awaitPendingPartialSave(conversationId)
                if (!operationGate.isOwner(token)) return@launch

                val snapshotResult = repository.getMessagesSnapshot(conversationId)
                if (!operationGate.isOwner(token)) return@launch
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
                    if (!operationGate.isOwner(token)) return@launch
                    if (delRes.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_delete_message,
                            delRes.exceptionOrNull()
                        )
                        return@launch
                    }
                }

                val cleanResult = repository.getMessagesSnapshot(conversationId)
                if (!operationGate.isOwner(token)) return@launch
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
                    _uiState.update {
                        if (operationGate.isOwner(token)) it.copy(generationError = null) else it
                    }
                    return@launch
                }

                val removedMessageIds = mutableListOf<String>()
                for (i in (lastUserIndex + 1) until cleanMessages.size) {
                    val removedId = cleanMessages[i].id
                    val delRes = repository.deleteMessage(conversationId, removedId)
                    if (!operationGate.isOwner(token)) return@launch
                    if (delRes.isFailure) {
                        reportStorageFailure(
                            R.string.error_storage_delete_message,
                            delRes.exceptionOrNull()
                        )
                        return@launch
                    }
                    removedMessageIds.add(removedId)
                }

                val targetUserMsg = cleanMessages[lastUserIndex]
                val priorMessages = cleanMessages.subList(0, lastUserIndex)

                val convResult = repository.getConversation(conversationId)
                if (!operationGate.isOwner(token)) return@launch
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
                if (!operationGate.isOwner(token)) return@launch
                if (factsResult.isFailure) {
                    reportStorageFailure(
                        R.string.error_storage_read_memory,
                        factsResult.exceptionOrNull()
                    )
                    return@launch
                }
                val memoryFacts = factsResult.getOrThrow()
                val shouldIncludeDevIntro = !appPreferences.hasShownDeveloperIntroPrompt()

                val attachedDoc = if (
                    targetUserMsg.attachmentName != null &&
                    targetUserMsg.attachmentFormat != null &&
                    targetUserMsg.attachmentContent != null
                ) {
                    com.example.domain.model.AttachedDocument(
                        id = targetUserMsg.id,
                        fileName = targetUserMsg.attachmentName,
                        mimeType = when (targetUserMsg.attachmentFormat) {
                            com.example.domain.model.DocumentFormat.PDF -> "application/pdf"
                            com.example.domain.model.DocumentFormat.TXT -> "text/plain"
                            com.example.domain.model.DocumentFormat.MARKDOWN -> "text/markdown"
                            com.example.domain.model.DocumentFormat.DOCX ->
                                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
                        },
                        format = targetUserMsg.attachmentFormat,
                        extractedText = targetUserMsg.attachmentContent,
                        charCount = targetUserMsg.attachmentContent.length,
                        wasTruncated = targetUserMsg.attachmentContent.contains(
                            PromptSecurityFormatter.DOCUMENT_TRUNCATED_NOTICE
                        ) || targetUserMsg.attachmentContent.length >= AndroidDocumentExtractor.MAX_EXTRACTED_CHARS
                    )
                } else {
                    null
                }

                val contextWindow = contextManager.buildContextWindow(
                    conversation = conversation,
                    messages = priorMessages,
                    memoryFacts = memoryFacts,
                    pendingUserText = targetUserMsg.content,
                    pendingDocument = attachedDoc,
                    includeDeveloperIntroQuestion = shouldIncludeDevIntro
                )

                val effectiveLevel = ReasoningLevel.effectiveForAvailability(
                    selected = _uiState.value.selectedReasoningLevel,
                    isSignedIn = isSignedIn,
                    isMediumBackendConfigured = isMediumBackendConfigured
                )

                val plannedStages = ThinkingStagePlanner.planStages(
                    userPrompt = targetUserMsg.content,
                    attachedDocument = attachedDoc,
                    hasContextMemory = memoryFacts.isNotEmpty() || priorMessages.size >= 4,
                    hasAttachment = targetUserMsg.attachmentName != null,
                    webSearchAvailable = aiProvider.supportsWebSearch(effectiveLevel)
                )

                _uiState.update {
                    if (!operationGate.isOwner(token)) {
                        it
                    } else {
                        it.copy(
                            generationError = null,
                            isSending = false,
                            isGenerating = true,
                            streamingText = "",
                            streamingGrounding = null,
                            sessionGroundingByMessageId = it.sessionGroundingByMessageId - removedMessageIds.toSet(),
                            thinkingStages = plannedStages
                        )
                    }
                }

                streamAssistantReply(
                    token = token,
                    conversationId = conversationId,
                    referenceContext = contextWindow.untrustedReferenceContext,
                    includeDeveloperIntroQuestion = contextWindow.includeDeveloperIntroQuestion,
                    history = contextWindow.history,
                    prompt = contextWindow.currentPrompt,
                    reasoningLevel = effectiveLevel
                )
            } finally {
                releaseSubmissionLock(token)
            }
        }
    }

    fun stopGeneration() {
        val partialText = _uiState.value.streamingText
        val partialGrounding = _uiState.value.streamingGrounding
        val conversationId = activeConversationIdFlow.value
        val invalidatedToken = cancelActiveGeneration()
        val alreadySavedFinalReply = invalidatedToken > 0L &&
            persistedCompletedReplyTokens.remove(invalidatedToken)
        if (!alreadySavedFinalReply && partialText.isNotBlank() && conversationId != null) {
            val messageId = UUID.randomUUID().toString()
            if (partialGrounding?.hasVisibleContent == true) {
                _uiState.update { state ->
                    state.copy(
                        sessionGroundingByMessageId = state.sessionGroundingByMessageId + (messageId to partialGrounding)
                    )
                }
            }
            val previousSaveJob = pendingPartialSavesByConversation[conversationId]
            val saveJob = viewModelScope.launch {
                previousSaveJob?.join()
                val res = repository.saveMessage(
                    ChatMessage(
                        id = messageId,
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
            pendingPartialSavesByConversation[conversationId] = saveJob
            saveJob.invokeOnCompletion {
                pendingPartialSavesByConversation.remove(conversationId, saveJob)
            }
        }
        _uiState.update {
            it.copy(
                isSending = false,
                isGenerating = false,
                streamingText = "",
                streamingGrounding = null,
                thinkingStages = emptyList()
            )
        }
    }

    private fun cancelActiveGeneration(): Long {
        val invalidatedToken = operationGate.forceInvalidate()
        generationJob?.cancel()
        generationJob = null
        return invalidatedToken
    }

    private suspend fun streamAssistantReply(
        token: Long,
        conversationId: String,
        referenceContext: String?,
        includeDeveloperIntroQuestion: Boolean,
        history: List<ContextTurn>,
        prompt: String,
        reasoningLevel: ReasoningLevel
    ) {
        try {
            var completedText: String? = null
            var latestAccumulated = ""
            var latestGrounding: WebGroundingInfo? = null
            val explicitWebSearch = aiProvider.supportsWebSearch(reasoningLevel) &&
                ThinkingStagePlanner.requiresExplicitWebSearch(prompt)

            aiProvider.streamReply(
                referenceContext = referenceContext,
                history = history,
                userPrompt = prompt,
                includeDeveloperIntroQuestion = includeDeveloperIntroQuestion && !explicitWebSearch,
                reasoningLevel = reasoningLevel
            ).collect { event ->
                if (!operationGate.isOwner(token)) return@collect
                when (event) {
                    is AiStreamEvent.Delta -> {
                        latestAccumulated = event.accumulatedText
                        latestGrounding = GroundingMetadataMerger.merge(latestGrounding, event.grounding)
                        val currentGrounding = latestGrounding
                        _uiState.update { state ->
                            if (operationGate.isOwner(token) && state.activeConversationId == conversationId) {
                                state.copy(
                                    streamingText = event.accumulatedText,
                                    streamingGrounding = currentGrounding
                                )
                            } else {
                                state
                            }
                        }
                    }
                    is AiStreamEvent.Completed -> {
                        completedText = event.fullText
                        latestGrounding = GroundingMetadataMerger.merge(latestGrounding, event.grounding)
                    }
                }
            }

            if (!operationGate.isOwner(token)) return

            val rawFinal = (completedText ?: latestAccumulated).trim()
            val finalGrounding = latestGrounding
            val usedWebSearch = explicitWebSearch || (finalGrounding?.hasUsedWebSearch == true)
            // Never append extra text (including DEVELOPER_INTRO_QUESTION) to web-search responses.
            val shouldAppendDevIntro = includeDeveloperIntroQuestion && !usedWebSearch

            var savedGroundingEntry: Pair<String, WebGroundingInfo>? = null
            if (rawFinal.isNotBlank()) {
                val finalText = if (shouldAppendDevIntro) {
                    if (rawFinal.contains(DefaultContextManager.DEVELOPER_INTRO_QUESTION, ignoreCase = true)) {
                        rawFinal
                    } else {
                        "$rawFinal\n\n${DefaultContextManager.DEVELOPER_INTRO_QUESTION}"
                    }
                } else {
                    rawFinal
                }

                val assistantMessageId = UUID.randomUUID().toString()
                // Save ONLY assistant text; never persist web sources or Google suggestions in Room/Firestore.
                val saveReplyResult = repository.saveMessage(
                    ChatMessage(
                        id = assistantMessageId,
                        conversationId = conversationId,
                        role = MessageRole.ASSISTANT,
                        content = finalText,
                        createdAt = System.currentTimeMillis()
                    )
                )
                if (saveReplyResult.isFailure) {
                    if (!operationGate.isOwner(token)) return
                    reportStorageFailure(R.string.error_storage_save_reply, saveReplyResult.exceptionOrNull())
                } else {
                    persistedCompletedReplyTokens.add(token)
                    if (finalGrounding?.hasVisibleContent == true) {
                        savedGroundingEntry = assistantMessageId to finalGrounding
                    }
                }
            }
            _uiState.update { state ->
                if (!operationGate.isOwner(token)) {
                    state
                } else {
                    state.copy(
                        isSending = false,
                        isGenerating = false,
                        streamingText = "",
                        streamingGrounding = null,
                        sessionGroundingByMessageId = if (savedGroundingEntry != null) {
                            state.sessionGroundingByMessageId + savedGroundingEntry
                        } else {
                            state.sessionGroundingByMessageId
                        },
                        thinkingStages = emptyList(),
                        generationError = null
                    )
                }
            }
            if (rawFinal.isNotBlank() && token in persistedCompletedReplyTokens && operationGate.isOwner(token)) {
                if (shouldAppendDevIntro) {
                    appPreferences.markDeveloperIntroPromptShown()
                    syncCapable?.syncPreferencesToCloud(
                        startupDestination = appPreferences.getStartupDestination(),
                        developerIntroShown = true
                    )
                }
                replyNotifier()
                scheduleAutoSummarization(conversationId)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: AiProviderException) {
            if (!operationGate.isOwner(token)) return
            errorLogger("AI provider error (${LogRedactor.summarizeThrowable(e)})")
            handleGenerationFailure(token, conversationId, e.message)
        } catch (e: Exception) {
            if (!operationGate.isOwner(token)) return
            errorLogger("Unexpected generation error (${LogRedactor.summarizeThrowable(e)})")
            handleGenerationFailure(token, conversationId, stringResolver(R.string.error_generic))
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
        val shouldRun = shouldAutoSummarizeConversation(
            validMessageCount = validMessages.size,
            totalChars = totalChars,
            hasExistingSummary = !conversation.summaryMemory.isNullOrBlank(),
            lastSummarizedValidCount = lastAutoSummarizedCountByConv[conversationId],
            minMessages = AUTO_SUMMARIZE_MIN_MESSAGES,
            charThreshold = AUTO_SUMMARIZE_CHAR_THRESHOLD,
            force = force
        )
        if (!shouldRun) return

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
                lastAutoSummarizedCountByConv[conversationId] = validMessages.size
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

    private suspend fun handleGenerationFailure(
        token: Long,
        conversationId: String,
        errorMessage: String
    ) {
        if (!operationGate.isOwner(token)) return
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
        if (!operationGate.isOwner(token)) return
        if (saveErrRes.isFailure) {
            reportStorageFailure(R.string.error_storage_save_reply, saveErrRes.exceptionOrNull())
        }
        _uiState.update { state ->
            if (!operationGate.isOwner(token)) {
                state
            } else {
                state.copy(
                    isSending = false,
                    isGenerating = false,
                    streamingText = "",
                    streamingGrounding = null,
                    thinkingStages = emptyList(),
                    generationError = errorMessage
                )
            }
        }
    }
}

class ChatViewModelFactory(
    private val application: Application,
    private val currentUser: FirebaseUser? = null
) : ViewModelProvider.Factory {
    @Suppress("UNCHECKED_CAST")
    override fun <T : ViewModel> create(modelClass: Class<T>): T {
        val repository: ConversationRepository = if (currentUser != null) {
            FirestoreConversationRepository(application, currentUser.uid)
        } else {
            val db = QelionDatabase.getInstance(application)
            RoomConversationRepository(db.conversationDao(), db.memoryFactDao())
        }
        val geminiProvider = FirebaseGeminiAiProvider(application)
        val qwenProvider = BackendQwenAiProvider(application)
        val isMediumBackendConfigured = BackendQwenAiProvider.isConfigured(application)
        val aiProvider = RoutedQelionAiProvider(
            context = application,
            geminiProvider = geminiProvider,
            mediumQwenProvider = qwenProvider,
            isSignedInProvider = { currentUser != null }
        )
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
            localDatabaseProvider = { QelionDatabase.getInstance(application) },
            isMediumBackendConfigured = isMediumBackendConfigured
        ) as T
    }
}
