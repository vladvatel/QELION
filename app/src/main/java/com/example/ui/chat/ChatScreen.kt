package com.example.ui.chat

import android.Manifest
import android.app.Activity
import android.content.Context
import android.content.ContextWrapper
import android.os.Build
import androidx.activity.compose.BackHandler
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.expandVertically
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.shrinkVertically
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxWithConstraints
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.WindowInsets
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.AddComment
import androidx.compose.material.icons.outlined.ArrowDownward
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.Code
import androidx.compose.material.icons.outlined.Description
import androidx.compose.material.icons.outlined.EditNote
import androidx.compose.material.icons.outlined.ErrorOutline
import androidx.compose.material.icons.outlined.Lightbulb
import androidx.compose.material.icons.outlined.Menu
import androidx.compose.material.icons.outlined.NotificationsActive
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.DrawerValue
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.ModalDrawerSheet
import androidx.compose.material3.ModalNavigationDrawer
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SmallFloatingActionButton
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.material3.VerticalDivider
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.material3.rememberDrawerState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.derivedStateOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.core.app.ActivityCompat
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import com.example.R
import com.example.core.notifications.QelionNotificationHelper
import com.example.domain.model.Conversation
import com.example.domain.model.MessageRole
import com.example.ui.components.AboutMemoryDialog
import com.example.ui.components.AuthUserSummary
import com.example.ui.components.ComposerBar
import com.example.ui.components.ConversationDrawerContent
import com.example.ui.components.DeleteCloudDataDialog
import com.example.ui.components.DeleteConversationDialog
import com.example.ui.components.DeveloperProfilesDialog
import com.example.ui.components.MessageItem
import com.example.ui.components.QelionBrandMark
import com.example.ui.components.RenameConversationDialog
import com.example.ui.components.SettingsDialog
import com.example.ui.components.StartupPreferenceDialog
import com.example.ui.components.StreamingAssistantItem
import com.example.ui.theme.QelionBlack
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionBlueMuted
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionErrorContainer
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionObsidian
import com.example.ui.theme.QelionSubtleDivider
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import kotlinx.coroutines.launch

private val SUPPORTED_DOCUMENT_MIME_TYPES = arrayOf("*/*")

@Composable
fun QelionApp(
    viewModel: ChatViewModel,
    currentUser: AuthUserSummary? = null,
    isSigningIn: Boolean = false,
    authError: String? = null,
    onDismissAuthError: () -> Unit = {},
    onSignInWithGoogle: () -> Unit = {},
    onSignOut: () -> Unit = {}
) {
    val uiState by viewModel.uiState.collectAsStateWithLifecycle()
    val scope = rememberCoroutineScope()
    val drawerState = rememberDrawerState(initialValue = DrawerValue.Closed)

    var renameTargetId by rememberSaveable { mutableStateOf<String?>(null) }
    var deleteTargetId by rememberSaveable { mutableStateOf<String?>(null) }
    var showAboutDialog by rememberSaveable { mutableStateOf(false) }
    var showSettingsDialog by rememberSaveable { mutableStateOf(false) }
    var showDeveloperProfilesDialog by rememberSaveable { mutableStateOf(false) }
    var showDeleteCloudDataDialog by rememberSaveable { mutableStateOf(false) }

    val renameTarget = remember(renameTargetId, uiState.conversations) {
        renameTargetId?.let { id -> uiState.conversations.firstOrNull { it.id == id } }
    }
    val deleteTarget = remember(deleteTargetId, uiState.conversations) {
        deleteTargetId?.let { id -> uiState.conversations.firstOrNull { it.id == id } }
    }

    val context = LocalContext.current
    val activity = remember(context) { context.findActivity() }

    val documentPickerLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocument()
    ) { uri ->
        if (uri != null) {
            viewModel.attachDocument(uri)
        }
    }

    val notificationPermissionLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.RequestPermission()
    ) { granted ->
        viewModel.markNotificationPermissionAsked()
        viewModel.dismissNotificationPrompt()
        if (granted) {
            QelionNotificationHelper.ensureChannel(context)
        }
    }

    val onAcceptNotificationPrompt: () -> Unit = {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (QelionNotificationHelper.hasNotificationPermission(context)) {
                QelionNotificationHelper.ensureChannel(context)
                viewModel.dismissNotificationPrompt()
            } else {
                val shouldOpenSettings = viewModel.hasAskedNotificationPermission() &&
                    activity != null &&
                    !ActivityCompat.shouldShowRequestPermissionRationale(
                        activity,
                        Manifest.permission.POST_NOTIFICATIONS
                    )
                if (shouldOpenSettings) {
                    QelionNotificationHelper.openAppNotificationSettings(context)
                    viewModel.dismissNotificationPrompt()
                } else {
                    viewModel.markNotificationPermissionAsked()
                    notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
                }
            }
        } else {
            if (!QelionNotificationHelper.hasNotificationPermission(context)) {
                QelionNotificationHelper.openAppNotificationSettings(context)
            } else {
                QelionNotificationHelper.ensureChannel(context)
            }
            viewModel.dismissNotificationPrompt()
        }
    }

    val activeBannerError = authError ?: uiState.syncError

    BoxWithConstraints(
        modifier = Modifier
            .fillMaxSize()
            .background(QelionBlack)
    ) {
        val isExpandedLayout = maxWidth >= 840.dp

        if (isExpandedLayout) {
            Row(modifier = Modifier.fillMaxSize()) {
                ConversationDrawerContent(
                    conversations = uiState.conversations,
                    activeConversationId = uiState.activeConversationId,
                    searchQuery = uiState.searchQuery,
                    currentUser = currentUser,
                    syncStatus = uiState.syncStatus,
                    isSigningIn = isSigningIn,
                    onSearchQueryChange = viewModel::updateSearchQuery,
                    onNewConversation = viewModel::startNewConversation,
                    onSelectConversation = viewModel::selectConversation,
                    onRenameRequest = { renameTargetId = it.id },
                    onDeleteRequest = { deleteTargetId = it.id },
                    onSignInClick = onSignInWithGoogle,
                    onSignOutClick = onSignOut,
                    onOpenSettings = { showSettingsDialog = true },
                    onOpenAbout = { showAboutDialog = true },
                    modifier = Modifier.width(300.dp)
                )
                VerticalDivider(color = QelionSubtleDivider)
                ChatWorkspace(
                    uiState = uiState,
                    isSignedIn = currentUser != null,
                    bannerError = activeBannerError,
                    onDismissBannerError = {
                        onDismissAuthError()
                        viewModel.dismissSyncError()
                    },
                    showDrawerToggle = false,
                    onOpenDrawer = {},
                    onNewConversation = viewModel::startNewConversation,
                    onInputChange = viewModel::updateInputText,
                    onSelectReasoningLevel = viewModel::selectReasoningLevel,
                    onAttachClick = { documentPickerLauncher.launch(SUPPORTED_DOCUMENT_MIME_TYPES) },
                    onRemoveAttachment = viewModel::removeAttachedDocument,
                    onDismissDocumentError = viewModel::dismissDocumentError,
                    onSendClick = { viewModel.sendMessage() },
                    onStopClick = viewModel::stopGeneration,
                    onRetryClick = viewModel::retryLastTurn,
                    onStarterPromptClick = { promptText, openDocPicker ->
                        if (openDocPicker) {
                            documentPickerLauncher.launch(SUPPORTED_DOCUMENT_MIME_TYPES)
                        } else {
                            viewModel.updateInputText(promptText)
                        }
                    },
                    onAcceptNotificationPrompt = onAcceptNotificationPrompt,
                    onDismissNotificationPrompt = viewModel::declineNotificationPrompt,
                    modifier = Modifier.weight(1f)
                )
            }
        } else {
            BackHandler(enabled = drawerState.isOpen) {
                scope.launch { drawerState.close() }
            }

            ModalNavigationDrawer(
                drawerState = drawerState,
                drawerContent = {
                    ModalDrawerSheet(
                        drawerContainerColor = QelionObsidian,
                        modifier = Modifier.width(308.dp)
                    ) {
                        ConversationDrawerContent(
                            conversations = uiState.conversations,
                            activeConversationId = uiState.activeConversationId,
                            searchQuery = uiState.searchQuery,
                            currentUser = currentUser,
                            syncStatus = uiState.syncStatus,
                            isSigningIn = isSigningIn,
                            onSearchQueryChange = viewModel::updateSearchQuery,
                            onNewConversation = {
                                viewModel.startNewConversation()
                                scope.launch { drawerState.close() }
                            },
                            onSelectConversation = { id ->
                                viewModel.selectConversation(id)
                                scope.launch { drawerState.close() }
                            },
                            onRenameRequest = { renameTargetId = it.id },
                            onDeleteRequest = { deleteTargetId = it.id },
                            onSignInClick = {
                                scope.launch { drawerState.close() }
                                onSignInWithGoogle()
                            },
                            onSignOutClick = {
                                scope.launch { drawerState.close() }
                                onSignOut()
                            },
                            onOpenSettings = {
                                scope.launch { drawerState.close() }
                                showSettingsDialog = true
                            },
                            onOpenAbout = {
                                scope.launch { drawerState.close() }
                                showAboutDialog = true
                            }
                        )
                    }
                }
            ) {
                ChatWorkspace(
                    uiState = uiState,
                    isSignedIn = currentUser != null,
                    bannerError = activeBannerError,
                    onDismissBannerError = {
                        onDismissAuthError()
                        viewModel.dismissSyncError()
                    },
                    showDrawerToggle = true,
                    onOpenDrawer = { scope.launch { drawerState.open() } },
                    onNewConversation = viewModel::startNewConversation,
                    onInputChange = viewModel::updateInputText,
                    onSelectReasoningLevel = viewModel::selectReasoningLevel,
                    onAttachClick = { documentPickerLauncher.launch(SUPPORTED_DOCUMENT_MIME_TYPES) },
                    onRemoveAttachment = viewModel::removeAttachedDocument,
                    onDismissDocumentError = viewModel::dismissDocumentError,
                    onSendClick = { viewModel.sendMessage() },
                    onStopClick = viewModel::stopGeneration,
                    onRetryClick = viewModel::retryLastTurn,
                    onStarterPromptClick = { promptText, openDocPicker ->
                        if (openDocPicker) {
                            documentPickerLauncher.launch(SUPPORTED_DOCUMENT_MIME_TYPES)
                        } else {
                            viewModel.updateInputText(promptText)
                        }
                    },
                    onAcceptNotificationPrompt = onAcceptNotificationPrompt,
                    onDismissNotificationPrompt = viewModel::declineNotificationPrompt,
                    modifier = Modifier.fillMaxSize()
                )
            }
        }
    }

    if (uiState.showStartupChoicePrompt) {
        StartupPreferenceDialog(
            initialDestination = uiState.startupDestination,
            onConfirm = viewModel::confirmInitialStartupChoice
        )
    }

    if (showSettingsDialog) {
        SettingsDialog(
            currentDestination = uiState.startupDestination,
            currentUser = currentUser,
            syncStatus = uiState.syncStatus,
            isSigningIn = isSigningIn,
            onSignInClick = onSignInWithGoogle,
            onSignOutClick = {
                showSettingsDialog = false
                onSignOut()
            },
            onDeleteCloudDataRequest = { showDeleteCloudDataDialog = true },
            onExploreProfilesClick = { showDeveloperProfilesDialog = true },
            onSelectDestination = viewModel::setStartupDestination,
            onDismiss = { showSettingsDialog = false }
        )
    }

    if (showDeveloperProfilesDialog) {
        DeveloperProfilesDialog(
            onDismiss = { showDeveloperProfilesDialog = false }
        )
    }

    if (showDeleteCloudDataDialog) {
        DeleteCloudDataDialog(
            isDeleting = uiState.isDeletingCloudData,
            errorMessage = uiState.syncError,
            onDismiss = {
                viewModel.dismissSyncError()
                showDeleteCloudDataDialog = false
            },
            onConfirm = {
                viewModel.deleteAllCloudData {
                    showDeleteCloudDataDialog = false
                    showSettingsDialog = false
                }
            }
        )
    }

    renameTarget?.let { conv ->
        RenameConversationDialog(
            conversation = conv,
            onDismiss = { renameTargetId = null },
            onConfirm = { newTitle ->
                viewModel.renameConversation(conv.id, newTitle)
                renameTargetId = null
            }
        )
    }

    deleteTarget?.let { conv ->
        DeleteConversationDialog(
            conversation = conv,
            onDismiss = { deleteTargetId = null },
            onConfirm = {
                viewModel.deleteConversation(conv.id)
                deleteTargetId = null
            }
        )
    }

    if (showAboutDialog) {
        AboutMemoryDialog(
            conversationsCount = uiState.conversations.size,
            memoryFacts = uiState.memoryFacts,
            activeConversationId = uiState.activeConversationId,
            activeConversationSummary = uiState.activeConversationSummary,
            canSummarizeActive = uiState.messages.count { !it.isError } >= 2,
            isSummarizingMemory = uiState.isSummarizingMemory,
            isSignedIn = currentUser != null,
            onAddMemoryFact = viewModel::addMemoryFact,
            onDeleteMemoryFact = viewModel::deleteMemoryFact,
            onRefreshSummary = viewModel::summarizeActiveConversation,
            onClearSummary = viewModel::clearActiveConversationSummary,
            onDismiss = { showAboutDialog = false }
        )
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
private fun ChatWorkspace(
    uiState: ChatUiState,
    isSignedIn: Boolean,
    bannerError: String?,
    onDismissBannerError: () -> Unit,
    showDrawerToggle: Boolean,
    onOpenDrawer: () -> Unit,
    onNewConversation: () -> Unit,
    onInputChange: (String) -> Unit,
    onSelectReasoningLevel: (com.example.domain.model.ReasoningLevel) -> Unit,
    onAttachClick: () -> Unit,
    onRemoveAttachment: () -> Unit,
    onDismissDocumentError: () -> Unit,
    onSendClick: () -> Unit,
    onStopClick: () -> Unit,
    onRetryClick: () -> Unit,
    onStarterPromptClick: (prompt: String, openDocPicker: Boolean) -> Unit,
    onAcceptNotificationPrompt: () -> Unit,
    onDismissNotificationPrompt: () -> Unit,
    modifier: Modifier = Modifier
) {
    val listState = rememberLazyListState()
    val scope = rememberCoroutineScope()
    val lastAssistantIndex = remember(uiState.messages) {
        uiState.messages.indexOfLast { it.role == MessageRole.ASSISTANT }
    }

    val isNearBottom by remember {
        derivedStateOf {
            val layoutInfo = listState.layoutInfo
            val totalItems = layoutInfo.totalItemsCount
            if (totalItems == 0) {
                true
            } else if (!listState.canScrollForward) {
                true
            } else {
                val lastVisible = layoutInfo.visibleItemsInfo.lastOrNull()
                lastVisible != null &&
                    lastVisible.index >= totalItems - 1 &&
                    (lastVisible.offset + lastVisible.size - layoutInfo.viewportEndOffset) <= 180
            }
        }
    }

    var previousMessageCount by remember { mutableIntStateOf(0) }
    var lastScrolledConversationId by remember { mutableStateOf<String?>(null) }

    LaunchedEffect(uiState.activeConversationId, uiState.messages.size, uiState.messages.firstOrNull()?.conversationId) {
        val activeId = uiState.activeConversationId
        val totalItems = uiState.messages.size + if (uiState.isGenerating) 1 else 0
        val loadedForActive = uiState.messages.isNotEmpty() &&
            (activeId == null || uiState.messages.first().conversationId == activeId)

        if (activeId != lastScrolledConversationId && totalItems == 0) {
            previousMessageCount = 0
            return@LaunchedEffect
        }

        val conversationChanged = activeId != lastScrolledConversationId && loadedForActive
        val messageAdded = uiState.messages.size > previousMessageCount
        val latestIsUser = uiState.messages.lastOrNull()?.role == MessageRole.USER

        if (conversationChanged) {
            lastScrolledConversationId = activeId
        }
        previousMessageCount = uiState.messages.size

        if (totalItems > 0 && (conversationChanged || (messageAdded && (latestIsUser || isNearBottom)))) {
            listState.animateScrollToItem(totalItems - 1)
        }
    }

    LaunchedEffect(uiState.streamingText) {
        if (uiState.isGenerating && uiState.streamingText.isNotEmpty() && isNearBottom && !listState.isScrollInProgress) {
            val totalItems = listState.layoutInfo.totalItemsCount
            if (totalItems > 0) {
                listState.scrollToItem(totalItems - 1, scrollOffset = Int.MAX_VALUE / 2)
            }
        }
    }

    Scaffold(
        modifier = modifier
            .fillMaxSize()
            .drawBehind {
                drawCircle(
                    brush = Brush.radialGradient(
                        colors = listOf(
                            QelionBlue.copy(alpha = 0.08f),
                            Color.Transparent
                        ),
                        center = Offset(size.width * 0.5f, size.height * 0.14f),
                        radius = size.maxDimension * 0.55f
                    )
                )
            },
        containerColor = Color.Transparent,
        contentWindowInsets = WindowInsets(0, 0, 0, 0),
        topBar = {
            Column {
                TopAppBar(
                    colors = TopAppBarDefaults.topAppBarColors(
                        containerColor = QelionBlack.copy(alpha = 0.92f),
                        titleContentColor = QelionTextPrimary
                    ),
                    navigationIcon = {
                        if (showDrawerToggle) {
                            IconButton(
                                onClick = onOpenDrawer,
                                modifier = Modifier
                                    .minimumInteractiveComponentSize()
                                    .testTag("open_history_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Outlined.Menu,
                                    contentDescription = stringResource(R.string.cd_open_history),
                                    tint = QelionTextPrimary
                                )
                            }
                        }
                    },
                    title = {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            if (!showDrawerToggle) {
                                QelionBrandMark(size = 22.dp)
                            }
                            Text(
                                text = uiState.activeConversationTitle
                                    ?: stringResource(R.string.app_name),
                                style = MaterialTheme.typography.titleMedium,
                                color = QelionTextPrimary,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis
                            )
                        }
                    },
                    actions = {
                        IconButton(
                            onClick = onNewConversation,
                            modifier = Modifier
                                .minimumInteractiveComponentSize()
                                .testTag("topbar_new_conversation_button")
                        ) {
                            Icon(
                                imageVector = Icons.Outlined.AddComment,
                                contentDescription = stringResource(R.string.cd_new_conversation),
                                tint = QelionBlueBright
                            )
                        }
                    }
                )
                HorizontalDivider(color = QelionSubtleDivider)
            }
        }
    ) { innerPadding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(innerPadding)
                .imePadding(),
            horizontalAlignment = Alignment.CenterHorizontally
        ) {
            if (!bannerError.isNullOrBlank()) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .widthIn(max = 820.dp)
                        .padding(horizontal = 16.dp, vertical = 8.dp)
                        .clip(RoundedCornerShape(12.dp))
                        .background(QelionErrorContainer)
                        .border(1.dp, QelionErrorRed.copy(alpha = 0.45f), RoundedCornerShape(12.dp))
                        .padding(start = 12.dp, end = 4.dp, top = 6.dp, bottom = 6.dp)
                        .testTag("workspace_sync_error_banner"),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    Icon(
                        imageVector = Icons.Outlined.ErrorOutline,
                        contentDescription = null,
                        tint = QelionErrorRed,
                        modifier = Modifier.size(18.dp)
                    )
                    Text(
                        text = bannerError,
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionTextPrimary,
                        modifier = Modifier.weight(1f)
                    )
                    IconButton(
                        onClick = onDismissBannerError,
                        modifier = Modifier.minimumInteractiveComponentSize()
                    ) {
                        Icon(
                            imageVector = Icons.Outlined.Close,
                            contentDescription = stringResource(R.string.action_close),
                            tint = QelionTextSecondary,
                            modifier = Modifier.size(16.dp)
                        )
                    }
                }
            }

            Box(
                modifier = Modifier
                    .weight(1f)
                    .fillMaxWidth()
                    .widthIn(max = 820.dp)
            ) {
                if (uiState.messages.isEmpty() && !uiState.isGenerating) {
                    EmptyConversationHero(
                        onStarterClick = onStarterPromptClick,
                        modifier = Modifier.fillMaxSize()
                    )
                } else {
                    LazyColumn(
                        state = listState,
                        modifier = Modifier
                            .fillMaxSize()
                            .testTag("messages_list"),
                        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 20.dp),
                        verticalArrangement = Arrangement.spacedBy(20.dp)
                    ) {
                        itemsIndexed(
                            items = uiState.messages,
                            key = { _, msg -> msg.id }
                        ) { index, message ->
                            MessageItem(
                                message = message,
                                isLastAssistantMessage = index == lastAssistantIndex,
                                onRetry = onRetryClick,
                                groundingInfo = uiState.sessionGroundingByMessageId[message.id]
                            )
                        }
                        if (uiState.isGenerating) {
                            item(key = "streaming_item") {
                                StreamingAssistantItem(
                                    streamingText = uiState.streamingText,
                                    thinkingStages = uiState.thinkingStages,
                                    groundingInfo = uiState.streamingGrounding
                                )
                            }
                        }
                    }

                    androidx.compose.animation.AnimatedVisibility(
                        visible = !isNearBottom,
                        enter = fadeIn(),
                        exit = fadeOut(),
                        modifier = Modifier
                            .align(Alignment.BottomEnd)
                            .padding(16.dp)
                    ) {
                        SmallFloatingActionButton(
                            onClick = {
                                scope.launch {
                                    val totalItems = listState.layoutInfo.totalItemsCount
                                    if (totalItems > 0) {
                                        listState.animateScrollToItem(totalItems - 1)
                                    }
                                }
                            },
                            shape = CircleShape,
                            containerColor = QelionCharcoalElevated,
                            contentColor = QelionBlueBright,
                            modifier = Modifier
                                .border(1.dp, QelionSurfaceBorder, CircleShape)
                                .testTag("scroll_to_bottom_button")
                        ) {
                            Icon(
                                imageVector = Icons.Outlined.ArrowDownward,
                                contentDescription = stringResource(R.string.cd_scroll_to_bottom)
                            )
                        }
                    }
                }
            }

            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .widthIn(max = 820.dp)
                    .navigationBarsPadding()
                    .padding(horizontal = 14.dp, vertical = 10.dp)
            ) {
                AnimatedVisibility(
                    visible = uiState.showNotificationPromptBar,
                    enter = fadeIn() + expandVertically(),
                    exit = fadeOut() + shrinkVertically()
                ) {
                    NotificationOptInBar(
                        onYesClick = onAcceptNotificationPrompt,
                        onNoClick = onDismissNotificationPrompt,
                        modifier = Modifier.padding(bottom = 8.dp)
                    )
                }

                ComposerBar(
                    inputText = uiState.inputText,
                    attachedDocument = uiState.attachedDocument,
                    isProcessingDocument = uiState.isProcessingDocument,
                    documentError = uiState.documentError,
                    isGenerating = uiState.isGenerating,
                    isSending = uiState.isSending,
                    selectedReasoningLevel = uiState.selectedReasoningLevel,
                    isSignedIn = isSignedIn,
                    isMediumBackendConfigured = uiState.isMediumBackendConfigured,
                    onInputTextChange = onInputChange,
                    onSelectReasoningLevel = onSelectReasoningLevel,
                    onAttachClick = onAttachClick,
                    onRemoveAttachment = onRemoveAttachment,
                    onDismissDocumentError = onDismissDocumentError,
                    onSendClick = onSendClick,
                    onStopClick = onStopClick
                )
            }
        }
    }
}

@Composable
private fun NotificationOptInBar(
    onYesClick: () -> Unit,
    onNoClick: () -> Unit,
    modifier: Modifier = Modifier
) {
    Row(
        modifier = modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(16.dp))
            .background(QelionCharcoalElevated)
            .border(1.dp, QelionBlue.copy(alpha = 0.45f), RoundedCornerShape(16.dp))
            .padding(start = 14.dp, end = 8.dp, top = 8.dp, bottom = 8.dp)
            .testTag("notification_opt_in_bar"),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Box(
            modifier = Modifier
                .size(32.dp)
                .clip(CircleShape)
                .background(QelionBlueContainer),
            contentAlignment = Alignment.Center
        ) {
            Icon(
                imageVector = Icons.Outlined.NotificationsActive,
                contentDescription = null,
                tint = QelionBlueBright,
                modifier = Modifier.size(18.dp)
            )
        }

        Text(
            text = stringResource(R.string.notification_prompt_question),
            style = MaterialTheme.typography.bodySmall.copy(fontWeight = FontWeight.Medium),
            color = QelionTextPrimary,
            modifier = Modifier.weight(1f)
        )

        TextButton(
            onClick = onNoClick,
            modifier = Modifier
                .minimumInteractiveComponentSize()
                .testTag("notification_opt_in_no_button")
        ) {
            Text(
                text = stringResource(R.string.action_no),
                color = QelionTextSecondary
            )
        }

        Button(
            onClick = onYesClick,
            colors = ButtonDefaults.buttonColors(
                containerColor = QelionBlue,
                contentColor = Color.White
            ),
            contentPadding = PaddingValues(horizontal = 14.dp, vertical = 6.dp),
            modifier = Modifier
                .minimumInteractiveComponentSize()
                .testTag("notification_opt_in_yes_button")
        ) {
            Text(
                text = stringResource(R.string.action_yes),
                fontWeight = FontWeight.SemiBold
            )
        }
    }
}

private tailrec fun Context.findActivity(): Activity? = when (this) {
    is Activity -> this
    is ContextWrapper -> baseContext.findActivity()
    else -> null
}

@Composable
private fun EmptyConversationHero(
    onStarterClick: (prompt: String, openDocPicker: Boolean) -> Unit,
    modifier: Modifier = Modifier
) {
    Column(
        modifier = modifier
            .verticalScroll(rememberScrollState())
            .padding(horizontal = 24.dp, vertical = 32.dp)
            .testTag("empty_state_hero"),
        horizontalAlignment = Alignment.CenterHorizontally,
        verticalArrangement = Arrangement.Center
    ) {
        QelionBrandMark(size = 56.dp)
        Spacer(modifier = Modifier.height(18.dp))
        Text(
            text = stringResource(R.string.empty_greeting),
            style = MaterialTheme.typography.displaySmall,
            color = QelionTextPrimary,
            textAlign = TextAlign.Center
        )
        Spacer(modifier = Modifier.height(10.dp))
        Box(
            modifier = Modifier
                .clip(RoundedCornerShape(12.dp))
                .background(
                    Brush.horizontalGradient(
                        colors = listOf(QelionBlueMuted, QelionBlueContainer)
                    )
                )
                .border(1.dp, QelionBlue.copy(alpha = 0.65f), RoundedCornerShape(12.dp))
                .padding(horizontal = 14.dp, vertical = 6.dp)
                .testTag("empty_state_developer_badge")
        ) {
            Text(
                text = stringResource(R.string.brand_subtitle),
                style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.Medium),
                color = QelionTextPrimary,
                textAlign = TextAlign.Center
            )
        }
        Spacer(modifier = Modifier.height(28.dp))

        Column(
            modifier = Modifier.widthIn(max = 560.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp)
        ) {
            val s1Title = stringResource(R.string.suggestion_1_title)
            val s1Display = stringResource(R.string.suggestion_1_display)
            val s1Prompt = stringResource(R.string.suggestion_1_prompt)

            val s2Title = stringResource(R.string.suggestion_2_title)
            val s2Display = stringResource(R.string.suggestion_2_display)

            val s3Title = stringResource(R.string.suggestion_3_title)
            val s3Display = stringResource(R.string.suggestion_3_display)
            val s3Prompt = stringResource(R.string.suggestion_3_prompt)

            val s4Title = stringResource(R.string.suggestion_4_title)
            val s4Display = stringResource(R.string.suggestion_4_display)
            val s4Prompt = stringResource(R.string.suggestion_4_prompt)

            StarterCard(
                icon = Icons.Outlined.Lightbulb,
                title = s1Title,
                subtitle = s1Display,
                onClick = { onStarterClick(s1Prompt, false) },
                testTag = "starter_card_1"
            )
            StarterCard(
                icon = Icons.Outlined.Description,
                title = s2Title,
                subtitle = s2Display,
                onClick = { onStarterClick("", true) },
                testTag = "starter_card_2"
            )
            StarterCard(
                icon = Icons.Outlined.EditNote,
                title = s3Title,
                subtitle = s3Display,
                onClick = { onStarterClick(s3Prompt, false) },
                testTag = "starter_card_3"
            )
            StarterCard(
                icon = Icons.Outlined.Code,
                title = s4Title,
                subtitle = s4Display,
                onClick = { onStarterClick(s4Prompt, false) },
                testTag = "starter_card_4"
            )
        }
    }
}

@Composable
private fun StarterCard(
    icon: ImageVector,
    title: String,
    subtitle: String,
    onClick: () -> Unit,
    testTag: String
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(16.dp))
            .background(QelionCharcoal)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(16.dp))
            .clickable(onClick = onClick)
            .padding(horizontal = 16.dp, vertical = 14.dp)
            .testTag(testTag),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        Icon(
            imageVector = icon,
            contentDescription = null,
            tint = QelionBlueBright,
            modifier = Modifier.size(22.dp)
        )
        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = title,
                style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                color = QelionTextPrimary
            )
            Spacer(modifier = Modifier.height(2.dp))
            Text(
                text = subtitle,
                style = MaterialTheme.typography.bodySmall,
                color = QelionTextSecondary,
                maxLines = 2,
                overflow = TextOverflow.Ellipsis
            )
        }
    }
}
