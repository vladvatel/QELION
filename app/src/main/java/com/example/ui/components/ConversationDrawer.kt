package com.example.ui.components

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Add
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.Edit
import androidx.compose.material.icons.outlined.Info
import androidx.compose.material.icons.outlined.MoreVert
import androidx.compose.material.icons.outlined.Search
import androidx.compose.material.icons.outlined.Settings
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.DropdownMenu
import androidx.compose.material3.DropdownMenuItem
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.R
import com.example.domain.model.Conversation
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionObsidian
import com.example.ui.theme.QelionSubtleDivider
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary
import java.util.Calendar

@Composable
fun ConversationDrawerContent(
    conversations: List<Conversation>,
    activeConversationId: String?,
    searchQuery: String,
    currentUser: AuthUserSummary?,
    syncStatus: CloudSyncStatus,
    isSigningIn: Boolean,
    onSearchQueryChange: (String) -> Unit,
    onNewConversation: () -> Unit,
    onSelectConversation: (String) -> Unit,
    onRenameRequest: (Conversation) -> Unit,
    onDeleteRequest: (Conversation) -> Unit,
    onSignInClick: () -> Unit,
    onSignOutClick: () -> Unit,
    onOpenSettings: () -> Unit,
    onOpenAbout: () -> Unit,
    modifier: Modifier = Modifier
) {
    val filtered = remember(conversations, searchQuery) {
        val q = searchQuery.trim()
        if (q.isEmpty()) conversations
        else conversations.filter { it.title.contains(q, ignoreCase = true) }
    }

    val grouped = remember(filtered) { groupConversationsByDate(filtered) }

    Column(
        modifier = modifier
            .fillMaxHeight()
            .background(QelionObsidian)
            .statusBarsPadding()
            .navigationBarsPadding()
            .padding(horizontal = 14.dp, vertical = 12.dp)
    ) {
        // Brand Header
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 4.dp, vertical = 6.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                QelionBrandMark(size = 28.dp)
                Column {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(6.dp)
                    ) {
                        Text(
                            text = stringResource(R.string.app_name),
                            style = MaterialTheme.typography.titleMedium.copy(fontWeight = FontWeight.Bold),
                            color = QelionTextPrimary
                        )
                        Box(
                            modifier = Modifier
                                .clip(RoundedCornerShape(6.dp))
                                .background(QelionBlueContainer)
                                .padding(horizontal = 6.dp, vertical = 2.dp)
                        ) {
                            Text(
                                text = stringResource(R.string.app_version),
                                style = MaterialTheme.typography.labelSmall,
                                color = QelionBlueBright
                            )
                        }
                    }
                    Text(
                        text = stringResource(R.string.brand_subtitle),
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionTextTertiary
                    )
                }
            }
        }

        Spacer(modifier = Modifier.height(12.dp))

        // New Conversation Button
        Button(
            onClick = onNewConversation,
            colors = ButtonDefaults.buttonColors(
                containerColor = QelionBlueContainer,
                contentColor = QelionBlueBright
            ),
            shape = RoundedCornerShape(14.dp),
            contentPadding = PaddingValues(horizontal = 14.dp, vertical = 12.dp),
            modifier = Modifier
                .fillMaxWidth()
                .border(1.dp, QelionBlue.copy(alpha = 0.35f), RoundedCornerShape(14.dp))
                .testTag("drawer_new_conversation_button")
        ) {
            Icon(
                imageVector = Icons.Outlined.Add,
                contentDescription = null,
                modifier = Modifier.size(18.dp)
            )
            Spacer(modifier = Modifier.width(8.dp))
            Text(
                text = stringResource(R.string.action_new_conversation),
                style = MaterialTheme.typography.labelLarge
            )
        }

        Spacer(modifier = Modifier.height(12.dp))

        // Search input
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(12.dp))
                .background(QelionCharcoal)
                .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
                .padding(horizontal = 12.dp, vertical = 10.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Icon(
                imageVector = Icons.Outlined.Search,
                contentDescription = null,
                tint = QelionTextTertiary,
                modifier = Modifier.size(18.dp)
            )
            Spacer(modifier = Modifier.width(8.dp))
            Box(modifier = Modifier.weight(1f)) {
                if (searchQuery.isEmpty()) {
                    Text(
                        text = stringResource(R.string.history_search_hint),
                        style = MaterialTheme.typography.bodyMedium,
                        color = QelionTextTertiary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                }
                BasicTextField(
                    value = searchQuery,
                    onValueChange = onSearchQueryChange,
                    singleLine = true,
                    textStyle = MaterialTheme.typography.bodyMedium.copy(color = QelionTextPrimary),
                    cursorBrush = SolidColor(QelionBlueBright),
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("history_search_input")
                )
            }
            if (searchQuery.isNotEmpty()) {
                Icon(
                    imageVector = Icons.Outlined.Close,
                    contentDescription = stringResource(R.string.action_close),
                    tint = QelionTextSecondary,
                    modifier = Modifier
                        .size(18.dp)
                        .clickable { onSearchQueryChange("") }
                )
            }
        }

        Spacer(modifier = Modifier.height(14.dp))

        Text(
            text = stringResource(R.string.history_title),
            style = MaterialTheme.typography.labelMedium,
            color = QelionTextTertiary,
            modifier = Modifier.padding(horizontal = 4.dp)
        )

        Spacer(modifier = Modifier.height(6.dp))

        if (filtered.isEmpty()) {
            Box(
                modifier = Modifier
                    .weight(1f)
                    .fillMaxWidth()
                    .padding(16.dp),
                contentAlignment = Alignment.Center
            ) {
                Text(
                    text = if (conversations.isEmpty()) {
                        stringResource(R.string.history_empty)
                    } else {
                        stringResource(R.string.history_no_results)
                    },
                    style = MaterialTheme.typography.bodyMedium,
                    color = QelionTextTertiary
                )
            }
        } else {
            LazyColumn(
                modifier = Modifier
                    .weight(1f)
                    .fillMaxWidth(),
                verticalArrangement = Arrangement.spacedBy(4.dp)
            ) {
                grouped.forEach { (groupLabelRes, itemsInGroup) ->
                    item(key = "header_$groupLabelRes") {
                        Text(
                            text = stringResource(groupLabelRes),
                            style = MaterialTheme.typography.labelSmall,
                            color = QelionTextTertiary,
                            modifier = Modifier.padding(start = 6.dp, top = 10.dp, bottom = 4.dp)
                        )
                    }
                    items(itemsInGroup, key = { it.id }) { conversation ->
                        ConversationHistoryItem(
                            conversation = conversation,
                            isActive = conversation.id == activeConversationId,
                            onSelect = { onSelectConversation(conversation.id) },
                            onRename = { onRenameRequest(conversation) },
                            onDelete = { onDeleteRequest(conversation) }
                        )
                    }
                }
            }
        }

        HorizontalDivider(color = QelionSubtleDivider, modifier = Modifier.padding(vertical = 8.dp))

        AccountStatusCard(
            user = currentUser,
            syncStatus = syncStatus,
            isSigningIn = isSigningIn,
            onSignInClick = onSignInClick,
            onSignOutClick = onSignOutClick,
            compact = true
        )

        Spacer(modifier = Modifier.height(6.dp))

        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(12.dp))
                .clickable(onClick = onOpenSettings)
                .minimumInteractiveComponentSize()
                .padding(horizontal = 10.dp, vertical = 10.dp)
                .testTag("settings_button"),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(10.dp)
        ) {
            Icon(
                imageVector = Icons.Outlined.Settings,
                contentDescription = null,
                tint = QelionTextSecondary,
                modifier = Modifier.size(18.dp)
            )
            Text(
                text = stringResource(R.string.action_settings),
                style = MaterialTheme.typography.bodyMedium,
                color = QelionTextSecondary
            )
        }

        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(12.dp))
                .clickable(onClick = onOpenAbout)
                .minimumInteractiveComponentSize()
                .padding(horizontal = 10.dp, vertical = 10.dp)
                .testTag("about_memory_button"),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(10.dp)
        ) {
            Icon(
                imageVector = Icons.Outlined.Info,
                contentDescription = null,
                tint = QelionTextSecondary,
                modifier = Modifier.size(18.dp)
            )
            Text(
                text = stringResource(R.string.action_about_memory),
                style = MaterialTheme.typography.bodyMedium,
                color = QelionTextSecondary
            )
        }
    }
}

@Composable
private fun ConversationHistoryItem(
    conversation: Conversation,
    isActive: Boolean,
    onSelect: () -> Unit,
    onRename: () -> Unit,
    onDelete: () -> Unit
) {
    var menuExpanded by remember { mutableStateOf(false) }

    Row(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(12.dp))
            .background(if (isActive) QelionCharcoalElevated else QelionObsidian)
            .then(
                if (isActive) {
                    Modifier.border(1.dp, QelionBlue.copy(alpha = 0.4f), RoundedCornerShape(12.dp))
                } else {
                    Modifier
                }
            )
            .clickable(onClick = onSelect)
            .padding(start = 10.dp, end = 2.dp, top = 2.dp, bottom = 2.dp)
            .testTag("conversation_item_${conversation.id}"),
        verticalAlignment = Alignment.CenterVertically
    ) {
        Box(
            modifier = Modifier
                .width(3.dp)
                .height(18.dp)
                .clip(RoundedCornerShape(2.dp))
                .background(if (isActive) QelionBlue else QelionObsidian)
        )
        Spacer(modifier = Modifier.width(8.dp))
        Text(
            text = conversation.title,
            style = MaterialTheme.typography.bodyMedium.copy(
                fontWeight = if (isActive) FontWeight.SemiBold else FontWeight.Normal
            ),
            color = if (isActive) QelionTextPrimary else QelionTextSecondary,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
            modifier = Modifier
                .weight(1f)
                .padding(vertical = 10.dp)
        )

        Box {
            IconButton(
                onClick = { menuExpanded = true },
                modifier = Modifier
                    .minimumInteractiveComponentSize()
                    .testTag("conversation_menu_${conversation.id}")
            ) {
                Icon(
                    imageVector = Icons.Outlined.MoreVert,
                    contentDescription = stringResource(R.string.cd_conversation_options),
                    tint = QelionTextTertiary,
                    modifier = Modifier.size(18.dp)
                )
            }
            DropdownMenu(
                expanded = menuExpanded,
                onDismissRequest = { menuExpanded = false },
                containerColor = QelionCharcoalElevated
            ) {
                DropdownMenuItem(
                    text = { Text(stringResource(R.string.action_rename), color = QelionTextPrimary) },
                    leadingIcon = {
                        Icon(
                            imageVector = Icons.Outlined.Edit,
                            contentDescription = null,
                            tint = QelionTextSecondary
                        )
                    },
                    onClick = {
                        menuExpanded = false
                        onRename()
                    }
                )
                DropdownMenuItem(
                    text = { Text(stringResource(R.string.action_delete), color = QelionErrorRed) },
                    leadingIcon = {
                        Icon(
                            imageVector = Icons.Outlined.DeleteOutline,
                            contentDescription = null,
                            tint = QelionErrorRed
                        )
                    },
                    onClick = {
                        menuExpanded = false
                        onDelete()
                    }
                )
            }
        }
    }
}

private fun groupConversationsByDate(
    conversations: List<Conversation>
): List<Pair<Int, List<Conversation>>> {
    val cal = Calendar.getInstance()
    cal.set(Calendar.HOUR_OF_DAY, 0)
    cal.set(Calendar.MINUTE, 0)
    cal.set(Calendar.SECOND, 0)
    cal.set(Calendar.MILLISECOND, 0)
    val startOfToday = cal.timeInMillis
    val startOfYesterday = startOfToday - 24L * 60L * 60L * 1000L
    val startOfWeek = startOfToday - 7L * 24L * 60L * 60L * 1000L

    val today = mutableListOf<Conversation>()
    val yesterday = mutableListOf<Conversation>()
    val lastWeek = mutableListOf<Conversation>()
    val older = mutableListOf<Conversation>()

    conversations.forEach { conv ->
        when {
            conv.updatedAt >= startOfToday -> today.add(conv)
            conv.updatedAt >= startOfYesterday -> yesterday.add(conv)
            conv.updatedAt >= startOfWeek -> lastWeek.add(conv)
            else -> older.add(conv)
        }
    }

    return buildList {
        if (today.isNotEmpty()) add(R.string.history_group_today to today)
        if (yesterday.isNotEmpty()) add(R.string.history_group_yesterday to yesterday)
        if (lastWeek.isNotEmpty()) add(R.string.history_group_last_week to lastWeek)
        if (older.isNotEmpty()) add(R.string.history_group_older to older)
    }
}
