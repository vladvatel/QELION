package com.example.ui.components

import androidx.activity.compose.BackHandler
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.OpenInNew
import androidx.compose.material.icons.outlined.Add
import androidx.compose.material.icons.outlined.AlternateEmail
import androidx.compose.material.icons.outlined.Campaign
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.Language
import androidx.compose.material.icons.outlined.PlayCircle
import androidx.compose.material.icons.outlined.Public
import androidx.compose.material.icons.outlined.Refresh
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.RadioButton
import androidx.compose.material3.RadioButtonDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import com.example.data.memory.PromptSecurityFormatter
import com.example.R
import com.example.data.local.StartupDestination
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionCyanAccent
import com.example.ui.theme.QelionErrorContainer
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionSubtleDivider
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary

@Composable
fun QelionBrandMark(
    size: Dp = 32.dp,
    modifier: Modifier = Modifier
) {
    Canvas(modifier = modifier.size(size)) {
        val strokeWidth = this.size.minDimension * 0.12f
        val radius = (this.size.minDimension - strokeWidth) * 0.42f
        val center = Offset(this.size.width / 2f, this.size.height / 2f)

        drawCircle(
            brush = Brush.linearGradient(listOf(QelionBlue, QelionCyanAccent)),
            radius = radius,
            center = center,
            style = Stroke(width = strokeWidth)
        )
        drawLine(
            brush = Brush.linearGradient(listOf(QelionBlue, QelionBlueBright)),
            start = Offset(center.x + radius * 0.45f, center.y + radius * 0.45f),
            end = Offset(center.x + radius * 1.05f, center.y + radius * 1.05f),
            strokeWidth = strokeWidth,
            cap = StrokeCap.Round
        )
        drawCircle(
            color = QelionBlueBright,
            radius = strokeWidth * 0.65f,
            center = center
        )
    }
}

@Composable
fun RenameConversationDialog(
    conversation: Conversation,
    onDismiss: () -> Unit,
    onConfirm: (String) -> Unit
) {
    var title by remember(conversation.id) { mutableStateOf(conversation.title) }
    BackHandler(onBack = onDismiss)

    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.dialog_rename_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            OutlinedTextField(
                value = title,
                onValueChange = { title = it },
                singleLine = true,
                label = { Text(stringResource(R.string.dialog_rename_hint)) },
                colors = OutlinedTextFieldDefaults.colors(
                    focusedBorderColor = QelionBlue,
                    unfocusedBorderColor = QelionSurfaceBorder,
                    focusedTextColor = QelionTextPrimary,
                    unfocusedTextColor = QelionTextPrimary,
                    focusedLabelColor = QelionBlueBright,
                    unfocusedLabelColor = QelionTextSecondary
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .testTag("rename_input")
            )
        },
        confirmButton = {
            Button(
                onClick = { onConfirm(title) },
                enabled = title.trim().isNotEmpty(),
                colors = ButtonDefaults.buttonColors(containerColor = QelionBlue),
                modifier = Modifier.testTag("rename_confirm_button")
            ) {
                Text(stringResource(R.string.action_save))
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text(stringResource(R.string.action_cancel), color = QelionTextSecondary)
            }
        }
    )
}

@Composable
fun DeleteConversationDialog(
    conversation: Conversation,
    onDismiss: () -> Unit,
    onConfirm: () -> Unit
) {
    BackHandler(onBack = onDismiss)

    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.dialog_delete_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Text(
                text = stringResource(R.string.dialog_delete_message, conversation.title),
                style = MaterialTheme.typography.bodyMedium,
                color = QelionTextSecondary
            )
        },
        confirmButton = {
            Button(
                onClick = onConfirm,
                colors = ButtonDefaults.buttonColors(
                    containerColor = QelionErrorRed,
                    contentColor = QelionTextPrimary
                ),
                modifier = Modifier.testTag("delete_confirm_button")
            ) {
                Text(stringResource(R.string.action_delete))
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text(stringResource(R.string.action_cancel), color = QelionTextSecondary)
            }
        }
    )
}

@Composable
fun AboutMemoryDialog(
    conversationsCount: Int,
    memoryFacts: List<MemoryFact>,
    activeConversationId: String?,
    activeConversationSummary: String?,
    canSummarizeActive: Boolean,
    isSummarizingMemory: Boolean,
    onAddMemoryFact: (key: String, value: String, onSuccess: () -> Unit) -> Unit,
    onDeleteMemoryFact: (factId: String) -> Unit,
    onRefreshSummary: () -> Unit,
    onClearSummary: () -> Unit,
    onDismiss: () -> Unit,
    isSignedIn: Boolean = false
) {
    BackHandler(onBack = onDismiss)
    var factKey by remember { mutableStateOf("") }
    var factValue by remember { mutableStateOf("") }

    val maxFacts = PromptSecurityFormatter.MAX_MEMORY_FACTS
    val trimmedKey = factKey.trim()
    val trimmedValue = factValue.trim()
    val replacesExistingFact = remember(memoryFacts, trimmedKey) {
        trimmedKey.isNotEmpty() && memoryFacts.any { it.key.trim().equals(trimmedKey, ignoreCase = true) }
    }
    val isAtOrOverLimit = memoryFacts.size >= maxFacts
    val canSubmitFact = trimmedKey.isNotEmpty() &&
        trimmedValue.isNotEmpty() &&
        (!isAtOrOverLimit || replacesExistingFact)

    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.about_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 460.dp)
                    .verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                // Long-term memory facts section
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        text = stringResource(R.string.memory_facts_section_title),
                        style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                        color = QelionBlueBright
                    )
                    Text(
                        text = stringResource(R.string.memory_facts_counter, memoryFacts.size, maxFacts),
                        style = MaterialTheme.typography.labelSmall,
                        color = if (isAtOrOverLimit) QelionErrorRed else QelionTextSecondary,
                        modifier = Modifier.testTag("memory_facts_counter_text")
                    )
                }

                Text(
                    text = when {
                        memoryFacts.size > maxFacts -> stringResource(
                            R.string.memory_facts_limit_exceeded,
                            memoryFacts.size,
                            maxFacts
                        )
                        memoryFacts.size == maxFacts -> stringResource(
                            R.string.memory_facts_limit_reached,
                            maxFacts
                        )
                        else -> stringResource(R.string.memory_facts_limit_info, maxFacts)
                    },
                    style = MaterialTheme.typography.bodySmall,
                    color = if (isAtOrOverLimit) QelionErrorRed else QelionTextSecondary,
                    modifier = Modifier.testTag("memory_facts_limit_notice")
                )

                if (memoryFacts.isEmpty()) {
                    Text(
                        text = stringResource(R.string.memory_facts_empty),
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionTextSecondary
                    )
                } else {
                    Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                        memoryFacts.forEach { fact ->
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(10.dp))
                                    .background(QelionCharcoal)
                                    .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(10.dp))
                                    .padding(start = 10.dp, end = 2.dp, top = 6.dp, bottom = 6.dp),
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(
                                        text = fact.key,
                                        style = MaterialTheme.typography.labelMedium,
                                        color = QelionBlueBright
                                    )
                                    Text(
                                        text = fact.value,
                                        style = MaterialTheme.typography.bodySmall,
                                        color = QelionTextPrimary
                                    )
                                }
                                IconButton(
                                    onClick = { onDeleteMemoryFact(fact.id) },
                                    modifier = Modifier
                                        .minimumInteractiveComponentSize()
                                        .testTag("delete_memory_fact_${fact.id}")
                                ) {
                                    Icon(
                                        imageVector = Icons.Outlined.DeleteOutline,
                                        contentDescription = stringResource(R.string.cd_delete_memory_fact),
                                        tint = QelionTextSecondary,
                                        modifier = Modifier.size(18.dp)
                                    )
                                }
                            }
                        }
                    }
                }

                // Add memory fact form
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(12.dp))
                        .background(QelionCharcoal.copy(alpha = 0.7f))
                        .border(1.dp, QelionSubtleDivider, RoundedCornerShape(12.dp))
                        .padding(10.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    OutlinedTextField(
                        value = factKey,
                        onValueChange = { factKey = it },
                        singleLine = true,
                        placeholder = {
                            Text(
                                text = stringResource(R.string.memory_fact_key_hint),
                                style = MaterialTheme.typography.bodySmall,
                                color = QelionTextTertiary
                            )
                        },
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = QelionBlue,
                            unfocusedBorderColor = QelionSurfaceBorder,
                            focusedTextColor = QelionTextPrimary,
                            unfocusedTextColor = QelionTextPrimary
                        ),
                        modifier = Modifier
                            .fillMaxWidth()
                            .testTag("memory_fact_key_input")
                    )
                    OutlinedTextField(
                        value = factValue,
                        onValueChange = { factValue = it },
                        maxLines = 3,
                        placeholder = {
                            Text(
                                text = stringResource(R.string.memory_fact_value_hint),
                                style = MaterialTheme.typography.bodySmall,
                                color = QelionTextTertiary
                            )
                        },
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = QelionBlue,
                            unfocusedBorderColor = QelionSurfaceBorder,
                            focusedTextColor = QelionTextPrimary,
                            unfocusedTextColor = QelionTextPrimary
                        ),
                        modifier = Modifier
                            .fillMaxWidth()
                            .testTag("memory_fact_value_input")
                    )
                    Button(
                        onClick = {
                            onAddMemoryFact(factKey, factValue) {
                                factKey = ""
                                factValue = ""
                            }
                        },
                        enabled = canSubmitFact,
                        colors = ButtonDefaults.buttonColors(
                            containerColor = QelionBlueContainer,
                            contentColor = QelionBlueBright
                        ),
                        modifier = Modifier
                            .fillMaxWidth()
                            .testTag("memory_fact_save_button")
                    ) {
                        Icon(
                            imageVector = Icons.Outlined.Add,
                            contentDescription = null,
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.size(6.dp))
                        Text(
                            stringResource(
                                if (replacesExistingFact) R.string.memory_fact_update else R.string.memory_fact_add
                            )
                        )
                    }
                }

                // Active conversation summary section
                if (activeConversationId != null) {
                    HorizontalDivider(color = QelionSubtleDivider)
                    Text(
                        text = stringResource(R.string.memory_summary_section_title),
                        style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                        color = QelionBlueBright
                    )
                    if (!activeConversationSummary.isNullOrBlank()) {
                        Text(
                            text = activeConversationSummary,
                            style = MaterialTheme.typography.bodySmall,
                            color = QelionTextPrimary,
                            modifier = Modifier
                                .fillMaxWidth()
                                .clip(RoundedCornerShape(10.dp))
                                .background(QelionCharcoal)
                                .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(10.dp))
                                .padding(10.dp)
                        )
                    } else {
                        Text(
                            text = stringResource(R.string.memory_summary_empty),
                            style = MaterialTheme.typography.bodySmall,
                            color = QelionTextSecondary
                        )
                    }
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(8.dp)
                    ) {
                        OutlinedButton(
                            onClick = onRefreshSummary,
                            enabled = canSummarizeActive && !isSummarizingMemory,
                            modifier = Modifier
                                .weight(1f)
                                .testTag("refresh_summary_button")
                        ) {
                            if (isSummarizingMemory) {
                                CircularProgressIndicator(
                                    modifier = Modifier.size(14.dp),
                                    strokeWidth = 2.dp,
                                    color = QelionBlueBright
                                )
                            } else {
                                Icon(
                                    imageVector = Icons.Outlined.Refresh,
                                    contentDescription = null,
                                    modifier = Modifier.size(15.dp)
                                )
                            }
                            Spacer(modifier = Modifier.size(6.dp))
                            Text(
                                text = stringResource(R.string.memory_summary_refresh),
                                style = MaterialTheme.typography.labelMedium
                            )
                        }
                        if (!activeConversationSummary.isNullOrBlank()) {
                            TextButton(
                                onClick = onClearSummary,
                                modifier = Modifier.testTag("clear_summary_button")
                            ) {
                                Text(
                                    text = stringResource(R.string.memory_summary_clear),
                                    color = QelionErrorRed,
                                    style = MaterialTheme.typography.labelMedium
                                )
                            }
                        }
                    }
                }

                HorizontalDivider(color = QelionSubtleDivider)
                InfoRow(
                    label = stringResource(R.string.about_developer_label),
                    value = stringResource(R.string.about_developer_value)
                )
                InfoRow(
                    label = stringResource(R.string.about_model_label),
                    value = stringResource(R.string.about_model_value)
                )
                InfoRow(
                    label = stringResource(R.string.about_storage_label),
                    value = stringResource(
                        if (isSignedIn) R.string.about_storage_value_cloud else R.string.about_storage_value_local
                    )
                )
                InfoRow(
                    label = stringResource(R.string.about_formats_label),
                    value = stringResource(R.string.about_formats_value)
                )
                InfoRow(
                    label = stringResource(R.string.about_memory_label),
                    value = stringResource(R.string.about_memory_value, conversationsCount, memoryFacts.size)
                )
            }
        },
        confirmButton = {
            TextButton(
                onClick = onDismiss,
                modifier = Modifier.testTag("about_close_button")
            ) {
                Text(stringResource(R.string.action_close), color = QelionBlueBright)
            }
        }
    )
}

@Composable
fun SettingsDialog(
    currentDestination: StartupDestination,
    currentUser: AuthUserSummary?,
    syncStatus: CloudSyncStatus,
    isSigningIn: Boolean,
    onSignInClick: () -> Unit,
    onSignOutClick: () -> Unit,
    onDeleteCloudDataRequest: () -> Unit,
    onExploreProfilesClick: () -> Unit = {},
    onSelectDestination: (StartupDestination) -> Unit,
    onDismiss: () -> Unit
) {
    BackHandler(onBack = onDismiss)

    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.settings_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 460.dp)
                    .verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Text(
                    text = stringResource(R.string.auth_account_section),
                    style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionBlueBright
                )
                AccountStatusCard(
                    user = currentUser,
                    syncStatus = syncStatus,
                    isSigningIn = isSigningIn,
                    onSignInClick = onSignInClick,
                    onSignOutClick = onSignOutClick,
                    onDeleteCloudDataClick = if (currentUser != null) onDeleteCloudDataRequest else null,
                    compact = false
                )

                HorizontalDivider(color = QelionSubtleDivider)

                Text(
                    text = stringResource(R.string.settings_startup_section),
                    style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionBlueBright
                )
                StartupOptionRow(
                    title = stringResource(R.string.settings_startup_new_chat),
                    description = stringResource(R.string.settings_startup_new_chat_desc),
                    selected = currentDestination == StartupDestination.NEW_CHAT,
                    onClick = { onSelectDestination(StartupDestination.NEW_CHAT) },
                    testTag = "settings_startup_new_chat"
                )
                StartupOptionRow(
                    title = stringResource(R.string.settings_startup_last_chat),
                    description = stringResource(R.string.settings_startup_last_chat_desc),
                    selected = currentDestination == StartupDestination.LAST_CONVERSATION,
                    onClick = { onSelectDestination(StartupDestination.LAST_CONVERSATION) },
                    testTag = "settings_startup_last_chat"
                )
                HorizontalDivider(color = QelionSubtleDivider)
                InfoRow(
                    label = stringResource(R.string.about_developer_label),
                    value = stringResource(R.string.about_developer_value)
                )
                OutlinedButton(
                    onClick = onExploreProfilesClick,
                    shape = RoundedCornerShape(12.dp),
                    border = androidx.compose.foundation.BorderStroke(1.dp, QelionBlue.copy(alpha = 0.5f)),
                    colors = ButtonDefaults.outlinedButtonColors(
                        containerColor = QelionBlueContainer.copy(alpha = 0.55f),
                        contentColor = QelionBlueBright
                    ),
                    modifier = Modifier
                        .fillMaxWidth()
                        .minimumInteractiveComponentSize()
                        .testTag("settings_explore_profiles_button")
                ) {
                    Icon(
                        imageVector = Icons.Outlined.Public,
                        contentDescription = null,
                        modifier = Modifier.size(18.dp)
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    Text(
                        text = stringResource(R.string.settings_explore_profiles),
                        style = MaterialTheme.typography.labelLarge
                    )
                }
            }
        },
        confirmButton = {
            TextButton(
                onClick = onDismiss,
                modifier = Modifier.testTag("settings_close_button")
            ) {
                Text(stringResource(R.string.action_close), color = QelionBlueBright)
            }
        }
    )
}

@Composable
fun DeveloperProfilesDialog(
    onDismiss: () -> Unit
) {
    BackHandler(onBack = onDismiss)
    val uriHandler = LocalUriHandler.current

    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.developer_profiles_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                DeveloperProfileLinkRow(
                    icon = Icons.Outlined.Language,
                    text = stringResource(R.string.developer_profile_website),
                    onClick = { runCatching { uriHandler.openUri("https://vladvatel.wordpress.com/") } },
                    testTag = "profile_link_website"
                )
                DeveloperProfileLinkRow(
                    icon = Icons.Outlined.Campaign,
                    text = stringResource(R.string.developer_profile_whatsapp),
                    onClick = { runCatching { uriHandler.openUri("https://x.gd/vlad00") } },
                    testTag = "profile_link_whatsapp"
                )
                DeveloperProfileLinkRow(
                    icon = Icons.Outlined.PlayCircle,
                    text = stringResource(R.string.developer_profile_tiktok),
                    onClick = { runCatching { uriHandler.openUri("https://tiktok.com/@vlad.vatel") } },
                    testTag = "profile_link_tiktok"
                )
                DeveloperProfileLinkRow(
                    icon = Icons.Outlined.AlternateEmail,
                    text = stringResource(R.string.developer_profile_x),
                    onClick = { runCatching { uriHandler.openUri("https://x.com/vlad_vatel") } },
                    testTag = "profile_link_x"
                )
            }
        },
        confirmButton = {
            TextButton(
                onClick = onDismiss,
                modifier = Modifier.testTag("developer_profiles_close_button")
            ) {
                Text(stringResource(R.string.action_close), color = QelionBlueBright)
            }
        }
    )
}

@Composable
private fun DeveloperProfileLinkRow(
    icon: ImageVector,
    text: String,
    onClick: () -> Unit,
    testTag: String
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .minimumInteractiveComponentSize()
            .clip(RoundedCornerShape(12.dp))
            .background(QelionCharcoal)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
            .clickable(onClick = onClick)
            .padding(horizontal = 12.dp, vertical = 12.dp)
            .testTag(testTag),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        Icon(
            imageVector = icon,
            contentDescription = null,
            tint = QelionBlueBright,
            modifier = Modifier.size(20.dp)
        )
        Text(
            text = text,
            style = MaterialTheme.typography.bodyMedium,
            color = QelionTextPrimary,
            modifier = Modifier.weight(1f)
        )
        Icon(
            imageVector = Icons.AutoMirrored.Outlined.OpenInNew,
            contentDescription = null,
            tint = QelionTextSecondary,
            modifier = Modifier.size(16.dp)
        )
    }
}

@Composable
fun DeleteCloudDataDialog(
    isDeleting: Boolean,
    errorMessage: String? = null,
    onDismiss: () -> Unit,
    onConfirm: () -> Unit
) {
    BackHandler(enabled = !isDeleting, onBack = onDismiss)

    AlertDialog(
        onDismissRequest = { if (!isDeleting) onDismiss() },
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.auth_delete_cloud_confirm_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text(
                    text = stringResource(R.string.auth_delete_cloud_confirm_message),
                    style = MaterialTheme.typography.bodyMedium,
                    color = QelionTextSecondary
                )
                if (!errorMessage.isNullOrBlank()) {
                    Text(
                        text = errorMessage,
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionErrorRed,
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(10.dp))
                            .background(QelionErrorContainer.copy(alpha = 0.35f))
                            .border(1.dp, QelionErrorRed.copy(alpha = 0.5f), RoundedCornerShape(10.dp))
                            .padding(10.dp)
                            .testTag("delete_cloud_data_error_text")
                    )
                }
            }
        },
        confirmButton = {
            Button(
                onClick = onConfirm,
                enabled = !isDeleting,
                colors = ButtonDefaults.buttonColors(
                    containerColor = QelionErrorRed,
                    contentColor = QelionTextPrimary
                ),
                modifier = Modifier.testTag("delete_cloud_data_confirm_button")
            ) {
                if (isDeleting) {
                    CircularProgressIndicator(
                        modifier = Modifier.size(16.dp),
                        strokeWidth = 2.dp,
                        color = QelionTextPrimary
                    )
                } else {
                    Text(stringResource(R.string.action_delete))
                }
            }
        },
        dismissButton = {
            TextButton(
                onClick = onDismiss,
                enabled = !isDeleting
            ) {
                Text(stringResource(R.string.action_cancel), color = QelionTextSecondary)
            }
        }
    )
}

@Composable
fun StartupPreferenceDialog(
    initialDestination: StartupDestination,
    onConfirm: (StartupDestination) -> Unit
) {
    var selected by remember { mutableStateOf(initialDestination) }

    AlertDialog(
        onDismissRequest = { onConfirm(selected) },
        containerColor = QelionCharcoalElevated,
        title = {
            Text(
                text = stringResource(R.string.startup_dialog_title),
                style = MaterialTheme.typography.headlineSmall,
                color = QelionTextPrimary
            )
        },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text(
                    text = stringResource(R.string.startup_dialog_message),
                    style = MaterialTheme.typography.bodySmall,
                    color = QelionTextSecondary
                )
                StartupOptionRow(
                    title = stringResource(R.string.settings_startup_new_chat),
                    description = stringResource(R.string.settings_startup_new_chat_desc),
                    selected = selected == StartupDestination.NEW_CHAT,
                    onClick = { selected = StartupDestination.NEW_CHAT },
                    testTag = "startup_choice_new_chat"
                )
                StartupOptionRow(
                    title = stringResource(R.string.settings_startup_last_chat),
                    description = stringResource(R.string.settings_startup_last_chat_desc),
                    selected = selected == StartupDestination.LAST_CONVERSATION,
                    onClick = { selected = StartupDestination.LAST_CONVERSATION },
                    testTag = "startup_choice_last_chat"
                )
            }
        },
        confirmButton = {
            Button(
                onClick = { onConfirm(selected) },
                colors = ButtonDefaults.buttonColors(containerColor = QelionBlue),
                modifier = Modifier.testTag("startup_choice_confirm_button")
            ) {
                Text(stringResource(R.string.startup_dialog_confirm))
            }
        }
    )
}

@Composable
private fun StartupOptionRow(
    title: String,
    description: String,
    selected: Boolean,
    onClick: () -> Unit,
    testTag: String
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(12.dp))
            .background(if (selected) QelionBlueContainer else QelionCharcoal)
            .border(
                width = 1.dp,
                color = if (selected) QelionBlue else QelionSurfaceBorder,
                shape = RoundedCornerShape(12.dp)
            )
            .clickable(onClick = onClick)
            .padding(horizontal = 10.dp, vertical = 10.dp)
            .testTag(testTag),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        RadioButton(
            selected = selected,
            onClick = onClick,
            colors = RadioButtonDefaults.colors(
                selectedColor = QelionBlueBright,
                unselectedColor = QelionTextSecondary
            )
        )
        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = title,
                style = MaterialTheme.typography.labelLarge,
                color = QelionTextPrimary
            )
            Text(
                text = description,
                style = MaterialTheme.typography.bodySmall,
                color = QelionTextSecondary
            )
        }
    }
}

@Composable
private fun InfoRow(label: String, value: String) {
    Column(modifier = Modifier.padding(vertical = 1.dp)) {
        Text(
            text = label,
            style = MaterialTheme.typography.labelSmall,
            color = QelionTextTertiary
        )
        Text(
            text = value,
            style = MaterialTheme.typography.bodySmall,
            color = QelionTextPrimary
        )
    }
}
