package com.example.ui.components

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Check
import androidx.compose.material.icons.outlined.ExpandMore
import androidx.compose.material.icons.outlined.Lock
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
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
import androidx.compose.ui.draw.alpha
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.disabled
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.Dialog
import com.example.R
import com.example.domain.model.ReasoningLevel
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionComposerBlueBorder
import com.example.ui.theme.QelionComposerPillBlue
import com.example.ui.theme.QelionObsidian
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary
import com.example.ui.theme.QelionTierHighAccent
import com.example.ui.theme.QelionTierHighContainer
import com.example.ui.theme.QelionTierLowAccent
import com.example.ui.theme.QelionTierLowContainer
import com.example.ui.theme.QelionTierMaxAccent
import com.example.ui.theme.QelionTierMaxContainer
import com.example.ui.theme.QelionTierMediumAccent
import com.example.ui.theme.QelionTierMediumContainer
import com.example.ui.theme.QelionWarningContainer
import com.example.ui.theme.QelionWarningYellow

private data class TierColorPalette(
    val accent: Color,
    val container: Color
)

private fun reasoningLevelPalette(level: ReasoningLevel): TierColorPalette = when (level) {
    ReasoningLevel.LOW -> TierColorPalette(
        accent = QelionTierLowAccent,
        container = QelionTierLowContainer
    )
    ReasoningLevel.MEDIUM -> TierColorPalette(
        accent = QelionTierMediumAccent,
        container = QelionTierMediumContainer
    )
    ReasoningLevel.HIGH -> TierColorPalette(
        accent = QelionTierHighAccent,
        container = QelionTierHighContainer
    )
    ReasoningLevel.MAX -> TierColorPalette(
        accent = QelionTierMaxAccent,
        container = QelionTierMaxContainer
    )
}

@Composable
fun reasoningLevelTitle(level: ReasoningLevel): String = when (level) {
    ReasoningLevel.LOW -> stringResource(R.string.reasoning_level_low_title)
    ReasoningLevel.MEDIUM -> stringResource(R.string.reasoning_level_medium_title)
    ReasoningLevel.HIGH -> stringResource(R.string.reasoning_level_high_title)
    ReasoningLevel.MAX -> stringResource(R.string.reasoning_level_max_title)
}

@Composable
fun reasoningLevelBadge(level: ReasoningLevel): String = when (level) {
    ReasoningLevel.LOW -> stringResource(R.string.reasoning_level_low_badge)
    ReasoningLevel.MEDIUM -> stringResource(R.string.reasoning_level_medium_badge)
    ReasoningLevel.HIGH -> stringResource(R.string.reasoning_level_high_badge)
    ReasoningLevel.MAX -> stringResource(R.string.reasoning_level_max_badge)
}

@Composable
fun reasoningLevelDescription(level: ReasoningLevel): String = when (level) {
    ReasoningLevel.LOW -> stringResource(R.string.reasoning_level_low_desc)
    ReasoningLevel.MEDIUM -> stringResource(R.string.reasoning_level_medium_desc)
    ReasoningLevel.HIGH -> stringResource(R.string.reasoning_level_high_desc)
    ReasoningLevel.MAX -> stringResource(R.string.reasoning_level_max_desc)
}

@Composable
fun ReasoningSelectorBar(
    selectedLevel: ReasoningLevel,
    isSignedIn: Boolean,
    enabled: Boolean,
    onSelectLevel: (ReasoningLevel) -> Unit,
    modifier: Modifier = Modifier,
    isMediumBackendConfigured: Boolean = true
) {
    var showSelectorDialog by remember { mutableStateOf(false) }
    val shape = RoundedCornerShape(18.dp)
    val palette = reasoningLevelPalette(selectedLevel)

    Row(
        modifier = modifier
            .minimumInteractiveComponentSize()
            .clip(shape)
            .background(if (enabled) QelionComposerPillBlue else QelionCharcoal)
            .border(
                width = 1.dp,
                color = if (enabled) palette.accent.copy(alpha = 0.52f) else QelionSurfaceBorder,
                shape = shape
            )
            .clickable(enabled = enabled) { showSelectorDialog = true }
            .padding(horizontal = 10.dp, vertical = 7.dp)
            .testTag("reasoning_selector_trigger"),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(6.dp)
    ) {
        Box(
            modifier = Modifier
                .size(8.dp)
                .clip(CircleShape)
                .background(if (enabled) palette.accent else QelionTextTertiary)
        )
        Text(
            text = stringResource(R.string.reasoning_selector_chip_label, reasoningLevelTitle(selectedLevel)),
            style = MaterialTheme.typography.labelMedium.copy(fontWeight = FontWeight.Medium),
            color = if (enabled) QelionTextPrimary else QelionTextTertiary,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
            modifier = Modifier.weight(1f, fill = false)
        )
        Icon(
            imageVector = Icons.Outlined.ExpandMore,
            contentDescription = stringResource(R.string.cd_select_reasoning_level),
            tint = if (enabled) palette.accent else QelionTextTertiary,
            modifier = Modifier.size(16.dp)
        )
    }

    if (showSelectorDialog) {
        ReasoningLevelDialog(
            selectedLevel = selectedLevel,
            isSignedIn = isSignedIn,
            isMediumBackendConfigured = isMediumBackendConfigured,
            onSelectLevel = { chosen ->
                onSelectLevel(chosen)
                showSelectorDialog = false
            },
            onDismiss = { showSelectorDialog = false }
        )
    }
}

@Composable
fun ReasoningLevelDialog(
    selectedLevel: ReasoningLevel,
    isSignedIn: Boolean,
    onSelectLevel: (ReasoningLevel) -> Unit,
    onDismiss: () -> Unit,
    isMediumBackendConfigured: Boolean = true
) {
    Dialog(onDismissRequest = onDismiss) {
        Surface(
            modifier = Modifier
                .fillMaxWidth()
                .widthIn(max = 520.dp)
                .border(1.dp, QelionComposerBlueBorder, RoundedCornerShape(22.dp))
                .testTag("reasoning_selector_dialog"),
            shape = RoundedCornerShape(22.dp),
            color = QelionObsidian
        ) {
            Column(
                modifier = Modifier
                    .verticalScroll(rememberScrollState())
                    .padding(horizontal = 18.dp, vertical = 18.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Text(
                    text = stringResource(R.string.reasoning_selector_title),
                    style = MaterialTheme.typography.titleLarge.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionTextPrimary
                )
                Text(
                    text = stringResource(R.string.reasoning_selector_subtitle),
                    style = MaterialTheme.typography.bodySmall,
                    color = QelionTextSecondary
                )

                Spacer(modifier = Modifier.height(2.dp))

                ReasoningLevel.entries.forEach { level ->
                    val isLockedForGuest = level.requiresGoogleSignIn && !isSignedIn
                    val isLockedForBackend = level == ReasoningLevel.MEDIUM && isSignedIn && !isMediumBackendConfigured
                    val isLocked = isLockedForGuest || isLockedForBackend
                    val isSelected = level == selectedLevel && !isLocked
                    val lockMessage = when {
                        isLockedForGuest -> stringResource(R.string.reasoning_medium_requires_google)
                        isLockedForBackend -> stringResource(R.string.reasoning_medium_backend_unconfigured)
                        else -> null
                    }
                    ReasoningLevelOptionCard(
                        level = level,
                        isSelected = isSelected,
                        isLocked = isLocked,
                        lockMessage = lockMessage,
                        onClick = {
                            if (!isLocked) {
                                onSelectLevel(level)
                            }
                        }
                    )
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.End
                ) {
                    TextButton(
                        onClick = onDismiss,
                        modifier = Modifier
                            .minimumInteractiveComponentSize()
                            .testTag("reasoning_selector_close_button")
                    ) {
                        Text(
                            text = stringResource(R.string.action_close),
                            color = QelionBlueBright
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun ReasoningLevelOptionCard(
    level: ReasoningLevel,
    isSelected: Boolean,
    isLocked: Boolean,
    lockMessage: String?,
    onClick: () -> Unit
) {
    val palette = reasoningLevelPalette(level)
    val cardShape = RoundedCornerShape(16.dp)
    val containerColor = when {
        isLocked -> QelionCharcoal.copy(alpha = 0.52f)
        isSelected -> palette.container.copy(alpha = 0.94f)
        else -> palette.container.copy(alpha = 0.36f)
    }
    val borderColor = when {
        isLocked -> QelionSurfaceBorder.copy(alpha = 0.55f)
        isSelected -> palette.accent
        else -> palette.accent.copy(alpha = 0.28f)
    }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .minimumInteractiveComponentSize()
            .clip(cardShape)
            .background(containerColor)
            .border(width = if (isSelected) 1.5.dp else 1.dp, color = borderColor, shape = cardShape)
            .then(
                if (isLocked) {
                    Modifier.semantics { disabled() }
                } else {
                    Modifier.clickable(onClick = onClick)
                }
            )
            .padding(horizontal = 14.dp, vertical = 12.dp)
            .testTag("reasoning_option_${level.storageKey}"),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .alpha(if (isLocked) 0.58f else 1f),
            verticalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                Row(
                    modifier = Modifier.weight(1f),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Box(
                        modifier = Modifier
                            .size(9.dp)
                            .clip(CircleShape)
                            .background(if (isLocked) QelionTextTertiary else palette.accent)
                    )
                    Text(
                        text = reasoningLevelTitle(level),
                        style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                        color = if (isLocked) QelionTextSecondary else QelionTextPrimary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                    if (isSelected) {
                        Box(
                            modifier = Modifier
                                .size(18.dp)
                                .clip(CircleShape)
                                .background(palette.accent),
                            contentAlignment = Alignment.Center
                        ) {
                            Icon(
                                imageVector = Icons.Outlined.Check,
                                contentDescription = null,
                                tint = QelionObsidian,
                                modifier = Modifier.size(12.dp)
                            )
                        }
                    } else if (isLocked) {
                        Icon(
                            imageVector = Icons.Outlined.Lock,
                            contentDescription = null,
                            tint = QelionTextTertiary,
                            modifier = Modifier.size(14.dp)
                        )
                    }
                }

                Box(
                    modifier = Modifier
                        .clip(RoundedCornerShape(10.dp))
                        .background(
                            if (isLocked) {
                                QelionCharcoal
                            } else {
                                palette.accent.copy(alpha = 0.16f)
                            }
                        )
                        .border(
                            width = 1.dp,
                            color = if (isLocked) {
                                QelionSurfaceBorder
                            } else {
                                palette.accent.copy(alpha = 0.5f)
                            },
                            shape = RoundedCornerShape(10.dp)
                        )
                        .padding(horizontal = 8.dp, vertical = 4.dp)
                        .testTag("reasoning_badge_${level.storageKey}")
                ) {
                    Text(
                        text = reasoningLevelBadge(level),
                        style = MaterialTheme.typography.labelSmall.copy(fontWeight = FontWeight.SemiBold),
                        color = if (isLocked) QelionTextTertiary else palette.accent,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                }
            }

            Text(
                text = reasoningLevelDescription(level),
                style = MaterialTheme.typography.bodySmall,
                color = if (isLocked) QelionTextTertiary else QelionTextSecondary
            )
        }

        if (isLocked && !lockMessage.isNullOrBlank()) {
            Box(
                modifier = Modifier
                    .clip(RoundedCornerShape(10.dp))
                    .background(QelionWarningContainer)
                    .border(1.dp, QelionWarningYellow.copy(alpha = 0.55f), RoundedCornerShape(10.dp))
                    .padding(horizontal = 10.dp, vertical = 6.dp)
                    .testTag("reasoning_option_medium_auth_warning")
            ) {
                Text(
                    text = lockMessage,
                    style = MaterialTheme.typography.labelMedium.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionWarningYellow
                )
            }
        }
    }
}
