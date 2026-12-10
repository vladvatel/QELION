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
import androidx.compose.material.icons.outlined.Tune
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
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionObsidian
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary
import com.example.ui.theme.QelionWarningContainer
import com.example.ui.theme.QelionWarningYellow

@Composable
fun reasoningLevelTitle(level: ReasoningLevel): String = when (level) {
    ReasoningLevel.LOW -> stringResource(R.string.reasoning_level_low_title)
    ReasoningLevel.MEDIUM -> stringResource(R.string.reasoning_level_medium_title)
    ReasoningLevel.HIGH -> stringResource(R.string.reasoning_level_high_title)
    ReasoningLevel.MAX -> stringResource(R.string.reasoning_level_max_title)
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
    modifier: Modifier = Modifier
) {
    var showSelectorDialog by remember { mutableStateOf(false) }
    val shape = RoundedCornerShape(20.dp)

    Row(
        modifier = modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.Start
    ) {
        Row(
            modifier = Modifier
                .minimumInteractiveComponentSize()
                .clip(shape)
                .background(QelionCharcoal)
                .border(1.dp, QelionSurfaceBorder, shape)
                .clickable(enabled = enabled) { showSelectorDialog = true }
                .padding(horizontal = 12.dp, vertical = 8.dp)
                .testTag("reasoning_selector_trigger"),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            Icon(
                imageVector = Icons.Outlined.Tune,
                contentDescription = stringResource(R.string.cd_select_reasoning_level),
                tint = if (enabled) QelionBlueBright else QelionTextTertiary,
                modifier = Modifier.size(16.dp)
            )
            Text(
                text = "${stringResource(R.string.reasoning_selector_title)}: ${reasoningLevelTitle(selectedLevel)}",
                style = MaterialTheme.typography.labelMedium.copy(fontWeight = FontWeight.Medium),
                color = if (enabled) QelionTextPrimary else QelionTextTertiary,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis
            )
            Icon(
                imageVector = Icons.Outlined.ExpandMore,
                contentDescription = null,
                tint = if (enabled) QelionTextSecondary else QelionTextTertiary,
                modifier = Modifier.size(16.dp)
            )
        }
    }

    if (showSelectorDialog) {
        ReasoningLevelDialog(
            selectedLevel = selectedLevel,
            isSignedIn = isSignedIn,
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
    onDismiss: () -> Unit
) {
    Dialog(onDismissRequest = onDismiss) {
        Surface(
            modifier = Modifier
                .fillMaxWidth()
                .widthIn(max = 520.dp)
                .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(22.dp))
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
                    val isSelected = level == selectedLevel && !isLockedForGuest
                    ReasoningLevelOptionCard(
                        level = level,
                        isSelected = isSelected,
                        isLockedForGuest = isLockedForGuest,
                        onClick = {
                            if (!isLockedForGuest) {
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
    isLockedForGuest: Boolean,
    onClick: () -> Unit
) {
    val cardShape = RoundedCornerShape(16.dp)
    val containerColor = when {
        isLockedForGuest -> QelionCharcoal.copy(alpha = 0.52f)
        isSelected -> QelionBlueContainer.copy(alpha = 0.85f)
        else -> QelionCharcoalElevated
    }
    val borderColor = when {
        isLockedForGuest -> QelionSurfaceBorder.copy(alpha = 0.55f)
        isSelected -> QelionBlue
        else -> QelionSurfaceBorder
    }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .minimumInteractiveComponentSize()
            .clip(cardShape)
            .background(containerColor)
            .border(width = if (isSelected) 1.5.dp else 1.dp, color = borderColor, shape = cardShape)
            .then(
                if (isLockedForGuest) {
                    Modifier.semantics { disabled() }
                } else {
                    Modifier.clickable(onClick = onClick)
                }
            )
            .padding(horizontal = 14.dp, vertical = 12.dp)
            .testTag("reasoning_option_${level.storageKey}"),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .alpha(if (isLockedForGuest) 0.58f else 1f),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(12.dp)
        ) {
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = reasoningLevelTitle(level),
                    style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                    color = if (isLockedForGuest) QelionTextSecondary else QelionTextPrimary
                )
                Spacer(modifier = Modifier.height(2.dp))
                Text(
                    text = reasoningLevelDescription(level),
                    style = MaterialTheme.typography.bodySmall,
                    color = if (isLockedForGuest) QelionTextTertiary else QelionTextSecondary
                )
            }

            Box(
                modifier = Modifier
                    .size(26.dp)
                    .clip(CircleShape)
                    .background(
                        when {
                            isLockedForGuest -> QelionCharcoal
                            isSelected -> QelionBlue
                            else -> QelionObsidian
                        }
                    )
                    .border(
                        width = 1.dp,
                        color = if (isSelected) QelionBlueBright else QelionSurfaceBorder,
                        shape = CircleShape
                    ),
                contentAlignment = Alignment.Center
            ) {
                when {
                    isLockedForGuest -> Icon(
                        imageVector = Icons.Outlined.Lock,
                        contentDescription = null,
                        tint = QelionTextTertiary,
                        modifier = Modifier.size(14.dp)
                    )
                    isSelected -> Icon(
                        imageVector = Icons.Outlined.Check,
                        contentDescription = null,
                        tint = QelionTextPrimary,
                        modifier = Modifier.size(15.dp)
                    )
                }
            }
        }

        if (isLockedForGuest) {
            Box(
                modifier = Modifier
                    .clip(RoundedCornerShape(10.dp))
                    .background(QelionWarningContainer)
                    .border(1.dp, QelionWarningYellow.copy(alpha = 0.55f), RoundedCornerShape(10.dp))
                    .padding(horizontal = 10.dp, vertical = 6.dp)
                    .testTag("reasoning_option_medium_auth_warning")
            ) {
                Text(
                    text = stringResource(R.string.reasoning_medium_requires_google),
                    style = MaterialTheme.typography.labelMedium.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionWarningYellow
                )
            }
        }
    }
}
