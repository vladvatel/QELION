package com.example.ui.components

import androidx.compose.animation.AnimatedContent
import androidx.compose.animation.core.RepeatMode
import androidx.compose.animation.core.animateFloat
import androidx.compose.animation.core.infiniteRepeatable
import androidx.compose.animation.core.rememberInfiniteTransition
import androidx.compose.animation.core.tween
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.togetherWith
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.AutoAwesome
import androidx.compose.material.icons.outlined.Check
import androidx.compose.material.icons.outlined.ContentCopy
import androidx.compose.material.icons.outlined.Description
import androidx.compose.material.icons.outlined.ErrorOutline
import androidx.compose.material.icons.outlined.Refresh
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.alpha
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.R
import com.example.domain.model.ChatMessage
import com.example.domain.model.MessageRole
import com.example.domain.model.WebGroundingInfo
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionErrorContainer
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionSuccessGreen
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionUserBubble
import com.example.ui.theme.QelionUserBubbleBorder
import kotlinx.coroutines.delay

@Composable
fun MessageItem(
    message: ChatMessage,
    isLastAssistantMessage: Boolean,
    onRetry: () -> Unit,
    groundingInfo: WebGroundingInfo? = null,
    modifier: Modifier = Modifier
) {
    if (message.role == MessageRole.USER) {
        UserMessageBubble(message = message, modifier = modifier)
    } else {
        AssistantMessageItem(
            message = message,
            showRetry = message.isError || isLastAssistantMessage,
            onRetry = onRetry,
            groundingInfo = groundingInfo,
            modifier = modifier
        )
    }
}

@Composable
private fun UserMessageBubble(
    message: ChatMessage,
    modifier: Modifier = Modifier
) {
    Row(
        modifier = modifier
            .fillMaxWidth()
            .testTag("user_message_row"),
        horizontalArrangement = Arrangement.End
    ) {
        Column(
            modifier = Modifier
                .widthIn(max = 520.dp)
                .clip(RoundedCornerShape(topStart = 20.dp, topEnd = 6.dp, bottomStart = 20.dp, bottomEnd = 20.dp))
                .background(QelionUserBubble)
                .border(
                    width = 1.dp,
                    color = QelionUserBubbleBorder,
                    shape = RoundedCornerShape(topStart = 20.dp, topEnd = 6.dp, bottomStart = 20.dp, bottomEnd = 20.dp)
                )
                .padding(horizontal = 16.dp, vertical = 12.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            if (!message.attachmentName.isNullOrBlank()) {
                Row(
                    modifier = Modifier
                        .clip(RoundedCornerShape(10.dp))
                        .background(QelionCharcoalElevated)
                        .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(10.dp))
                        .padding(horizontal = 10.dp, vertical = 6.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Icon(
                        imageVector = Icons.Outlined.Description,
                        contentDescription = stringResource(R.string.document_attached_label),
                        tint = QelionBlueBright,
                        modifier = Modifier.size(16.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text(
                        text = message.attachmentName,
                        style = MaterialTheme.typography.labelMedium,
                        color = QelionTextPrimary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f, fill = false)
                    )
                    if (message.attachmentFormat != null) {
                        Spacer(modifier = Modifier.width(6.dp))
                        Text(
                            text = message.attachmentFormat.label,
                            style = MaterialTheme.typography.labelSmall,
                            color = QelionBlueBright
                        )
                    }
                }
            }

            Text(
                text = message.content,
                style = MaterialTheme.typography.bodyLarge,
                color = QelionTextPrimary
            )
        }
    }
}

@Composable
private fun AssistantMessageItem(
    message: ChatMessage,
    showRetry: Boolean,
    onRetry: () -> Unit,
    groundingInfo: WebGroundingInfo? = null,
    modifier: Modifier = Modifier
) {
    val clipboardManager = LocalClipboardManager.current
    var copied by remember { mutableStateOf(false) }

    LaunchedEffect(copied) {
        if (copied) {
            delay(1800)
            copied = false
        }
    }

    Column(
        modifier = modifier
            .fillMaxWidth()
            .testTag(if (message.isError) "error_message_row" else "assistant_message_row"),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Box(
                modifier = Modifier
                    .size(26.dp)
                    .clip(CircleShape)
                    .background(if (message.isError) QelionErrorContainer else QelionBlueContainer)
                    .border(
                        1.dp,
                        if (message.isError) QelionErrorRed.copy(alpha = 0.5f) else QelionBlue.copy(alpha = 0.45f),
                        CircleShape
                    ),
                contentAlignment = Alignment.Center
            ) {
                Icon(
                    imageVector = if (message.isError) Icons.Outlined.ErrorOutline else Icons.Outlined.AutoAwesome,
                    contentDescription = stringResource(R.string.role_assistant),
                    tint = if (message.isError) QelionErrorRed else QelionBlueBright,
                    modifier = Modifier.size(14.dp)
                )
            }
            Text(
                text = stringResource(R.string.role_assistant),
                style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                color = if (message.isError) QelionErrorRed else QelionTextSecondary
            )
        }

        if (message.isError) {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(14.dp))
                    .background(QelionErrorContainer)
                    .border(1.dp, QelionErrorRed.copy(alpha = 0.35f), RoundedCornerShape(14.dp))
                    .padding(14.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Text(
                    text = message.content,
                    style = MaterialTheme.typography.bodyMedium,
                    color = QelionErrorRed
                )
                OutlinedButton(
                    onClick = onRetry,
                    colors = ButtonDefaults.outlinedButtonColors(contentColor = QelionTextPrimary),
                    modifier = Modifier.testTag("retry_button")
                ) {
                    Icon(
                        imageVector = Icons.Outlined.Refresh,
                        contentDescription = null,
                        modifier = Modifier.size(16.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text(text = stringResource(R.string.action_retry))
                }
            }
        } else {
            MarkdownText(
                markdown = message.content,
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(start = 2.dp)
            )

            if (groundingInfo != null && groundingInfo.hasVisibleContent) {
                WebGroundingSection(
                    grounding = groundingInfo,
                    modifier = Modifier.padding(start = 2.dp)
                )
            }

            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(4.dp)
            ) {
                IconButton(
                    onClick = {
                        clipboardManager.setText(AnnotatedString(message.content))
                        copied = true
                    },
                    modifier = Modifier
                        .minimumInteractiveComponentSize()
                        .testTag("copy_response_button")
                ) {
                    Icon(
                        imageVector = if (copied) Icons.Outlined.Check else Icons.Outlined.ContentCopy,
                        contentDescription = stringResource(R.string.cd_copy_response),
                        tint = if (copied) QelionSuccessGreen else QelionTextSecondary,
                        modifier = Modifier.size(18.dp)
                    )
                }

                if (showRetry) {
                    IconButton(
                        onClick = onRetry,
                        modifier = Modifier
                            .minimumInteractiveComponentSize()
                            .testTag("retry_response_button")
                    ) {
                        Icon(
                            imageVector = Icons.Outlined.Refresh,
                            contentDescription = stringResource(R.string.cd_retry_response),
                            tint = QelionTextSecondary,
                            modifier = Modifier.size(18.dp)
                        )
                    }
                }
            }
        }
    }
}

@Composable
fun StreamingAssistantItem(
    streamingText: String,
    thinkingStages: List<String> = emptyList(),
    groundingInfo: WebGroundingInfo? = null,
    modifier: Modifier = Modifier
) {
    val infiniteTransition = rememberInfiniteTransition(label = "qelion_pulse")
    val pulseAlpha by infiniteTransition.animateFloat(
        initialValue = 0.35f,
        targetValue = 1.0f,
        animationSpec = infiniteRepeatable(
            animation = tween(durationMillis = 700),
            repeatMode = RepeatMode.Reverse
        ),
        label = "pulse_alpha"
    )

    val defaultThinking = stringResource(R.string.generating_thinking)
    val effectiveStages = remember(thinkingStages, defaultThinking) {
        thinkingStages.ifEmpty { listOf(defaultThinking) }
    }
    var stageIndex by remember(effectiveStages) { mutableIntStateOf(0) }

    LaunchedEffect(effectiveStages, streamingText.isBlank()) {
        if (streamingText.isBlank() && effectiveStages.size > 1) {
            while (true) {
                delay(1650L)
                stageIndex = (stageIndex + 1) % effectiveStages.size
            }
        }
    }

    Column(
        modifier = modifier
            .fillMaxWidth()
            .testTag("streaming_assistant_row"),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Box(
                modifier = Modifier
                    .size(26.dp)
                    .alpha(pulseAlpha)
                    .clip(CircleShape)
                    .background(QelionBlueContainer)
                    .border(1.dp, QelionBlue, CircleShape),
                contentAlignment = Alignment.Center
            ) {
                Icon(
                    imageVector = Icons.Outlined.AutoAwesome,
                    contentDescription = stringResource(R.string.role_assistant),
                    tint = QelionBlueBright,
                    modifier = Modifier.size(14.dp)
                )
            }
            Text(
                text = stringResource(R.string.role_assistant),
                style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                color = QelionBlueBright
            )
        }

        if (streamingText.isBlank()) {
            val currentStageText = effectiveStages[stageIndex.coerceIn(0, effectiveStages.lastIndex)]
            Row(
                modifier = Modifier
                    .clip(RoundedCornerShape(12.dp))
                    .background(QelionCharcoalElevated.copy(alpha = 0.7f))
                    .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
                    .padding(horizontal = 14.dp, vertical = 10.dp)
                    .testTag("thinking_stage_banner"),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Box(
                    modifier = Modifier
                        .size(8.dp)
                        .alpha(pulseAlpha)
                        .clip(CircleShape)
                        .background(QelionBlueBright)
                )
                AnimatedContent(
                    targetState = currentStageText,
                    transitionSpec = {
                        fadeIn(animationSpec = tween(260)) togetherWith fadeOut(animationSpec = tween(220))
                    },
                    label = "thinking_stage_text"
                ) { stageText ->
                    Text(
                        text = stageText,
                        style = MaterialTheme.typography.bodyMedium,
                        color = QelionTextSecondary,
                        modifier = Modifier
                            .alpha(0.45f + 0.55f * pulseAlpha)
                            .testTag("thinking_stage_text")
                    )
                }
            }
        } else {
            MarkdownText(
                markdown = streamingText,
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(start = 2.dp)
            )
            if (groundingInfo != null && groundingInfo.hasVisibleContent) {
                WebGroundingSection(
                    grounding = groundingInfo,
                    modifier = Modifier.padding(start = 2.dp)
                )
            }
        }
    }
}
