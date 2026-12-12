package com.example.ui.components

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.expandVertically
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.shrinkVertically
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
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.Send
import androidx.compose.material.icons.outlined.AttachFile
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.Description
import androidx.compose.material.icons.rounded.Stop
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.input.KeyboardCapitalization
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.R
import com.example.domain.model.AttachedDocument
import com.example.domain.model.ReasoningLevel
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionComposerBlue
import com.example.ui.theme.QelionComposerBlueBorder
import com.example.ui.theme.QelionErrorContainer
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary

@Composable
fun ComposerBar(
    inputText: String,
    attachedDocument: AttachedDocument?,
    isProcessingDocument: Boolean,
    documentError: String?,
    isGenerating: Boolean,
    onInputTextChange: (String) -> Unit,
    onAttachClick: () -> Unit,
    onRemoveAttachment: () -> Unit,
    onDismissDocumentError: () -> Unit,
    onSendClick: () -> Unit,
    onStopClick: () -> Unit,
    modifier: Modifier = Modifier,
    isSending: Boolean = false,
    selectedReasoningLevel: ReasoningLevel = ReasoningLevel.DEFAULT,
    isSignedIn: Boolean = false,
    isMediumBackendConfigured: Boolean = true,
    onSelectReasoningLevel: (ReasoningLevel) -> Unit = {}
) {
    val isBusy = isGenerating || isSending
    val canSend = !isBusy && !isProcessingDocument &&
        (inputText.isNotBlank() || attachedDocument != null)

    Column(
        modifier = modifier.fillMaxWidth(),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        AnimatedVisibility(
            visible = documentError != null,
            enter = fadeIn() + expandVertically(),
            exit = fadeOut() + shrinkVertically()
        ) {
            if (documentError != null) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(14.dp))
                        .background(QelionErrorContainer)
                        .border(1.dp, QelionErrorRed.copy(alpha = 0.4f), RoundedCornerShape(14.dp))
                        .padding(start = 14.dp, end = 4.dp, top = 6.dp, bottom = 6.dp)
                        .testTag("document_error_banner"),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        text = documentError,
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionErrorRed,
                        modifier = Modifier.weight(1f)
                    )
                    IconButton(
                        onClick = onDismissDocumentError,
                        modifier = Modifier.minimumInteractiveComponentSize()
                    ) {
                        Icon(
                            imageVector = Icons.Outlined.Close,
                            contentDescription = stringResource(R.string.action_close),
                            tint = QelionErrorRed,
                            modifier = Modifier.size(18.dp)
                        )
                    }
                }
            }
        }

        Column(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(24.dp))
                .background(QelionComposerBlue)
                .border(1.dp, QelionComposerBlueBorder, RoundedCornerShape(24.dp))
                .padding(horizontal = 8.dp, vertical = 6.dp)
                .testTag("composer_box")
        ) {
            AnimatedVisibility(
                visible = isProcessingDocument || attachedDocument != null,
                enter = fadeIn() + expandVertically(),
                exit = fadeOut() + shrinkVertically()
            ) {
                if (isProcessingDocument) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(horizontal = 10.dp, vertical = 8.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        CircularProgressIndicator(
                            modifier = Modifier.size(16.dp),
                            strokeWidth = 2.dp,
                            color = QelionBlueBright
                        )
                        Text(
                            text = stringResource(R.string.document_processing),
                            style = MaterialTheme.typography.bodySmall,
                            color = QelionTextSecondary
                        )
                    }
                } else if (attachedDocument != null) {
                    AttachedDocumentChip(
                        document = attachedDocument,
                        onRemove = onRemoveAttachment,
                        enabled = !isBusy
                    )
                }
            }

            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(start = 10.dp, end = 10.dp, top = 8.dp, bottom = 4.dp),
                contentAlignment = Alignment.CenterStart
            ) {
                if (inputText.isEmpty()) {
                    Text(
                        text = stringResource(R.string.composer_hint),
                        style = MaterialTheme.typography.bodyLarge,
                        color = QelionTextTertiary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                }
                BasicTextField(
                    value = inputText,
                    onValueChange = onInputTextChange,
                    textStyle = MaterialTheme.typography.bodyLarge.copy(color = QelionTextPrimary),
                    cursorBrush = SolidColor(QelionBlueBright),
                    maxLines = 6,
                    keyboardOptions = KeyboardOptions(capitalization = KeyboardCapitalization.Sentences),
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("message_input")
                )
            }

            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .testTag("composer_actions_row"),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(6.dp)
            ) {
                IconButton(
                    onClick = onAttachClick,
                    enabled = !isProcessingDocument && !isBusy,
                    modifier = Modifier
                        .minimumInteractiveComponentSize()
                        .testTag("attach_document_button")
                ) {
                    Icon(
                        imageVector = Icons.Outlined.AttachFile,
                        contentDescription = stringResource(R.string.cd_attach_document),
                        tint = if (!isProcessingDocument && !isBusy) QelionTextSecondary else QelionTextTertiary
                    )
                }

                Box(
                    modifier = Modifier.weight(1f),
                    contentAlignment = Alignment.CenterStart
                ) {
                    ReasoningSelectorBar(
                        selectedLevel = selectedReasoningLevel,
                        isSignedIn = isSignedIn,
                        isMediumBackendConfigured = isMediumBackendConfigured,
                        enabled = !isBusy,
                        onSelectLevel = onSelectReasoningLevel
                    )
                }

                if (isGenerating) {
                    IconButton(
                        onClick = onStopClick,
                        modifier = Modifier
                            .minimumInteractiveComponentSize()
                            .testTag("stop_button")
                    ) {
                        Box(
                            modifier = Modifier
                                .size(36.dp)
                                .clip(CircleShape)
                                .background(QelionCharcoal)
                                .border(1.dp, QelionBlue, CircleShape),
                            contentAlignment = Alignment.Center
                        ) {
                            Icon(
                                imageVector = Icons.Rounded.Stop,
                                contentDescription = stringResource(R.string.cd_stop_generation),
                                tint = QelionBlueBright,
                                modifier = Modifier.size(18.dp)
                            )
                        }
                    }
                } else {
                    IconButton(
                        onClick = onSendClick,
                        enabled = canSend,
                        modifier = Modifier
                            .minimumInteractiveComponentSize()
                            .testTag("send_button")
                    ) {
                        Box(
                            modifier = Modifier
                                .size(36.dp)
                                .clip(CircleShape)
                                .background(if (canSend) QelionBlue else QelionCharcoal),
                            contentAlignment = Alignment.Center
                        ) {
                            Icon(
                                imageVector = Icons.AutoMirrored.Filled.Send,
                                contentDescription = stringResource(R.string.cd_send_message),
                                tint = if (canSend) QelionTextPrimary else QelionTextTertiary,
                                modifier = Modifier.size(18.dp)
                            )
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun AttachedDocumentChip(
    document: AttachedDocument,
    onRemove: () -> Unit,
    enabled: Boolean = true
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .padding(start = 6.dp, end = 6.dp, top = 4.dp, bottom = 6.dp)
            .clip(RoundedCornerShape(14.dp))
            .background(QelionCharcoal)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(14.dp))
            .padding(start = 12.dp, end = 2.dp, top = 4.dp, bottom = 4.dp)
            .testTag("attached_document_chip"),
        verticalAlignment = Alignment.CenterVertically
    ) {
        Box(
            modifier = Modifier
                .clip(RoundedCornerShape(8.dp))
                .background(QelionBlueContainer)
                .padding(horizontal = 8.dp, vertical = 4.dp)
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(4.dp)
            ) {
                Icon(
                    imageVector = Icons.Outlined.Description,
                    contentDescription = null,
                    tint = QelionBlueBright,
                    modifier = Modifier.size(14.dp)
                )
                Text(
                    text = document.format.label,
                    style = MaterialTheme.typography.labelSmall,
                    color = QelionBlueBright
                )
            }
        }

        Spacer(modifier = Modifier.width(10.dp))

        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = document.fileName,
                style = MaterialTheme.typography.labelLarge,
                color = QelionTextPrimary,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis
            )
            val subtitle = buildString {
                append(stringResource(R.string.document_chars_count, document.charCount))
                if (document.wasTruncated) {
                    append(" • ")
                    append(stringResource(R.string.document_truncated_badge))
                }
            }
            Text(
                text = subtitle,
                style = MaterialTheme.typography.bodySmall,
                color = QelionTextSecondary,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis
            )
        }

        IconButton(
            onClick = onRemove,
            enabled = enabled,
            modifier = Modifier
                .minimumInteractiveComponentSize()
                .testTag("remove_attachment_button")
        ) {
            Icon(
                imageVector = Icons.Outlined.Close,
                contentDescription = stringResource(R.string.cd_remove_attachment),
                tint = if (enabled) QelionTextSecondary else QelionTextTertiary,
                modifier = Modifier.size(18.dp)
            )
        }
    }
}
