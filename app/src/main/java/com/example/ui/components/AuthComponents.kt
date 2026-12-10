package com.example.ui.components

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.ArrowForward
import androidx.compose.material.icons.automirrored.outlined.Logout
import androidx.compose.material.icons.outlined.AutoAwesome
import androidx.compose.material.icons.outlined.CloudDone
import androidx.compose.material.icons.outlined.CloudSync
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.ErrorOutline
import androidx.compose.material.icons.outlined.Shield
import androidx.compose.material.icons.outlined.Tune
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.minimumInteractiveComponentSize
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import com.example.R
import com.example.ui.theme.QelionBlack
import com.example.ui.theme.QelionBlue
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionBlueContainer
import com.example.ui.theme.QelionCharcoal
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionCyanAccent
import com.example.ui.theme.QelionErrorContainer
import com.example.ui.theme.QelionErrorRed
import com.example.ui.theme.QelionObsidian
import com.example.ui.theme.QelionSubtleDivider
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary
import com.example.ui.theme.QelionTextTertiary

private val GoogleBlue = Color(0xFF4285F4)
private val GoogleRed = Color(0xFFEA4335)
private val GoogleYellow = Color(0xFFFBBC05)
private val GoogleGreen = Color(0xFF34A853)

enum class CloudSyncStatus {
    LOCAL_ONLY,
    SYNCING,
    SYNCED,
    ERROR
}

data class AuthUserSummary(
    val uid: String,
    val displayName: String?,
    val email: String?
)

@Composable
fun GoogleLogoMark(
    size: Dp = 24.dp,
    modifier: Modifier = Modifier
) {
    Surface(
        modifier = modifier.size(size),
        shape = CircleShape,
        color = Color.White,
        shadowElevation = 2.dp
    ) {
        Canvas(
            modifier = Modifier
                .fillMaxSize()
                .padding(size * 0.16f)
        ) {
            val strokeWidth = this.size.minDimension * 0.24f
            val inset = strokeWidth / 2f
            val arcSize = Size(
                width = this.size.width - strokeWidth,
                height = this.size.height - strokeWidth
            )
            val topLeft = Offset(inset, inset)
            val stroke = Stroke(width = strokeWidth, cap = StrokeCap.Butt)

            // Red top arc
            drawArc(
                color = GoogleRed,
                startAngle = -152f,
                sweepAngle = 112f,
                useCenter = false,
                topLeft = topLeft,
                size = arcSize,
                style = stroke
            )
            // Yellow left arc
            drawArc(
                color = GoogleYellow,
                startAngle = 148f,
                sweepAngle = 64f,
                useCenter = false,
                topLeft = topLeft,
                size = arcSize,
                style = stroke
            )
            // Green bottom arc
            drawArc(
                color = GoogleGreen,
                startAngle = 40f,
                sweepAngle = 112f,
                useCenter = false,
                topLeft = topLeft,
                size = arcSize,
                style = stroke
            )
            // Blue lower-right arc
            drawArc(
                color = GoogleBlue,
                startAngle = -4f,
                sweepAngle = 48f,
                useCenter = false,
                topLeft = topLeft,
                size = arcSize,
                style = stroke
            )
            // Blue horizontal bar completing the "G"
            val centerY = this.size.height / 2f
            drawLine(
                color = GoogleBlue,
                start = Offset(this.size.width * 0.50f, centerY),
                end = Offset(this.size.width - inset * 0.2f, centerY),
                strokeWidth = strokeWidth,
                cap = StrokeCap.Butt
            )
        }
    }
}

@Composable
fun GoogleSignInHeroButton(
    isLoading: Boolean,
    onClick: () -> Unit,
    modifier: Modifier = Modifier
) {
    val shape = RoundedCornerShape(18.dp)
    val borderBrush = Brush.linearGradient(
        colors = listOf(GoogleBlue, QelionCyanAccent, GoogleGreen, QelionBlueBright)
    )
    val fillBrush = Brush.horizontalGradient(
        colors = listOf(QelionCharcoalElevated, QelionBlueContainer.copy(alpha = 0.85f))
    )

    Box(
        modifier = modifier
            .fillMaxWidth()
            .minimumInteractiveComponentSize()
            .clip(shape)
            .background(fillBrush)
            .border(width = 1.5.dp, brush = borderBrush, shape = shape)
            .clickable(enabled = !isLoading, onClick = onClick)
            .padding(horizontal = 18.dp, vertical = 14.dp)
            .testTag("google_sign_in_button"),
        contentAlignment = Alignment.Center
    ) {
        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.Center,
            modifier = Modifier.fillMaxWidth()
        ) {
            if (isLoading) {
                CircularProgressIndicator(
                    modifier = Modifier.size(22.dp),
                    strokeWidth = 2.2.dp,
                    color = QelionBlueBright
                )
                Spacer(modifier = Modifier.width(12.dp))
                Text(
                    text = stringResource(R.string.auth_signing_in),
                    style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionTextPrimary
                )
            } else {
                GoogleLogoMark(size = 26.dp)
                Spacer(modifier = Modifier.width(12.dp))
                Text(
                    text = stringResource(R.string.auth_continue_google),
                    style = MaterialTheme.typography.titleSmall.copy(fontWeight = FontWeight.SemiBold),
                    color = QelionTextPrimary
                )
                Spacer(modifier = Modifier.width(8.dp))
                Icon(
                    imageVector = Icons.AutoMirrored.Outlined.ArrowForward,
                    contentDescription = null,
                    tint = QelionBlueBright,
                    modifier = Modifier.size(18.dp)
                )
            }
        }
    }
}

@Composable
fun CompactGoogleSignInButton(
    isLoading: Boolean,
    onClick: () -> Unit,
    showSubtitle: Boolean = true,
    testTag: String = "compact_google_sign_in_button",
    modifier: Modifier = Modifier
) {
    val shape = RoundedCornerShape(14.dp)
    val borderBrush = Brush.linearGradient(
        colors = listOf(GoogleBlue.copy(alpha = 0.85f), QelionCyanAccent.copy(alpha = 0.75f))
    )
    val fillBrush = Brush.horizontalGradient(
        colors = listOf(QelionCharcoalElevated, QelionBlueContainer.copy(alpha = 0.6f))
    )

    Row(
        modifier = modifier
            .fillMaxWidth()
            .minimumInteractiveComponentSize()
            .clip(shape)
            .background(fillBrush)
            .border(width = 1.dp, brush = borderBrush, shape = shape)
            .clickable(enabled = !isLoading, onClick = onClick)
            .padding(horizontal = 12.dp, vertical = 10.dp)
            .testTag(testTag),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        if (isLoading) {
            CircularProgressIndicator(
                modifier = Modifier.size(20.dp),
                strokeWidth = 2.dp,
                color = QelionBlueBright
            )
        } else {
            GoogleLogoMark(size = 22.dp)
        }
        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = if (isLoading) {
                    stringResource(R.string.auth_signing_in)
                } else {
                    stringResource(R.string.auth_connect_google)
                },
                style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.SemiBold),
                color = QelionTextPrimary,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis
            )
            if (showSubtitle) {
                Text(
                    text = stringResource(R.string.auth_local_mode_desc),
                    style = MaterialTheme.typography.bodySmall,
                    color = QelionTextSecondary,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis
                )
            }
        }
        if (!isLoading) {
            Icon(
                imageVector = Icons.AutoMirrored.Outlined.ArrowForward,
                contentDescription = null,
                tint = QelionBlueBright,
                modifier = Modifier.size(16.dp)
            )
        }
    }
}

@Composable
fun AuthScreen(
    isSigningIn: Boolean,
    authError: String?,
    onSignInClick: () -> Unit,
    onContinueWithoutAccount: () -> Unit,
    modifier: Modifier = Modifier
) {
    Box(
        modifier = modifier
            .fillMaxSize()
            .background(QelionBlack)
            .drawBehind {
                drawCircle(
                    brush = Brush.radialGradient(
                        colors = listOf(
                            QelionBlue.copy(alpha = 0.16f),
                            Color.Transparent
                        ),
                        center = Offset(size.width * 0.5f, size.height * 0.24f),
                        radius = size.maxDimension * 0.52f
                    )
                )
                drawCircle(
                    brush = Brush.radialGradient(
                        colors = listOf(
                            QelionCyanAccent.copy(alpha = 0.08f),
                            Color.Transparent
                        ),
                        center = Offset(size.width * 0.85f, size.height * 0.78f),
                        radius = size.maxDimension * 0.40f
                    )
                )
            }
            .statusBarsPadding()
            .navigationBarsPadding()
            .padding(horizontal = 20.dp, vertical = 12.dp)
            .testTag("auth_screen")
    ) {
        // Corner skip button: "Continuă fără cont"
        OutlinedButton(
            onClick = onContinueWithoutAccount,
            enabled = !isSigningIn,
            shape = RoundedCornerShape(20.dp),
            colors = ButtonDefaults.outlinedButtonColors(
                containerColor = QelionCharcoal.copy(alpha = 0.85f),
                contentColor = QelionTextSecondary
            ),
            border = androidx.compose.foundation.BorderStroke(1.dp, QelionSurfaceBorder),
            contentPadding = PaddingValues(horizontal = 14.dp, vertical = 8.dp),
            modifier = Modifier
                .align(Alignment.TopEnd)
                .minimumInteractiveComponentSize()
                .testTag("continue_without_account_button")
        ) {
            Text(
                text = stringResource(R.string.auth_skip_guest),
                style = MaterialTheme.typography.labelLarge
            )
            Spacer(modifier = Modifier.width(6.dp))
            Icon(
                imageVector = Icons.AutoMirrored.Outlined.ArrowForward,
                contentDescription = null,
                modifier = Modifier.size(16.dp)
            )
        }

        Column(
            modifier = Modifier
                .align(Alignment.Center)
                .widthIn(max = 460.dp)
                .verticalScroll(rememberScrollState())
                .padding(top = 56.dp, bottom = 20.dp),
            horizontalAlignment = Alignment.CenterHorizontally
        ) {
            Box(
                modifier = Modifier
                    .size(88.dp)
                    .clip(CircleShape)
                    .background(
                        Brush.radialGradient(
                            colors = listOf(QelionBlueContainer, QelionObsidian)
                        )
                    )
                    .border(
                        width = 1.5.dp,
                        brush = Brush.linearGradient(listOf(QelionBlueBright, QelionCyanAccent)),
                        shape = CircleShape
                    ),
                contentAlignment = Alignment.Center
            ) {
                QelionBrandMark(size = 50.dp)
            }

            Spacer(modifier = Modifier.height(16.dp))

            Text(
                text = stringResource(R.string.app_name),
                style = MaterialTheme.typography.displaySmall.copy(fontWeight = FontWeight.Bold),
                color = QelionTextPrimary
            )

            Spacer(modifier = Modifier.height(6.dp))

            Box(
                modifier = Modifier
                    .clip(RoundedCornerShape(10.dp))
                    .background(QelionBlueContainer)
                    .border(1.dp, QelionBlue.copy(alpha = 0.35f), RoundedCornerShape(10.dp))
                    .padding(horizontal = 10.dp, vertical = 4.dp)
            ) {
                Text(
                    text = stringResource(R.string.brand_subtitle),
                    style = MaterialTheme.typography.labelMedium,
                    color = QelionBlueBright
                )
            }

            Spacer(modifier = Modifier.height(22.dp))

            Text(
                text = stringResource(R.string.auth_headline),
                style = MaterialTheme.typography.headlineSmall.copy(fontWeight = FontWeight.SemiBold),
                color = QelionTextPrimary,
                textAlign = TextAlign.Center
            )

            Spacer(modifier = Modifier.height(8.dp))

            Text(
                text = stringResource(R.string.auth_subheadline),
                style = MaterialTheme.typography.bodyMedium,
                color = QelionTextSecondary,
                textAlign = TextAlign.Center
            )

            Spacer(modifier = Modifier.height(22.dp))

            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(18.dp))
                    .background(QelionObsidian.copy(alpha = 0.92f))
                    .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(18.dp))
                    .padding(16.dp),
                verticalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                AuthFeatureRow(
                    icon = Icons.Outlined.CloudSync,
                    text = stringResource(R.string.auth_feature_sync)
                )
                AuthFeatureRow(
                    icon = Icons.Outlined.AutoAwesome,
                    text = stringResource(R.string.auth_feature_memory)
                )
                AuthFeatureRow(
                    icon = Icons.Outlined.Tune,
                    text = stringResource(R.string.auth_feature_models)
                )
                AuthFeatureRow(
                    icon = Icons.Outlined.Shield,
                    text = stringResource(R.string.auth_feature_native)
                )
            }

            Spacer(modifier = Modifier.height(22.dp))

            AnimatedVisibility(
                visible = !authError.isNullOrBlank(),
                enter = fadeIn(),
                exit = fadeOut()
            ) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(bottom = 14.dp)
                        .clip(RoundedCornerShape(12.dp))
                        .background(QelionErrorContainer)
                        .border(1.dp, QelionErrorRed.copy(alpha = 0.5f), RoundedCornerShape(12.dp))
                        .padding(12.dp)
                        .testTag("auth_error_banner"),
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
                        text = authError.orEmpty(),
                        style = MaterialTheme.typography.bodySmall,
                        color = QelionTextPrimary
                    )
                }
            }

            GoogleSignInHeroButton(
                isLoading = isSigningIn,
                onClick = onSignInClick
            )
        }
    }
}

@Composable
private fun AuthFeatureRow(
    icon: ImageVector,
    text: String
) {
    Row(
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        Box(
            modifier = Modifier
                .size(32.dp)
                .clip(RoundedCornerShape(10.dp))
                .background(QelionBlueContainer),
            contentAlignment = Alignment.Center
        ) {
            Icon(
                imageVector = icon,
                contentDescription = null,
                tint = QelionBlueBright,
                modifier = Modifier.size(18.dp)
            )
        }
        Text(
            text = text,
            style = MaterialTheme.typography.bodySmall,
            color = QelionTextPrimary,
            modifier = Modifier.weight(1f)
        )
    }
}

@Composable
fun AccountStatusCard(
    user: AuthUserSummary?,
    syncStatus: CloudSyncStatus,
    isSigningIn: Boolean,
    onSignInClick: () -> Unit,
    onSignOutClick: () -> Unit,
    onDeleteCloudDataClick: (() -> Unit)? = null,
    compact: Boolean = false
) {
    if (user == null) {
        CompactGoogleSignInButton(
            isLoading = isSigningIn,
            onClick = onSignInClick,
            showSubtitle = !compact,
            testTag = if (compact) "drawer_google_sign_in_button" else "settings_google_sign_in_button"
        )
    } else {
        val initials = rememberUserInitials(user.displayName, user.email)
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(14.dp))
                .background(QelionCharcoal)
                .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(14.dp))
                .padding(12.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp)
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Box(
                    modifier = Modifier
                        .size(38.dp)
                        .clip(CircleShape)
                        .background(
                            Brush.linearGradient(listOf(GoogleBlue, QelionCyanAccent))
                        ),
                    contentAlignment = Alignment.Center
                ) {
                    Text(
                        text = initials,
                        style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.Bold),
                        color = Color.White
                    )
                }
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = user.displayName?.takeIf { it.isNotBlank() } ?: user.email.orEmpty(),
                        style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.SemiBold),
                        color = QelionTextPrimary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                    if (!user.email.isNullOrBlank()) {
                        Text(
                            text = user.email,
                            style = MaterialTheme.typography.bodySmall,
                            color = QelionTextTertiary,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                    }
                }
                GoogleLogoMark(size = 18.dp)
            }

            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween,
                modifier = Modifier.fillMaxWidth()
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                    modifier = Modifier
                        .clip(RoundedCornerShape(8.dp))
                        .background(
                            if (syncStatus == CloudSyncStatus.ERROR) QelionErrorContainer
                            else QelionBlueContainer.copy(alpha = 0.7f)
                        )
                        .padding(horizontal = 8.dp, vertical = 4.dp)
                ) {
                    Icon(
                        imageVector = when (syncStatus) {
                            CloudSyncStatus.SYNCING -> Icons.Outlined.CloudSync
                            CloudSyncStatus.ERROR -> Icons.Outlined.ErrorOutline
                            else -> Icons.Outlined.CloudDone
                        },
                        contentDescription = null,
                        tint = if (syncStatus == CloudSyncStatus.ERROR) QelionErrorRed else QelionBlueBright,
                        modifier = Modifier.size(14.dp)
                    )
                    Text(
                        text = when (syncStatus) {
                            CloudSyncStatus.SYNCING -> stringResource(R.string.auth_syncing_badge)
                            CloudSyncStatus.ERROR -> stringResource(R.string.sync_error_generic)
                            else -> stringResource(R.string.auth_signed_in_badge)
                        },
                        style = MaterialTheme.typography.labelSmall,
                        color = if (syncStatus == CloudSyncStatus.ERROR) QelionErrorRed else QelionBlueBright,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                }

                TextButton(
                    onClick = onSignOutClick,
                    contentPadding = PaddingValues(horizontal = 8.dp, vertical = 4.dp),
                    modifier = Modifier
                        .minimumInteractiveComponentSize()
                        .testTag(if (compact) "drawer_sign_out_button" else "settings_sign_out_button")
                ) {
                    Icon(
                        imageVector = Icons.AutoMirrored.Outlined.Logout,
                        contentDescription = null,
                        tint = QelionTextSecondary,
                        modifier = Modifier.size(16.dp)
                    )
                    Spacer(modifier = Modifier.width(4.dp))
                    Text(
                        text = stringResource(R.string.auth_sign_out),
                        style = MaterialTheme.typography.labelMedium,
                        color = QelionTextSecondary
                    )
                }
            }

            if (onDeleteCloudDataClick != null) {
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(1.dp)
                        .background(QelionSubtleDivider)
                )
                TextButton(
                    onClick = onDeleteCloudDataClick,
                    contentPadding = PaddingValues(horizontal = 4.dp, vertical = 4.dp),
                    modifier = Modifier
                        .fillMaxWidth()
                        .minimumInteractiveComponentSize()
                        .testTag("settings_delete_cloud_data_button")
                ) {
                    Icon(
                        imageVector = Icons.Outlined.DeleteOutline,
                        contentDescription = null,
                        tint = QelionErrorRed,
                        modifier = Modifier.size(16.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text(
                        text = stringResource(R.string.auth_delete_cloud_data),
                        style = MaterialTheme.typography.labelMedium,
                        color = QelionErrorRed
                    )
                }
            }
        }
    }
}

private fun rememberUserInitials(displayName: String?, email: String?): String {
    val source = displayName?.trim()?.takeIf { it.isNotEmpty() }
        ?: email?.substringBefore('@')?.trim()?.takeIf { it.isNotEmpty() }
        ?: "Q"
    val parts = source.split(Regex("\\s+")).filter { it.isNotEmpty() }
    return if (parts.size >= 2) {
        "${parts[0].first().uppercaseChar()}${parts[1].first().uppercaseChar()}"
    } else {
        source.take(2).uppercase()
    }
}
