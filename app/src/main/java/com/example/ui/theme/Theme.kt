package com.example.ui.theme

import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Shapes
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.ui.unit.dp

private val ColorTokenSurfaceHighest = androidx.compose.ui.graphics.Color(0xFF1F283B)

private val QelionDarkColorScheme = darkColorScheme(
    primary = QelionBlue,
    onPrimary = QelionTextPrimary,
    primaryContainer = QelionBlueContainer,
    onPrimaryContainer = QelionBlueBright,
    secondary = QelionCyanAccent,
    onSecondary = QelionBlack,
    secondaryContainer = QelionCharcoalElevated,
    onSecondaryContainer = QelionTextPrimary,
    tertiary = QelionBlueBright,
    background = QelionBlack,
    onBackground = QelionTextPrimary,
    surface = QelionObsidian,
    onSurface = QelionTextPrimary,
    surfaceVariant = QelionCharcoal,
    onSurfaceVariant = QelionTextSecondary,
    surfaceContainerLowest = QelionBlack,
    surfaceContainerLow = QelionObsidian,
    surfaceContainer = QelionCharcoal,
    surfaceContainerHigh = QelionCharcoalElevated,
    surfaceContainerHighest = ColorTokenSurfaceHighest,
    outline = QelionSurfaceBorder,
    outlineVariant = QelionSubtleDivider,
    error = QelionErrorRed,
    onError = QelionBlack,
    errorContainer = QelionErrorContainer,
    onErrorContainer = QelionErrorRed
)

val QelionShapes = Shapes(
    extraSmall = RoundedCornerShape(8.dp),
    small = RoundedCornerShape(12.dp),
    medium = RoundedCornerShape(16.dp),
    large = RoundedCornerShape(22.dp),
    extraLarge = RoundedCornerShape(28.dp)
)

@Composable
fun QelionTheme(
    content: @Composable () -> Unit
) {
    // Dark theme by default per QELION visual direction
    MaterialTheme(
        colorScheme = QelionDarkColorScheme,
        typography = QelionTypography,
        shapes = QelionShapes,
        content = content
    )
}
