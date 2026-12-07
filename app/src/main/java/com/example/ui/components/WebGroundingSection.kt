package com.example.ui.components

import android.annotation.SuppressLint
import android.content.Intent
import android.graphics.Color as AndroidColor
import android.net.Uri
import android.view.ViewGroup
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.OpenInNew
import androidx.compose.material.icons.outlined.Language
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import com.example.R
import com.example.data.ai.GroundingMetadataMerger
import com.example.domain.model.WebGroundingInfo
import com.example.domain.model.WebGroundingSource
import com.example.ui.theme.QelionBlueBright
import com.example.ui.theme.QelionCharcoalElevated
import com.example.ui.theme.QelionSurfaceBorder
import com.example.ui.theme.QelionTextPrimary
import com.example.ui.theme.QelionTextSecondary

/**
 * Displays session-only Google Search grounding attributions (`groundingChunks` source links
 * and verbatim `searchEntryPoint.renderedContent` Google Search suggestions inside a hardened
 * `WebView`) per Firebase AI Logic & Gemini API Grounding terms.
 *
 * No URLs or clicks are stored, logged, or tracked.
 */
@Composable
fun WebGroundingSection(
    grounding: WebGroundingInfo,
    modifier: Modifier = Modifier
) {
    if (!grounding.hasVisibleContent) return

    val uriHandler = LocalUriHandler.current

    Column(
        modifier = modifier
            .fillMaxWidth()
            .padding(top = 6.dp)
            .testTag("web_grounding_section"),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        if (grounding.sources.isNotEmpty()) {
            Column(
                verticalArrangement = Arrangement.spacedBy(6.dp),
                modifier = Modifier.fillMaxWidth()
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    Icon(
                        imageVector = Icons.Outlined.Language,
                        contentDescription = null,
                        tint = QelionTextSecondary,
                        modifier = Modifier.size(14.dp)
                    )
                    Text(
                        text = stringResource(R.string.web_sources_title),
                        style = MaterialTheme.typography.labelMedium.copy(fontWeight = FontWeight.Medium),
                        color = QelionTextSecondary
                    )
                }

                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .horizontalScroll(rememberScrollState())
                        .testTag("web_sources_row"),
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    grounding.sources.forEachIndexed { index, source ->
                        WebSourceChip(
                            source = source,
                            index = index,
                            onClick = {
                                if (GroundingMetadataMerger.isSafeWebUri(source.uri)) {
                                    runCatching { uriHandler.openUri(source.uri) }
                                }
                            }
                        )
                    }
                }
            }
        }

        val entryPointHtml = grounding.searchEntryPointHtml
        if (!entryPointHtml.isNullOrBlank()) {
            SearchEntryPointWebView(
                renderedHtml = entryPointHtml,
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(min = 44.dp, max = 140.dp)
                    .clip(RoundedCornerShape(12.dp))
                    .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
                    .testTag("google_search_suggestions_webview")
            )
        }
    }
}

@Composable
private fun WebSourceChip(
    source: WebGroundingSource,
    index: Int,
    onClick: () -> Unit
) {
    val openDesc = stringResource(R.string.cd_open_web_source, source.title)
    Row(
        modifier = Modifier
            .heightIn(min = 48.dp)
            .widthIn(max = 220.dp)
            .clip(RoundedCornerShape(12.dp))
            .background(QelionCharcoalElevated)
            .border(1.dp, QelionSurfaceBorder, RoundedCornerShape(12.dp))
            .clickable(onClick = onClick)
            .semantics { contentDescription = openDesc }
            .padding(horizontal = 12.dp, vertical = 8.dp)
            .testTag("web_source_chip_$index"),
        verticalAlignment = Alignment.CenterVertically
    ) {
        Text(
            text = source.title,
            style = MaterialTheme.typography.labelMedium,
            color = QelionTextPrimary,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
            modifier = Modifier.weight(1f, fill = false)
        )
        Spacer(modifier = Modifier.width(6.dp))
        Icon(
            imageVector = Icons.AutoMirrored.Outlined.OpenInNew,
            contentDescription = null,
            tint = QelionBlueBright,
            modifier = Modifier.size(13.dp)
        )
    }
}

/**
 * Renders Google's `searchEntryPoint.renderedContent` verbatim in a locked-down [WebView]
 * (JavaScript disabled, file/content access disabled, external-browser-only `https://` links,
 * zero click tracking).
 */
@SuppressLint("SetJavaScriptEnabled")
@Composable
private fun SearchEntryPointWebView(
    renderedHtml: String,
    modifier: Modifier = Modifier
) {
    val cd = stringResource(R.string.web_search_suggestions_cd)
    AndroidView(
        modifier = modifier.semantics { contentDescription = cd },
        factory = { context ->
            WebView(context).apply {
                layoutParams = ViewGroup.LayoutParams(
                    ViewGroup.LayoutParams.MATCH_PARENT,
                    ViewGroup.LayoutParams.WRAP_CONTENT
                )
                setBackgroundColor(AndroidColor.TRANSPARENT)
                isVerticalScrollBarEnabled = false
                isHorizontalScrollBarEnabled = true
                settings.apply {
                    javaScriptEnabled = false
                    allowFileAccess = false
                    allowContentAccess = false
                    domStorageEnabled = false
                    databaseEnabled = false
                    setSupportMultipleWindows(false)
                    setGeolocationEnabled(false)
                    mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
                    cacheMode = WebSettings.LOAD_NO_CACHE
                    loadsImagesAutomatically = true
                }
                webViewClient = object : WebViewClient() {
                    override fun shouldOverrideUrlLoading(
                        view: WebView?,
                        request: WebResourceRequest?
                    ): Boolean {
                        val url = request?.url?.toString() ?: return true
                        if (url.startsWith("https://", ignoreCase = true) &&
                            GroundingMetadataMerger.isSafeWebUri(url)
                        ) {
                            val intent = Intent(Intent.ACTION_VIEW, Uri.parse(url)).apply {
                                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                            }
                            runCatching { context.startActivity(intent) }
                        }
                        // Never navigate inside the suggestion widget itself.
                        return true
                    }
                }
            }
        },
        update = { webView ->
            if (webView.tag != renderedHtml) {
                webView.tag = renderedHtml
                webView.loadDataWithBaseURL(
                    "https://www.google.com",
                    renderedHtml,
                    "text/html",
                    "UTF-8",
                    null
                )
            }
        },
        onRelease = { webView ->
            webView.stopLoading()
            webView.destroy()
        }
    )
}
