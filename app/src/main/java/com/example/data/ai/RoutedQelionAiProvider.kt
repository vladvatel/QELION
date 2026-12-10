package com.example.data.ai

import android.content.Context
import com.example.R
import com.example.data.memory.ContextTurn
import com.example.domain.model.ReasoningLevel
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.onEach

/**
 * Unified QELION [AiProvider] router across all 4 reasoning levels:
 * - [ReasoningLevel.LOW] -> Gemini 3.5 Flash-Lite (Firebase AI Logic)
 * - [ReasoningLevel.MEDIUM] -> Qwen cascade on Cloudflare Worker (Google Sign-In required)
 * - [ReasoningLevel.HIGH] -> Gemini 3.8 Flash (Firebase AI Logic)
 * - [ReasoningLevel.MAX] -> Gemini 4 Hydrogen (Firebase AI Logic)
 *
 * Strictly preserves the user's selected reasoning level (never auto-downgrades on quota) and
 * emits exact Romanian quota messages based on whether other eligible levels remain available.
 */
class RoutedQelionAiProvider(
    private val context: Context,
    private val geminiProvider: AiProvider,
    private val mediumQwenProvider: AiProvider,
    private val isSignedInProvider: () -> Boolean,
    private val quotaTracker: QuotaExhaustionTracker = QuotaExhaustionTracker(),
    private val stringResolver: (Int) -> String = { resId -> context.getString(resId) }
) : AiProvider {

    override val supportsWebSearch: Boolean
        get() = geminiProvider.supportsWebSearch

    override fun supportsWebSearch(reasoningLevel: ReasoningLevel): Boolean =
        if (reasoningLevel == ReasoningLevel.MEDIUM) {
            false
        } else {
            geminiProvider.supportsWebSearch(reasoningLevel)
        }

    override fun streamReply(
        referenceContext: String?,
        history: List<ContextTurn>,
        userPrompt: String,
        includeDeveloperIntroQuestion: Boolean
    ): Flow<AiStreamEvent> = streamReply(
        referenceContext = referenceContext,
        history = history,
        userPrompt = userPrompt,
        includeDeveloperIntroQuestion = includeDeveloperIntroQuestion,
        reasoningLevel = ReasoningLevel.DEFAULT
    )

    override fun streamReply(
        referenceContext: String?,
        history: List<ContextTurn>,
        userPrompt: String,
        includeDeveloperIntroQuestion: Boolean,
        reasoningLevel: ReasoningLevel
    ): Flow<AiStreamEvent> = flow {
        val isSignedIn = isSignedInProvider()
        if (reasoningLevel.requiresGoogleSignIn && !isSignedIn) {
            throw AiProviderException(
                message = stringResolver(R.string.error_qwen_requires_google_auth),
                isQuotaFailure = false
            )
        }

        val targetProvider = if (reasoningLevel == ReasoningLevel.MEDIUM) {
            mediumQwenProvider
        } else {
            geminiProvider
        }

        targetProvider.streamReply(
            referenceContext = referenceContext,
            history = history,
            userPrompt = userPrompt,
            includeDeveloperIntroQuestion = includeDeveloperIntroQuestion,
            reasoningLevel = reasoningLevel
        ).onEach { event ->
            if (event is AiStreamEvent.Completed) {
                quotaTracker.clearExhausted(reasoningLevel)
            }
        }.catch { error ->
            if (error is CancellationException) {
                throw error
            }
            val providerErr = error as? AiProviderException
            val isQuota = providerErr?.isQuotaFailure == true
            if (isQuota) {
                quotaTracker.markExhausted(reasoningLevel)
                val eligibleLevels = ReasoningLevel.eligibleLevels(isSignedIn)
                val messageRes = if (quotaTracker.areAllEligibleExhausted(eligibleLevels)) {
                    R.string.error_all_plans_quota_exceeded
                } else {
                    R.string.error_current_tier_quota_exceeded
                }
                throw AiProviderException(
                    message = stringResolver(messageRes),
                    cause = error,
                    isQuotaFailure = true
                )
            }
            if (providerErr != null) {
                throw providerErr
            }
            throw AiProviderException(
                message = stringResolver(R.string.error_generic),
                cause = error,
                isQuotaFailure = false
            )
        }.collect { event ->
            emit(event)
        }
    }

    override suspend fun summarizeConversation(
        existingSummary: String?,
        messagesToSummarize: List<ContextTurn>
    ): String? {
        val geminiSummary = geminiProvider.summarizeConversation(existingSummary, messagesToSummarize)
        if (!geminiSummary.isNullOrBlank()) return geminiSummary
        if (isSignedInProvider()) {
            return mediumQwenProvider.summarizeConversation(existingSummary, messagesToSummarize)
        }
        return null
    }
}
