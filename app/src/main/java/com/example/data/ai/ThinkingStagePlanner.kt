package com.example.data.ai

import com.example.data.memory.PromptSecurityFormatter
import com.example.domain.model.AttachedDocument
import java.text.Normalizer

object ThinkingStagePlanner {

    const val STAGE_NEUTRAL = "Se analizează cererea..."
    const val STAGE_ATTACHMENT = "Se analizează documentul..."
    const val STAGE_FORMULATING = "Se formulează răspunsul..."

    /**
     * Explicit web-search / URL cues only.
     * Normal non-explicit queries still receive `Tool.googleSearch()` on search-capable
     * Gemini models so the model itself decides whether live search is needed.
     */
    private val EXPLICIT_WEB_SEARCH_PATTERNS = listOf(
        // Direct HTTP/HTTPS URL
        Regex("https?://\\S+"),
        // Romanian explicit search / verification phrases
        Regex("\\bcaut(?:a|am|ati|are|ari|e)?\\s+(?:te\\s+rog\\s+)?(?:pe\\s+)?(?:web|internet|net|online|google)\\b"),
        Regex("\\bfa\\s+o\\s+cautare(?:\\s+(?:pe\\s+)?(?:web|internet|net|online|google))?\\b"),
        Regex("\\bcautare\\s+(?:pe\\s+)?(?:web|internet|net|online|google)\\b"),
        Regex("\\bverifica(?:\\s+te\\s+rog)?\\s+(?:online|pe\\s+web|pe\\s+internet|pe\\s+net|pe\\s+google)\\b"),
        Regex("\\binterogheaza\\s+(?:web-?ul|internetul|google)\\b"),
        // English explicit search / verification phrases
        Regex("\\bsearch\\s+(?:on\\s+)?(?:the\\s+web|the\\s+internet|online|google)\\b"),
        Regex("\\b(?:web|online|google)\\s+search\\b"),
        Regex("\\bgoogle\\s+it\\b"),
        Regex("\\b(?:look\\s+up|lookup|verify|check)\\s+(?:online|on\\s+the\\s+web|on\\s+the\\s+internet|on\\s+google)\\b")
    )

    /**
     * Returns `true` ONLY when the active user request explicitly asks for a web search,
     * online verification, or includes an `http(s)://` URL.
     *
     * Inspects strictly `<qelion_user_request>` so URLs or search phrases inside attached
     * documents or reference memory never force explicit web search.
     */
    fun requiresExplicitWebSearch(userPrompt: String): Boolean {
        val questionText = PromptSecurityFormatter.extractUserRequestText(userPrompt)
        val normalized = normalizeForMatch(questionText)
        if (normalized.isBlank()) return false
        return EXPLICIT_WEB_SEARCH_PATTERNS.any { pattern -> pattern.containsMatchIn(normalized) }
    }

    /**
     * Alias delegating to [requiresExplicitWebSearch].
     */
    fun requiresWebSearch(userPrompt: String): Boolean = requiresExplicitWebSearch(userPrompt)

    /**
     * Returns a minimal, neutral progress stage list without keyword/substring heuristics
     * (avoiding false positives such as `"capitala"` matching `"api"`).
     * Only distinguishes whether an attachment is present.
     */
    fun planStages(
        userPrompt: String = "",
        attachedDocument: AttachedDocument? = null,
        hasContextMemory: Boolean = false,
        hasAttachment: Boolean = attachedDocument != null,
        webSearchAvailable: Boolean = true
    ): List<String> {
        return if (attachedDocument != null || hasAttachment) {
            listOf(STAGE_ATTACHMENT, STAGE_FORMULATING)
        } else {
            listOf(STAGE_NEUTRAL)
        }
    }

    private fun normalizeForMatch(input: String): String {
        val decomposed = Normalizer.normalize(input.lowercase(), Normalizer.Form.NFD)
        return decomposed.replace(Regex("\\p{InCombiningDiacriticalMarks}+"), "")
    }
}
