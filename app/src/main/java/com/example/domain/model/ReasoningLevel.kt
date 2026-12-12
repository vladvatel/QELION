package com.example.domain.model

/**
 * The four reasoning levels supported by QELION.
 *
 * Global model ranking order:
 * 1. Gemini 4 Hydrogen (MAX)
 * 2. Gemini 3.8 Flash (HIGH)
 * 3. Gemini 3.5 Flash-Lite (LOW)
 * 4. Qwen3.8 27B — Groq (MEDIUM #1)
 * 5. Qwen3.8 27B — OpenRouter (MEDIUM #2)
 * 6. Qwen2.5 Coder 32B — Cloudflare Workers AI (MEDIUM #3)
 */
enum class ReasoningLevel(val storageKey: String) {
    LOW("low"),
    MEDIUM("medium"),
    HIGH("high"),
    MAX("max");

    val requiresGoogleSignIn: Boolean
        get() = this == MEDIUM

    companion object {
        val DEFAULT: ReasoningLevel = MAX

        fun fromStorageKey(raw: String?): ReasoningLevel {
            if (raw.isNullOrBlank()) return DEFAULT
            return entries.firstOrNull { it.storageKey.equals(raw.trim(), ignoreCase = true) } ?: DEFAULT
        }

        fun eligibleLevels(isSignedIn: Boolean): List<ReasoningLevel> =
            if (isSignedIn) entries.toList() else entries.filterNot { it.requiresGoogleSignIn }

        fun effectiveForAuth(selected: ReasoningLevel, isSignedIn: Boolean): ReasoningLevel =
            if (!isSignedIn && selected.requiresGoogleSignIn) DEFAULT else selected

        fun effectiveForAvailability(
            selected: ReasoningLevel,
            isSignedIn: Boolean,
            isMediumBackendConfigured: Boolean = true
        ): ReasoningLevel =
            if (selected.requiresGoogleSignIn && (!isSignedIn || !isMediumBackendConfigured)) {
                DEFAULT
            } else {
                selected
            }
    }
}
