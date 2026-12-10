package com.example.core.logging

import com.example.core.text.safeTruncate

/**
 * Redacts personal data, identifiers, emails, tokens, and concrete Firestore document paths
 * before diagnostic messages are emitted to Logcat.
 */
object LogRedactor {
    private val EMAIL_REGEX = Regex(
        "[a-zA-Z0-9._%+\\-]+@[a-zA-Z0-9.\\-]+\\.[a-zA-Z]{2,}"
    )
    private val BEARER_OR_JWT_REGEX = Regex(
        "(?i)(?:bearer\\s+[a-zA-Z0-9._~+/\\-=]+|eyJ[a-zA-Z0-9_\\-]+\\.[a-zA-Z0-9_\\-]+\\.[a-zA-Z0-9_\\-]+)"
    )
    private val OAUTH_ACCESS_TOKEN_REGEX = Regex("ya29\\.[0-9A-Za-z._\\-]+")
    private val API_KEY_REGEX = Regex("AIza[0-9A-Za-z_\\-]{16,}")
    private val FIRESTORE_USER_PATH_REGEX = Regex(
        "users/[^/\\s,;\"')\\]]+(?:/conversations/[^/\\s,;\"')\\]]+(?:/messages/[^/\\s,;\"')\\]]+)?)?"
    )
    private val FIRESTORE_MEMORY_PATH_REGEX = Regex(
        "users/[^/\\s,;\"')\\]]+/memoryFacts(?:/[^/\\s,;\"')\\]]+)?"
    )
    private val UUID_REGEX = Regex(
        "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    )
    private val JSON_AUTH_FIELD_REGEX = Regex(
        "(\"(?:uid|userId|user_id|email|token|access_token|refresh_token|id_token|secret)\"\\s*:\\s*\")[^\"]*(\")",
        RegexOption.IGNORE_CASE
    )
    private val UID_KEY_VALUE_REGEX = Regex(
        "(?i)(uid|userId|user_id|email|token|access_token|refresh_token|id_token|secret)\\s*[:=]\\s*[^\\s,;}\"']+"
    )
    private const val MAX_PRE_REGEX_INPUT_LENGTH = 4_000
    private const val MAX_MESSAGE_LENGTH = 240

    /**
     * Converts concrete Firestore paths (containing UIDs and document IDs) into structural
     * collection templates without exposing identifiers.
     */
    fun redactFirestorePath(path: String?): String? {
        if (path.isNullOrBlank()) return null
        val trimmed = path.trim().trim('/')
        if (trimmed.isEmpty()) return null
        val segments = trimmed.split('/')
        val redacted = segments.mapIndexed { index, segment ->
            when {
                index == 1 && segments.getOrNull(0) == "users" -> "{uid}"
                index == 3 && segments.getOrNull(2) == "conversations" -> "{conversationId}"
                index == 5 && segments.getOrNull(4) == "messages" -> "{messageId}"
                index == 3 && segments.getOrNull(2) == "memoryFacts" -> "{factId}"
                index % 2 == 1 -> "{docId}"
                else -> segment
            }
        }
        return redacted.joinToString("/")
    }

    /**
     * Strips emails, JWT/bearer/OAuth tokens, API keys, UUIDs, JSON/key-value auth fields, and
     * concrete Firestore document paths from a technical error message.
     */
    fun sanitizeMessage(raw: String?): String {
        if (raw.isNullOrBlank()) return "none"
        var cleaned = raw
            .replace("\r", " ")
            .replace("\n", " ")
            .trim()
            .safeTruncate(MAX_PRE_REGEX_INPUT_LENGTH)
        cleaned = BEARER_OR_JWT_REGEX.replace(cleaned, "[REDACTED_TOKEN]")
        cleaned = OAUTH_ACCESS_TOKEN_REGEX.replace(cleaned, "[REDACTED_TOKEN]")
        cleaned = API_KEY_REGEX.replace(cleaned, "[REDACTED_KEY]")
        cleaned = EMAIL_REGEX.replace(cleaned, "[REDACTED_EMAIL]")
        cleaned = FIRESTORE_MEMORY_PATH_REGEX.replace(cleaned) { match ->
            redactFirestorePath(match.value) ?: "users/{uid}/memoryFacts"
        }
        cleaned = FIRESTORE_USER_PATH_REGEX.replace(cleaned) { match ->
            redactFirestorePath(match.value) ?: "users/{uid}"
        }
        cleaned = JSON_AUTH_FIELD_REGEX.replace(cleaned) { match ->
            "${match.groupValues[1]}[REDACTED]${match.groupValues[2]}"
        }
        cleaned = UID_KEY_VALUE_REGEX.replace(cleaned) { match ->
            val key = match.groupValues[1]
            "$key=[REDACTED]"
        }
        cleaned = UUID_REGEX.replace(cleaned, "{id}")
        return if (cleaned.length > MAX_MESSAGE_LENGTH) {
            cleaned.safeTruncate(MAX_MESSAGE_LENGTH) + "…"
        } else {
            cleaned
        }
    }

    /**
     * Produces a concise, PII-free diagnostic summary for an exception.
     */
    fun summarizeThrowable(error: Throwable): String {
        val typeName = error::class.java.simpleName.ifBlank { "Exception" }
        val sanitized = sanitizeMessage(error.message)
        return "$typeName: $sanitized"
    }
}
