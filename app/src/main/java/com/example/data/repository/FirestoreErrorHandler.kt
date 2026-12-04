package com.example.data.repository

import android.util.Log
import com.example.core.logging.LogRedactor
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CancellationException

enum class OperationType(val value: String) {
    CREATE("create"),
    UPDATE("update"),
    DELETE("delete"),
    LIST("list"),
    GET("get"),
    WRITE("write"),
}

/**
 * Builds a structured, PII-free JSON diagnostic entry for Firestore errors.
 * Never includes user IDs, emails, provider profile details, tokens, or raw document IDs.
 */
fun buildSanitizedFirestoreErrorPayload(
    exception: Throwable,
    operationType: OperationType,
    path: String?,
    isAuthenticated: Boolean
): String {
    val causes = generateSequence(exception) { it.cause }
    val rootError = causes.firstOrNull { it is FirebaseFirestoreException }
        ?: causes.firstOrNull { it !is CancellationException }
        ?: exception

    val firestoreCode = (rootError as? FirebaseFirestoreException)?.code?.name
    val errorCategory = rootError::class.java.simpleName.ifBlank { "Exception" }
    val redactedPath = LogRedactor.redactFirestorePath(path) ?: "unknown"
    val sanitizedMessage = LogRedactor.sanitizeMessage(rootError.message)

    return buildString {
        append('{')
        append("\"operationType\":\"").append(escapeJsonString(operationType.value)).append("\",")
        append("\"collectionPath\":\"").append(escapeJsonString(redactedPath)).append("\",")
        append("\"errorCategory\":\"").append(escapeJsonString(errorCategory)).append("\",")
        if (firestoreCode != null) {
            append("\"errorCode\":\"").append(escapeJsonString(firestoreCode)).append("\",")
        }
        append("\"authenticated\":").append(isAuthenticated).append(',')
        append("\"message\":\"").append(escapeJsonString(sanitizedMessage)).append('"')
        append('}')
    }
}

private fun escapeJsonString(input: String): String {
    val sb = StringBuilder(input.length + 8)
    for (ch in input) {
        when (ch) {
            '\\' -> sb.append("\\\\")
            '"' -> sb.append("\\\"")
            '\b' -> sb.append("\\b")
            '\u000C' -> sb.append("\\f")
            '\n' -> sb.append("\\n")
            '\r' -> sb.append("\\r")
            '\t' -> sb.append("\\t")
            else -> if (ch.code < 0x20) {
                sb.append(String.format("\\u%04x", ch.code))
            } else {
                sb.append(ch)
            }
        }
    }
    return sb.toString()
}

fun handleFirestoreError(
    exception: Throwable,
    operationType: OperationType,
    path: String?
): String {
    val isAuthenticated = runCatching { FirebaseAuth.getInstance().currentUser != null }
        .getOrDefault(false)

    val jsonString = buildSanitizedFirestoreErrorPayload(
        exception = exception,
        operationType = operationType,
        path = path,
        isAuthenticated = isAuthenticated
    )
    Log.e("FirestoreError", "Firestore Error: $jsonString")
    return jsonString
}
