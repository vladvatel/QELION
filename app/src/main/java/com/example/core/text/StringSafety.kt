package com.example.core.text

/**
 * Truncates this string to at most [maxChars] UTF-16 code units without splitting a surrogate pair
 * (preventing a trailing dangling high surrogate `\uD800..\uDBFF`).
 */
fun String.safeTruncate(maxChars: Int): String {
    if (maxChars <= 0) return ""
    if (length <= maxChars) return this
    var end = maxChars
    if (end > 0 && this[end - 1].isHighSurrogate()) {
        end -= 1
    }
    return if (end <= 0) "" else substring(0, end)
}

/**
 * Trims a [StringBuilder] to at most [maxChars] UTF-16 code units without leaving a dangling
 * high surrogate at the end.
 */
fun StringBuilder.safeSetLength(maxChars: Int) {
    if (maxChars <= 0) {
        setLength(0)
        return
    }
    if (length <= maxChars) return
    var end = maxChars
    if (end > 0 && this[end - 1].isHighSurrogate()) {
        end -= 1
    }
    setLength(end.coerceAtLeast(0))
}
