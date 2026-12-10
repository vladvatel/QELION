package com.example.data.ai

import com.example.domain.model.ReasoningLevel
import java.util.concurrent.ConcurrentHashMap

/**
 * Tracks temporary per-reasoning-level quota exhaustion within the active session so QELION can
 * tell the user whether another reasoning level is still available or whether all eligible levels
 * for their current session plan have reached their free quota.
 *
 * This tracker NEVER automatically switches the user's selected [ReasoningLevel].
 */
class QuotaExhaustionTracker(
    private val cooldownMs: Long = DEFAULT_COOLDOWN_MS,
    private val nowMs: () -> Long = { System.currentTimeMillis() }
) {
    companion object {
        const val DEFAULT_COOLDOWN_MS = 120_000L
    }

    private val exhaustedUntilByLevel = ConcurrentHashMap<ReasoningLevel, Long>()

    fun markExhausted(level: ReasoningLevel) {
        exhaustedUntilByLevel[level] = nowMs() + cooldownMs.coerceAtLeast(1_000L)
    }

    fun clearExhausted(level: ReasoningLevel) {
        exhaustedUntilByLevel.remove(level)
    }

    fun isExhausted(level: ReasoningLevel): Boolean {
        val until = exhaustedUntilByLevel[level] ?: return false
        val now = nowMs()
        if (until <= now) {
            exhaustedUntilByLevel.remove(level, until)
            return false
        }
        return true
    }

    fun areAllEligibleExhausted(eligibleLevels: List<ReasoningLevel>): Boolean {
        if (eligibleLevels.isEmpty()) return false
        return eligibleLevels.all { isExhausted(it) }
    }

    fun reset() {
        exhaustedUntilByLevel.clear()
    }
}
