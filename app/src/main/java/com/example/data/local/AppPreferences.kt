package com.example.data.local

import android.content.Context

enum class StartupDestination {
    NEW_CHAT,
    LAST_CONVERSATION
}

interface AppPreferences {
    fun getStartupDestination(): StartupDestination
    fun setStartupDestination(destination: StartupDestination)
    fun hasCompletedStartupChoice(): Boolean
    fun markStartupChoiceCompleted()
    fun hasShownDeveloperIntroPrompt(): Boolean
    fun markDeveloperIntroPromptShown()
    fun hasSeenAuthScreen(): Boolean
    fun markAuthScreenSeen()
    fun getSentRequestsCount(): Int
    fun incrementAndGetRequestCount(): Int
    fun hasAskedNotificationPermission(): Boolean
    fun markNotificationPermissionAsked()
    fun hasDeclinedNotificationPrompt(): Boolean = false
    fun markNotificationPromptDeclined() {}
    fun getSelectedReasoningLevel(): com.example.domain.model.ReasoningLevel =
        com.example.domain.model.ReasoningLevel.DEFAULT
    fun setSelectedReasoningLevel(level: com.example.domain.model.ReasoningLevel) {}
}

class SharedPrefsAppPreferences(context: Context) : AppPreferences {

    private val prefs = context.applicationContext.getSharedPreferences(
        "qelion_preferences",
        Context.MODE_PRIVATE
    )

    override fun getStartupDestination(): StartupDestination {
        val raw = prefs.getString(KEY_STARTUP_DESTINATION, StartupDestination.NEW_CHAT.name)
        return runCatching { StartupDestination.valueOf(raw ?: "") }
            .getOrDefault(StartupDestination.NEW_CHAT)
    }

    override fun setStartupDestination(destination: StartupDestination) {
        prefs.edit().putString(KEY_STARTUP_DESTINATION, destination.name).apply()
    }

    override fun hasCompletedStartupChoice(): Boolean =
        prefs.getBoolean(KEY_HAS_COMPLETED_STARTUP_CHOICE, false)

    override fun markStartupChoiceCompleted() {
        prefs.edit().putBoolean(KEY_HAS_COMPLETED_STARTUP_CHOICE, true).apply()
    }

    override fun hasShownDeveloperIntroPrompt(): Boolean =
        prefs.getBoolean(KEY_HAS_SHOWN_DEV_INTRO, false)

    override fun markDeveloperIntroPromptShown() {
        prefs.edit().putBoolean(KEY_HAS_SHOWN_DEV_INTRO, true).apply()
    }

    override fun hasSeenAuthScreen(): Boolean =
        prefs.getBoolean(KEY_HAS_SEEN_AUTH_SCREEN, false)

    override fun markAuthScreenSeen() {
        prefs.edit().putBoolean(KEY_HAS_SEEN_AUTH_SCREEN, true).apply()
    }

    private val requestCountLock = Any()

    override fun getSentRequestsCount(): Int = synchronized(requestCountLock) {
        prefs.getInt(KEY_SENT_REQUESTS_COUNT, 0)
    }

    override fun incrementAndGetRequestCount(): Int = synchronized(requestCountLock) {
        val next = prefs.getInt(KEY_SENT_REQUESTS_COUNT, 0) + 1
        prefs.edit().putInt(KEY_SENT_REQUESTS_COUNT, next).apply()
        next
    }

    override fun hasAskedNotificationPermission(): Boolean =
        prefs.getBoolean(KEY_HAS_ASKED_NOTIFICATION_PERMISSION, false)

    override fun markNotificationPermissionAsked() {
        prefs.edit().putBoolean(KEY_HAS_ASKED_NOTIFICATION_PERMISSION, true).apply()
    }

    override fun hasDeclinedNotificationPrompt(): Boolean =
        prefs.getBoolean(KEY_HAS_DECLINED_NOTIFICATION_PROMPT, false)

    override fun markNotificationPromptDeclined() {
        prefs.edit().putBoolean(KEY_HAS_DECLINED_NOTIFICATION_PROMPT, true).apply()
    }

    override fun getSelectedReasoningLevel(): com.example.domain.model.ReasoningLevel {
        val raw = prefs.getString(KEY_SELECTED_REASONING_LEVEL, null)
        return com.example.domain.model.ReasoningLevel.fromStorageKey(raw)
    }

    override fun setSelectedReasoningLevel(level: com.example.domain.model.ReasoningLevel) {
        prefs.edit().putString(KEY_SELECTED_REASONING_LEVEL, level.storageKey).apply()
    }

    private companion object {
        const val KEY_STARTUP_DESTINATION = "startup_destination"
        const val KEY_HAS_COMPLETED_STARTUP_CHOICE = "has_completed_startup_choice"
        const val KEY_HAS_SHOWN_DEV_INTRO = "has_shown_dev_intro_prompt"
        const val KEY_HAS_SEEN_AUTH_SCREEN = "has_seen_auth_screen"
        const val KEY_SENT_REQUESTS_COUNT = "sent_requests_count"
        const val KEY_HAS_ASKED_NOTIFICATION_PERMISSION = "has_asked_notification_permission"
        const val KEY_HAS_DECLINED_NOTIFICATION_PROMPT = "has_declined_notification_prompt"
        const val KEY_SELECTED_REASONING_LEVEL = "selected_reasoning_level"
    }
}
