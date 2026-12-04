package com.example.data.memory

import com.example.domain.model.AttachedDocument
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.domain.model.MessageRole

data class ContextTurn(
    val role: MessageRole,
    val text: String
)

data class MemoryContextWindow(
    val systemAddendum: String?,
    val history: List<ContextTurn>,
    val currentPrompt: String
)

interface ContextManager {
    fun buildContextWindow(
        conversation: Conversation?,
        messages: List<ChatMessage>,
        memoryFacts: List<MemoryFact>,
        pendingUserText: String,
        pendingDocument: AttachedDocument?,
        includeDeveloperIntroQuestion: Boolean = false
    ): MemoryContextWindow

    fun buildPromptForMessage(
        userText: String,
        attachmentName: String?,
        attachmentFormatLabel: String?,
        attachmentContent: String?
    ): String

    fun deriveConversationTitle(userText: String, document: AttachedDocument?): String
}

class DefaultContextManager : ContextManager {

    companion object {
        private const val MAX_HISTORY_CHARS = 80_000
        private const val MAX_TURN_DOC_CHARS_IN_HISTORY = 18_000
        private const val MAX_TITLE_LENGTH = 44
        const val DEVELOPER_INTRO_QUESTION = "Dorești să îți spun cine este Vlad Vațel, dezvoltatorul meu?"
    }

    override fun buildContextWindow(
        conversation: Conversation?,
        messages: List<ChatMessage>,
        memoryFacts: List<MemoryFact>,
        pendingUserText: String,
        pendingDocument: AttachedDocument?,
        includeDeveloperIntroQuestion: Boolean
    ): MemoryContextWindow {
        val validMessages = messages.filter { !it.isError && it.content.isNotBlank() }

        // Keep most recent turns within character budget
        val selectedTurns = mutableListOf<ContextTurn>()
        var accumulatedChars = 0
        for (msg in validMessages.reversed()) {
            val formatted = if (msg.role == MessageRole.USER && msg.attachmentContent != null) {
                val truncatedDoc = if (msg.attachmentContent.length > MAX_TURN_DOC_CHARS_IN_HISTORY) {
                    msg.attachmentContent.take(MAX_TURN_DOC_CHARS_IN_HISTORY) + "\n[…conținut trunchiat în istoric…]"
                } else {
                    msg.attachmentContent
                }
                buildPromptForMessage(
                    userText = msg.content,
                    attachmentName = msg.attachmentName,
                    attachmentFormatLabel = msg.attachmentFormat?.label,
                    attachmentContent = truncatedDoc
                )
            } else {
                msg.content
            }

            if (accumulatedChars + formatted.length > MAX_HISTORY_CHARS && selectedTurns.isNotEmpty()) {
                break
            }
            accumulatedChars += formatted.length
            selectedTurns.add(ContextTurn(role = msg.role, text = formatted))
        }
        selectedTurns.reverse()

        // Ensure history starts with USER and alternates cleanly if possible
        val normalizedHistory = normalizeTurns(selectedTurns)

        val currentPrompt = buildPromptForMessage(
            userText = pendingUserText,
            attachmentName = pendingDocument?.fileName,
            attachmentFormatLabel = pendingDocument?.format?.label,
            attachmentContent = pendingDocument?.extractedText
        )

        val addendumBuilder = StringBuilder()
        if (!conversation?.summaryMemory.isNullOrBlank()) {
            addendumBuilder.append("Rezumat memorie conversație:\n")
            addendumBuilder.append(conversation?.summaryMemory?.trim())
            addendumBuilder.append("\n\n")
        }
        if (memoryFacts.isNotEmpty()) {
            addendumBuilder.append("Memorie pe termen lung (fapte reținute despre utilizator/preferințe):\n")
            memoryFacts.take(15).forEach { fact ->
                addendumBuilder.append("- ${fact.key}: ${fact.value}\n")
            }
            addendumBuilder.append("\n")
        }
        if (includeDeveloperIntroQuestion) {
            addendumBuilder.append(
                "Acesta este primul mesaj al utilizatorului după instalarea aplicației. " +
                    "La sfârșitul răspunsului tău, adaugă pe o linie nouă exact întrebarea: " +
                    "„$DEVELOPER_INTRO_QUESTION”"
            )
        }
        val systemAddendum = addendumBuilder.toString().trim().takeIf { it.isNotEmpty() }

        return MemoryContextWindow(
            systemAddendum = systemAddendum,
            history = normalizedHistory,
            currentPrompt = currentPrompt
        )
    }

    override fun buildPromptForMessage(
        userText: String,
        attachmentName: String?,
        attachmentFormatLabel: String?,
        attachmentContent: String?
    ): String {
        if (attachmentContent.isNullOrBlank() || attachmentName.isNullOrBlank()) {
            return userText.trim()
        }
        val formatBadge = attachmentFormatLabel ?: "DOCUMENT"
        val cleanQuestion = userText.trim().ifEmpty {
            "Analizează acest document și oferă un rezumat clar al punctelor principale."
        }
        return buildString {
            append("[Document atașat: ").append(attachmentName)
            append(" (").append(formatBadge).append(")]\n")
            append("--- ÎNCEPUT DOCUMENT ---\n")
            append(attachmentContent)
            append("\n--- SFÂRȘIT DOCUMENT ---\n\n")
            append("Cererea utilizatorului: ").append(cleanQuestion)
        }
    }

    override fun deriveConversationTitle(userText: String, document: AttachedDocument?): String {
        val candidate = userText.trim()
            .lineSequence()
            .firstOrNull { it.isNotBlank() }
            ?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?: document?.fileName?.let { "Analiză: $it" }
            ?: "Conversație nouă"

        return if (candidate.length > MAX_TITLE_LENGTH) {
            candidate.take(MAX_TITLE_LENGTH - 1).trimEnd() + "…"
        } else {
            candidate
        }
    }

    private fun normalizeTurns(turns: List<ContextTurn>): List<ContextTurn> {
        val trimmedStart = turns.dropWhile { it.role != MessageRole.USER }
        if (trimmedStart.isEmpty()) return emptyList()
        val result = mutableListOf<ContextTurn>()
        for (turn in trimmedStart) {
            val last = result.lastOrNull()
            if (last != null && last.role == turn.role) {
                result[result.lastIndex] = last.copy(text = "${last.text}\n\n${turn.text}")
            } else {
                result.add(turn)
            }
        }
        // History passed to startChat() should end with MODEL turn so the next message is USER
        if (result.lastOrNull()?.role == MessageRole.USER) {
            result.removeAt(result.lastIndex)
        }
        return result
    }
}
