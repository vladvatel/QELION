package com.example.data.ai

import com.example.domain.model.AttachedDocument
import java.text.Normalizer

object ThinkingStagePlanner {

    private const val DOC_USER_REQUEST_MARKER = "Cererea utilizatorului:"

    private val WEB_SEARCH_PATTERNS = listOf(
        Regex("\\bcaut(?:a|am|ati|are|ari)?\\b"),
        Regex("\\bsearch\\b"),
        Regex("\\bweb\\b"),
        Regex("\\binternet\\b"),
        Regex("\\bonline\\b"),
        Regex("\\bgoogle\\b"),
        Regex("\\bwebsite(?:uri)?\\b"),
        Regex("\\bsite-?ul\\b"),
        Regex("https?://"),
        Regex("\\b(?:stiri|stire|noutati|actualitate|actual)\\b"),
        Regex("\\b(?:azi|astazi|ieri|maine|recent|ultimele|ultimul|ultima)\\b"),
        Regex("\\b(?:vreme|vremea|prognoza|temperatura|meteo)\\b"),
        Regex("\\b(?:pret|pretul|preturi|curs|valutar|euro|dolar|bitcoin|bursa)\\b"),
        Regex("\\b(?:scor|rezultat|rezultate|meci|clasament|campionat)\\b"),
        Regex("\\bin timp real\\b"),
        Regex("\\banul acesta\\b"),
        Regex("\\b202[5-9]\\b"),
        Regex("\\b(?:cine este|cine e|ce s-a intamplat|pe net)\\b"),
        Regex("\\bverifica\\s+(?:online|pe net|pe web|pe google|stirile|informatia)\\b"),
        Regex("\\b(?:news|weather|latest|today|current price|who is|what happened)\\b")
    )

    private val CODING_KEYWORDS = listOf(
        "cod", "programeaza", "program", "script", "kotlin", "java", "python", "javascript",
        "typescript", "html", "css", "sql", "compose", "android", "site", "aplicatie",
        "repository", "repo", "github", "git", "bug", "eroare", "functie", "clasa",
        "algoritm", "api", "json", "refactorizeaza", "rescrie"
    )

    private val WRITING_KEYWORDS = listOf(
        "scrie", "redacteaza", "compunere", "eseu", "poezie", "email", "e-mail",
        "scrisoare", "articol", "discurs", "plan de lucru", "mesaj", "text", "poveste",
        "reformuleaza", "corecteaza", "traduc"
    )

    private val ANALYSIS_KEYWORDS = listOf(
        "explica", "analizeaza", "compara", "rezuma", "rezumat", "sintetizeaza",
        "diferenta", "avantaje", "dezavantaje", "de ce", "cum functioneaza", "evalueaza",
        "puncte cheie"
    )

    fun requiresWebSearch(userPrompt: String): Boolean {
        val questionText = extractUserQuestion(userPrompt)
        val normalized = normalizeForMatch(questionText)
        if (normalized.isBlank()) return false
        return WEB_SEARCH_PATTERNS.any { pattern -> pattern.containsMatchIn(normalized) }
    }

    fun planStages(
        userPrompt: String,
        attachedDocument: AttachedDocument?,
        hasContextMemory: Boolean = false,
        hasAttachment: Boolean = attachedDocument != null
    ): List<String> {
        val normalized = normalizeForMatch(userPrompt)
        val stages = linkedSetOf<String>()

        val hasDocument = hasAttachment ||
            containsAny(normalized, listOf("document", "fisier", "pdf", "docx", "txt", "markdown", "atasat"))
        val needsWebSearch = requiresWebSearch(userPrompt)
        val isCoding = containsAny(normalized, CODING_KEYWORDS)
        val isWriting = containsAny(normalized, WRITING_KEYWORDS)
        val isAnalysis = containsAny(normalized, ANALYSIS_KEYWORDS)

        if (needsWebSearch) {
            stages.add("Se caută pe web...")
        }

        if (hasDocument) {
            stages.add("Se analizează documentul...")
            stages.add("Se extrag informațiile relevante...")
        }

        if (isCoding) {
            stages.add("Se analizează cerințele tehnice...")
            stages.add("Se structurează codul...")
        }

        if (isWriting && !isCoding) {
            stages.add("Se organizează ideile...")
            stages.add("Se redactează conținutul...")
        }

        if (isAnalysis && !hasDocument) {
            stages.add("Se analizează informațiile...")
            stages.add("Se sintetizează explicația...")
        }

        if (hasContextMemory && stages.size < 3) {
            stages.add("Se corelează contextul conversației...")
        }

        if (stages.isEmpty()) {
            stages.add("Se analizează cererea...")
            stages.add("Se verifică informațiile...")
        }

        stages.add("Se formulează răspunsul...")
        return stages.toList()
    }

    private fun extractUserQuestion(prompt: String): String {
        val markerIdx = prompt.lastIndexOf(DOC_USER_REQUEST_MARKER)
        return if (markerIdx >= 0) {
            prompt.substring(markerIdx + DOC_USER_REQUEST_MARKER.length).trim()
        } else {
            prompt
        }
    }

    private fun containsAny(normalizedText: String, keywords: List<String>): Boolean {
        return keywords.any { kw -> normalizedText.contains(kw) }
    }

    private fun normalizeForMatch(input: String): String {
        val decomposed = Normalizer.normalize(input.lowercase(), Normalizer.Form.NFD)
        return decomposed.replace(Regex("\\p{InCombiningDiacriticalMarks}+"), "")
    }
}
