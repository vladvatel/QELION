package com.example.data.ai

import com.example.data.memory.PromptSecurityFormatter
import com.example.domain.model.AttachedDocument
import java.text.Normalizer

object ThinkingStagePlanner {

    private val SELF_OR_DEV_IDENTITY_REGEX = Regex(
        "^(?:salut[,!\\s]*)?(?:cine esti(?: tu)?|ce esti(?: tu)?|cine te-a creat|cine te-a facut|cine este vlad vatel|cine e vlad vatel|ce model folosesti|pe ce model rulezi|who are you|what model are you)[?!.\\s]*$"
    )

    private val EXPLICIT_WEB_PATTERNS = listOf(
        Regex("\\bcaut(?:a|am|ati|are|ari|e)?\\b"),
        Regex("\\b(?:search|look up|lookup|google it|fact[-\\s]?check)\\b"),
        Regex("\\b(?:web|internet|online|google|pe net)\\b"),
        Regex("\\b(?:website(?:uri)?|site-?ul|site-?uri oficiale)\\b"),
        Regex("https?://"),
        Regex("\\bverifica\\s+(?:online|pe net|pe web|pe google|stirile|informatia|informatiile|daca)\\b"),
        Regex("\\b(?:verify|check)\\s+(?:online|on the web|if|whether|latest|current)\\b"),
        Regex("\\b(?:surse|sursa|link oficial|official link|official page)\\b")
    )

    private val FRESHNESS_AND_REALTIME_PATTERNS = listOf(
        // Romanian news & recency
        Regex("\\b(?:stiri|stire|stirile|noutati|noutatile|actualitate|actual|actuala|actuale|actualizat|actualizata)\\b"),
        Regex("\\b(?:azi|astazi|ieri|aseara|maine|alaltaieri|recent|recenta|recente|momentan)\\b"),
        Regex("\\b(?:ultimele|ultimul|ultima|cel mai nou|cea mai noua|cele mai noi|cel mai recent|cea mai recenta)\\b"),
        Regex("\\b(?:in timp real|in prezent|la zi|anul acesta|anul curent|luna aceasta|saptamana aceasta)\\b"),
        Regex("\\b(?:ce s-a intamplat|ce mai e nou|ce e nou|s-a lansat|data lansarii|cand se lanseaza|cand apare)\\b"),
        Regex("\\b(?:alegeri|alegerile|referendum|anuntat oficial)\\b"),
        // English news & recency
        Regex("\\b(?:news|headline|headlines|breaking|latest|newest|recent|recently|today|yesterday|tonight|tomorrow)\\b"),
        Regex("\\b(?:currently|current|right now|at the moment|as of now|up[-\\s]to[-\\s]date|real[-\\s]?time|live)\\b"),
        Regex("\\b(?:this year|this month|this week|what happened|what's new|whats new|release date|changelog)\\b"),
        // Recent/future years (2025–2039)
        Regex("\\b20(?:2[5-9]|3[0-9])\\b"),
        // Weather & climate conditions
        Regex("\\b(?:vreme|vremea|prognoza|temperatura|temperaturi|meteo|ploua|ninge|canicula)\\b"),
        Regex("\\b(?:weather|forecast|temperature|rain today|snow today)\\b"),
        // Prices, finance, FX, stocks, crypto
        Regex("\\b(?:pret|pretul|preturi|preturile|cat costa|tarif|tarife|curs|valutar|bnr)\\b"),
        Regex("\\b(?:euro|dolar|dolarul|lira sterlina|bitcoin|btc|ethereum|eth|crypto|criptomoned(?:a|e))\\b"),
        Regex("\\b(?:bursa|actiuni|actiunile|indicele|inflatie|inflatia|dobanda|robor|ircc)\\b"),
        Regex("\\b(?:price|prices|how much is|how much does|exchange rate|stock price|stocks|share price|market cap|inflation rate|interest rate)\\b"),
        // Sports, results, schedules
        Regex("\\b(?:scor|scorul|rezultat|rezultate|rezultatele|meci|meciul|clasament|clasamentul|campionat|liga|olimpiada)\\b"),
        Regex("\\b(?:cand joaca|cand are loc|cine a castigat|cine a luat|programul meciurilor)\\b"),
        Regex("\\b(?:score|scores|match result|standings|championship|fixture|fixtures|who won|when does .+ play)\\b"),
        // Implicit current officeholders, roles, leaders & dynamic facts
        Regex("\\b(?:cine este|cine e|cine conduce)\\s+(?:acum\\s+)?(?:presedintele|premierul|prim[-\\s]?ministrul|primarul|ministrul|directorul|ceo[-\\s]?ul|papa|regele|regina|cancelarul|guvernatorul|seful|antrenorul|selectionerul|campionul|liderul)\\b"),
        Regex("\\b(?:who is|who's)\\s+(?:the\\s+)?(?:current\\s+)?(?:president|prime minister|mayor|minister|ceo|director|pope|king|queen|chancellor|governor|leader|coach|manager|champion|head)\\b"),
        Regex("\\b(?:cine este|cine e)\\s+[a-z]{2,}(?:\\s+[a-z]{2,})?"),
        Regex("\\b(?:who is|who's)\\s+[a-z]{2,}(?:\\s+[a-z]{2,})?"),
        // Latest software/hardware versions & current laws/rates
        Regex("\\b(?:ultima versiune|versiunea curenta|versiunea actuala|latest version|current version|latest release)\\b"),
        Regex("\\b(?:in vigoare|modificari legislative|noua lege|salariul minim|pensia minima)\\b")
    )

    private val GENERAL_WHO_IS_EXCLUSIONS = listOf(
        "cine este dezvoltat",
        "cine este vlad vatel",
        "cine e vlad vatel",
        "cine este qelion",
        "cine e qelion",
        "who is qelion",
        "who is vlad vatel"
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

    /**
     * Determines whether [userPrompt] requires live web search grounding (Google Search).
     * Inspects strictly the user's question text and ignores attached document bodies and
     * memory/summary reference blocks.
     */
    fun requiresWebSearch(userPrompt: String): Boolean {
        val questionText = PromptSecurityFormatter.extractUserRequestText(userPrompt)
        val normalized = normalizeForMatch(questionText)
        if (normalized.isBlank()) return false

        // Always honor explicit web search / verification requests
        if (EXPLICIT_WEB_PATTERNS.any { it.containsMatchIn(normalized) }) {
            return true
        }

        // Do not trigger web search for pure self/developer identity questions
        if (SELF_OR_DEV_IDENTITY_REGEX.matches(normalized) ||
            GENERAL_WHO_IS_EXCLUSIONS.any { normalized.contains(it) }
        ) {
            return false
        }

        // Avoid over-triggering on "who is <historical/fictional>" when explicitly historical
        val isPurelyHistorical = normalized.contains("in secolul") ||
            normalized.contains("in antichitate") ||
            normalized.contains("in evul mediu") ||
            Regex("\\b(?:1[0-9]{3}|200[0-9]|201[0-9])\\b").containsMatchIn(normalized)
        if (isPurelyHistorical) {
            return false
        }

        return FRESHNESS_AND_REALTIME_PATTERNS.any { pattern -> pattern.containsMatchIn(normalized) }
    }

    /**
     * Plans the dynamic Romanian thinking stage labels shown before the first text chunk.
     * `"Se caută pe web..."` is included ONLY when both the query needs web search AND at
     * least one selected model actually has Google Search grounding enabled ([webSearchAvailable]).
     */
    fun planStages(
        userPrompt: String,
        attachedDocument: AttachedDocument?,
        hasContextMemory: Boolean = false,
        hasAttachment: Boolean = attachedDocument != null,
        webSearchAvailable: Boolean = FirebaseGeminiAiProvider.hasWebSearchCapableModels()
    ): List<String> {
        val questionText = PromptSecurityFormatter.extractUserRequestText(userPrompt)
        val normalized = normalizeForMatch(questionText)
        val stages = linkedSetOf<String>()

        val hasDocument = hasAttachment ||
            containsAny(normalized, listOf("document", "fisier", "pdf", "docx", "txt", "markdown", "atasat"))
        val needsWebSearch = webSearchAvailable && requiresWebSearch(questionText)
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

    private fun containsAny(normalizedText: String, keywords: List<String>): Boolean {
        return keywords.any { kw -> normalizedText.contains(kw) }
    }

    private fun normalizeForMatch(input: String): String {
        val decomposed = Normalizer.normalize(input.lowercase(), Normalizer.Form.NFD)
        return decomposed.replace(Regex("\\p{InCombiningDiacriticalMarks}+"), "")
    }
}
