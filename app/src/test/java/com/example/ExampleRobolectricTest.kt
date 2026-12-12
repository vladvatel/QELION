package com.example

import android.app.Application
import android.content.Context
import android.net.Uri
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.assertIsEnabled
import androidx.compose.ui.test.assertIsNotEnabled
import androidx.compose.ui.test.junit4.createComposeRule
import androidx.compose.ui.test.onNodeWithTag
import androidx.compose.ui.test.onNodeWithText
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performScrollTo
import androidx.compose.ui.test.performTextInput
import androidx.test.core.app.ApplicationProvider
import com.example.data.ai.AiProvider
import com.example.data.ai.AiProviderException
import com.example.data.ai.AiStreamEvent
import com.example.data.document.AndroidDocumentExtractor
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractor
import com.example.data.document.DocxXmlParser
import com.example.data.local.AppPreferences
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.repository.ConversationRepository
import com.example.domain.model.AttachedDocument
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.DocumentFormat
import com.example.domain.model.MemoryFact
import com.example.domain.model.ReasoningLevel
import com.example.ui.chat.ChatViewModel
import com.example.ui.chat.QelionApp
import com.example.ui.components.AccountStatusCard
import com.example.ui.components.AuthScreen
import com.example.ui.components.AuthUserSummary
import com.example.ui.components.CloudSyncStatus
import com.example.ui.components.MarkdownText
import com.example.ui.components.ReasoningLevelDialog
import com.example.ui.components.ReasoningSelectorBar
import com.example.ui.components.StreamingAssistantItem
import com.example.ui.theme.QelionTheme
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.util.UUID

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class ExampleRobolectricTest {

    @get:Rule
    val composeTestRule = createComposeRule()

    @Test
    fun `app name branding and starter strings match Romanian IA requirements`() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        assertEquals("QELION", context.getString(R.string.app_name))
        assertEquals("v1.0", context.getString(R.string.app_version))
        assertEquals("QELION v1.0", context.getString(R.string.about_title))
        assertEquals("Dezvoltat de Vlad Vațel", context.getString(R.string.brand_subtitle))
        assertEquals("Salut! Sunt QELION", context.getString(R.string.empty_greeting))
        assertEquals("Întreabă QELION...", context.getString(R.string.composer_hint))
        assertEquals("Conversație nouă", context.getString(R.string.action_new_conversation))
        assertTrue(context.getString(R.string.about_model_label).contains("IA"))
        assertFalse(context.getString(R.string.about_model_label).contains("AI"))

        assertEquals(
            "Rezumă sau prezintă punctele cheie ale unui document PDF, DOCX sau Markdown",
            context.getString(R.string.suggestion_2_display)
        )

        assertEquals("Scrie și redactează", context.getString(R.string.suggestion_3_title))
        assertEquals(
            "Scrie o compunere, un e-mail sau un plan de lucru pentru o perioadă de timp",
            context.getString(R.string.suggestion_3_display)
        )
        assertEquals(
            "Scrie o compunere, un e-mail sau un plan de lucru pentru o perioadă de timp.",
            context.getString(R.string.suggestion_3_prompt)
        )

        assertEquals("Scrie cod", context.getString(R.string.suggestion_4_title))
        assertEquals(
            "Programează, rescrie coduri, construiește site-uri și aplicații sau organizează un repository",
            context.getString(R.string.suggestion_4_display)
        )
        assertEquals(
            "Programează, rescrie coduri, construiește site-uri și aplicații sau organizează un repository.",
            context.getString(R.string.suggestion_4_prompt)
        )

        assertEquals(
            "Sincronizează-ți conversațiile și memoria lui QELION pe toate dispozitivele",
            context.getString(R.string.auth_headline)
        )
        assertEquals(
            "Conectează-te acum cu Google direct din aplicație.",
            context.getString(R.string.auth_subheadline)
        )
        assertEquals(
            "Sincronizare a conversațiilor în timp real",
            context.getString(R.string.auth_feature_sync)
        )
        assertEquals(
            "Memorie și documente salvate și sincronizate",
            context.getString(R.string.auth_feature_memory)
        )
        assertEquals(
            "Acces la toate modelele QELION (în limitele planului)",
            context.getString(R.string.auth_feature_models)
        )
        assertEquals(
            "Conectare securizată direct din aplicație",
            context.getString(R.string.auth_feature_native)
        )

        assertFalse(context.getString(R.string.suggestion_1_display).endsWith("."))
        assertTrue(context.getString(R.string.suggestion_1_prompt).endsWith("."))
        assertFalse(context.getString(R.string.suggestion_2_display).endsWith("."))
    }

    @Test
    fun `document format detection handles pdf txt docx and markdown`() {
        assertEquals(DocumentFormat.PDF, AndroidDocumentExtractor.detectDocumentFormat("raport.pdf", null))
        assertEquals(DocumentFormat.TXT, AndroidDocumentExtractor.detectDocumentFormat("notite.txt", null))
        assertEquals(DocumentFormat.DOCX, AndroidDocumentExtractor.detectDocumentFormat("contract.docx", null))
        assertEquals(DocumentFormat.MARKDOWN, AndroidDocumentExtractor.detectDocumentFormat("README.md", null))
        assertEquals(null, AndroidDocumentExtractor.detectDocumentFormat("video.mp4", "video/mp4"))
    }

    @Test
    fun `docx xml parser extracts paragraphs and runs cleanly`() {
        val xml = """
            <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
            <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
              <w:body>
                <w:p><w:r><w:t>Bună ziua, QELION!</w:t></w:r></w:p>
                <w:p><w:r><w:t>Analiză document DOCX.</w:t></w:r></w:p>
              </w:body>
            </w:document>
        """.trimIndent().toByteArray()

        val extracted = DocxXmlParser.extractTextFromXml(xml)
        assertTrue(extracted.contains("Bună ziua, QELION!"))
        assertTrue(extracted.contains("Analiză document DOCX."))
    }

    @Test
    fun `markdown text renders tables and clickable links cleanly`() {
        val md = """
            | Model | Rol | Link |
            | :--- | :---: | ---: |
            | **QELION** | `asistent` | [Ghid](https://example.com) |
        """.trimIndent()

        composeTestRule.setContent {
            QelionTheme {
                MarkdownText(markdown = md)
            }
        }
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("markdown_table").assertIsDisplayed()
        composeTestRule.onNodeWithText("Model").assertIsDisplayed()
        composeTestRule.onNodeWithText("QELION").assertIsDisplayed()
    }

    @Test
    fun `sending message persists and renders reply with first-message developer intro and retry`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val repo = FakeConversationRepository()
        val fakeAi = FakeAiProvider(shouldFailFirst = true)
        val prefs = FakeAppPreferences(startupChoiceCompleted = true, developerIntroShown = false)
        val viewModel = ChatViewModel(
            application = app,
            repository = repo,
            aiProvider = fakeAi,
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = viewModel)
            }
        }

        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("empty_state_hero").assertIsDisplayed()

        composeTestRule.onNodeWithTag("message_input").performTextInput("Salut QELION")
        composeTestRule.onNodeWithTag("send_button").performClick()
        composeTestRule.waitForIdle()

        // Error on first failed attempt must NOT consume the first-message developer intro flag
        assertFalse(prefs.hasShownDeveloperIntroPrompt())
        composeTestRule.onNodeWithTag("error_message_row").assertIsDisplayed()
        composeTestRule.onNodeWithTag("retry_button").performClick()
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("assistant_message_row").assertIsDisplayed()
        composeTestRule.onNodeWithText("Răspuns generat de QELION", substring = true).assertIsDisplayed()
        assertTrue(prefs.hasShownDeveloperIntroPrompt())
        val firstAssistantMsg = viewModel.uiState.value.messages.last()
        assertTrue(firstAssistantMsg.content.endsWith(DefaultContextManager.DEVELOPER_INTRO_QUESTION))

        // Second message must NOT append the intro question again
        viewModel.sendMessage(overridePrompt = "A doua întrebare")
        composeTestRule.waitForIdle()
        val secondAssistantMsg = viewModel.uiState.value.messages.last()
        assertFalse(secondAssistantMsg.content.contains(DefaultContextManager.DEVELOPER_INTRO_QUESTION))
    }

    @Test
    fun `starter cards insert editable text with trailing period and do not auto-send`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val prefs = FakeAppPreferences(startupChoiceCompleted = true)
        val viewModel = ChatViewModel(
            application = app,
            repository = FakeConversationRepository(),
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = viewModel)
            }
        }
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("starter_card_1").performScrollTo().performClick()
        composeTestRule.waitForIdle()
        assertEquals(
            app.getString(R.string.suggestion_1_prompt),
            viewModel.uiState.value.inputText
        )
        assertTrue(viewModel.uiState.value.messages.isEmpty())
        assertFalse(viewModel.uiState.value.isGenerating)

        composeTestRule.onNodeWithTag("starter_card_3").performScrollTo().performClick()
        composeTestRule.waitForIdle()
        assertEquals(
            app.getString(R.string.suggestion_3_prompt),
            viewModel.uiState.value.inputText
        )
        assertTrue(viewModel.uiState.value.messages.isEmpty())
        assertFalse(viewModel.uiState.value.isGenerating)

        composeTestRule.onNodeWithTag("starter_card_4").performScrollTo().performClick()
        composeTestRule.waitForIdle()
        assertEquals(
            app.getString(R.string.suggestion_4_prompt),
            viewModel.uiState.value.inputText
        )
        assertTrue(viewModel.uiState.value.messages.isEmpty())
        assertFalse(viewModel.uiState.value.isGenerating)
    }

    @Test
    fun `first launch startup choice and cold-start behavior work as expected`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val repoWithHistory = FakeConversationRepository(
            initialConversations = listOf(
                Conversation(
                    id = "conv-existing",
                    title = "Discuție anterioară",
                    createdAt = 100L,
                    updatedAt = 200L
                )
            )
        )
        val firstLaunchPrefs = FakeAppPreferences(
            startupDestination = StartupDestination.NEW_CHAT,
            startupChoiceCompleted = false
        )
        val firstLaunchVm = ChatViewModel(
            application = app,
            repository = repoWithHistory,
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = firstLaunchPrefs
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = firstLaunchVm)
            }
        }
        composeTestRule.waitForIdle()

        // Default cold start opens New Conversation even when history exists, and prompts on first run
        assertNull(firstLaunchVm.uiState.value.activeConversationId)
        composeTestRule.onNodeWithTag("startup_choice_new_chat").assertIsDisplayed()
        composeTestRule.onNodeWithTag("startup_choice_last_chat").performClick()
        composeTestRule.onNodeWithTag("startup_choice_confirm_button").performClick()
        composeTestRule.waitForIdle()

        assertTrue(firstLaunchPrefs.hasCompletedStartupChoice())
        assertEquals(StartupDestination.LAST_CONVERSATION, firstLaunchPrefs.getStartupDestination())
        assertEquals("conv-existing", firstLaunchVm.uiState.value.activeConversationId)

        // Subsequent cold start with LAST_CONVERSATION opens latest conversation directly
        val resumedVm = ChatViewModel(
            application = app,
            repository = repoWithHistory,
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = firstLaunchPrefs
        )
        Thread.sleep(50)
        assertEquals("conv-existing", resumedVm.uiState.value.activeConversationId)

        // Switching back to NEW_CHAT makes subsequent cold starts open New Conversation
        resumedVm.setStartupDestination(StartupDestination.NEW_CHAT)
        val newChatColdVm = ChatViewModel(
            application = app,
            repository = repoWithHistory,
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = firstLaunchPrefs
        )
        Thread.sleep(50)
        assertNull(newChatColdVm.uiState.value.activeConversationId)
    }

    @Test
    fun `settings dialog is accessible from drawer and updates startup preference`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val prefs = FakeAppPreferences(startupChoiceCompleted = true)
        val viewModel = ChatViewModel(
            application = app,
            repository = FakeConversationRepository(),
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = viewModel)
            }
        }
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("open_history_button").performClick()
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("settings_button").performClick()
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("settings_startup_last_chat").performClick()
        composeTestRule.onNodeWithTag("settings_explore_profiles_button").performScrollTo().performClick()
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithText("Site web: vladvatel.wordpress.com").assertIsDisplayed()
        composeTestRule.onNodeWithText("Canal de WhatsApp: x.gd/vlad00").assertIsDisplayed()
        composeTestRule.onNodeWithText("Profil TikTok: tiktok.com/@vlad.vatel").assertIsDisplayed()
        composeTestRule.onNodeWithText("Profil X (Twitter): x.com/vlad_vatel").assertIsDisplayed()
        composeTestRule.onNodeWithTag("developer_profiles_close_button").performClick()
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("settings_close_button").performClick()
        composeTestRule.waitForIdle()

        assertEquals(StartupDestination.LAST_CONVERSATION, viewModel.uiState.value.startupDestination)
        assertEquals(StartupDestination.LAST_CONVERSATION, prefs.getStartupDestination())
    }

    @Test
    fun `memory facts and automatic long conversation summarization work end to end`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val repo = FakeConversationRepository()
        val fakeAi = FakeAiProvider(shouldFailFirst = false)
        val viewModel = ChatViewModel(
            application = app,
            repository = repo,
            aiProvider = fakeAi,
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = FakeAppPreferences(startupChoiceCompleted = true)
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = viewModel)
            }
        }

        // Add & delete memory fact
        viewModel.addMemoryFact("Limbaj", "Kotlin")
        composeTestRule.waitForIdle()
        assertEquals(1, viewModel.uiState.value.memoryFacts.size)
        assertEquals("Kotlin", viewModel.uiState.value.memoryFacts.first().value)

        // Send 4 turns (8 messages) to trigger automatic summarization
        repeat(4) { idx ->
            viewModel.sendMessage(overridePrompt = "Întrebarea $idx")
            composeTestRule.waitForIdle()
        }

        assertNotNull(viewModel.uiState.value.activeConversationSummary)
        assertTrue(viewModel.uiState.value.activeConversationSummary!!.contains("Rezumat automat"))

        viewModel.clearActiveConversationSummary()
        composeTestRule.waitForIdle()
        assertNull(viewModel.uiState.value.activeConversationSummary)

        val factId = viewModel.uiState.value.memoryFacts.first().id
        viewModel.deleteMemoryFact(factId)
        composeTestRule.waitForIdle()
        assertTrue(viewModel.uiState.value.memoryFacts.isEmpty())
    }

    @Test
    fun `optional auth screen displays Google Sign-In and corner guest skip button`() {
        var signInClicked = false
        var guestClicked = false

        composeTestRule.setContent {
            QelionTheme {
                AuthScreen(
                    isSigningIn = false,
                    authError = null,
                    onSignInClick = { signInClicked = true },
                    onContinueWithoutAccount = { guestClicked = true }
                )
            }
        }
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("auth_screen").assertIsDisplayed()
        composeTestRule.onNodeWithTag("google_sign_in_button").assertIsDisplayed()
        composeTestRule.onNodeWithTag("continue_without_account_button").assertIsDisplayed()

        composeTestRule.onNodeWithTag("continue_without_account_button").performClick()
        assertTrue(guestClicked)

        composeTestRule.onNodeWithTag("google_sign_in_button").performScrollTo().performClick()
        assertTrue(signInClicked)
    }

    @Test
    fun `account status card renders guest connect CTA and signed-in sync controls`() {
        var guestConnectClicked = false
        var signOutClicked = false
        var deleteCloudClicked = false

        composeTestRule.setContent {
            QelionTheme {
                androidx.compose.foundation.layout.Column {
                    AccountStatusCard(
                        user = null,
                        syncStatus = CloudSyncStatus.LOCAL_ONLY,
                        isSigningIn = false,
                        onSignInClick = { guestConnectClicked = true },
                        onSignOutClick = {},
                        compact = true
                    )
                    AccountStatusCard(
                        user = AuthUserSummary(
                            uid = "user-123",
                            displayName = "Vlad Vațel",
                            email = "vlad@example.com"
                        ),
                        syncStatus = CloudSyncStatus.SYNCED,
                        isSigningIn = false,
                        onSignInClick = {},
                        onSignOutClick = { signOutClicked = true },
                        onDeleteCloudDataClick = { deleteCloudClicked = true },
                        compact = false
                    )
                }
            }
        }
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithTag("drawer_google_sign_in_button").performClick()
        assertTrue(guestConnectClicked)

        composeTestRule.onNodeWithText("Vlad Vațel").assertIsDisplayed()
        composeTestRule.onNodeWithText("Sincronizat în cloud").assertIsDisplayed()
        composeTestRule.onNodeWithTag("settings_sign_out_button").performClick()
        assertTrue(signOutClicked)

        composeTestRule.onNodeWithTag("settings_delete_cloud_data_button").performClick()
        assertTrue(deleteCloudClicked)
    }

    @Test
    fun `notification opt-in bar appears at 10th request and dismisses on Nu`() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        val prefs = FakeAppPreferences(
            startupChoiceCompleted = true,
            sentRequestsCount = 9
        )
        val viewModel = ChatViewModel(
            application = app,
            repository = FakeConversationRepository(),
            aiProvider = FakeAiProvider(),
            documentExtractor = FakeDocumentExtractor(),
            contextManager = DefaultContextManager(),
            appPreferences = prefs
        )

        composeTestRule.setContent {
            QelionTheme {
                QelionApp(viewModel = viewModel)
            }
        }
        composeTestRule.waitForIdle()

        assertFalse(viewModel.uiState.value.showNotificationPromptBar)
        viewModel.sendMessage(overridePrompt = "A zecea întrebare")
        composeTestRule.waitForIdle()

        assertEquals(10, prefs.getSentRequestsCount())
        composeTestRule.onNodeWithTag("notification_opt_in_bar").assertIsDisplayed()
        composeTestRule.onNodeWithText("Vrei să fii notificat când QELION îți răspunde?").assertIsDisplayed()
        composeTestRule.onNodeWithTag("notification_opt_in_yes_button").assertIsDisplayed()
        composeTestRule.onNodeWithTag("notification_opt_in_no_button").performClick()
        composeTestRule.waitForIdle()

        assertFalse(viewModel.uiState.value.showNotificationPromptBar)
    }

    @Test
    fun `streaming assistant item shows task-aware thinking stage label`() {
        composeTestRule.setContent {
            QelionTheme {
                StreamingAssistantItem(
                    streamingText = "",
                    thinkingStages = listOf("Se caută pe web...", "Se analizează documentul...")
                )
            }
        }
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("thinking_stage_banner").assertIsDisplayed()
        composeTestRule.onNodeWithText("Se caută pe web...").assertIsDisplayed()
    }

    @Test
    fun `auth screen renders all 4 benefits and reasoning dialog locks Medium only for guests`() {
        var guestSelected: ReasoningLevel? = null
        var signedInSelected: ReasoningLevel? = null
        val context = ApplicationProvider.getApplicationContext<Context>()

        val selectorStrings = listOf(
            R.string.reasoning_selector_title,
            R.string.reasoning_selector_subtitle,
            R.string.reasoning_level_low_title,
            R.string.reasoning_level_low_badge,
            R.string.reasoning_level_low_desc,
            R.string.reasoning_level_medium_title,
            R.string.reasoning_level_medium_badge,
            R.string.reasoning_level_medium_desc,
            R.string.reasoning_level_high_title,
            R.string.reasoning_level_high_badge,
            R.string.reasoning_level_high_desc,
            R.string.reasoning_level_max_title,
            R.string.reasoning_level_max_badge,
            R.string.reasoning_level_max_desc
        ).map { context.getString(it) }

        val forbiddenModelNames = listOf("Gemini", "Qwen", "Groq", "OpenRouter", "Hydrogen", "Flash", "Coder")
        selectorStrings.forEach { text ->
            forbiddenModelNames.forEach { modelName ->
                assertFalse("Unexpected model name '$modelName' in '$text'", text.contains(modelName, ignoreCase = true))
            }
        }

        composeTestRule.setContent {
            QelionTheme {
                androidx.compose.foundation.layout.Column {
                    AuthScreen(
                        isSigningIn = false,
                        authError = null,
                        onSignInClick = {},
                        onContinueWithoutAccount = {}
                    )
                    com.example.ui.components.ComposerBar(
                        inputText = "",
                        attachedDocument = null,
                        isProcessingDocument = false,
                        documentError = null,
                        isGenerating = false,
                        onInputTextChange = {},
                        onAttachClick = {},
                        onRemoveAttachment = {},
                        onDismissDocumentError = {},
                        onSendClick = {},
                        onStopClick = {},
                        selectedReasoningLevel = ReasoningLevel.MAX,
                        isSignedIn = false,
                        onSelectReasoningLevel = { guestSelected = it }
                    )
                }
            }
        }
        composeTestRule.waitForIdle()

        composeTestRule.onNodeWithText("Sincronizare a conversațiilor în timp real").assertIsDisplayed()
        composeTestRule.onNodeWithText("Memorie și documente salvate și sincronizate").assertIsDisplayed()
        composeTestRule.onNodeWithText("Acces la toate modelele QELION (în limitele planului)").assertIsDisplayed()
        composeTestRule.onNodeWithText("Conectare securizată direct din aplicație").assertIsDisplayed()

        composeTestRule.onNodeWithTag("composer_box").assertIsDisplayed()
        composeTestRule.onNodeWithTag("composer_actions_row").assertIsDisplayed()
        composeTestRule.onNodeWithTag("attach_document_button").assertIsDisplayed()
        composeTestRule.onNodeWithTag("reasoning_selector_trigger").assertIsDisplayed()
        composeTestRule.onNodeWithTag("send_button").assertIsDisplayed()

        // Guest dialog shows all 4 levels with exact badges & descriptions, graying/disabling Medium
        composeTestRule.onNodeWithTag("reasoning_selector_trigger").performClick()
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithText("De bază • 1 model").assertIsDisplayed()
        composeTestRule.onNodeWithText("Solicitări simple, răspunsuri scurte și întrebări uzuale").assertIsDisplayed()
        composeTestRule.onNodeWithText("Echilibrat • 4 modele").assertIsDisplayed()
        composeTestRule.onNodeWithText("Conversații, explicații și sarcini de complexitate moderată").assertIsDisplayed()
        composeTestRule.onNodeWithText("Performant • 2 modele").assertIsDisplayed()
        composeTestRule.onNodeWithText("Sarcini complexe, analiză, programare și raționament susținut").assertIsDisplayed()
        composeTestRule.onNodeWithText("Model de vârf • 1 model").assertIsDisplayed()
        composeTestRule.onNodeWithText("Analiză în profunzime, programare complexă și sarcini multilaterale").assertIsDisplayed()

        composeTestRule.onNodeWithTag("reasoning_option_low").assertIsEnabled()
        composeTestRule.onNodeWithTag("reasoning_option_medium").assertIsDisplayed().assertIsNotEnabled()
        composeTestRule.onNodeWithTag("reasoning_option_medium_auth_warning").assertIsDisplayed()
        composeTestRule.onNodeWithText("⚠ Necesită autentificare cu Google").assertIsDisplayed()
        composeTestRule.onNodeWithTag("reasoning_option_high").performClick()
        composeTestRule.waitForIdle()
        assertEquals(ReasoningLevel.HIGH, guestSelected)
        assertNull(signedInSelected)

        // Signed-in dialog when backend is unconfigured disables Medium with deployment warning
        composeTestRule.setContent {
            QelionTheme {
                ReasoningLevelDialog(
                    selectedLevel = ReasoningLevel.MAX,
                    isSignedIn = true,
                    isMediumBackendConfigured = false,
                    onSelectLevel = { signedInSelected = it },
                    onDismiss = {}
                )
            }
        }
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("reasoning_option_medium").assertIsDisplayed().assertIsNotEnabled()
        composeTestRule.onNodeWithText("⚠ Necesită deploy-ul și URL-ul Worker-ului Cloudflare").assertIsDisplayed()

        // Signed-in dialog enables Medium and clears warning once backend URL is configured
        composeTestRule.setContent {
            QelionTheme {
                ReasoningLevelDialog(
                    selectedLevel = ReasoningLevel.MAX,
                    isSignedIn = true,
                    isMediumBackendConfigured = true,
                    onSelectLevel = { signedInSelected = it },
                    onDismiss = {}
                )
            }
        }
        composeTestRule.waitForIdle()
        composeTestRule.onNodeWithTag("reasoning_option_medium").assertIsEnabled().performClick()
        assertEquals(ReasoningLevel.MEDIUM, signedInSelected)
    }
}

private class FakeAppPreferences(
    private var startupDestination: StartupDestination = StartupDestination.NEW_CHAT,
    private var startupChoiceCompleted: Boolean = true,
    private var developerIntroShown: Boolean = true,
    private var authScreenSeen: Boolean = true,
    private var sentRequestsCount: Int = 0,
    private var askedNotificationPermission: Boolean = false
) : AppPreferences {
    override fun getStartupDestination(): StartupDestination = startupDestination

    override fun setStartupDestination(destination: StartupDestination) {
        startupDestination = destination
    }

    override fun hasCompletedStartupChoice(): Boolean = startupChoiceCompleted

    override fun markStartupChoiceCompleted() {
        startupChoiceCompleted = true
    }

    override fun hasShownDeveloperIntroPrompt(): Boolean = developerIntroShown

    override fun markDeveloperIntroPromptShown() {
        developerIntroShown = true
    }

    override fun hasSeenAuthScreen(): Boolean = authScreenSeen

    override fun markAuthScreenSeen() {
        authScreenSeen = true
    }

    override fun getSentRequestsCount(): Int = sentRequestsCount

    override fun incrementAndGetRequestCount(): Int {
        sentRequestsCount += 1
        return sentRequestsCount
    }

    override fun hasAskedNotificationPermission(): Boolean = askedNotificationPermission

    override fun markNotificationPermissionAsked() {
        askedNotificationPermission = true
    }
}

private class FakeConversationRepository(
    initialConversations: List<Conversation> = emptyList()
) : ConversationRepository {
    private val conversations = MutableStateFlow(initialConversations)
    private val messages = MutableStateFlow<List<ChatMessage>>(emptyList())
    private val memoryFacts = MutableStateFlow<List<MemoryFact>>(emptyList())

    override fun observeConversations(): Flow<List<Conversation>> = conversations

    override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> =
        messages.map { list -> list.filter { it.conversationId == conversationId } }

    override fun observeMemoryFacts(): Flow<List<MemoryFact>> = memoryFacts

    override suspend fun createConversation(title: String): Result<Conversation> {
        val now = System.currentTimeMillis()
        val conv = Conversation(id = UUID.randomUUID().toString(), title = title, createdAt = now, updatedAt = now)
        conversations.value = listOf(conv) + conversations.value
        return Result.success(conv)
    }

    override suspend fun getConversation(conversationId: String): Result<Conversation?> =
        Result.success(conversations.value.firstOrNull { it.id == conversationId })

    override suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit> {
        conversations.value = conversations.value.map {
            if (it.id == conversationId) it.copy(title = newTitle) else it
        }
        return Result.success(Unit)
    }

    override suspend fun deleteConversation(conversationId: String): Result<Unit> {
        conversations.value = conversations.value.filterNot { it.id == conversationId }
        messages.value = messages.value.filterNot { it.conversationId == conversationId }
        return Result.success(Unit)
    }

    override suspend fun saveMessage(message: ChatMessage): Result<Unit> {
        messages.value = messages.value.filterNot { it.id == message.id } + message
        return Result.success(Unit)
    }

    override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> {
        messages.value = messages.value.filterNot { it.conversationId == conversationId && it.id == messageId }
        return Result.success(Unit)
    }

    override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> =
        Result.success(messages.value.filter { it.conversationId == conversationId })

    override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> =
        Result.success(memoryFacts.value)

    override suspend fun saveMemoryFact(
        key: String,
        value: String,
        sourceConversationId: String?
    ): Result<Unit> {
        val existing = memoryFacts.value.firstOrNull { it.key == key }
        val fact = MemoryFact(
            id = existing?.id ?: UUID.randomUUID().toString(),
            key = key,
            value = value,
            sourceConversationId = sourceConversationId,
            updatedAt = System.currentTimeMillis()
        )
        memoryFacts.value = memoryFacts.value.filterNot { it.id == fact.id } + fact
        return Result.success(Unit)
    }

    override suspend fun deleteMemoryFact(factId: String): Result<Unit> {
        memoryFacts.value = memoryFacts.value.filterNot { it.id == factId }
        return Result.success(Unit)
    }

    override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> {
        conversations.value = conversations.value.map {
            if (it.id == conversationId) it.copy(summaryMemory = summary) else it
        }
        return Result.success(Unit)
    }
}

private class FakeAiProvider(private val shouldFailFirst: Boolean = false) : AiProvider {
    private var attempts = 0

    override val supportsWebSearch: Boolean = true

    override fun streamReply(
        referenceContext: String?,
        history: List<ContextTurn>,
        userPrompt: String,
        includeDeveloperIntroQuestion: Boolean
    ): Flow<AiStreamEvent> = flow {
        attempts++
        if (shouldFailFirst && attempts == 1) {
            throw AiProviderException("Eroare temporară de test.")
        }
        val reply = "## Răspuns generat de QELION\n\n- Punct 1\n- Punct 2"
        emit(AiStreamEvent.Delta(reply))
        emit(AiStreamEvent.Completed(reply, "gemini-4-hydrogen"))
    }

    override suspend fun summarizeConversation(
        existingSummary: String?,
        messagesToSummarize: List<ContextTurn>
    ): String {
        return "Rezumat automat (${messagesToSummarize.size} mesaje)."
    }
}

private class FakeDocumentExtractor : DocumentExtractor {
    override suspend fun extract(uri: Uri): DocumentExtractionResult {
        return DocumentExtractionResult.Success(
            AttachedDocument(
                id = "doc-1",
                fileName = "test.txt",
                mimeType = "text/plain",
                format = DocumentFormat.TXT,
                extractedText = "Conținut document test.",
                charCount = 22,
                wasTruncated = false
            )
        )
    }
}
