package com.example

import android.graphics.Color
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.credentials.CredentialManager
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.viewmodel.compose.viewModel
import com.example.core.appcheck.configureAppCheck
import com.example.core.auth.attemptAutoSignIn
import com.example.core.auth.authStateFlow
import com.example.core.auth.onGoogleSignInClicked
import com.example.core.auth.signOut
import com.example.core.notifications.QelionNotificationHelper
import com.example.data.local.SharedPrefsAppPreferences
import com.example.ui.chat.ChatViewModel
import com.example.ui.chat.ChatViewModelFactory
import com.example.ui.chat.QelionApp
import com.example.ui.components.AuthScreen
import com.example.ui.components.AuthUserSummary
import com.example.ui.theme.QelionTheme
import com.google.firebase.Firebase
import com.google.firebase.auth.auth

class MainActivity : ComponentActivity() {

    override fun onStart() {
        super.onStart()
        QelionNotificationHelper.isAppInForeground = true
        QelionNotificationHelper.clearReplyNotifications(this)
        QelionNotificationHelper.ensureChannel(this)
    }

    override fun onStop() {
        QelionNotificationHelper.isAppInForeground = false
        super.onStop()
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        // STEP 1: Configure Firebase App Check with launch intent before any UI or ViewModels
        configureAppCheck(this, intent)

        // STEP 2: Edge-to-edge dark system bars
        enableEdgeToEdge(
            statusBarStyle = SystemBarStyle.dark(Color.TRANSPARENT),
            navigationBarStyle = SystemBarStyle.dark(Color.TRANSPARENT)
        )

        // STEP 3: Render QELION UI with first-install Google Sign-In prompt
        setContent {
            QelionTheme {
                val appPreferences = remember { SharedPrefsAppPreferences(applicationContext) }
                val credentialManager = remember { CredentialManager.create(this@MainActivity) }
                val coroutineScope = rememberCoroutineScope()
                val currentUser by remember { Firebase.auth.authStateFlow() }
                    .collectAsStateWithLifecycle(initialValue = Firebase.auth.currentUser)

                var guestModeSession by rememberSaveable {
                    mutableStateOf(appPreferences.hasSeenAuthScreen())
                }
                var autoSignInAttempted by rememberSaveable { mutableStateOf(false) }
                var isSigningIn by remember { mutableStateOf(false) }
                var authError by remember { mutableStateOf<String?>(null) }

                LaunchedEffect(currentUser?.uid) {
                    if (currentUser != null) {
                        appPreferences.markAuthScreenSeen()
                        guestModeSession = false
                    }
                }

                LaunchedEffect(Unit) {
                    if (!appPreferences.hasSeenAuthScreen() &&
                        !autoSignInAttempted &&
                        Firebase.auth.currentUser == null
                    ) {
                        autoSignInAttempted = true
                        attemptAutoSignIn(
                            context = this@MainActivity,
                            credentialManager = credentialManager,
                            onAuthSuccess = {
                                appPreferences.markAuthScreenSeen()
                                authError = null
                                guestModeSession = false
                            },
                            onUnauthenticated = {},
                            scope = coroutineScope
                        )
                    }
                }

                val triggerGoogleSignIn: () -> Unit = {
                    if (!isSigningIn) {
                        isSigningIn = true
                        authError = null
                        onGoogleSignInClicked(
                            context = this@MainActivity,
                            credentialManager = credentialManager,
                            onAuthSuccess = {
                                appPreferences.markAuthScreenSeen()
                                isSigningIn = false
                                authError = null
                                guestModeSession = false
                            },
                            onAuthError = { message ->
                                isSigningIn = false
                                authError = message
                            },
                            scope = coroutineScope,
                            onAuthCancelled = {
                                isSigningIn = false
                            }
                        )
                    }
                }

                if (currentUser == null && !guestModeSession) {
                    AuthScreen(
                        isSigningIn = isSigningIn,
                        authError = authError,
                        onSignInClick = triggerGoogleSignIn,
                        onContinueWithoutAccount = {
                            appPreferences.markAuthScreenSeen()
                            guestModeSession = true
                            authError = null
                        }
                    )
                } else {
                    val sessionKey = currentUser?.uid ?: "guest"
                    key(sessionKey) {
                        val chatViewModel: ChatViewModel = viewModel(
                            key = sessionKey,
                            factory = ChatViewModelFactory(application, currentUser)
                        )
                        val userSummary = currentUser?.let { user ->
                            AuthUserSummary(
                                uid = user.uid,
                                displayName = user.displayName,
                                email = user.email
                            )
                        }
                        QelionApp(
                            viewModel = chatViewModel,
                            currentUser = userSummary,
                            isSigningIn = isSigningIn,
                            authError = authError,
                            onDismissAuthError = { authError = null },
                            onSignInWithGoogle = triggerGoogleSignIn,
                            onSignOut = {
                                chatViewModel.prepareForSignOut()
                                signOut(
                                    credentialManager = credentialManager,
                                    scope = coroutineScope,
                                    onSignOutComplete = {
                                        appPreferences.markAuthScreenSeen()
                                        guestModeSession = true
                                        authError = null
                                    }
                                )
                            }
                        )
                    }
                }
            }
        }
    }
}
