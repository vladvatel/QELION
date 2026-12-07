package com.example.core.auth

import android.app.Activity
import android.content.Context
import android.content.ContextWrapper
import android.util.Log
import androidx.credentials.ClearCredentialStateRequest
import androidx.credentials.CredentialManager
import androidx.credentials.CustomCredential
import androidx.credentials.GetCredentialRequest
import androidx.credentials.exceptions.GetCredentialCancellationException
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelStore
import androidx.lifecycle.ViewModelStoreOwner
import com.example.R
import com.example.core.logging.LogRedactor
import com.google.android.libraries.identity.googleid.GetGoogleIdOption
import com.google.android.libraries.identity.googleid.GetSignInWithGoogleOption
import com.google.android.libraries.identity.googleid.GoogleIdTokenCredential
import com.google.android.libraries.identity.googleid.GoogleIdTokenCredential.Companion.TYPE_GOOGLE_ID_TOKEN_CREDENTIAL
import com.google.firebase.Firebase
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.auth.GoogleAuthProvider
import com.google.firebase.auth.auth
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicLong

private const val AUTH_TAG = "Auth"

enum class AuthOperationKind {
    AUTO,
    MANUAL
}

/**
 * Coordinates Google Sign-In operations so at most ONE authentication flow runs at a time.
 *
 * - Starting a [AuthOperationKind.MANUAL] flow while [AuthOperationKind.AUTO] is active
 *   cancels and supersedes the auto flow, invalidating stale callbacks from the old token.
 * - Duplicate manual taps while a manual flow is already active are ignored.
 * - [isSigningIn] reflects active manual authentication so the user can always tap
 *   "Continuă cu Google" or "Continuă fără cont" to take over from silent auto sign-in.
 */
class AuthFlowCoordinator {
    private val lock = Any()
    private val tokenGenerator = AtomicLong(0L)
    private var activeToken: Long = 0L
    private var activeKind: AuthOperationKind? = null
    private var activeJob: Job? = null

    private val _activeOperationKind = MutableStateFlow<AuthOperationKind?>(null)
    val activeOperationKind: StateFlow<AuthOperationKind?> = _activeOperationKind.asStateFlow()

    private val _isSigningIn = MutableStateFlow(false)
    val isSigningIn: StateFlow<Boolean> = _isSigningIn.asStateFlow()

    fun isActiveToken(token: Long): Boolean = synchronized(lock) {
        token != 0L && activeToken == token
    }

    fun startAutoSignIn(launcher: (token: Long) -> Job?): Boolean {
        val token = synchronized(lock) {
            if (activeToken != 0L) return false
            val next = tokenGenerator.incrementAndGet()
            activeToken = next
            activeKind = AuthOperationKind.AUTO
            activeJob = null
            _activeOperationKind.value = AuthOperationKind.AUTO
            _isSigningIn.value = false
            next
        }
        val launchedJob = try {
            launcher(token)
        } catch (t: Throwable) {
            complete(token)
            throw t
        }
        attachOrComplete(token, launchedJob)
        return true
    }

    fun startManualSignIn(launcher: (token: Long) -> Job?): Boolean {
        val previousAutoJob: Job?
        val token = synchronized(lock) {
            if (activeKind == AuthOperationKind.MANUAL) return false
            previousAutoJob = if (activeKind == AuthOperationKind.AUTO) activeJob else null
            val next = tokenGenerator.incrementAndGet()
            activeToken = next
            activeKind = AuthOperationKind.MANUAL
            activeJob = null
            _activeOperationKind.value = AuthOperationKind.MANUAL
            _isSigningIn.value = true
            next
        }
        previousAutoJob?.cancel(CancellationException("Superseded by manual Google Sign-In"))
        val launchedJob = try {
            launcher(token)
        } catch (t: Throwable) {
            complete(token)
            throw t
        }
        attachOrComplete(token, launchedJob)
        return true
    }

    private fun attachOrComplete(token: Long, job: Job?) {
        if (job == null) {
            complete(token)
            return
        }
        var shouldCancelImmediately = false
        synchronized(lock) {
            if (activeToken == token) {
                activeJob = job
            } else {
                shouldCancelImmediately = true
            }
        }
        if (shouldCancelImmediately) {
            job.cancel(CancellationException("Auth operation superseded before attachment"))
        } else {
            job.invokeOnCompletion { complete(token) }
        }
    }

    fun complete(token: Long) {
        synchronized(lock) {
            if (activeToken == token) {
                activeToken = 0L
                activeKind = null
                activeJob = null
                _activeOperationKind.value = null
                _isSigningIn.value = false
            }
        }
    }

    fun cancelAll() {
        val jobToCancel = synchronized(lock) {
            val prev = activeJob
            activeToken = 0L
            activeKind = null
            activeJob = null
            _activeOperationKind.value = null
            _isSigningIn.value = false
            prev
        }
        jobToCancel?.cancel(CancellationException("Auth operation cancelled"))
    }
}

data class SessionStoreHandle(
    val accountKey: String,
    val generation: Long,
    val owner: ViewModelStoreOwner
) {
    val compositeKey: String get() = "$accountKey#$generation"
}

/**
 * Manages an explicit, single active [ViewModelStoreOwner] scoped to the current user session.
 *
 * Switching between guest and signed-in accounts, switching Google accounts, or signing out
 * calls `viewModelStore.clear()` on the previous session immediately so stale [ViewModel]
 * instances and their coroutine collectors are destroyed and never reused on re-sign-in
 * (even with the same Google UID).
 */
class SessionViewModelStoreManager {
    private val lock = Any()
    private var generationCounter = 0L
    private var currentHandle: SessionStoreHandle? = null

    fun acquire(accountKey: String): SessionStoreHandle {
        val toClear: ViewModelStore?
        val handle = synchronized(lock) {
            val existing = currentHandle
            if (existing != null && existing.accountKey == accountKey) {
                return existing
            }
            toClear = existing?.owner?.viewModelStore
            generationCounter += 1L
            val freshStore = ViewModelStore()
            val freshOwner = object : ViewModelStoreOwner {
                override val viewModelStore: ViewModelStore = freshStore
            }
            val created = SessionStoreHandle(
                accountKey = accountKey,
                generation = generationCounter,
                owner = freshOwner
            )
            currentHandle = created
            created
        }
        toClear?.clear()
        return handle
    }

    fun invalidateCurrentSession() {
        val toClear = synchronized(lock) {
            val existing = currentHandle
            currentHandle = null
            existing?.owner?.viewModelStore
        }
        toClear?.clear()
    }

    fun invalidateSession(expectedGeneration: Long) {
        val toClear = synchronized(lock) {
            val existing = currentHandle
            if (existing != null && existing.generation == expectedGeneration) {
                currentHandle = null
                existing.owner.viewModelStore
            } else {
                null
            }
        }
        toClear?.clear()
    }

    fun activeHandleOrNull(): SessionStoreHandle? = synchronized(lock) { currentHandle }
}

/**
 * Activity-scoped host that preserves the active session's [ViewModelStoreOwner] across
 * configuration changes while allowing immediate teardown on sign-out or account change.
 */
class SessionContainerViewModel : ViewModel() {
    val storeManager = SessionViewModelStoreManager()

    override fun onCleared() {
        storeManager.invalidateCurrentSession()
        super.onCleared()
    }
}

internal fun FirebaseAuth.authStateFlow(): Flow<FirebaseUser?> = callbackFlow {
    val listener = FirebaseAuth.AuthStateListener { firebaseAuth ->
        trySend(firebaseAuth.currentUser)
    }
    addAuthStateListener(listener)
    awaitClose { removeAuthStateListener(listener) }
}

internal tailrec fun Context.findActivity(): Activity? = when (this) {
    is Activity -> this
    is ContextWrapper -> baseContext.findActivity()
    else -> null
}

fun attemptAutoSignIn(
    context: Context,
    credentialManager: CredentialManager,
    onAuthSuccess: () -> Unit,
    onUnauthenticated: () -> Unit,
    scope: CoroutineScope
): Job? {
    if (Firebase.auth.currentUser != null) {
        onAuthSuccess()
        return null
    }
    val activity = context.findActivity()
    if (activity == null) {
        onUnauthenticated()
        return null
    }
    val clientId = try {
        context.getString(R.string.default_web_client_id).trim()
    } catch (_: Exception) {
        ""
    }
    if (clientId.isEmpty()) {
        onUnauthenticated()
        return null
    }
    val googleIdOption = GetGoogleIdOption.Builder()
        .setFilterByAuthorizedAccounts(true)
        .setServerClientId(clientId)
        .setAutoSelectEnabled(true)
        .build()

    val request = GetCredentialRequest.Builder()
        .addCredentialOption(googleIdOption)
        .build()

    return scope.launch {
        try {
            val cred = credentialManager.getCredential(activity, request).credential
            if (cred is CustomCredential && cred.type == TYPE_GOOGLE_ID_TOKEN_CREDENTIAL) {
                val token = GoogleIdTokenCredential.createFrom(cred.data).idToken
                Firebase.auth.signInWithCredential(GoogleAuthProvider.getCredential(token, null)).await()
                onAuthSuccess()
            } else {
                onUnauthenticated()
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            onUnauthenticated()
        }
    }
}

fun onGoogleSignInClicked(
    context: Context,
    credentialManager: CredentialManager,
    onAuthSuccess: () -> Unit,
    onAuthError: (String) -> Unit,
    scope: CoroutineScope,
    onAuthCancelled: () -> Unit = {}
): Job? {
    val clientId = try {
        context.getString(R.string.default_web_client_id).trim()
    } catch (_: Exception) {
        ""
    }
    if (clientId.isEmpty()) {
        onAuthError(context.getString(R.string.auth_error_missing_config))
        return null
    }
    val activity = context.findActivity()
    if (activity == null) {
        onAuthError(context.getString(R.string.auth_error_generic))
        return null
    }

    val signInOption = GetSignInWithGoogleOption.Builder(serverClientId = clientId).build()
    val request = GetCredentialRequest.Builder()
        .addCredentialOption(signInOption)
        .build()

    return scope.launch {
        try {
            val cred = credentialManager.getCredential(activity, request).credential
            if (cred is CustomCredential && cred.type == TYPE_GOOGLE_ID_TOKEN_CREDENTIAL) {
                val token = GoogleIdTokenCredential.createFrom(cred.data).idToken
                Firebase.auth.signInWithCredential(GoogleAuthProvider.getCredential(token, null)).await()
                onAuthSuccess()
            } else {
                onAuthError(context.getString(R.string.auth_error_generic))
            }
        } catch (e: GetCredentialCancellationException) {
            Log.w(AUTH_TAG, "Google Sign-In flow cancelled (${e::class.java.simpleName})")
            onAuthCancelled()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.e(AUTH_TAG, "Google Sign-In failed (${LogRedactor.summarizeThrowable(e)})")
            onAuthError(context.getString(R.string.auth_error_generic))
        }
    }
}

fun signOut(
    credentialManager: CredentialManager,
    scope: CoroutineScope,
    beforeSignOut: suspend () -> Unit = {},
    onSignOutComplete: () -> Unit = {}
): Job {
    return scope.launch {
        withContext(NonCancellable) {
            try {
                beforeSignOut()
            } catch (e: Exception) {
                Log.w(AUTH_TAG, "Pre-sign-out cleanup warning (${LogRedactor.summarizeThrowable(e)})")
            }
            try {
                credentialManager.clearCredentialState(ClearCredentialStateRequest())
            } catch (e: Exception) {
                Log.w(AUTH_TAG, "Failed to clear credential state (${LogRedactor.summarizeThrowable(e)})")
            } finally {
                Firebase.auth.signOut()
                onSignOutComplete()
            }
        }
    }
}
