package com.example

import android.app.Application
import android.net.Uri
import com.example.data.ai.AiProvider
import com.example.data.ai.AiStreamChunk
import com.example.data.ai.AiStreamEvent
import com.example.data.ai.CascadeChunkCandidate
import com.example.data.ai.CascadeFirstChunkTimeoutException
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.StreamCascadeExecutor
import com.example.data.document.DocumentExtractionResult
import com.example.data.document.DocumentExtractor
import com.example.data.local.AppPreferences
import com.example.data.local.QelionDatabase
import com.example.data.local.StartupDestination
import com.example.data.memory.ContextTurn
import com.example.data.memory.DefaultContextManager
import com.example.data.repository.CloudDeletionTimeouts
import com.example.data.repository.CloudOperationInterruptedException
import com.example.data.repository.CloudOperationReconciler
import com.example.data.repository.CloudReconciliationScope
import com.example.data.repository.CloudSyncCapable
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.ConversationRepository
import com.example.data.repository.FirestoreAsyncWriteError
import com.example.data.repository.InMemoryPendingReconciliationStore
import com.example.data.repository.PaginatedCloudDeleter
import com.example.data.repository.PaginatedCloudMigrationRunner
import com.example.data.repository.PendingReconciliationJournal
import com.example.data.repository.PendingReconciliationStore
import com.example.data.repository.ReconciliationBatchReport
import com.example.data.repository.ReconciliationHash
import com.example.data.repository.ReconciliationOrigin
import com.example.data.repository.ReconciliationOutcome
import com.example.data.repository.ReconciliationResumePolicy
import com.example.data.repository.ReconciliationTriggerCoordinator
import com.example.data.repository.WriteOutcome
import com.example.data.repository.executeTrackedServerOperation
import com.example.domain.model.ChatMessage
import com.example.domain.model.Conversation
import com.example.domain.model.MemoryFact
import com.example.domain.model.WebGroundingInfo
import com.example.ui.chat.ChatViewModel
import com.example.ui.components.CloudSyncStatus
import com.google.firebase.auth.FirebaseUser
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException

/**
 * Virtual-time JVM unit tests for residual issues A, B, and C:
 * - A: Cancelled operation accounting (`onWriteCancelled`, token single-use, no false `SYNCED`,
 *      interrupted migration preserves local Room data, cross-session isolation).
 * - B: Independent per-operation timeouts for bulk cloud deletion (`CloudDeletionTimeouts`,
 *      `PaginatedCloudDeleter.deleteAllCloudUserData`, >20s cumulative page duration, strict
 *      parent-child ordering, resumability after interruption, anti-loop progress guard).
 * - C: Coherent AI cascade timeout budget covering ALL 6 worst-case attempts (3 primaries + 3
 *      conditional quota no-search retries = 57s <= 60s), explicit search isolation, non-quota
 *      errors skipping retries, strict global ceiling enforcement, post-first-chunk inactivity.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class QelionResidualFixesTest {

    // =========================================================================
    // A. Cancelled Operations & Session Isolation
    // =========================================================================

    @Test
    fun `A1 onWriteCancelled never reports success releases pending count prevents double finalization and blocks false SYNCED`() {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        // Reach SYNCED via authoritative server snapshot
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        val token = tracker.beginWrite()
        assertEquals(WriteOutcome.PENDING, token.outcome)
        assertEquals(1, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Cancel operation: must NOT record SUCCEEDED, must decrement pending count, must NOT return SYNCED
        assertTrue(tracker.onWriteCancelled(token))
        assertEquals(WriteOutcome.CANCELLED, token.outcome)
        assertNotEquals(WriteOutcome.SUCCEEDED, token.outcome)
        assertTrue(token.isCompleted())
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Token cannot be finalized twice (with any outcome) and pending count never goes negative
        assertFalse(tracker.onWriteCancelled(token))
        assertFalse(tracker.onWriteSuccess(token))
        assertFalse(tracker.onWriteFailure(token))
        assertEquals(WriteOutcome.CANCELLED, token.outcome)
        assertEquals(0, tracker.pendingWriteCount)

        // Cache-only snapshot MUST NOT clear uncertain cancellation or report SYNCED
        tracker.onSnapshotMetadata(isFromCache = true, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server snapshot with pending writes MUST NOT clear uncertain cancellation or report SYNCED
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = true)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Another write succeeding without a fresh server snapshot still leaves state SYNCING (unreconciled)
        val other = tracker.beginWrite()
        assertTrue(tracker.onWriteSuccess(other))
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Generic authoritative server snapshot MUST NOT clear uncertain cancellation (operation-specific only!)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Only explicit reconciliation for the exact cancelled token & session transitions to SYNCED
        assertTrue(tracker.markTokenReconciled(token.id, expectedSessionId = "uid-alice"))
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A2 cancelling one of two concurrent writes keeps pending count accurate and blocks SYNCED`() {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val t1 = tracker.beginWrite(CloudReconciliationScope.DeleteMessage("c1", "m1"))
        val t2 = tracker.beginWrite(CloudReconciliationScope.DeleteMessage("c1", "m2"))
        assertEquals(2, tracker.pendingWriteCount)

        assertTrue(tracker.onWriteCancelled(t1))
        assertEquals(1, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server snapshot while t2 is STILL in flight cannot clear uncertainty
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Finishing unrelated write t2 brings pending count to 0, still SYNCING until t1 is verified
        assertTrue(tracker.onWriteSuccess(t2))
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Generic snapshot still cannot clear t1's pending requirement
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Authoritative reconciliation of t1 transitions to SYNCED
        assertTrue(tracker.markTokenReconciled(t1.id, expectedSessionId = "uid-alice"))
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A3 executeTrackedServerOperation marks coroutine cancellation as cancelled and rethrows without returning success`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        val started = CompletableDeferred<Unit>()
        var returnedResult: Result<Unit>? = null
        var sawCancellation = false
        var partialServerDeletes = 0

        val job = launch {
            try {
                returnedResult = executeTrackedServerOperation(
                    tracker = tracker,
                    isSessionActive = { true }
                ) {
                    partialServerDeletes += 1 // Some deletes already confirmed on server
                    started.complete(Unit)
                    awaitCancellation()
                }
            } catch (e: CancellationException) {
                sawCancellation = true
                throw e
            }
        }

        started.await()
        assertEquals(1, tracker.pendingWriteCount)
        job.cancel()
        job.join()

        assertTrue(sawCancellation)
        assertEquals(null, returnedResult)
        assertEquals(1, partialServerDeletes)
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertNotEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A4 executeTrackedServerOperation turns external task cancellation on active coroutine into Failure interrupted`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        var failureLogged: Throwable? = null

        val result = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { true },
            onFailure = { failureLogged = it }
        ) {
            // Simulates Play Services Task cancellation while parent coroutine stays active
            throw CancellationException("Task was cancelled normally")
        }

        assertTrue(result.isFailure)
        assertTrue(result.exceptionOrNull() is CloudOperationInterruptedException)
        assertTrue(failureLogged is CloudOperationInterruptedException)
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertNotEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A5 cancelled migration mid-transfer does NOT clear local Room storage`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        val secondBatchStarted = CompletableDeferred<Unit>()
        var roomCleared = false
        var batchesCommitted = 0

        val job = launch {
            executeTrackedServerOperation(
                tracker = tracker,
                isSessionActive = { true }
            ) {
                PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                    conversations = listOf("c1"),
                    facts = listOf("f1"),
                    batchSize = 2,
                    targetConversationIdOf = { it },
                    targetMessageIdOf = { it },
                    targetFactIdOf = { it },
                    fetchExistingConversationIds = { emptySet() },
                    fetchExistingMessageIds = { emptySet() },
                    fetchExistingFactIds = { emptySet() },
                    loadLocalMessages = { listOf("m1", "m2", "m3", "m4") },
                    writeConversationBatch = { batchesCommitted++ },
                    writeMessageBatch = { _, chunk ->
                        if ("m1" in chunk.map { it.first }) {
                            batchesCommitted++
                        } else {
                            secondBatchStarted.complete(Unit)
                            awaitCancellation()
                        }
                    },
                    writeFactBatch = { batchesCommitted++ },
                    clearLocalStorage = { roomCleared = true }
                )
            }
        }

        secondBatchStarted.await()
        job.cancel()
        job.join()

        assertEquals(2, batchesCommitted)
        assertFalse("Local Room data MUST remain intact after cancelled migration", roomCleared)
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertNotEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A6 switching account prevents stale operation tokens from mutating the new session`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val aliceTokenSuccess = tracker.beginWrite()
        val aliceTokenFail = tracker.beginWrite()
        val aliceTokenCancel = tracker.beginWrite()
        assertEquals(3, tracker.pendingWriteCount)

        // Switch to Bob and confirm Bob's server state
        tracker.switchSession(newSessionId = "uid-bob")
        assertEquals("uid-bob", tracker.currentSessionId)
        assertEquals(0, tracker.pendingWriteCount)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Late completions from Alice MUST all be rejected without disturbing Bob's SYNCED state
        assertFalse(tracker.onWriteSuccess(aliceTokenSuccess))
        assertFalse(tracker.onWriteFailure(aliceTokenFail))
        assertFalse(tracker.onWriteCancelled(aliceTokenCancel))
        assertEquals(0, tracker.pendingWriteCount)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Also test executeTrackedServerOperation when activeUid flips mid-flight
        var activeUid = "uid-bob"
        val bobOpGate = CompletableDeferred<Unit>()
        var bobResult: Result<Unit>? = null
        val bobJob = launch {
            bobResult = executeTrackedServerOperation(
                tracker = tracker,
                isSessionActive = { activeUid == "uid-bob" }
            ) {
                bobOpGate.await()
            }
        }
        testScheduler.runCurrent()
        assertEquals(1, tracker.pendingWriteCount)

        // Account switches to Carol before Bob's write returns
        activeUid = "uid-carol"
        tracker.switchSession(newSessionId = "uid-carol")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        bobOpGate.complete(Unit)
        bobJob.join()

        assertNotNull(bobResult)
        assertTrue("Operation completing after session switch must fail, not succeed", bobResult!!.isFailure)
        assertEquals(0, tracker.pendingWriteCount)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R1 interrupted deleteConversation is NOT cleared by generic snapshot and requires BOTH empty messages and absent parent doc on server`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        val convDocs = mutableSetOf("c1", "c2")
        val convMessages = mutableMapOf(
            "c1" to mutableSetOf("m1"),
            "c2" to mutableSetOf("m9")
        )

        val cancelResult = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { true },
            scope = CloudReconciliationScope.DeleteConversation("c1")
        ) {
            throw CancellationException("Interrupted while deleting c1")
        }
        assertTrue(cancelResult.isFailure)
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        val req = tracker.pendingReconciliationRequirements.single()
        assertEquals(CloudReconciliationScope.DeleteConversation("c1"), req.scope)

        // Unrelated snapshot confirming c2 (or conversations list) MUST NOT clear c1's requirement
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 1) Messages still exist on server -> StillPending, parent doc not even required yet
        val out1 = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { convMessages["c1"].orEmpty().isNotEmpty() },
                conversationExistsOnServer = { "c1" in convDocs },
                isSessionActive = { true }
            )
        }
        assertTrue(out1 is ReconciliationOutcome.StillPending)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 2) Messages emptied, BUT parent conversation doc c1 STILL exists -> StillPending
        convMessages["c1"]?.clear()
        val out2 = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { convMessages["c1"].orEmpty().isNotEmpty() },
                conversationExistsOnServer = { "c1" in convDocs },
                isSessionActive = { true }
            )
        }
        assertTrue(out2 is ReconciliationOutcome.StillPending)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 3) Parent c1 absent, BUT orphaned message re-appeared -> StillPending
        convDocs.remove("c1")
        convMessages["c1"]?.add("m-orphan")
        val out3 = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { convMessages["c1"].orEmpty().isNotEmpty() },
                conversationExistsOnServer = { "c1" in convDocs },
                isSessionActive = { true }
            )
        }
        assertTrue(out3 is ReconciliationOutcome.StillPending)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 4) BOTH messages empty AND parent c1 absent on Source.SERVER -> Reconciled -> SYNCED
        convMessages["c1"]?.clear()
        val out4 = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { convMessages["c1"].orEmpty().isNotEmpty() },
                conversationExistsOnServer = { "c1" in convDocs },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.Reconciled, out4)
        assertFalse(tracker.hasUncertainCancellation)
        assertTrue(tracker.pendingReconciliationRequirements.isEmpty())
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R2 interrupted deleteAllCloudData during memoryFacts deletion is NOT cleared by empty conversations snapshot`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val conversations = mutableListOf("c1")
        val memoryFacts = mutableListOf("f1", "f2")
        var profileExists = true
        val factsStarted = CompletableDeferred<Unit>()

        val job = launch {
            executeTrackedServerOperation(
                tracker = tracker,
                isSessionActive = { true },
                scope = CloudReconciliationScope.DeleteAllCloudData
            ) {
                PaginatedCloudDeleter.deleteAllCloudUserData<String, String, String>(
                    conversationIdOf = { it },
                    messageIdOf = { it },
                    memoryFactIdOf = { it },
                    fetchConversationPage = { conversations.take(it) },
                    fetchMessagePage = { _, _ -> emptyList() },
                    deleteMessageBatch = { _, _ -> },
                    deleteConversationDoc = { conversations.remove(it) },
                    fetchMemoryFactPage = { memoryFacts.take(it) },
                    deleteMemoryFactBatch = {
                        factsStarted.complete(Unit)
                        awaitCancellation()
                    },
                    deleteProfileDoc = { profileExists = false }
                )
            }
        }
        factsStarted.await()
        job.cancel()
        job.join()

        // Conversations are NOW empty on the server, while memoryFacts still exist!
        assertTrue(conversations.isEmpty())
        assertEquals(listOf("f1", "f2"), memoryFacts)
        assertTrue(profileExists)

        // Exact bug reproduction: Firestore emits an authoritative EMPTY conversations snapshot.
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue("Empty conversations snapshot MUST NOT clear DeleteAllCloudData uncertainty!", tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server verification sees remaining memoryFacts and does NOT even query profile doc yet
        var profileChecked = false
        val req = tracker.pendingReconciliationRequirements.single()
        val pendingOut = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = { conversations.isNotEmpty() },
                hasAnyMemoryFactOnServer = { memoryFacts.isNotEmpty() },
                profileExistsOnServer = {
                    profileChecked = true
                    profileExists
                },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.StillPending("memory_facts_remaining"), pendingOut)
        assertFalse("Profile check must NOT run while memoryFacts still remain", profileChecked)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Once memoryFacts AND profile are removed on server -> Reconciled -> SYNCED
        memoryFacts.clear()
        profileExists = false
        val doneOut = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = { conversations.isNotEmpty() },
                hasAnyMemoryFactOnServer = { memoryFacts.isNotEmpty() },
                profileExistsOnServer = {
                    profileChecked = true
                    profileExists
                },
                isSessionActive = { true }
            )
        }
        assertTrue(profileChecked)
        assertEquals(ReconciliationOutcome.Reconciled, doneOut)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R3 interrupted deleteAllCloudData at final profile deletion requires verifying profile absence after collections`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        var profileExists = true
        val token = tracker.beginWrite(CloudReconciliationScope.DeleteAllCloudData)
        assertTrue(tracker.onWriteCancelled(token))
        val req = tracker.pendingReconciliationRequirements.single()

        // Empty conversations + empty memoryFacts are NOT enough while users/{uid} profile exists
        val checkOrder = mutableListOf<String>()
        val outWhileProfileExists = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = {
                    checkOrder.add("conversations")
                    false
                },
                hasAnyMemoryFactOnServer = {
                    checkOrder.add("memoryFacts")
                    false
                },
                profileExistsOnServer = {
                    checkOrder.add("profile")
                    profileExists
                },
                isSessionActive = { true }
            )
        }
        assertEquals(listOf("conversations", "memoryFacts", "profile"), checkOrder)
        assertEquals(ReconciliationOutcome.StillPending("profile_doc_exists"), outWhileProfileExists)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Delete profile doc -> verification succeeds -> SYNCED
        profileExists = false
        val outAfterProfileDeleted = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = { false },
                hasAnyMemoryFactOnServer = { false },
                profileExistsOnServer = { profileExists },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.Reconciled, outAfterProfileDeleted)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R4 interrupted migration keeps Room intact resumes idempotently without duplicates and clears Room only after full server verification`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val localConvs = mutableListOf("c1")
        val localMsgs = mutableMapOf("c1" to mutableListOf("m1", "m2", "m3", "m4"))
        val localFacts = mutableListOf("f1", "f2")

        val serverConvs = mutableSetOf<String>()
        val serverMsgs = mutableMapOf<String, MutableList<String>>("c1" to mutableListOf())
        val serverFacts = mutableListOf<String>()
        val profileExists = true
        var roomCleared = false
        val batch2Gate = CompletableDeferred<Unit>()

        // 1) Start migration and interrupt between message batch 1 and batch 2
        val job = launch {
            executeTrackedServerOperation(
                tracker = tracker,
                isSessionActive = { true },
                scope = CloudReconciliationScope.LocalToCloudMigration
            ) {
                PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                    conversations = localConvs,
                    facts = localFacts,
                    batchSize = 2,
                    targetConversationIdOf = { it },
                    targetMessageIdOf = { it },
                    targetFactIdOf = { it },
                    fetchExistingConversationIds = { serverConvs.toSet() },
                    fetchExistingMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                    fetchExistingFactIds = { serverFacts.toSet() },
                    loadLocalMessages = { cid -> localMsgs[cid].orEmpty() },
                    writeConversationBatch = { chunk -> serverConvs.addAll(chunk.map { it.first }) },
                    writeMessageBatch = { cid, chunk ->
                        val ids = chunk.map { it.first }
                        if ("m3" in ids) {
                            batch2Gate.complete(Unit)
                            awaitCancellation()
                        }
                        serverMsgs.getOrPut(cid) { mutableListOf() }.addAll(ids)
                    },
                    writeFactBatch = { chunk -> serverFacts.addAll(chunk.map { it.first }) },
                    clearLocalStorage = { roomCleared = true }
                )
            }
        }
        batch2Gate.await()
        job.cancel()
        job.join()

        assertFalse(roomCleared)
        assertEquals(listOf("m1", "m2"), serverMsgs["c1"])
        assertTrue(serverFacts.isEmpty())

        // Generic snapshot cannot clear migration requirement
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Verification while m3/m4 & facts are still missing MUST return StillPending & NOT clear Room
        val req = tracker.pendingReconciliationRequirements.single()
        val partialCheck = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileLocalToCloudMigration(
                profileExistsOnServer = { profileExists },
                loadLocalConversations = { localConvs },
                loadLocalMessages = { cid -> localMsgs[cid].orEmpty() },
                loadLocalFacts = { localFacts },
                conversationIdOf = { it },
                messageIdOf = { it },
                factIdOf = { it },
                fetchServerConversationIds = { serverConvs.toSet() },
                fetchServerMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                fetchServerFactIds = { serverFacts.toSet() },
                clearLocalStorage = { roomCleared = true },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.StillPending("messages_missing_on_server"), partialCheck)
        assertFalse("Room must NOT be cleared while m3/m4 are missing on server", roomCleared)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 2) Upload remaining records idempotently (simulate crash right before Room clear)
        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = localConvs,
            facts = localFacts,
            batchSize = 2,
            targetConversationIdOf = { it },
            targetMessageIdOf = { it },
            targetFactIdOf = { it },
            fetchExistingConversationIds = { serverConvs.toSet() },
            fetchExistingMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
            fetchExistingFactIds = { serverFacts.toSet() },
            loadLocalMessages = { cid -> localMsgs[cid].orEmpty() },
            writeConversationBatch = { chunk -> serverConvs.addAll(chunk.map { it.first }) },
            writeMessageBatch = { cid, chunk ->
                serverMsgs.getOrPut(cid) { mutableListOf() }.addAll(chunk.map { it.first })
            },
            writeFactBatch = { chunk -> serverFacts.addAll(chunk.map { it.first }) },
            clearLocalStorage = { /* Simulate crash before Room clear */ }
        )
        // Zero duplicates created for m1/m2!
        assertEquals(listOf("m1", "m2", "m3", "m4"), serverMsgs["c1"])
        assertEquals(listOf("f1", "f2"), serverFacts)
        assertFalse(roomCleared)

        // 3) Reconciler now verifies ALL local records exist on server -> clears Room -> SYNCED!
        val fullCheck = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileLocalToCloudMigration(
                profileExistsOnServer = { profileExists },
                loadLocalConversations = { localConvs },
                loadLocalMessages = { cid -> localMsgs[cid].orEmpty() },
                loadLocalFacts = { localFacts },
                conversationIdOf = { it },
                messageIdOf = { it },
                factIdOf = { it },
                fetchServerConversationIds = { serverConvs.toSet() },
                fetchServerMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                fetchServerFactIds = { serverFacts.toSet() },
                clearLocalStorage = {
                    roomCleared = true
                    localConvs.clear()
                    localMsgs.clear()
                    localFacts.clear()
                },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.Reconciled, fullCheck)
        assertTrue("Room should be cleared once every local record is confirmed on server", roomCleared)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R5 two distinct cancelled operations stay independent and SYNCED appears only after BOTH are reconciled`() {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val tConv = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("c1"))
        val tFact = tracker.beginWrite(CloudReconciliationScope.DeleteMemoryFact("f1"))
        assertTrue(tracker.onWriteCancelled(tConv))
        assertTrue(tracker.onWriteCancelled(tFact))

        val reqs = tracker.pendingReconciliationRequirements
        assertEquals(2, reqs.size)
        assertNotEquals(reqs[0].id, reqs[1].id)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Reconciling #1 (DeleteConversation c1) MUST NOT remove #2 (DeleteMemoryFact f1)
        assertTrue(tracker.markReconciled(reqs[0].id, expectedSessionId = "uid-alice"))
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(CloudReconciliationScope.DeleteMemoryFact("f1"), tracker.pendingReconciliationRequirements.single().scope)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Generic snapshot still cannot drop #2
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Reconciling #2 finally reaches SYNCED
        assertTrue(tracker.markReconciled(reqs[1].id, expectedSessionId = "uid-alice"))
        assertTrue(tracker.pendingReconciliationRequirements.isEmpty())
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A_R6 account switch blocks cross-session reconciliation callbacks and isolates persisted scopes per UID`() = runTest {
        val store = InMemoryPendingReconciliationStore()
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val aliceToken = tracker.beginWrite(CloudReconciliationScope.DeleteAllCloudData)
        assertTrue(tracker.onWriteCancelled(aliceToken))
        val aliceReq = tracker.pendingReconciliationRequirements.single()
        store.saveScopes("uid-alice", listOf(aliceReq.scope))

        // Confirmation tagged with Bob's UID cannot reconcile Alice's requirement
        assertFalse(tracker.markReconciled(aliceReq.id, expectedSessionId = "uid-bob"))
        assertTrue(tracker.hasUncertainCancellation)

        // Start a verification for Alice that suspends mid-flight while account switches to Bob
        var activeUid = "uid-alice"
        val verifyGate = CompletableDeferred<Unit>()
        var lateOutcome: ReconciliationOutcome? = null
        val verifyJob = launch {
            lateOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
                tracker = tracker,
                requirement = aliceReq,
                isSessionActive = { activeUid == "uid-alice" }
            ) {
                verifyGate.await()
                ReconciliationOutcome.Reconciled
            }
        }
        testScheduler.runCurrent()

        // Switch to Bob: Bob has a separate pending requirement of his own
        activeUid = "uid-bob"
        tracker.switchSession(newSessionId = "uid-bob")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        val bobToken = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("bob-c1"))
        assertTrue(tracker.onWriteCancelled(bobToken))
        assertEquals(1, tracker.pendingReconciliationRequirements.size)

        // Restoring Alice's scope into Bob's active session is rejected
        assertEquals(null, tracker.registerRestoredReconciliation(CloudReconciliationScope.DeleteAllCloudData, "uid-alice"))
        assertTrue("Bob's persisted store must be empty and isolated from Alice", store.loadScopes("uid-bob").isEmpty())
        assertEquals(listOf(CloudReconciliationScope.DeleteAllCloudData), store.loadScopes("uid-alice"))

        // Complete Alice's late verification callback -> MUST be discarded as StaleSession without touching Bob!
        verifyGate.complete(Unit)
        verifyJob.join()
        assertEquals(ReconciliationOutcome.StaleSession, lateOutcome)
        assertEquals(
            listOf(CloudReconciliationScope.DeleteConversation("bob-c1")),
            tracker.pendingReconciliationRequirements.map { it.scope }
        )
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Simulate app restart back into Alice's account -> Alice's persisted requirement reloads cleanly
        val aliceRestartTracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        store.loadScopes("uid-alice").forEach { aliceRestartTracker.registerRestoredReconciliation(it, "uid-alice") }
        aliceRestartTracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(aliceRestartTracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, aliceRestartTracker.status.value)
    }

    @Test
    fun `A_R7 network errors timeouts and PERMISSION_DENIED during verification NEVER reconcile and cancellation propagates without NonCancellable`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val token = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("c1"))
        assertTrue(tracker.onWriteCancelled(token))
        val req = tracker.pendingReconciliationRequirements.single()

        // 1) Network IOException -> Failed (NOT Reconciled)
        val ioOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { throw IOException("offline") },
                conversationExistsOnServer = { false },
                isSessionActive = { true }
            )
        }
        assertTrue(ioOutcome is ReconciliationOutcome.Failed && !ioOutcome.isPermissionError)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 2) TimeoutCancellationException -> Failed (NOT Reconciled)
        val timeoutOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = {
                    delay(10_000L)
                    false
                },
                conversationExistsOnServer = { false },
                timeoutMs = 2_000L,
                isSessionActive = { true }
            )
        }
        assertTrue(timeoutOutcome is ReconciliationOutcome.Failed && timeoutOutcome.error is TimeoutCancellationException)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 3) PERMISSION_DENIED -> Failed with isPermissionError = true (NEVER confused with deleted!)
        val permOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { false },
                conversationExistsOnServer = { throw SecurityException("PERMISSION_DENIED: missing or insufficient permissions") },
                isSessionActive = { true }
            )
        }
        assertTrue(permOutcome is ReconciliationOutcome.Failed && permOutcome.isPermissionError)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 4) Parent coroutine cancellation propagates immediately (no NonCancellable swallowing)
        var sawCancellation = false
        val started = CompletableDeferred<Unit>()
        val cancelJob = launch {
            try {
                CloudOperationReconciler.reconcileDeleteConversation(
                    hasMessagesOnServer = {
                        started.complete(Unit)
                        awaitCancellation()
                    },
                    conversationExistsOnServer = { false },
                    isSessionActive = { true }
                )
            } catch (e: CancellationException) {
                sawCancellation = true
                throw e
            }
        }
        started.await()
        cancelJob.cancel()
        cancelJob.join()
        assertTrue(sawCancellation)
        assertTrue(tracker.hasUncertainCancellation)
    }

    @Test
    fun `A_R8 cancelled async write Task verifies exact target document supersedes same target only and serializes without plaintext`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val secretTitle = "Secret Plan Alpha 42"
        val renameScope = CloudReconciliationScope.RenameConversation(
            conversationId = "c1",
            expectedTitleHash = ReconciliationHash.sha256Hex(secretTitle),
            expectedClientUpdatedAt = 2_000L
        )
        val factScope = CloudReconciliationScope.SaveMemoryFact(
            factId = "f1",
            expectedKeyHash = ReconciliationHash.sha256Hex("secret_key"),
            expectedValueHash = ReconciliationHash.sha256Hex("secret_value_private"),
            expectedClientUpdatedAt = 2_500L
        )

        // Simulate two cancelled Play Services async write Tasks
        val renameToken = tracker.beginWrite(renameScope)
        val factToken = tracker.beginWrite(factScope)
        assertTrue(tracker.onWriteCancelled(renameToken))
        assertTrue(tracker.onWriteCancelled(factToken))

        // Generic snapshot does NOT treat cancelled async Tasks as confirmed
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(2, tracker.pendingReconciliationRequirements.size)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server still has old title -> StillPending
        var serverTitle = "Old Title"
        var serverUpdatedAt = 1_000L
        val renameReq = tracker.pendingReconciliationRequirements.first { it.scope == renameScope }
        val mismatchOut = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = renameReq,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    ReconciliationHash.sha256Hex(serverTitle) == renameScope.expectedTitleHash &&
                        serverUpdatedAt >= renameScope.expectedClientUpdatedAt
                },
                isSessionActive = { true }
            )
        }
        assertTrue(mismatchOut is ReconciliationOutcome.StillPending)
        assertEquals(2, tracker.pendingReconciliationRequirements.size)

        // Subsequent server-confirmed rename on the SAME conversation supersedes c1's cancelled rename,
        // WITHOUT affecting unrelated memory fact f1!
        val newerRename = CloudReconciliationScope.RenameConversation(
            conversationId = "c1",
            expectedTitleHash = ReconciliationHash.sha256Hex("Final Title"),
            expectedClientUpdatedAt = 3_000L
        )
        assertEquals(1, tracker.markSupersededByConfirmedScope(newerRename, expectedSessionId = "uid-alice"))
        assertEquals(listOf(factScope), tracker.pendingReconciliationRequirements.map { it.scope })
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Authoritative server read confirming memory fact f1 matches -> Reconciled -> SYNCED
        val factReq = tracker.pendingReconciliationRequirements.single()
        val matchOut = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = factReq,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = { true },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.Reconciled, matchOut)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Privacy-safe serialization round-trip across ALL concrete scope variants
        val allScopes = listOf(
            CloudReconciliationScope.DeleteConversation("conv-1"),
            CloudReconciliationScope.DeleteAllCloudData,
            CloudReconciliationScope.LocalToCloudMigration,
            CloudReconciliationScope.CreateConversation("conv-2", 123456L),
            renameScope,
            CloudReconciliationScope.UpdateConversationSummary("conv-2", ReconciliationHash.sha256Hex("private summary")),
            CloudReconciliationScope.UpdateConversationSummary("conv-2", null),
            CloudReconciliationScope.SaveMessage("conv-2", "msg-1", 987654L),
            CloudReconciliationScope.DeleteMessage("conv-2", "msg-1"),
            factScope,
            CloudReconciliationScope.DeleteMemoryFact("f1"),
            CloudReconciliationScope.SyncUserPreferences("LAST_CONVERSATION", true)
        )
        for (scope in allScopes) {
            val raw = scope.serialize()
            assertFalse("Serialized scope must NEVER leak plaintext title", raw.contains(secretTitle))
            assertFalse("Serialized scope must NEVER leak plaintext fact value", raw.contains("secret_value_private"))
            assertFalse("Serialized scope must NEVER leak plaintext summary", raw.contains("private summary"))
            assertEquals(scope, CloudReconciliationScope.deserialize(raw))
        }
        // Malformed serialized payloads are rejected safely
        assertEquals(null, CloudReconciliationScope.deserialize("v2|del_all"))
        assertEquals(null, CloudReconciliationScope.deserialize("v1|rename_conv|c1|not-a-sha256|100"))
        assertEquals(null, CloudReconciliationScope.deserialize("garbage"))
    }

    // =========================================================================
    // B. Bulk Cloud Deletion Per-Operation Timeouts & Resumability
    // =========================================================================

    @Test
    fun `B1 bulk delete succeeds when single conversation page cumulatively exceeds 20s while each op stays within its own timeout`() = runTest {
        // 4 conversations in ONE page, each with 3 pages of messages (page size 2 -> 6 messages each)
        // Each network op takes 3s -> per conv: 4 reads + 3 batch commits + 1 conv delete = 24s;
        // 4 conversations in a single page = 96s cumulative (> 20s!), yet every individual op is 3s!
        val convs = mutableListOf("c1", "c2", "c3", "c4")
        val msgs = convs.associateWith { cid ->
            (1..5).map { i -> "$cid-m$i" }.toMutableList()
        }.toMutableMap()
        val facts = mutableListOf("f1", "f2", "f3")
        val orderLog = mutableListOf<String>()
        var profileDeleted = false

        val timeouts = CloudDeletionTimeouts(
            conversationPageReadTimeoutMs = 15_000L,
            messagePageReadTimeoutMs = 15_000L,
            messageBatchCommitTimeoutMs = 20_000L,
            conversationDeleteTimeoutMs = 15_000L,
            memoryFactPageReadTimeoutMs = 15_000L,
            memoryFactBatchCommitTimeoutMs = 20_000L,
            profileDeleteTimeoutMs = 15_000L
        )

        val summary = PaginatedCloudDeleter.deleteAllCloudUserData(
            conversationPageSize = 100, // all 4 conversations fetched in ONE page
            messagePageSize = 2,
            memoryFactPageSize = 2,
            timeouts = timeouts,
            conversationIdOf = { it },
            messageIdOf = { it },
            memoryFactIdOf = { it },
            fetchConversationPage = { limit ->
                delay(3_000L)
                convs.take(limit)
            },
            fetchMessagePage = { cid, limit ->
                delay(3_000L)
                val page = msgs.getValue(cid).take(limit)
                if (page.isEmpty()) orderLog.add("verified_empty_$cid")
                page
            },
            deleteMessageBatch = { cid, page ->
                delay(3_000L)
                orderLog.add("del_msgs_${cid}_${page.size}")
                msgs.getValue(cid).removeAll(page.toSet())
            },
            deleteConversationDoc = { cid ->
                delay(3_000L)
                orderLog.add("del_conv_$cid")
                convs.remove(cid)
            },
            fetchMemoryFactPage = { limit ->
                delay(2_000L)
                facts.take(limit)
            },
            deleteMemoryFactBatch = { page ->
                delay(2_000L)
                orderLog.add("del_facts_${page.size}")
                facts.removeAll(page.toSet())
            },
            deleteProfileDoc = {
                delay(2_000L)
                orderLog.add("del_profile")
                profileDeleted = true
            }
        )

        assertTrue("Cumulative virtual duration (${currentTime}ms) must exceed old 20s cap", currentTime > 20_000L)
        assertEquals(4, summary.conversationsDeleted)
        assertEquals(20, summary.messagesDeleted)
        assertEquals(3, summary.memoryFactsDeleted)
        assertTrue(summary.profileDeleted && profileDeleted)
        assertTrue(convs.isEmpty() && facts.isEmpty() && msgs.values.all { it.isEmpty() })

        // Verify strict per-conversation order: messages -> server empty verification -> conv doc -> next conv -> facts -> profile
        for (cid in listOf("c1", "c2", "c3", "c4")) {
            val verifiedIdx = orderLog.indexOf("verified_empty_$cid")
            val convDelIdx = orderLog.indexOf("del_conv_$cid")
            assertTrue("Subcollection of $cid must be verified empty before deleting parent", verifiedIdx in 0 until convDelIdx)
        }
        assertTrue(orderLog.indexOf("del_conv_c1") < orderLog.indexOf("del_msgs_c2_2"))
        assertTrue(orderLog.indexOf("del_conv_c2") < orderLog.indexOf("del_msgs_c3_2"))
        assertTrue(orderLog.indexOf("del_conv_c3") < orderLog.indexOf("del_msgs_c4_2"))
        assertTrue(orderLog.indexOf("del_conv_c4") < orderLog.indexOf("del_facts_2"))
        assertEquals("del_profile", orderLog.last())
    }

    @Test
    fun `B2 failure or timeout deleting messages leaves parent conversation intact and does not report success`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val convs = mutableListOf("c1", "c2")
        val msgs = mutableMapOf(
            "c1" to mutableListOf("m1", "m2", "m3"),
            "c2" to mutableListOf("m4")
        )
        val deletedConvs = mutableListOf<String>()
        var profileDeleted = false

        val result = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { true }
        ) {
            PaginatedCloudDeleter.deleteAllCloudUserData<String, String, String>(
                conversationPageSize = 10,
                messagePageSize = 2,
                memoryFactPageSize = 10,
                timeouts = CloudDeletionTimeouts(messageBatchCommitTimeoutMs = 5_000L),
                conversationIdOf = { it },
                messageIdOf = { it },
                memoryFactIdOf = { it },
                fetchConversationPage = { convs.take(it) },
                fetchMessagePage = { cid, lim -> msgs.getValue(cid).take(lim) },
                deleteMessageBatch = { cid, page ->
                    if (cid == "c1" && "m3" in page) {
                        throw IOException("network drop on batch 2")
                    }
                    msgs.getValue(cid).removeAll(page.toSet())
                },
                deleteConversationDoc = { cid ->
                    deletedConvs.add(cid)
                    convs.remove(cid)
                },
                fetchMemoryFactPage = { emptyList() },
                deleteMemoryFactBatch = {},
                deleteProfileDoc = { profileDeleted = true }
            )
        }

        assertTrue(result.isFailure)
        assertTrue(result.exceptionOrNull() is IOException)
        assertEquals(listOf("m3"), msgs["c1"]) // first batch deleted, second failed
        assertTrue("Parent c1 MUST NOT be deleted while m3 remains", "c1" in convs)
        assertTrue(deletedConvs.isEmpty())
        assertFalse(profileDeleted)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // Individual hung batch commit still triggers TimeoutCancellationException cleanly
        var hungTimedOut = false
        try {
            PaginatedCloudDeleter.deleteAllCloudUserData<String, String, String>(
                timeouts = CloudDeletionTimeouts(messageBatchCommitTimeoutMs = 4_000L),
                conversationIdOf = { it },
                messageIdOf = { it },
                memoryFactIdOf = { it },
                fetchConversationPage = { listOf("c1") },
                fetchMessagePage = { _, _ -> listOf("m3") },
                deleteMessageBatch = { _, _ -> delay(20_000L) },
                deleteConversationDoc = { deletedConvs.add(it) },
                fetchMemoryFactPage = { emptyList() },
                deleteMemoryFactBatch = {},
                deleteProfileDoc = { profileDeleted = true }
            )
        } catch (_: TimeoutCancellationException) {
            hungTimedOut = true
        }
        assertTrue(hungTimedOut)
        assertTrue(deletedConvs.isEmpty())
        assertFalse(profileDeleted)
    }

    @Test
    fun `B3 interrupted bulk delete is safely resumable and finishes remaining items plus profile`() = runTest {
        val convs = mutableListOf("c1", "c2", "c3")
        val msgs = mutableMapOf(
            "c1" to mutableListOf("c1-m1", "c1-m2"),
            "c2" to mutableListOf("c2-m1", "c2-m2", "c2-m3"),
            "c3" to mutableListOf("c3-m1")
        )
        val facts = mutableListOf("f1", "f2")
        var profileDeleted = false
        var failOnceOnC2M3 = true

        suspend fun runWipe() = PaginatedCloudDeleter.deleteAllCloudUserData(
            conversationPageSize = 10,
            messagePageSize = 2,
            memoryFactPageSize = 10,
            conversationIdOf = { it },
            messageIdOf = { it },
            memoryFactIdOf = { it },
            fetchConversationPage = { convs.take(it) },
            fetchMessagePage = { cid, lim -> msgs.getValue(cid).take(lim) },
            deleteMessageBatch = { cid, page ->
                if (failOnceOnC2M3 && cid == "c2" && "c2-m3" in page) {
                    failOnceOnC2M3 = false
                    throw IOException("temporary server outage")
                }
                msgs.getValue(cid).removeAll(page.toSet())
            },
            deleteConversationDoc = { cid -> convs.remove(cid) },
            fetchMemoryFactPage = { facts.take(it) },
            deleteMemoryFactBatch = { page -> facts.removeAll(page.toSet()) },
            deleteProfileDoc = { profileDeleted = true }
        )

        // First attempt deletes c1 fully and c2's first batch, then fails on c2-m3
        val firstFailed = runCatching { runWipe() }.isFailure
        assertTrue(firstFailed)
        assertEquals(listOf("c2", "c3"), convs)
        assertEquals(listOf("c2-m3"), msgs["c2"])
        assertFalse(profileDeleted)

        // Second attempt resumes cleanly and wipes everything remaining + profile
        val secondSummary = runWipe()
        assertEquals(2, secondSummary.conversationsDeleted) // c2, c3
        assertEquals(2, secondSummary.messagesDeleted) // c2-m3, c3-m1
        assertEquals(2, secondSummary.memoryFactsDeleted)
        assertTrue(secondSummary.profileDeleted && profileDeleted)
        assertTrue(convs.isEmpty() && facts.isEmpty() && msgs.values.all { it.isEmpty() })
    }

    @Test
    fun `B4 bulk delete retains anti-loop progress guard for stuck conversation pages`() = runTest {
        var stuckError = false
        try {
            PaginatedCloudDeleter.deleteAllCloudUserData<String, String, String>(
                conversationPageSize = 10,
                conversationIdOf = { it },
                messageIdOf = { it },
                memoryFactIdOf = { it },
                fetchConversationPage = { listOf("stuck-conv") },
                fetchMessagePage = { _, _ -> emptyList() },
                deleteMessageBatch = { _, _ -> },
                deleteConversationDoc = { /* server failed to remove doc */ },
                fetchMemoryFactPage = { emptyList() },
                deleteMemoryFactBatch = {},
                deleteProfileDoc = {}
            )
        } catch (_: IllegalStateException) {
            stuckError = true
        }
        assertTrue(stuckError)
    }

    @Test
    fun `AB cancelling a multi-page bulk delete over 20s records CANCELLED preserves unfinished parent and resumes to SYNCED`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val convs = mutableListOf("c1", "c2")
        val msgs = mutableMapOf(
            "c1" to mutableListOf("m1", "m2", "m3", "m4"),
            "c2" to mutableListOf("m5", "m6")
        )
        val facts = mutableListOf("f1")
        var profileDeleted = false
        val c2Started = CompletableDeferred<Unit>()

        val firstJob = launch {
            executeTrackedServerOperation(
                tracker = tracker,
                isSessionActive = { true },
                scope = CloudReconciliationScope.DeleteAllCloudData
            ) {
                PaginatedCloudDeleter.deleteAllCloudUserData(
                    conversationPageSize = 10,
                    messagePageSize = 2,
                    memoryFactPageSize = 10,
                    conversationIdOf = { it },
                    messageIdOf = { it },
                    memoryFactIdOf = { it },
                    fetchConversationPage = {
                        delay(4_000L)
                        convs.take(it)
                    },
                    fetchMessagePage = { cid, lim ->
                        delay(4_000L)
                        if (cid == "c2") {
                            c2Started.complete(Unit)
                            awaitCancellation()
                        }
                        msgs.getValue(cid).take(lim)
                    },
                    deleteMessageBatch = { cid, page ->
                        delay(4_000L)
                        msgs.getValue(cid).removeAll(page.toSet())
                    },
                    deleteConversationDoc = { cid ->
                        delay(4_000L)
                        convs.remove(cid)
                    },
                    fetchMemoryFactPage = { facts.take(it) },
                    deleteMemoryFactBatch = { facts.removeAll(it.toSet()) },
                    deleteProfileDoc = { profileDeleted = true }
                )
            }
        }

        c2Started.await()
        assertTrue("Already ran past 20s virtual time before cancel", currentTime > 20_000L)
        firstJob.cancel()
        firstJob.join()

        assertEquals(listOf("c2"), convs)
        assertFalse(profileDeleted)
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Generic snapshot before resume finishes MUST NOT clear uncertainty
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Resume and finish cleanly with the same DeleteAllCloudData scope -> supersedes cancelled op -> SYNCED
        val resumeResult = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { true },
            scope = CloudReconciliationScope.DeleteAllCloudData
        ) {
            PaginatedCloudDeleter.deleteAllCloudUserData(
                conversationPageSize = 10,
                messagePageSize = 2,
                memoryFactPageSize = 10,
                conversationIdOf = { it },
                messageIdOf = { it },
                memoryFactIdOf = { it },
                fetchConversationPage = { convs.take(it) },
                fetchMessagePage = { cid, lim -> msgs.getValue(cid).take(lim) },
                deleteMessageBatch = { cid, page -> msgs.getValue(cid).removeAll(page.toSet()) },
                deleteConversationDoc = { cid -> convs.remove(cid) },
                fetchMemoryFactPage = { facts.take(it) },
                deleteMemoryFactBatch = { facts.removeAll(it.toSet()) },
                deleteProfileDoc = { profileDeleted = true }
            )
        }
        assertTrue(resumeResult.isSuccess)
        assertTrue(profileDeleted && convs.isEmpty() && facts.isEmpty())
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    // =========================================================================
    // C. Coherent AI Cascade Timeout Budget (57s worst-case <= 60s global cap)
    // =========================================================================

    @Test
    fun `C1 cascade model order identifiers and worst-case timeout math fit strictly inside 60s cap`() {
        val cascade = FirebaseGeminiAiProvider.MODEL_CASCADE
        assertEquals(
            listOf(
                Triple("gemini-4-hydrogen", "Gemini 4 Hydrogen", 14_000L),
                Triple("gemini-3.8-flash", "Gemini 3.8 Flash", 12_000L),
                Triple("gemini-3.5-flash-lite", "Gemini 3.5 Flash-Lite", 10_000L)
            ),
            cascade.map { Triple(it.apiModelId, it.officialName, it.firstChunkTimeoutMs) }
        )
        assertEquals(7_000L, FirebaseGeminiAiProvider.QUOTA_NO_SEARCH_RETRY_TIMEOUT_MS)
        assertEquals(60_000L, FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS)
        assertTrue(FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS <= 60_000L)

        // Explicit search plan: 14 + 12 + 10 = 36s
        assertEquals(36_000L, FirebaseGeminiAiProvider.computeMaxExecutionPlanTimeoutMs(explicitWebSearch = true))
        // Normal plan (3 primaries + 3 conditional quota retries without Search): 36 + 21 = 57s <= 60s
        assertEquals(57_000L, FirebaseGeminiAiProvider.computeMaxExecutionPlanTimeoutMs(explicitWebSearch = false))
        assertTrue(
            FirebaseGeminiAiProvider.computeMaxExecutionPlanTimeoutMs(explicitWebSearch = false) <=
                FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS
        )
    }

    @Test
    fun `C2 all 3 primary attempts AND all 3 quota no-search retries are executed within the 60s global cap`() = runTest {
        val plan = FirebaseGeminiAiProvider.buildExecutionPlan(explicitWebSearch = false)
        assertEquals(6, plan.size)
        val executed = mutableListOf<Pair<String, Boolean>>()

        val result = StreamCascadeExecutor.executeChunks(
            candidates = plan.mapIndexed { idx, attempt ->
                CascadeChunkCandidate(
                    modelId = attempt.spec.apiModelId,
                    firstChunkTimeoutMs = attempt.firstChunkTimeoutMs,
                    enableWebSearch = attempt.enableWebSearch,
                    onlyOnPriorQuotaFailure = attempt.onlyOnPriorQuotaFailure,
                    stream = {
                        flow {
                            if (attempt.enableWebSearch) {
                                // Primary attempt fails with quota just 1ms before exhausting its entire individual timeout!
                                delay(attempt.firstChunkTimeoutMs - 1L)
                                throw IllegalStateException("429 quota exceeded for Google Search grounding")
                            } else if (idx < plan.lastIndex) {
                                // First two no-search retries exhaust their FULL 7s timeout!
                                delay(attempt.firstChunkTimeoutMs + 5_000L)
                            } else {
                                // 6th & final attempt (gemini-3.5-flash-lite without Search) STILL gets its full 7s window!
                                delay(attempt.firstChunkTimeoutMs - 1L)
                                emit(AiStreamChunk(text = "Răspuns final din a 6-a încercare"))
                            }
                        }
                    }
                )
            },
            chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
            totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
            isCascadableFailure = { true },
            isQuotaFailure = { it.message?.contains("429") == true },
            onDelta = { _, _ -> },
            onCandidateSelected = { c, _ -> executed.add(c.modelId to c.enableWebSearch) }
        )

        assertEquals(
            listOf(
                "gemini-4-hydrogen" to true,
                "gemini-4-hydrogen" to false,
                "gemini-3.8-flash" to true,
                "gemini-3.8-flash" to false,
                "gemini-3.5-flash-lite" to true,
                "gemini-3.5-flash-lite" to false
            ),
            executed
        )
        assertEquals("gemini-3.5-flash-lite", result.modelUsed)
        assertEquals("Răspuns final din a 6-a încercare", result.fullText)
        // 13_999 + 7_000 + 11_999 + 7_000 + 9_999 + 6_999 = 56_996ms (< 60_000ms!)
        assertEquals(56_996L, currentTime)
        assertTrue(currentTime < FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS)
    }

    @Test
    fun `C3 non-quota temporary error never triggers unnecessary no-search retry`() = runTest {
        val plan = FirebaseGeminiAiProvider.buildExecutionPlan(explicitWebSearch = false)
        val executed = mutableListOf<Pair<String, Boolean>>()

        val result = StreamCascadeExecutor.executeChunks(
            candidates = plan.map { attempt ->
                CascadeChunkCandidate(
                    modelId = attempt.spec.apiModelId,
                    firstChunkTimeoutMs = attempt.firstChunkTimeoutMs,
                    enableWebSearch = attempt.enableWebSearch,
                    onlyOnPriorQuotaFailure = attempt.onlyOnPriorQuotaFailure,
                    stream = {
                        flow {
                            if (attempt.spec.apiModelId == "gemini-4-hydrogen") {
                                delay(5_000L)
                                throw IllegalStateException("503 service unavailable")
                            } else if (attempt.spec.apiModelId == "gemini-3.8-flash") {
                                delay(3_000L)
                                throw IOException("temporary socket reset")
                            } else {
                                delay(1_000L)
                                emit(AiStreamChunk(text = "Răspuns cu Search de la Flash-Lite"))
                            }
                        }
                    }
                )
            },
            chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
            totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
            isCascadableFailure = { true },
            isQuotaFailure = { it.message?.contains("429") == true },
            onDelta = { _, _ -> },
            onCandidateSelected = { c, _ -> executed.add(c.modelId to c.enableWebSearch) }
        )

        assertEquals(
            listOf(
                "gemini-4-hydrogen" to true,
                "gemini-3.8-flash" to true,
                "gemini-3.5-flash-lite" to true
            ),
            executed
        )
        assertEquals("gemini-3.5-flash-lite", result.modelUsed)
        assertEquals(9_000L, currentTime)
    }

    @Test
    fun `C4 explicit web search never falls back to a non-search retry even on quota errors`() = runTest {
        val plan = FirebaseGeminiAiProvider.buildExecutionPlan(explicitWebSearch = true)
        assertEquals(3, plan.size)
        assertTrue(plan.all { it.enableWebSearch && !it.onlyOnPriorQuotaFailure })

        val executed = mutableListOf<Pair<String, Boolean>>()
        var threwQuota = false
        try {
            StreamCascadeExecutor.executeChunks(
                candidates = plan.map { attempt ->
                    CascadeChunkCandidate(
                        modelId = attempt.spec.apiModelId,
                        firstChunkTimeoutMs = attempt.firstChunkTimeoutMs,
                        enableWebSearch = attempt.enableWebSearch,
                        onlyOnPriorQuotaFailure = attempt.onlyOnPriorQuotaFailure,
                        stream = {
                            flow {
                                delay(1_000L)
                                throw IllegalStateException("429 quota exceeded")
                            }
                        }
                    )
                },
                chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
                totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
                isCascadableFailure = { true },
                isQuotaFailure = { true },
                onDelta = { _, _ -> },
                onCandidateSelected = { c, _ -> executed.add(c.modelId to c.enableWebSearch) }
            )
        } catch (_: IllegalStateException) {
            threwQuota = true
        }

        assertTrue(threwQuota)
        assertEquals(
            listOf(
                "gemini-4-hydrogen" to true,
                "gemini-3.8-flash" to true,
                "gemini-3.5-flash-lite" to true
            ),
            executed
        )
        assertTrue(executed.all { it.second })
    }

    @Test
    fun `C5 global 60s ceiling cannot be exceeded even with grounding-only chunks and cancels active model immediately`() = runTest {
        val plan = FirebaseGeminiAiProvider.buildExecutionPlan(explicitWebSearch = false)
        var lastCancelledAt = -1L
        var emittedTextAfterDeadline = false
        var timeoutError: CascadeFirstChunkTimeoutException? = null

        try {
            StreamCascadeExecutor.executeChunks(
                candidates = plan.map { attempt ->
                    CascadeChunkCandidate(
                        modelId = attempt.spec.apiModelId,
                        firstChunkTimeoutMs = attempt.firstChunkTimeoutMs,
                        enableWebSearch = attempt.enableWebSearch,
                        onlyOnPriorQuotaFailure = attempt.onlyOnPriorQuotaFailure,
                        stream = {
                            flow {
                                try {
                                    // Emit repeated grounding-only metadata chunks so per-attempt timer keeps looping
                                    repeat(20) {
                                        delay(5_000L)
                                        emit(AiStreamChunk(text = null, grounding = WebGroundingInfo(webSearchQueries = listOf("q$it"))))
                                    }
                                    emit(AiStreamChunk(text = "Nu trebuie emis după 60s"))
                                } finally {
                                    lastCancelledAt = currentTime
                                }
                            }
                        }
                    )
                },
                chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
                totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
                isCascadableFailure = { true },
                isQuotaFailure = { false },
                onDelta = { text, _ -> if (text.isNotEmpty()) emittedTextAfterDeadline = true }
            )
        } catch (e: CascadeFirstChunkTimeoutException) {
            timeoutError = e
        }

        advanceUntilIdle()
        assertNotNull(timeoutError)
        assertEquals(60_000L, timeoutError!!.timeoutMs)
        assertEquals(60_000L, currentTime)
        assertEquals(60_000L, lastCancelledAt)
        assertFalse(emittedTextAfterDeadline)
    }

    @Test
    fun `C6 once first text arrives at 56s global cap stops and 20s inactivity timeout governs remaining stream`() = runTest {
        val result = StreamCascadeExecutor.executeChunks(
            candidates = listOf(
                CascadeChunkCandidate("gemini-4-hydrogen", 60_000L) {
                    flow {
                        delay(56_000L) // Just under 60s global ceiling
                        emit(AiStreamChunk(text = "Start "))
                        delay(18_000L) // t = 74s (> 60s global, but < 20s inactivity!)
                        emit(AiStreamChunk(text = "Continuare "))
                        delay(18_000L) // t = 92s (< 20s inactivity!)
                        emit(AiStreamChunk(text = "Final"))
                    }
                }
            ),
            chunkInactivityTimeoutMs = FirebaseGeminiAiProvider.CHUNK_INACTIVITY_TIMEOUT_MS,
            totalFirstChunkTimeoutMs = FirebaseGeminiAiProvider.TOTAL_FIRST_CHUNK_TIMEOUT_MS,
            isCascadableFailure = { true },
            onDelta = { _, _ -> }
        )

        assertEquals("Start Continuare Final", result.fullText)
        assertEquals(92_000L, currentTime)
    }

    // =========================================================================
    // Final Cloud Reconciliation Consolidation Tests (FA_A1..FD_D6)
    // =========================================================================

    @Test
    fun `FA_A1 new reconciliation requirement triggers ChatViewModel reconciliation automatically without duplicate passes or infinite loops`() = runTest {
        val mainDispatcher = StandardTestDispatcher(testScheduler)
        Dispatchers.setMain(mainDispatcher)
        try {
            val tracker = CloudSyncStateTracker(initialSessionId = "alice")
            tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

            var reconcileCalls = 0
            val thirdPassStarted = CompletableDeferred<Unit>()
            var thirdPassCancelled = false

            val fakeRepo = FakeCloudSyncRepo(tracker) {
                reconcileCalls += 1
                when (reconcileCalls) {
                    1 -> {
                        // Leave requirement StillPending to prove NO infinite retry loop occurs.
                        Result.success(ReconciliationBatchReport(stillPendingCount = 1))
                    }
                    2 -> {
                        // Reconcile both pending requirements cleanly.
                        tracker.pendingReconciliationRequirements.forEach { req ->
                            tracker.markReconciled(req.id, "alice")
                        }
                        Result.success(ReconciliationBatchReport(reconciledCount = 2))
                    }
                    else -> {
                        thirdPassStarted.complete(Unit)
                        try {
                            awaitCancellation()
                        } catch (e: CancellationException) {
                            thirdPassCancelled = true
                            throw e
                        }
                    }
                }
            }

            val vm = createMinimalViewModel(fakeRepo)
            advanceUntilIdle()
            assertEquals(0, reconcileCalls)

            // 1) First requirement arrives: both hasPendingReconciliations(true) and version(1L) emit.
            //    Must deduplicate into EXACTLY ONE automatic pass, and NOT loop even though StillPending.
            val t1 = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("c1"))
            tracker.onWriteCancelled(t1)
            advanceUntilIdle()
            assertEquals(1, reconcileCalls)
            assertTrue(tracker.hasPendingReconciliations.value)
            assertEquals(1L, tracker.pendingReconciliationVersion.value)

            // 2) Second requirement arrives while hasPendingReconciliations is ALREADY true.
            //    pendingReconciliationVersion increments to 2L -> MUST NOT be conflated away!
            val t2 = tracker.beginWrite(CloudReconciliationScope.DeleteMemoryFact("f1"))
            tracker.onWriteTimedOut(t2)
            advanceUntilIdle()
            assertEquals(2, reconcileCalls)
            assertFalse(tracker.hasPendingReconciliations.value)
            assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

            // 3) Third requirement starts an active pass; prepareForSignOut() MUST cancel it immediately
            //    and block any further automatic reconciliation rounds.
            val t3 = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("c3"))
            tracker.onWriteCancelled(t3)
            advanceUntilIdle()
            assertTrue(thirdPassStarted.isCompleted)
            assertEquals(3, reconcileCalls)

            vm.prepareForSignOut()
            advanceUntilIdle()
            assertTrue(thirdPassCancelled)

            val t4 = tracker.beginWrite(CloudReconciliationScope.DeleteConversation("c4"))
            tracker.onWriteCancelled(t4)
            advanceUntilIdle()
            assertEquals(3, reconcileCalls)
        } finally {
            Dispatchers.resetMain()
        }
    }

    @Test
    fun `FA_A2 two requirements arriving during the same round execute single-flight and are processed without loss`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val pass1Entered = CompletableDeferred<Unit>()
        val releasePass1 = CompletableDeferred<Unit>()
        var activeConcurrent = 0
        var maxConcurrent = 0
        val processedByPass = mutableListOf<List<CloudReconciliationScope>>()

        val coordinator = ReconciliationTriggerCoordinator(
            isSessionActive = { tracker.currentSessionId == "alice" },
            hasPending = { tracker.hasPendingReconciliations.value },
            currentVersion = { tracker.pendingReconciliationVersion.value },
            runPass = {
                activeConcurrent += 1
                if (activeConcurrent > maxConcurrent) maxConcurrent = activeConcurrent
                try {
                    val snapshot = tracker.pendingReconciliationRequirements
                    processedByPass.add(snapshot.map { it.scope })
                    if (processedByPass.size == 1) {
                        pass1Entered.complete(Unit)
                        releasePass1.await()
                    }
                    snapshot.forEach { req ->
                        tracker.markReconciled(req.id, "alice")
                    }
                } finally {
                    activeConcurrent -= 1
                }
            }
        )

        val collectorsJob = launch {
            launch {
                tracker.hasPendingReconciliations.collect { pending ->
                    if (pending) coordinator.requestReconciliation(this@runTest, forceRerunIfRunning = false)
                }
            }
            launch {
                tracker.pendingReconciliationVersion.collect { version ->
                    if (version > 0L && tracker.hasPendingReconciliations.value) {
                        coordinator.requestReconciliation(this@runTest, forceRerunIfRunning = false)
                    }
                }
            }
        }

        // Start pass 1 with requirement #1
        val scope1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val tok1 = tracker.beginWrite(scope1)
        tracker.onWriteCancelled(tok1)
        pass1Entered.await()
        assertTrue(coordinator.isPassRunning)

        // While pass 1 is suspended, register TWO separate new requirements (#2 and #3)
        val scope2 = CloudReconciliationScope.DeleteMemoryFact("fact-2")
        val tok2 = tracker.beginWrite(scope2)
        tracker.onWriteCancelled(tok2)

        val scope3 = CloudReconciliationScope.DeleteMessage("conv-9", "msg-3")
        val tok3 = tracker.beginWrite(scope3)
        tracker.onWriteTimedOut(tok3)

        // Ensure neither #2 nor #3 started a concurrent second pass
        advanceUntilIdle()
        assertEquals(1, maxConcurrent)
        assertEquals(1, processedByPass.size)

        // Release pass 1 -> coordinator MUST automatically chain pass 2 covering both #2 and #3
        releasePass1.complete(Unit)
        advanceUntilIdle()

        assertEquals(1, maxConcurrent)
        assertEquals(2, processedByPass.size)
        assertEquals(listOf(scope1), processedByPass[0])
        assertEquals(listOf(scope2, scope3), processedByPass[1])
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Also verify maxChainedPasses upper bound prevents infinite chaining
        var boundedPasses = 0
        var syntheticVersion = 1L
        val boundedCoordinator = ReconciliationTriggerCoordinator(
            isSessionActive = { true },
            hasPending = { true },
            currentVersion = { syntheticVersion },
            maxChainedPasses = 3,
            runPass = {
                boundedPasses += 1
                syntheticVersion += 1L
            }
        )
        boundedCoordinator.requestReconciliation(this, forceRerunIfRunning = false)
        advanceUntilIdle()
        assertEquals(3, boundedPasses)

        collectorsJob.cancel()
        coordinator.cancel()
    }

    @Test
    fun `FB_B1 internal timeout registers uncertain TIMED_OUT requirement blocks false SYNCED and resolves after server check`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        val deleteScope = CloudReconciliationScope.DeleteConversation("conv-timeout")
        var serverConversationDeleted = false
        var capturedToken: CloudSyncStateTracker.WriteToken? = null
        var settledOutcome: WriteOutcome? = null

        val result = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { tracker.currentSessionId == "alice" },
            scope = deleteScope,
            mayMutateServerData = true,
            onOperationStarted = { capturedToken = it },
            onOperationSettled = { _, outcome -> settledOutcome = outcome }
        ) {
            withTimeout(500L) {
                // Server ACTUALLY deletes the conversation before confirmation arrives!
                delay(200L)
                serverConversationDeleted = true
                delay(1_000L) // Confirmation stalls past 500ms timeout
            }
        }

        assertTrue(result.isFailure)
        assertTrue(result.exceptionOrNull() is TimeoutCancellationException)
        assertTrue(serverConversationDeleted)
        assertEquals(WriteOutcome.TIMED_OUT, capturedToken?.outcome)
        assertEquals(WriteOutcome.TIMED_OUT, settledOutcome)
        assertEquals(0, tracker.pendingWriteCount)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(1L, tracker.pendingReconciliationVersion.value)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        val req = tracker.pendingReconciliationRequirements.single()
        assertEquals(deleteScope, req.scope)
        assertEquals(ReconciliationOrigin.TIMED_OUT, req.origin)

        // Neither an unrelated successful write nor a generic authoritative snapshot clears uncertainty
        val unrelated = tracker.beginWrite(CloudReconciliationScope.DeleteMemoryFact("other-fact"))
        assertTrue(tracker.onWriteSuccess(unrelated))
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Authoritative Source.SERVER verification proves the server already completed deletion -> SYNCED
        val verifyOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { tracker.currentSessionId == "alice" }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { !serverConversationDeleted },
                conversationExistsOnServer = { !serverConversationDeleted },
                isSessionActive = { tracker.currentSessionId == "alice" }
            )
        }
        assertEquals(ReconciliationOutcome.Reconciled, verifyOutcome)
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Non-mutating timeout records FAILED without registering a spurious reconciliation requirement
        var readToken: CloudSyncStateTracker.WriteToken? = null
        val readResult = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { tracker.currentSessionId == "alice" },
            scope = CloudReconciliationScope.Unscoped("read-only"),
            mayMutateServerData = false,
            onOperationStarted = { readToken = it }
        ) {
            withTimeout(100L) { delay(500L) }
        }
        assertTrue(readResult.isFailure)
        assertEquals(WriteOutcome.FAILED, readToken?.outcome)
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)
    }

    @Test
    fun `FB_B2 internal timeout is never confused with caller coroutine cancellation and respects session switch`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        // Case 1: Caller coroutine explicitly cancelled -> CANCELLED + rethrows CancellationException
        var token1: CloudSyncStateTracker.WriteToken? = null
        var settled1: WriteOutcome? = null
        var callerSawCancellation = false
        val started1 = CompletableDeferred<Unit>()
        val job1 = launch {
            try {
                executeTrackedServerOperation(
                    tracker = tracker,
                    isSessionActive = { tracker.currentSessionId == "alice" },
                    scope = CloudReconciliationScope.DeleteConversation("c-cancel"),
                    onOperationStarted = { token1 = it },
                    onOperationSettled = { _, o -> settled1 = o }
                ) {
                    started1.complete(Unit)
                    awaitCancellation()
                }
            } catch (e: CancellationException) {
                callerSawCancellation = true
                throw e
            }
        }
        started1.await()
        job1.cancel()
        job1.join()

        assertTrue(callerSawCancellation)
        assertEquals(WriteOutcome.CANCELLED, token1?.outcome)
        assertEquals(WriteOutcome.CANCELLED, settled1)
        val req1 = tracker.pendingReconciliationRequirements.single()
        assertEquals(ReconciliationOrigin.CANCELLED, req1.origin)

        // Case 2: Outer withTimeout cancels the calling coroutine (!isActive) -> CANCELLED (not TIMED_OUT) + rethrows
        var token2: CloudSyncStateTracker.WriteToken? = null
        var settled2: WriteOutcome? = null
        var outerTimeoutCaught = false
        try {
            withTimeout(150L) {
                executeTrackedServerOperation(
                    tracker = tracker,
                    isSessionActive = { tracker.currentSessionId == "alice" },
                    scope = CloudReconciliationScope.DeleteAllCloudData,
                    onOperationStarted = { token2 = it },
                    onOperationSettled = { _, o -> settled2 = o }
                ) {
                    delay(1_000L)
                }
            }
        } catch (_: TimeoutCancellationException) {
            outerTimeoutCaught = true
        }

        assertTrue(outerTimeoutCaught)
        assertEquals(WriteOutcome.CANCELLED, token2?.outcome)
        assertEquals(WriteOutcome.CANCELLED, settled2)
        val req2 = tracker.pendingReconciliationRequirements.last()
        assertEquals(ReconciliationOrigin.CANCELLED, req2.origin)

        // Case 3: Session switches to Bob before internal timeout fires -> Bob's tracker untouched
        var activeUid = "alice"
        var token3: CloudSyncStateTracker.WriteToken? = null
        val foreignRes = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { activeUid == "alice" && tracker.currentSessionId == "alice" },
            scope = CloudReconciliationScope.DeleteMemoryFact("f-alice"),
            onOperationStarted = { token3 = it }
        ) {
            withTimeout(200L) {
                delay(50L)
                activeUid = "bob"
                tracker.switchSession("bob")
                delay(500L)
            }
        }
        assertTrue(foreignRes.isFailure)
        assertEquals(WriteOutcome.CANCELLED, token3?.outcome)
        assertEquals("bob", tracker.currentSessionId)
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(0, tracker.pendingWriteCount)
    }

    @Test
    fun `FB_B3 delayed confirmation after timeout never produces double finalization or removes persisted requirement`() = runTest {
        val store = InMemoryPendingReconciliationStore()
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        val journal = PendingReconciliationJournal(tracker, store)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val scope = CloudReconciliationScope.DeleteConversation("c-delayed")
        var capturedToken: CloudSyncStateTracker.WriteToken? = null

        val result = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { tracker.currentSessionId == "alice" },
            scope = scope,
            onOperationStarted = { tok ->
                capturedToken = tok
                journal.recordInFlightToken(tok)
            },
            onOperationSettled = { tok, outcome ->
                journal.settleTrackedServerToken(tok, outcome, tracker.currentSessionId == "alice")
            }
        ) {
            withTimeout(100L) { delay(500L) }
        }

        assertTrue(result.isFailure)
        val token = requireNotNull(capturedToken)
        assertEquals(WriteOutcome.TIMED_OUT, token.outcome)
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(1L, tracker.pendingReconciliationVersion.value)
        assertEquals(listOf(scope), store.loadScopes("alice"))

        // Late / duplicate terminal callbacks MUST all be rejected
        assertFalse(tracker.onWriteSuccess(token))
        assertFalse(tracker.onWriteFailure(token))
        assertFalse(tracker.onWriteCancelled(token))
        assertFalse(tracker.onWriteTimedOut(token))
        assertFalse(journal.completeSuccess(token, isSessionActive = true))

        // State invariants remain completely intact
        assertEquals(WriteOutcome.TIMED_OUT, token.outcome)
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(1L, tracker.pendingReconciliationVersion.value)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
        assertEquals(listOf(scope), store.loadScopes("alice"))
    }

    @Test
    fun `FC_C1 async write is persisted to PendingReconciliationStore strictly before Firebase submission without plaintext`() {
        val events = mutableListOf<String>()
        val rawSerialized = mutableListOf<String>()
        val backingStore = InMemoryPendingReconciliationStore()
        val recordingStore = object : PendingReconciliationStore {
            override fun loadScopes(uid: String): List<CloudReconciliationScope> =
                backingStore.loadScopes(uid)

            override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
                events.add("persisted_to_store")
                rawSerialized.clear()
                rawSerialized.addAll(scopes.map(CloudReconciliationScope::serialize))
                backingStore.saveScopes(uid, scopes)
            }

            override fun clear(uid: String) {
                events.add("cleared_store")
                backingStore.clear(uid)
            }
        }

        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        val journal = PendingReconciliationJournal(tracker, recordingStore)

        val secretTitle = "Diagnostic medical strict confidențial"
        val scope = CloudReconciliationScope.RenameConversation(
            conversationId = "conv-secret",
            expectedTitleHash = ReconciliationHash.sha256Hex(secretTitle),
            expectedClientUpdatedAt = 123_456L
        )

        var observedInStoreAtSubmit: List<CloudReconciliationScope> = emptyList()
        var observedPendingCountAtSubmit = -1
        var observedInFlightAtSubmit = -1

        // Mirror enqueueWriteTask ordering: beginPreventiveWrite BEFORE submitWrite()
        val token = journal.beginPreventiveWrite("alice", scope)
        val submitWrite = {
            events.add("submit_write_to_firebase")
            observedInStoreAtSubmit = backingStore.loadScopes("alice")
            observedPendingCountAtSubmit = tracker.pendingWriteCount
            observedInFlightAtSubmit = journal.inFlightCount
        }
        submitWrite()

        assertEquals(listOf("persisted_to_store", "submit_write_to_firebase"), events)
        assertEquals(listOf(scope), observedInStoreAtSubmit)
        assertEquals(1, observedPendingCountAtSubmit)
        assertEquals(1, observedInFlightAtSubmit)
        assertEquals(WriteOutcome.PENDING, token.outcome)

        // Zero plaintext user content leaked in serialized store payload
        val joined = rawSerialized.joinToString("\n")
        assertFalse(joined.contains("Diagnostic"))
        assertFalse(joined.contains("confidențial"))
        assertTrue(joined.contains(scope.expectedTitleHash))
    }

    @Test
    fun `FC_C2 simulated app kill before cancel notification preserves preventive pending requirements across restart`() {
        val durableStore = InMemoryPendingReconciliationStore()

        // Session 1: begin two preventive writes and simulate abrupt OS process kill (zero callbacks)
        val trackerBeforeKill = CloudSyncStateTracker(initialSessionId = "alice")
        val journalBeforeKill = PendingReconciliationJournal(trackerBeforeKill, durableStore)
        val msgScope = CloudReconciliationScope.SaveMessage("conv-1", "msg-99", 555_000L)
        val delScope = CloudReconciliationScope.DeleteConversation("conv-old")
        journalBeforeKill.beginPreventiveWrite("alice", msgScope)
        journalBeforeKill.beginPreventiveWrite("alice", delScope)
        assertEquals(2, journalBeforeKill.inFlightCount)

        // Process restarts: fresh tracker & journal connected to same per-UID durable store
        val trackerAfterRestart = CloudSyncStateTracker(initialSessionId = "alice")
        val journalAfterRestart = PendingReconciliationJournal(trackerAfterRestart, durableStore)
        journalAfterRestart.restoreForSession("alice")

        assertTrue(trackerAfterRestart.hasPendingReconciliations.value)
        assertEquals(2L, trackerAfterRestart.pendingReconciliationVersion.value)
        val restored = trackerAfterRestart.pendingReconciliationRequirements
        assertEquals(2, restored.size)
        assertEquals(listOf(msgScope, delScope), restored.map { it.scope })
        assertTrue(restored.all { it.origin == ReconciliationOrigin.RESTORED })

        // Generic server snapshot MUST NOT wipe restored requirements
        trackerAfterRestart.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCING, trackerAfterRestart.status.value)
        assertEquals(2, trackerAfterRestart.pendingReconciliationRequirements.size)
    }

    @Test
    fun `FC_C3 confirmed success updates tracker before store removes only matching scope deduplicates and isolates UIDs`() {
        val backingStore = InMemoryPendingReconciliationStore()
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        var pendingWritesWhenStoreUpdatedAfterSuccess = -1
        var token1OutcomeWhenStoreUpdatedAfterSuccess: WriteOutcome? = null
        var watchingToken1: CloudSyncStateTracker.WriteToken? = null
        var lastSavedRawCount = -1

        val observingStore = object : PendingReconciliationStore {
            override fun loadScopes(uid: String): List<CloudReconciliationScope> =
                backingStore.loadScopes(uid)

            override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
                if (uid == "alice") {
                    lastSavedRawCount = scopes.size
                    watchingToken1?.let { tok ->
                        if (tok.isCompleted() && pendingWritesWhenStoreUpdatedAfterSuccess == -1) {
                            pendingWritesWhenStoreUpdatedAfterSuccess = tracker.pendingWriteCount
                            token1OutcomeWhenStoreUpdatedAfterSuccess = tok.outcome
                        }
                    }
                }
                backingStore.saveScopes(uid, scopes)
            }

            override fun clear(uid: String) = backingStore.clear(uid)
        }

        // Pre-seed Bob's isolated scope in the same persistent store
        val bobScope = CloudReconciliationScope.DeleteConversation("bob-conv")
        backingStore.saveScopes("bob", listOf(bobScope))

        val journal = PendingReconciliationJournal(tracker, observingStore)
        val scope1 = CloudReconciliationScope.SaveMessage("c1", "m1", 10L)
        val scope2 = CloudReconciliationScope.SaveMessage("c1", "m2", 20L)
        val scope3 = CloudReconciliationScope.DeleteMemoryFact("f3")
        val scope4 = CloudReconciliationScope.DeleteMessage("c2", "m4")

        val tok1 = journal.beginPreventiveWrite("alice", scope1)
        watchingToken1 = tok1
        val tok2 = journal.beginPreventiveWrite("alice", scope2)
        val tok3 = journal.beginPreventiveWrite("alice", scope3)
        val tok4 = journal.beginPreventiveWrite("alice", scope4)

        // Cancel tok3 -> moves from inFlightScopes to tracker.pendingReconciliationRequirements (no duplicate!)
        assertTrue(journal.completeCancelled(tok3, isSessionActive = true))
        assertEquals(4, lastSavedRawCount)
        assertEquals(setOf(scope1, scope2, scope3, scope4), backingStore.loadScopes("alice").toSet())

        // Confirmed success for tok1 -> tracker updated FIRST, ONLY scope1 removed
        assertTrue(journal.completeSuccess(tok1, isSessionActive = true))
        assertEquals(WriteOutcome.SUCCEEDED, token1OutcomeWhenStoreUpdatedAfterSuccess)
        assertEquals(2, pendingWritesWhenStoreUpdatedAfterSuccess) // tok2 & tok4 still in flight
        assertEquals(setOf(scope2, scope3, scope4), backingStore.loadScopes("alice").toSet())

        // Uncertain network error on tok4 -> retained in store as TIMED_OUT requirement
        assertTrue(PendingReconciliationJournal.isUncertainWriteFailure(IOException("connection reset")))
        assertFalse(PendingReconciliationJournal.isUncertainWriteFailure(SecurityException("PERMISSION_DENIED")))
        assertTrue(journal.completeTimedOut(tok4, isSessionActive = true))
        assertEquals(3, lastSavedRawCount)
        assertEquals(setOf(scope2, scope3, scope4), backingStore.loadScopes("alice").toSet())
        assertEquals(
            ReconciliationOrigin.TIMED_OUT,
            tracker.pendingReconciliationRequirements.first { it.scope == scope4 }.origin
        )

        // Definitive rejection on tok2 -> removed from store (not uncertain)
        assertTrue(journal.completeDefinitiveFailure(tok2, isSessionActive = true))
        assertEquals(setOf(scope3, scope4), backingStore.loadScopes("alice").toSet())

        // Bob's persisted scope remains strictly untouched
        assertEquals(listOf(bobScope), backingStore.loadScopes("bob"))
    }

    @Test
    fun `FD_D1 partial conversation deletion resumes messages before parent doc and verifies fresh on server`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val scope = CloudReconciliationScope.DeleteConversation("c-partial")
        val token = tracker.beginWrite(scope)
        tracker.onWriteCancelled(token)
        val req = tracker.pendingReconciliationRequirements.single()

        val remainingMessages = mutableListOf("m1", "m2")
        var parentDocExists = true
        val log = mutableListOf<String>()
        var hasMessagesChecks = 0
        var docExistsChecks = 0

        val outcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { tracker.currentSessionId == "alice" }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = {
                    hasMessagesChecks += 1
                    log.add("verify_messages_$hasMessagesChecks")
                    remainingMessages.isNotEmpty()
                },
                conversationExistsOnServer = {
                    docExistsChecks += 1
                    log.add("verify_parent_$docExistsChecks")
                    parentDocExists
                },
                resumeDeletion = {
                    log.add("resume_delete_messages")
                    remainingMessages.clear()
                    assertTrue(parentDocExists)
                    log.add("resume_delete_parent")
                    parentDocExists = false
                },
                isSessionActive = { tracker.currentSessionId == "alice" }
            )
        }

        assertEquals(ReconciliationOutcome.Reconciled, outcome)
        assertEquals(
            listOf(
                "verify_messages_1",
                "resume_delete_messages",
                "resume_delete_parent",
                "verify_messages_2",
                "verify_parent_1"
            ),
            log
        )
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `FD_D2 deleteAllCloudData resumes from incomplete stage deletes profile strictly last and post-verifies`() = runTest {
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val token = tracker.beginWrite(CloudReconciliationScope.DeleteAllCloudData)
        tracker.onWriteCancelled(token)
        val req = tracker.pendingReconciliationRequirements.single()

        // Conversations already deleted before interruption; memoryFacts + profile remain
        val conversations = mutableListOf<String>()
        val memoryFacts = mutableListOf("f1", "f2")
        var profileExists = true
        val log = mutableListOf<String>()

        val outcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { tracker.currentSessionId == "alice" }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = {
                    log.add("check_conversations")
                    conversations.isNotEmpty()
                },
                hasAnyMemoryFactOnServer = {
                    log.add("check_facts")
                    memoryFacts.isNotEmpty()
                },
                profileExistsOnServer = {
                    log.add("check_profile")
                    profileExists
                },
                resumeDeletion = {
                    log.add("resume_delete_facts")
                    memoryFacts.clear()
                    assertTrue(profileExists)
                    log.add("resume_delete_profile_last")
                    profileExists = false
                },
                isSessionActive = { tracker.currentSessionId == "alice" }
            )
        }

        assertEquals(ReconciliationOutcome.Reconciled, outcome)
        assertEquals(
            listOf(
                "check_conversations",
                "check_facts",
                "resume_delete_facts",
                "resume_delete_profile_last",
                "check_conversations",
                "check_facts",
                "check_profile"
            ),
            log
        )
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // If profile doc still remains after resume, MUST return StillPending(resumeAttempted = true)
        val residualFacts = mutableListOf("f-only")
        val stuckProfile = true
        val incompleteOutcome = CloudOperationReconciler.reconcileDeleteAllCloudData(
            hasAnyConversationOnServer = { false },
            hasAnyMemoryFactOnServer = { residualFacts.isNotEmpty() },
            profileExistsOnServer = { stuckProfile },
            resumeDeletion = { residualFacts.clear() }, // forgot/failed to delete profile
            isSessionActive = { true }
        )
        assertEquals(
            ReconciliationOutcome.StillPending("profile_doc_exists", resumeAttempted = true),
            incompleteOutcome
        )
    }

    @Test
    fun `FD_D3 migration resume transfers only missing records and never clears local Room prematurely`() = runTest {
        val localConversations = listOf("c1")
        val localMessages = mapOf("c1" to listOf("m1", "m2", "m3", "m4"))
        val localFacts = listOf("f1", "f2")

        // Server already has profile, c1, m1, m2; missing m3, m4, f1, f2
        val serverConversations = mutableSetOf("c1")
        val serverMessages = mutableSetOf("m1", "m2")
        val serverFacts = mutableSetOf<String>()
        val uploadedRecords = mutableListOf<String>()
        val events = mutableListOf<String>()
        var localCleared = false

        val outcome = CloudOperationReconciler.reconcileLocalToCloudMigration<String, String, String>(
            profileExistsOnServer = { true },
            loadLocalConversations = { localConversations },
            loadLocalMessages = { conv -> localMessages[conv].orEmpty() },
            loadLocalFacts = { localFacts },
            conversationIdOf = { it },
            messageIdOf = { it },
            factIdOf = { it },
            fetchServerConversationIds = { serverConversations.toSet() },
            fetchServerMessageIds = { serverMessages.toSet() },
            fetchServerFactIds = {
                events.add("verify_facts")
                serverFacts.toSet()
            },
            resumeMigration = {
                assertFalse("Room MUST NOT be cleared during resumeMigration", localCleared)
                events.add("resume_upload_missing")
                localConversations.filter { it !in serverConversations }.forEach {
                    serverConversations.add(it)
                    uploadedRecords.add("conv:$it")
                }
                localMessages["c1"].orEmpty().filter { it !in serverMessages }.forEach {
                    serverMessages.add(it)
                    uploadedRecords.add("msg:$it")
                }
                localFacts.filter { it !in serverFacts }.forEach {
                    serverFacts.add(it)
                    uploadedRecords.add("fact:$it")
                }
                assertFalse("Room MUST remain intact until post-resume verification", localCleared)
            },
            clearLocalStorage = {
                events.add("clear_local_storage")
                localCleared = true
            },
            isSessionActive = { true }
        )

        assertEquals(ReconciliationOutcome.Reconciled, outcome)
        assertTrue(localCleared)
        assertEquals(listOf("msg:m3", "msg:m4", "fact:f1", "fact:f2"), uploadedRecords)
        assertEquals(listOf("resume_upload_missing", "verify_facts", "clear_local_storage"), events)

        // If resumeMigration fails mid-upload with IOException, Room MUST remain untouched
        var roomClearedOnFailure = false
        val failedOutcome = CloudOperationReconciler.reconcileLocalToCloudMigration<String, String, String>(
            profileExistsOnServer = { true },
            loadLocalConversations = { listOf("c1") },
            loadLocalMessages = { listOf("m1", "m2") },
            loadLocalFacts = { emptyList() },
            conversationIdOf = { it },
            messageIdOf = { it },
            factIdOf = { it },
            fetchServerConversationIds = { setOf("c1") },
            fetchServerMessageIds = { setOf("m1") },
            fetchServerFactIds = { emptySet() },
            resumeMigration = { throw IOException("offline mid-migration") },
            clearLocalStorage = { roomClearedOnFailure = true },
            isSessionActive = { true }
        )
        assertTrue(failedOutcome is ReconciliationOutcome.Failed)
        assertFalse(roomClearedOnFailure)
    }

    @Test
    fun `FD_D4 non-reconstructible scopes stay pending without mutating server data while idempotent deletes auto-resume`() = runTest {
        val sampleHash = ReconciliationHash.sha256Hex("sample")

        // Exhaustive policy verification across all 12 concrete scopes + Unscoped
        assertEquals(
            ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME,
            CloudReconciliationScope.DeleteConversation("c1").resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME,
            CloudReconciliationScope.DeleteAllCloudData.resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.SAFE_IDEMPOTENT_RESUME,
            CloudReconciliationScope.LocalToCloudMigration.resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.SAFE_IDEMPOTENT_DELETE,
            CloudReconciliationScope.DeleteMessage("c1", "m1").resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.SAFE_IDEMPOTENT_DELETE,
            CloudReconciliationScope.DeleteMemoryFact("f1").resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.CreateConversation("c1", 1L).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.RenameConversation("c1", sampleHash, 2L).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.UpdateConversationSummary("c1", sampleHash).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.SaveMessage("c1", "m1", 3L).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.SaveMemoryFact("f1", sampleHash, sampleHash, 4L).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.SyncUserPreferences("NEW_CHAT", true).resumePolicy
        )
        assertEquals(
            ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
            CloudReconciliationScope.Unscoped().resumePolicy
        )

        // Content write (RenameConversation): MUST NOT execute resumeIdempotentAction or alter server title
        val store = InMemoryPendingReconciliationStore()
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        val journal = PendingReconciliationJournal(tracker, store)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val renameScope = CloudReconciliationScope.RenameConversation(
            conversationId = "c1",
            expectedTitleHash = ReconciliationHash.sha256Hex("Titlu nou privat"),
            expectedClientUpdatedAt = 500L
        )
        val tok = journal.beginPreventiveWrite("alice", renameScope)
        journal.completeCancelled(tok, isSessionActive = true)
        val req = tracker.pendingReconciliationRequirements.single()

        var serverTitle = "Titlu vechi"
        var resumeCalled = false
        val verifyOnlyOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = req,
            isSessionActive = { true }
        ) {
            CloudOperationReconciler.reconcileAsyncDocumentWrite(
                verifyResourceMatchesExpected = {
                    ReconciliationHash.sha256Hex(serverTitle) == renameScope.expectedTitleHash
                },
                requiresSourcePayload = renameScope.resumePolicy == ReconciliationResumePolicy.VERIFY_ONLY_REQUIRES_SOURCE_PAYLOAD,
                resumeIdempotentAction = {
                    resumeCalled = true
                    serverTitle = "CORRUPTED"
                },
                isSessionActive = { true }
            )
        }

        assertFalse(resumeCalled)
        assertEquals("Titlu vechi", serverTitle)
        assertEquals(
            ReconciliationOutcome.StillPending(
                reason = "source_payload_unavailable",
                requiresSourcePayload = true,
                resumeAttempted = false
            ),
            verifyOnlyOutcome
        )
        assertTrue(tracker.hasPendingReconciliations.value)
        assertEquals(listOf(renameScope), store.loadScopes("alice"))

        // Re-issuing from original source with server confirmation supersedes the pending requirement
        val retryScope = CloudReconciliationScope.RenameConversation(
            conversationId = "c1",
            expectedTitleHash = ReconciliationHash.sha256Hex("Titlu nou confirmat"),
            expectedClientUpdatedAt = 900L
        )
        val retryTok = journal.beginPreventiveWrite("alice", retryScope)
        assertTrue(journal.completeSuccess(retryTok, isSessionActive = true))
        assertFalse(tracker.hasPendingReconciliations.value)
        assertTrue(store.loadScopes("alice").isEmpty())
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Idempotent single-document delete (DeleteMessage) auto-resumes once and post-verifies
        var messageExistsOnServer = true
        var deleteResumeCalls = 0
        val deleteOutcome = CloudOperationReconciler.reconcileAsyncDocumentWrite(
            verifyResourceMatchesExpected = { !messageExistsOnServer },
            requiresSourcePayload = false,
            resumeIdempotentAction = {
                deleteResumeCalls += 1
                messageExistsOnServer = false
            },
            isSessionActive = { true }
        )
        assertEquals(1, deleteResumeCalls)
        assertFalse(messageExistsOnServer)
        assertEquals(ReconciliationOutcome.Reconciled, deleteOutcome)
    }

    @Test
    fun `FD_D5 network timeout and PERMISSION_DENIED errors never remove persisted reconciliation requirements`() = runTest {
        val store = InMemoryPendingReconciliationStore()
        val tracker = CloudSyncStateTracker(initialSessionId = "alice")
        val journal = PendingReconciliationJournal(tracker, store)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val scope = CloudReconciliationScope.DeleteConversation("c-err")
        val token = journal.beginPreventiveWrite("alice", scope)
        journal.completeCancelled(token, isSessionActive = true)
        val req = tracker.pendingReconciliationRequirements.single()

        // 1) IOException during initial verification
        val ioVerify = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { throw IOException("no network") },
                conversationExistsOnServer = { false },
                isSessionActive = { true }
            )
        }
        assertTrue(ioVerify is ReconciliationOutcome.Failed && !ioVerify.isPermissionError)
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(listOf(scope), store.loadScopes("alice"))
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 2) TimeoutCancellationException during initial verification
        val timeoutVerify = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = {
                    delay(1_000L)
                    false
                },
                conversationExistsOnServer = { false },
                timeoutMs = 100L,
                isSessionActive = { true }
            )
        }
        assertTrue(
            timeoutVerify is ReconciliationOutcome.Failed &&
                timeoutVerify.error is TimeoutCancellationException &&
                !timeoutVerify.isPermissionError
        )
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(listOf(scope), store.loadScopes("alice"))

        // 3) PERMISSION_DENIED during initial verification
        val permVerify = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { throw SecurityException("PERMISSION_DENIED: missing auth") },
                conversationExistsOnServer = { false },
                isSessionActive = { true }
            )
        }
        assertTrue(permVerify is ReconciliationOutcome.Failed && permVerify.isPermissionError)
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(listOf(scope), store.loadScopes("alice"))

        // 4) IOException, Timeout, and PERMISSION_DENIED during controlled resumeDeletion
        val resumeErrors = listOf(
            IOException("socket dropped"),
            SecurityException("PERMISSION_DENIED: rules rejected")
        )
        for (err in resumeErrors) {
            val res = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
                CloudOperationReconciler.reconcileDeleteConversation(
                    hasMessagesOnServer = { true },
                    conversationExistsOnServer = { true },
                    resumeDeletion = { throw err },
                    isSessionActive = { true }
                )
            }
            assertTrue(res is ReconciliationOutcome.Failed)
            assertEquals(err is SecurityException, (res as ReconciliationOutcome.Failed).isPermissionError)
            assertEquals(1, tracker.pendingReconciliationRequirements.size)
            assertEquals(listOf(scope), store.loadScopes("alice"))
            assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
        }

        val resumeTimeout = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { true },
                conversationExistsOnServer = { true },
                resumeDeletion = { withTimeout(50L) { delay(500L) } },
                isSessionActive = { true }
            )
        }
        assertTrue(
            resumeTimeout is ReconciliationOutcome.Failed &&
                resumeTimeout.error is TimeoutCancellationException
        )
        assertEquals(1, tracker.pendingReconciliationRequirements.size)
        assertEquals(listOf(scope), store.loadScopes("alice"))
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
    }

    @Test
    fun `FD_D6 account switch blocks resuming previous user operations both before and mid-verification`() = runTest {
        val store = InMemoryPendingReconciliationStore()
        var activeUid = "alice"
        val tracker = CloudSyncStateTracker(initialSessionId = activeUid)
        val journal = PendingReconciliationJournal(tracker, store)

        val aliceScope = CloudReconciliationScope.DeleteAllCloudData
        val aliceToken = journal.beginPreventiveWrite("alice", aliceScope)
        journal.completeCancelled(aliceToken, isSessionActive = true)
        val aliceReq = tracker.pendingReconciliationRequirements.single()
        assertEquals(listOf(aliceScope), store.loadScopes("alice"))

        var resumeExecuted = false
        var bobDataTouched = false

        // Case 1: Account switches from Alice to Bob BEFORE reconciliation starts
        activeUid = "bob"
        tracker.switchSession("bob")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        val preSwitchOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = aliceReq,
            isSessionActive = { activeUid == "alice" },
            onReconciled = { journal.syncAfterReconciled("alice") }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = { true },
                hasAnyMemoryFactOnServer = { true },
                profileExistsOnServer = { true },
                resumeDeletion = {
                    resumeExecuted = true
                    bobDataTouched = true
                },
                isSessionActive = { activeUid == "alice" }
            )
        }

        assertEquals(ReconciliationOutcome.StaleSession, preSwitchOutcome)
        assertFalse(resumeExecuted)
        assertFalse(bobDataTouched)
        assertEquals(listOf(aliceScope), store.loadScopes("alice"))
        assertTrue(store.loadScopes("bob").isEmpty())
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)

        // Case 2: Alice logs back in, starts reconciliation, and switches to Bob MID-verification
        activeUid = "alice"
        tracker.switchSession("alice")
        journal.restoreForSession("alice")
        val aliceRestoredReq = tracker.pendingReconciliationRequirements.single()

        val midSwitchOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = aliceRestoredReq,
            isSessionActive = { activeUid == "alice" },
            onReconciled = { journal.syncAfterReconciled("alice") }
        ) {
            CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = {
                    // Simulate user signing out of Alice and into Bob during server read
                    activeUid = "bob"
                    tracker.switchSession("bob")
                    tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
                    true
                },
                hasAnyMemoryFactOnServer = { true },
                profileExistsOnServer = { true },
                resumeDeletion = {
                    resumeExecuted = true
                    bobDataTouched = true
                },
                isSessionActive = { activeUid == "alice" }
            )
        }

        assertEquals(ReconciliationOutcome.StaleSession, midSwitchOutcome)
        assertFalse(resumeExecuted)
        assertFalse(bobDataTouched)
        assertEquals(listOf(aliceScope), store.loadScopes("alice"))
        assertTrue(store.loadScopes("bob").isEmpty())
        assertFalse(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    // -------------------------------------------------------------------------
    // Minimal pure-JVM helpers for FA_A1 ChatViewModel verification
    // -------------------------------------------------------------------------

    private class FakeCloudSyncRepo(
        private val tracker: CloudSyncStateTracker,
        private val onReconcile: suspend () -> Result<ReconciliationBatchReport>
    ) : ConversationRepository, CloudSyncCapable {
        override val syncStatus: StateFlow<CloudSyncStatus> = tracker.status
        override val asyncWriteErrors: SharedFlow<FirestoreAsyncWriteError> = MutableSharedFlow()
        override val hasPendingReconciliations: StateFlow<Boolean> = tracker.hasPendingReconciliations
        override val pendingReconciliationVersion: StateFlow<Long> = tracker.pendingReconciliationVersion

        override fun observeConversations(): Flow<List<Conversation>> = flowOf(emptyList())
        override suspend fun getConversation(conversationId: String): Result<Conversation?> = Result.success(null)
        override suspend fun createConversation(title: String): Result<Conversation> =
            Result.success(Conversation(id = "c", title = title, createdAt = 1L, updatedAt = 1L, summaryMemory = null))
        override suspend fun renameConversation(conversationId: String, newTitle: String): Result<Unit> =
            Result.success(Unit)
        override suspend fun deleteConversation(conversationId: String): Result<Unit> = Result.success(Unit)
        override fun observeMessages(conversationId: String): Flow<List<ChatMessage>> = flowOf(emptyList())
        override suspend fun getMessagesSnapshot(conversationId: String): Result<List<ChatMessage>> =
            Result.success(emptyList())
        override suspend fun saveMessage(message: ChatMessage): Result<Unit> = Result.success(Unit)
        override suspend fun deleteMessage(conversationId: String, messageId: String): Result<Unit> =
            Result.success(Unit)
        override fun observeMemoryFacts(): Flow<List<MemoryFact>> = flowOf(emptyList())
        override suspend fun getMemoryFactsSnapshot(): Result<List<MemoryFact>> = Result.success(emptyList())
        override suspend fun saveMemoryFact(key: String, value: String, sourceConversationId: String?): Result<Unit> =
            Result.success(Unit)
        override suspend fun deleteMemoryFact(factId: String): Result<Unit> = Result.success(Unit)
        override suspend fun updateConversationSummary(conversationId: String, summary: String?): Result<Unit> =
            Result.success(Unit)
        override suspend fun initializeAndMigrateFromLocal(
            user: FirebaseUser,
            appPreferences: AppPreferences,
            localDatabase: QelionDatabase
        ): Result<Unit> = Result.success(Unit)
        override suspend fun syncPreferencesToCloud(
            startupDestination: StartupDestination,
            developerIntroShown: Boolean
        ): Result<Unit> = Result.success(Unit)
        override suspend fun deleteAllCloudData(): Result<Unit> = Result.success(Unit)
        override suspend fun reconcilePendingOperations(
            localDatabase: QelionDatabase?,
            appPreferences: AppPreferences?
        ): Result<ReconciliationBatchReport> = onReconcile()
    }

    private fun createMinimalViewModel(repo: ConversationRepository): ChatViewModel {
        val prefs = object : AppPreferences {
            private var dest = StartupDestination.NEW_CHAT
            override fun getStartupDestination() = dest
            override fun setStartupDestination(destination: StartupDestination) { dest = destination }
            override fun hasCompletedStartupChoice() = true
            override fun markStartupChoiceCompleted() = Unit
            override fun hasShownDeveloperIntroPrompt() = true
            override fun markDeveloperIntroPromptShown() = Unit
            override fun hasSeenAuthScreen() = true
            override fun markAuthScreenSeen() = Unit
            override fun getSentRequestsCount() = 0
            override fun incrementAndGetRequestCount() = 1
            override fun hasAskedNotificationPermission() = false
            override fun markNotificationPermissionAsked() = Unit
        }
        val ai = object : AiProvider {
            override val supportsWebSearch: Boolean = false
            override fun streamReply(
                referenceContext: String?,
                history: List<ContextTurn>,
                userPrompt: String,
                includeDeveloperIntroQuestion: Boolean
            ): Flow<AiStreamEvent> = emptyFlow()
            override suspend fun summarizeConversation(
                existingSummary: String?,
                messagesToSummarize: List<ContextTurn>
            ): String? = null
        }
        return ChatViewModel(
            application = Application(),
            repository = repo,
            aiProvider = ai,
            documentExtractor = object : DocumentExtractor {
                override suspend fun extract(uri: Uri): DocumentExtractionResult =
                    DocumentExtractionResult.Error("unused")
            },
            contextManager = DefaultContextManager(),
            appPreferences = prefs,
            stringResolver = { resId -> "res_$resId" },
            hasNotificationPermissionProvider = { true },
            replyNotifier = {},
            errorLogger = {}
        )
    }
}
