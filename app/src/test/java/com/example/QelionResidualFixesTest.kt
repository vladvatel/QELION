package com.example

import com.example.data.ai.AiStreamChunk
import com.example.data.ai.CascadeChunkCandidate
import com.example.data.ai.CascadeFirstChunkTimeoutException
import com.example.data.ai.FirebaseGeminiAiProvider
import com.example.data.ai.StreamCascadeExecutor
import com.example.data.repository.CloudDeletionTimeouts
import com.example.data.repository.CloudOperationInterruptedException
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.PaginatedCloudDeleter
import com.example.data.repository.PaginatedCloudMigrationRunner
import com.example.data.repository.WriteOutcome
import com.example.data.repository.executeTrackedServerOperation
import com.example.domain.model.WebGroundingInfo
import com.example.ui.components.CloudSyncStatus
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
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

        // Fresh authoritative server snapshot with zero pending writes reconciles state -> SYNCED
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertFalse(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `A2 cancelling one of two concurrent writes keeps pending count accurate and blocks SYNCED`() {
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val t1 = tracker.beginWrite()
        val t2 = tracker.beginWrite()
        assertEquals(2, tracker.pendingWriteCount)

        assertTrue(tracker.onWriteCancelled(t1))
        assertEquals(1, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Server snapshot while t2 is STILL in flight cannot clear uncertainty
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertTrue(tracker.hasUncertainCancellation)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Finishing t2 brings pending count to 0, still SYNCING until next authoritative server snapshot
        assertTrue(tracker.onWriteSuccess(t2))
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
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
            executeTrackedServerOperation(tracker = tracker, isSessionActive = { true }) {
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

        // Resume and finish cleanly
        val resumeResult = executeTrackedServerOperation(tracker = tracker, isSessionActive = { true }) {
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
        // Reconciles to SYNCED only once authoritative server snapshot confirms post-cancellation state
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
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
}
