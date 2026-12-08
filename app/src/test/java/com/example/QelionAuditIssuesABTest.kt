package com.example

import com.example.data.document.AndroidDocumentExtractor
import com.example.data.document.BoundedInputStream
import com.example.data.document.BoundedTextWriter
import com.example.data.document.FileSizeLimitExceededException
import com.example.data.document.HeapHeadroomProvider
import com.example.data.document.InvalidPdfFormatException
import com.example.data.document.PageGlyphBudget
import com.example.data.document.PdfDocumentHandle
import com.example.data.document.PdfExtractionLimits
import com.example.data.document.PdfMemoryLimitExceededException
import com.example.data.document.PdfPageLimitExceededException
import com.example.data.document.PdfSafeExtractor
import com.example.data.document.PdfSafeOutcome
import com.example.data.document.PdfSafetyFailureReason
import com.example.data.repository.CloudOperationReconciler
import com.example.data.repository.FirestoreReadFallback
import com.example.data.repository.PaginatedCloudDeleter
import com.example.data.repository.ReconciliationOutcome
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Pure-JVM verification suite for Audit Issues A & B:
 * - Issue A: Complete Firestore bulk deletion including orphan messages under deleted parent
 *   conversation documents, server reconciliation, multi-page batching, interruption/resume,
 *   error classification/propagation, and strict multi-user isolation.
 * - Issue B: Memory-bounded PDF extraction, `%PDF-` header validation, heap headroom checks,
 *   mid-page char/glyph termination, cancellation, I/O errors, explicit `OutOfMemoryError` abort
 *   (without broad `catch (Throwable)`), and deterministic resource/temp-file cleanup.
 */
class QelionAuditIssuesABTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    // =========================================================================
    // Fake multi-user Firestore tree modeling Firestore's real subcollection semantics
    // (deleting a conversation parent doc does NOT delete its messages subcollection).
    // =========================================================================

    private data class FakeMessageDoc(
        val id: String,
        val path: String,
        val userId: String,
        val conversationId: String,
        val content: String = "msg"
    )

    private class FakeMultiUserFirestore {
        val profiles = linkedSetOf<String>() // uid
        val conversations = linkedMapOf<String, LinkedHashSet<String>>() // uid -> convIds
        val messages = linkedMapOf<String, FakeMessageDoc>() // full path -> doc
        val memoryFacts = linkedMapOf<String, LinkedHashSet<String>>() // uid -> factIds
        val operationLog = mutableListOf<String>()

        fun seedProfile(uid: String) {
            profiles.add(uid)
        }

        fun seedConversation(uid: String, convId: String) {
            conversations.getOrPut(uid) { linkedSetOf() }.add(convId)
        }

        fun seedMessage(uid: String, convId: String, msgId: String, ownerFieldOverride: String = uid) {
            val path = "users/$uid/conversations/$convId/messages/$msgId"
            messages[path] = FakeMessageDoc(
                id = msgId,
                path = path,
                userId = ownerFieldOverride,
                conversationId = convId
            )
        }

        fun seedMemoryFact(uid: String, factId: String) {
            memoryFacts.getOrPut(uid) { linkedSetOf() }.add(factId)
        }

        /** Simulates deleting ONLY the parent conversation doc (leaving subcollection messages orphaned). */
        fun deleteParentConversationOnly(uid: String, convId: String) {
            conversations[uid]?.remove(convId)
        }

        fun fetchConversations(uid: String, limit: Int): List<String> =
            conversations[uid].orEmpty().sorted().take(limit)

        fun fetchConversationMessages(uid: String, convId: String, limit: Int): List<FakeMessageDoc> {
            val prefix = "users/$uid/conversations/$convId/messages/"
            return messages.values
                .filter { it.path.startsWith(prefix) }
                .sortedBy { it.id }
                .take(limit)
        }

        /** Simulates `db.collectionGroup("messages").whereEqualTo("userId", uid).limit(limit)`. */
        fun collectionGroupMessagesByOwner(uid: String, limit: Int): List<FakeMessageDoc> =
            messages.values
                .filter { it.userId == uid }
                .sortedBy { it.path }
                .take(limit)

        fun deleteMessageBatch(uid: String, docs: List<FakeMessageDoc>, label: String) {
            val verified = PaginatedCloudDeleter.requireAllOwnedMessages(
                uid = uid,
                page = docs,
                pathOf = { it.path },
                ownerUidOf = { it.userId }
            )
            verified.forEach { messages.remove(it.path) }
            operationLog.add("$label:${verified.size}")
        }

        fun deleteConversationDoc(uid: String, convId: String) {
            conversations[uid]?.remove(convId)
            operationLog.add("del_conv:$convId")
        }

        fun fetchMemoryFacts(uid: String, limit: Int): List<String> =
            memoryFacts[uid].orEmpty().sorted().take(limit)

        fun deleteMemoryFactBatch(uid: String, ids: List<String>) {
            memoryFacts[uid]?.removeAll(ids.toSet())
            operationLog.add("del_facts:${ids.size}")
        }

        fun deleteProfileDoc(uid: String) {
            profiles.remove(uid)
            operationLog.add("del_profile:$uid")
        }

        fun countAllMessagesUnderUserPath(uid: String): Int =
            messages.keys.count { it.startsWith("users/$uid/") }
    }

    private suspend fun runBulkDelete(
        store: FakeMultiUserFirestore,
        uid: String,
        convPageSize: Int = 10,
        msgPageSize: Int = 400,
        factPageSize: Int = 400,
        onBeforeOrphanBatchDelete: (suspend (List<FakeMessageDoc>) -> Unit)? = null,
        onFetchOrphanPageOverride: (suspend (Int) -> List<FakeMessageDoc>)? = null
    ) = PaginatedCloudDeleter.deleteAllCloudUserData<String, FakeMessageDoc, String>(
        conversationPageSize = convPageSize,
        messagePageSize = msgPageSize,
        memoryFactPageSize = factPageSize,
        conversationIdOf = { it },
        messageIdOf = { it.id },
        memoryFactIdOf = { it },
        fetchConversationPage = { limit -> store.fetchConversations(uid, limit) },
        fetchMessagePage = { convId, limit -> store.fetchConversationMessages(uid, convId, limit) },
        deleteMessageBatch = { convId, page -> store.deleteMessageBatch(uid, page, "del_msg($convId)") },
        deleteConversationDoc = { convId -> store.deleteConversationDoc(uid, convId) },
        fetchMemoryFactPage = { limit -> store.fetchMemoryFacts(uid, limit) },
        deleteMemoryFactBatch = { page -> store.deleteMemoryFactBatch(uid, page) },
        deleteProfileDoc = { store.deleteProfileDoc(uid) },
        orphanMessageIdOf = { it.path },
        fetchOrphanMessagePage = { limit ->
            onFetchOrphanPageOverride?.invoke(limit) ?: store.collectionGroupMessagesByOwner(uid, limit)
        },
        deleteOrphanMessageBatch = { page ->
            onBeforeOrphanBatchDelete?.invoke(page)
            store.deleteMessageBatch(uid, page, "del_orphan")
        }
    )

    // =========================================================================
    // ISSUE A — Complete Firestore Bulk Deletion Tests
    // =========================================================================

    @Test
    fun A1_existingConversationWithMessagesDeletedInStrictOrder() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "alice_uid"
        store.seedProfile(uid)
        store.seedConversation(uid, "conv-1")
        store.seedMessage(uid, "conv-1", "m1")
        store.seedMessage(uid, "conv-1", "m2")
        store.seedMemoryFact(uid, "f1")

        val summary = runBulkDelete(store, uid)

        assertEquals(1, summary.conversationsDeleted)
        assertEquals(2, summary.messagesDeleted)
        assertEquals(0, summary.orphanMessagesDeleted)
        assertEquals(2, summary.totalMessagesDeleted)
        assertEquals(1, summary.memoryFactsDeleted)
        assertTrue(summary.profileDeleted)
        assertEquals(0, store.countAllMessagesUnderUserPath(uid))
        assertFalse(uid in store.profiles)
        assertEquals(
            listOf("del_msg(conv-1):2", "del_conv:conv-1", "del_facts:1", "del_profile:alice_uid"),
            store.operationLog
        )
    }

    @Test
    fun A2_deletedParentConversationWithOrphanMessagesDeletedBySweep() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "alice_uid"
        store.seedProfile(uid)
        store.seedConversation(uid, "conv-alive")
        store.seedMessage(uid, "conv-alive", "m-alive")

        // Create conversation with messages, then delete ONLY parent document (leaving orphans).
        store.seedConversation(uid, "conv-deleted")
        store.seedMessage(uid, "conv-deleted", "m-orphan-1")
        store.seedMessage(uid, "conv-deleted", "m-orphan-2")
        store.deleteParentConversationOnly(uid, "conv-deleted")

        store.seedMemoryFact(uid, "fact-1")

        val summary = runBulkDelete(store, uid)

        assertEquals(1, summary.conversationsDeleted)
        assertEquals(1, summary.messagesDeleted)
        assertEquals(2, summary.orphanMessagesDeleted)
        assertEquals(3, summary.totalMessagesDeleted)
        assertEquals(1, summary.memoryFactsDeleted)
        assertTrue(summary.profileDeleted)
        assertEquals(0, store.countAllMessagesUnderUserPath(uid))
        assertTrue(store.fetchConversations(uid, 10).isEmpty())
        assertTrue(store.fetchMemoryFacts(uid, 10).isEmpty())
        assertFalse(uid in store.profiles)
        // Strict ordering: active conv -> orphan sweep -> facts -> profile
        assertEquals(
            listOf(
                "del_msg(conv-alive):1",
                "del_conv:conv-alive",
                "del_orphan:2",
                "del_facts:1",
                "del_profile:alice_uid"
            ),
            store.operationLog
        )
    }

    @Test
    fun A3_reconciliationDetectsOrphanMessagesResumesAndReverifies() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "alice_uid"
        store.seedProfile(uid)
        // Parent conversation is already absent, only an orphan message remains.
        store.seedMessage(uid, "ghost-conv", "orphan-99")

        // Without resumeDeletion -> must report StillPending("orphan_messages_remaining"), NOT Reconciled!
        val checkOnly = CloudOperationReconciler.reconcileDeleteAllCloudData(
            hasAnyConversationOnServer = { store.fetchConversations(uid, 1).isNotEmpty() },
            hasAnyOrphanMessageOnServer = { store.collectionGroupMessagesByOwner(uid, 1).isNotEmpty() },
            hasAnyMemoryFactOnServer = { store.fetchMemoryFacts(uid, 1).isNotEmpty() },
            profileExistsOnServer = { uid in store.profiles },
            resumeDeletion = null,
            isSessionActive = { true }
        )
        assertEquals(
            ReconciliationOutcome.StillPending(reason = "orphan_messages_remaining", resumeAttempted = false),
            checkOnly
        )
        assertTrue("Profile must remain intact while orphan exists", uid in store.profiles)

        // With resumeDeletion -> drains orphan, deletes profile, re-verifies server empty -> Reconciled!
        val resumed = CloudOperationReconciler.reconcileDeleteAllCloudData(
            hasAnyConversationOnServer = { store.fetchConversations(uid, 1).isNotEmpty() },
            hasAnyOrphanMessageOnServer = { store.collectionGroupMessagesByOwner(uid, 1).isNotEmpty() },
            hasAnyMemoryFactOnServer = { store.fetchMemoryFacts(uid, 1).isNotEmpty() },
            profileExistsOnServer = { uid in store.profiles },
            resumeDeletion = { runBulkDelete(store, uid) },
            isSessionActive = { true }
        )
        assertEquals(ReconciliationOutcome.Reconciled, resumed)
        assertEquals(0, store.countAllMessagesUnderUserPath(uid))
        assertFalse(uid in store.profiles)
    }

    @Test
    fun A4_multipleConversationsAndLargeMultiPageMessageAndOrphanVolumes() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "heavy_user"
        store.seedProfile(uid)

        // 5 active conversations * 15 messages = 75 attached messages
        for (c in 1..5) {
            val convId = "conv-$c"
            store.seedConversation(uid, convId)
            for (m in 1..15) {
                store.seedMessage(uid, convId, "msg-$m")
            }
        }

        // 6 deleted conversations with IDENTICAL message IDs ("shared-1", "shared-2") across pages
        // to prove orphanMessageIdOf uses full document path (never false-positives duplicate-page guard!).
        for (c in 1..6) {
            val deletedConvId = "deleted-conv-$c"
            for (m in 1..2) {
                store.seedMessage(uid, deletedConvId, "shared-$m")
            }
        }
        // Plus 45 more orphan messages in another deleted conversation
        for (m in 1..45) {
            store.seedMessage(uid, "deleted-huge", "m-${m.toString().padStart(3, '0')}")
        }

        val maxObservedBatch = AtomicInteger(0)
        val summary = runBulkDelete(
            store = store,
            uid = uid,
            convPageSize = 2,
            msgPageSize = 2, // Force identical local IDs ("shared-1", "shared-2") in consecutive orphan pages!
            factPageSize = 4,
            onBeforeOrphanBatchDelete = { page ->
                maxObservedBatch.updateAndGet { prev -> maxOf(prev, page.size) }
            }
        )

        assertEquals(5, summary.conversationsDeleted)
        assertEquals(75, summary.messagesDeleted)
        assertEquals(57, summary.orphanMessagesDeleted)
        assertEquals(132, summary.totalMessagesDeleted)
        assertTrue(maxObservedBatch.get() <= 2)
        assertEquals(0, store.countAllMessagesUnderUserPath(uid))
        assertFalse(uid in store.profiles)
    }

    @Test
    fun A5_interruptedAndResumedBulkDeletionCompletesIdempotently() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "resume_user"
        store.seedProfile(uid)
        store.seedConversation(uid, "c1")
        store.seedMessage(uid, "c1", "m1")
        for (i in 1..7) {
            store.seedMessage(uid, "ghost", "o$i")
        }
        store.seedMemoryFact(uid, "fact-1")

        val orphanBatches = AtomicInteger(0)
        try {
            runBulkDelete(
                store = store,
                uid = uid,
                msgPageSize = 3,
                onBeforeOrphanBatchDelete = {
                    if (orphanBatches.incrementAndGet() == 2) {
                        throw CancellationException("Simulated user navigation / coroutine cancel mid-orphan-sweep")
                    }
                }
            )
            fail("Expected CancellationException during second orphan batch")
        } catch (_: CancellationException) {
            // Expected
        }

        // First orphan batch (3 docs) was deleted, 4 remain, memory facts & profile MUST still exist!
        assertEquals(4, store.countAllMessagesUnderUserPath(uid))
        assertEquals(1, store.fetchMemoryFacts(uid, 10).size)
        assertTrue(uid in store.profiles)

        // Resume run completes cleanly and deletes the remaining 4 orphans + fact + profile.
        val resumedSummary = runBulkDelete(store, uid, msgPageSize = 3)
        assertEquals(0, resumedSummary.conversationsDeleted)
        assertEquals(0, resumedSummary.messagesDeleted)
        assertEquals(4, resumedSummary.orphanMessagesDeleted)
        assertEquals(1, resumedSummary.memoryFactsDeleted)
        assertTrue(resumedSummary.profileDeleted)
        assertEquals(0, store.countAllMessagesUnderUserPath(uid))
        assertFalse(uid in store.profiles)

        // Second idempotent run on empty account is a safe no-op.
        val idempotentSummary = runBulkDelete(store, uid, msgPageSize = 3)
        assertEquals(0, idempotentSummary.totalMessagesDeleted)
        assertEquals(0, idempotentSummary.conversationsDeleted)
        assertTrue(idempotentSummary.profileDeleted)
    }

    @Test
    fun A6_permissionDeniedMissingIndexAndNetworkErrorsPropagateWithoutDeletingProfile() = runBlocking {
        val store = FakeMultiUserFirestore()
        val uid = "err_user"
        store.seedProfile(uid)
        store.seedMessage(uid, "ghost", "orphan-1")
        store.seedMemoryFact(uid, "f1")

        val missingIndexEx = IllegalStateException("FAILED_PRECONDITION: COLLECTION_GROUP index missing")
        val permDeniedEx = SecurityException("PERMISSION_DENIED: Missing or insufficient permissions")
        val networkEx = IOException("Connection reset by peer")

        // Verify Firestore error code classification mapping (pure JVM; avoids Android SparseArray stub).
        assertEquals(
            FirestoreReadFallback.CloudDeleteErrorCategory.MISSING_INDEX,
            FirestoreReadFallback.classifyFirestoreCodeName("FAILED_PRECONDITION")
        )
        assertEquals(
            FirestoreReadFallback.CloudDeleteErrorCategory.PERMISSION_DENIED,
            FirestoreReadFallback.classifyFirestoreCodeName("PERMISSION_DENIED")
        )
        assertEquals(
            FirestoreReadFallback.CloudDeleteErrorCategory.OFFLINE_OR_TIMEOUT,
            FirestoreReadFallback.classifyFirestoreCodeName("UNAVAILABLE")
        )
        assertEquals(
            FirestoreReadFallback.CloudDeleteErrorCategory.OFFLINE_OR_TIMEOUT,
            FirestoreReadFallback.classifyFirestoreCodeName("DEADLINE_EXCEEDED")
        )
        assertEquals(
            FirestoreReadFallback.CloudDeleteErrorCategory.GENERIC,
            FirestoreReadFallback.classifyFirestoreCodeName("INTERNAL")
        )
        assertTrue(FirestoreReadFallback.isPermissionDeniedError(permDeniedEx))
        assertFalse(FirestoreReadFallback.isOfflineOrTimeoutError(networkEx))
        assertFalse(FirestoreReadFallback.isMissingIndexError(networkEx))

        for (injectedError in listOf<Exception>(missingIndexEx, permDeniedEx, networkEx)) {
            try {
                runBulkDelete(
                    store = store,
                    uid = uid,
                    onFetchOrphanPageOverride = { throw injectedError }
                )
                fail("Expected ${injectedError::class.simpleName} to propagate")
            } catch (thrown: Exception) {
                assertEquals(injectedError::class.java, thrown::class.java)
                assertEquals(injectedError.message, thrown.message)
            }
            // Nothing was silently treated as deleted; orphan, fact, and profile remain intact!
            assertEquals(1, store.countAllMessagesUnderUserPath(uid))
            assertEquals(1, store.fetchMemoryFacts(uid, 10).size)
            assertTrue(uid in store.profiles)

            // Reconciliation also reports Failed (never Reconciled) when orphan check fails!
            val reconcileOutcome = CloudOperationReconciler.reconcileDeleteAllCloudData(
                hasAnyConversationOnServer = { false },
                hasAnyOrphanMessageOnServer = { throw injectedError },
                hasAnyMemoryFactOnServer = { false },
                profileExistsOnServer = { true },
                isSessionActive = { true }
            )
            assertTrue(
                "Expected ReconciliationOutcome.Failed for ${injectedError::class.simpleName}, got $reconcileOutcome",
                reconcileOutcome is ReconciliationOutcome.Failed
            )
        }
    }

    @Test
    fun A7_multiUserIsolationPreservesOtherUsersDataAndRejectsForeignOrphanBatch() = runBlocking {
        val store = FakeMultiUserFirestore()
        val alice = "alice_uid_123"
        val bob = "bob_uid_456"

        store.seedProfile(alice)
        store.seedConversation(alice, "a-conv")
        store.seedMessage(alice, "a-conv", "m1")
        store.seedMessage(alice, "a-deleted", "a-orphan")
        store.seedMemoryFact(alice, "a-fact")

        store.seedProfile(bob)
        store.seedConversation(bob, "b-conv")
        store.seedMessage(bob, "b-conv", "m1")
        store.seedMessage(bob, "b-deleted", "b-orphan")
        store.seedMemoryFact(bob, "b-fact")

        runBulkDelete(store, alice)

        // Alice completely wiped
        assertFalse(alice in store.profiles)
        assertTrue(store.fetchConversations(alice, 10).isEmpty())
        assertEquals(0, store.countAllMessagesUnderUserPath(alice))
        assertTrue(store.fetchMemoryFacts(alice, 10).isEmpty())

        // Bob 100% intact (profile, active conv, active msg, orphan msg, memory fact)
        assertTrue(bob in store.profiles)
        assertEquals(listOf("b-conv"), store.fetchConversations(bob, 10))
        assertEquals(2, store.countAllMessagesUnderUserPath(bob))
        assertEquals(listOf("b-fact"), store.fetchMemoryFacts(bob, 10))

        // Path validation helper checks
        assertTrue(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "users/$alice/conversations/c1/messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "users/$bob/conversations/c1/messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "/users/$alice/conversations/c1/messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "users/$alice/conversations/../messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "users/$alice/other/c1/messages/m1"))
        assertFalse(PaginatedCloudDeleter.isOwnedMessageDocumentPath(alice, "users/$alice/conversations/c1/messages/m1/extra"))

        // If a rogue/mismatched document under Bob's path appears in Alice's orphan page, abort immediately!
        val spoofedBobDoc = FakeMessageDoc(
            id = "b-orphan",
            path = "users/$bob/conversations/b-deleted/messages/b-orphan",
            userId = alice, // even with spoofed field, path check blocks it!
            conversationId = "b-deleted"
        )
        try {
            runBulkDelete(
                store = store,
                uid = alice,
                onFetchOrphanPageOverride = { listOf(spoofedBobDoc) }
            )
            fail("Expected SecurityException for cross-user document path")
        } catch (_: SecurityException) {
            // Expected
        }
        assertEquals(2, store.countAllMessagesUnderUserPath(bob))
    }

    @Test
    fun A8_batchPageSizeOverFirestoreLimitRejectedAndPartialOrphanConfigRejected() = runBlocking {
        try {
            PaginatedCloudDeleter.deleteAllInPages<String>(
                pageSize = PaginatedCloudDeleter.MAX_FIRESTORE_BATCH_WRITES + 1,
                idOf = { it },
                fetchNextPage = { emptyList() },
                deleteBatch = {}
            )
            fail("Expected IllegalArgumentException for pageSize > 500")
        } catch (_: IllegalArgumentException) {
            // Expected
        }

        try {
            PaginatedCloudDeleter.deleteAllCloudUserData<String, String, String>(
                conversationIdOf = { it },
                messageIdOf = { it },
                memoryFactIdOf = { it },
                fetchConversationPage = { emptyList() },
                fetchMessagePage = { _, _ -> emptyList() },
                deleteMessageBatch = { _, _ -> },
                deleteConversationDoc = {},
                fetchMemoryFactPage = { emptyList() },
                deleteMemoryFactBatch = {},
                deleteProfileDoc = {},
                fetchOrphanMessagePage = { emptyList() },
                deleteOrphanMessageBatch = null // mismatched!
            )
            fail("Expected IllegalArgumentException when only one orphan callback is provided")
        } catch (_: IllegalArgumentException) {
            // Expected
        }
    }

    // =========================================================================
    // ISSUE B — PDF Memory Protection & Resource Cleanup Tests
    // =========================================================================

    private fun validPdfBytes(body: String = "dummy body", leadingPadding: String = ""): ByteArray =
        "${leadingPadding}%PDF-1.7\n$body\n%%EOF".toByteArray(StandardCharsets.US_ASCII)

    private fun fakeHandle(
        pages: List<String>,
        closedFlag: AtomicBoolean,
        visitedPages: MutableList<Int> = mutableListOf(),
        onPage: ((page: Int, writer: BoundedTextWriter, budget: PageGlyphBudget) -> Unit)? = null
    ): PdfDocumentHandle = object : PdfDocumentHandle {
        override val pageCount: Int = pages.size

        override fun writePageText(pageNumber: Int, writer: BoundedTextWriter, glyphBudget: PageGlyphBudget) {
            visitedPages.add(pageNumber)
            if (onPage != null) {
                onPage(pageNumber, writer, glyphBudget)
            } else {
                val text = pages[pageNumber - 1]
                for (ch in text) {
                    glyphBudget.recordGlyph()
                }
                writer.write(text)
            }
        }

        override fun close() {
            closedFlag.set(true)
        }
    }

    private fun assertTempRootEmpty(root: File) {
        val remaining = root.listFiles()?.map { it.name }.orEmpty()
        assertTrue("Expected zero leftover temp files/dirs, found: $remaining", remaining.isEmpty())
    }

    @Test
    fun B1_validOrdinaryPdfExtractedCleanlyIncludingLeadingOffsetHeader() {
        val root = tempFolder.newFolder("pdf_b1")
        val closed = AtomicBoolean(false)
        val highHeap = HeapHeadroomProvider { 128L * 1024L * 1024L }

        val (text, truncated) = PdfSafeExtractor.extractWithManagedResources(
            inputStream = ByteArrayInputStream(validPdfBytes(leadingPadding = "   \r\n")),
            tempRootDir = root,
            limits = PdfExtractionLimits(maxExtractedChars = 1000, maxPages = 10),
            heapHeadroomProvider = highHeap,
            openDocument = { inputFile, scratchDir, _ ->
                assertTrue(inputFile.exists() && inputFile.length() > 0)
                assertTrue(scratchDir.exists() && scratchDir.isDirectory)
                // Simulate PDFBox writing a scratch file inside scratchDir
                File(scratchDir, "pdfbox_scratch.tmp").writeBytes(byteArrayOf(1, 2, 3, 4))
                fakeHandle(listOf("Pagina 1\n", "Pagina 2"), closed)
            }
        )

        assertEquals("Pagina 1\nPagina 2", text)
        assertFalse(truncated)
        assertTrue("Document handle must be closed", closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B2_oversizedPdfRejectedDuringBoundedCopyAndPartialTempFileDeleted() {
        val root = tempFolder.newFolder("pdf_b2")
        val openCalled = AtomicBoolean(false)
        val oversized = validPdfBytes("A".repeat(4096))

        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = BoundedInputStream(ByteArrayInputStream(oversized), maxBytes = 1024L),
                tempRootDir = root,
                limits = PdfExtractionLimits(maxFileSizeBytes = 1024L, minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ ->
                    openCalled.set(true)
                    fakeHandle(emptyList(), AtomicBoolean())
                }
            )
            fail("Expected FileSizeLimitExceededException")
        } catch (_: FileSizeLimitExceededException) {
            // Expected
        }

        assertFalse("PDFBox must not be opened for oversized PDF", openCalled.get())
        assertTempRootEmpty(root)

        // Also test direct raw stream without outer BoundedInputStream (copy cap alone enforces it).
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(oversized),
                tempRootDir = root,
                limits = PdfExtractionLimits(maxFileSizeBytes = 512L, minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ ->
                    openCalled.set(true)
                    fakeHandle(emptyList(), AtomicBoolean())
                }
            )
            fail("Expected FileSizeLimitExceededException from copyBoundedPdfToTempFile")
        } catch (_: FileSizeLimitExceededException) {
            // Expected
        }
        assertFalse(openCalled.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B3_pdfExceedingMaxPagesRejectedAndResourcesClosed() {
        val root = tempFolder.newFolder("pdf_b3")
        val closed = AtomicBoolean(false)
        val visited = mutableListOf<Int>()

        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                limits = PdfExtractionLimits(maxPages = 5, minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ ->
                    fakeHandle(List(501) { "p$it" }, closed, visited)
                }
            )
            fail("Expected PdfPageLimitExceededException")
        } catch (e: PdfPageLimitExceededException) {
            assertEquals(501, e.pageCount)
            assertEquals(5, e.maxPages)
        }

        assertTrue("No page text should be extracted when page count exceeds max", visited.isEmpty())
        assertTrue(closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B4_pdfTextExceedingMaxCharsTruncatesMidPageWithoutVisitingLaterPages() {
        val root = tempFolder.newFolder("pdf_b4")
        val closed = AtomicBoolean(false)
        val visited = mutableListOf<Int>()
        val writesAttemptedOnPage2 = AtomicInteger(0)

        val (text, truncated) = PdfSafeExtractor.extractWithManagedResources(
            inputStream = ByteArrayInputStream(validPdfBytes()),
            tempRootDir = root,
            limits = PdfExtractionLimits(maxExtractedChars = 25, maxPages = 100, minHeapHeadroomBytes = 0L),
            openDocument = { _, _, _ ->
                fakeHandle(List(50) { "" }, closed, visited) { page, writer, _ ->
                    if (page == 1) {
                        writer.write("0123456789") // 10 chars
                    } else if (page == 2) {
                        repeat(100) { chunk ->
                            writesAttemptedOnPage2.incrementAndGet()
                            writer.write("ABCDEFGHIJ") // hits 25 during chunk #2 and aborts mid-page!
                        }
                    }
                }
            }
        )

        assertTrue(truncated)
        assertEquals(25, text.length)
        assertEquals("0123456789ABCDEFGHIJABCDE", text)
        assertEquals(listOf(1, 2), visited)
        assertEquals("Should abort immediately on the 2nd chunk of page 2", 2, writesAttemptedOnPage2.get())
        assertTrue(closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B5_pdfSinglePageGlyphExplosionAbortedBeforeUnboundedSorting() {
        val root = tempFolder.newFolder("pdf_b5")
        val closed = AtomicBoolean(false)

        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                limits = PdfExtractionLimits(maxGlyphsPerPage = 1000, minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ ->
                    fakeHandle(listOf(""), closed) { _, _, glyphBudget ->
                        repeat(10_000) {
                            glyphBudget.recordGlyph()
                        }
                    }
                }
            )
            fail("Expected PdfMemoryLimitExceededException for glyph limit")
        } catch (e: PdfMemoryLimitExceededException) {
            assertEquals(PdfSafetyFailureReason.GLYPH_LIMIT_EXCEEDED, e.reason)
        }

        assertTrue(closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B6_corruptNonPdfAndEmptyFilesRejectedEarlyWithoutOpeningPdfBox() {
        val root = tempFolder.newFolder("pdf_b6")
        val beforeOpenCount = AtomicInteger(0)

        val invalidInputs = listOf(
            ByteArray(0),
            "<html>not a pdf</html>".toByteArray(),
            ByteArray(2048) { 'X'.code.toByte() }, // no %PDF- in first 1024 bytes
            ("Z".repeat(1030) + "%PDF-1.7").toByteArray() // %PDF- beyond ISO 1024-byte scan window
        )

        for (bytes in invalidInputs) {
            try {
                PdfSafeExtractor.extractWithManagedResources(
                    inputStream = ByteArrayInputStream(bytes),
                    tempRootDir = root,
                    limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                    onBeforeOpen = { beforeOpenCount.incrementAndGet() },
                    openDocument = { _, _, _ -> fakeHandle(emptyList(), AtomicBoolean()) }
                )
                fail("Expected InvalidPdfFormatException")
            } catch (_: InvalidPdfFormatException) {
                // Expected
            }
            assertTempRootEmpty(root)
        }
        assertEquals(0, beforeOpenCount.get())

        // Valid header but corrupted internal xref table -> IOException from openDocument, temp dir still cleaned!
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes("corrupt-xref-%%%")),
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                openDocument = { _, scratchDir, _ ->
                    File(scratchDir, "partial.tmp").writeText("scratch")
                    throw IOException("Missing root object specification in trailer")
                }
            )
            fail("Expected IOException for corrupt PDF")
        } catch (_: IOException) {
            // Expected
        }
        assertTempRootEmpty(root)
    }

    @Test
    fun B7_cancellationMidCopyAndMidPagePropagatesAndCleansUpResources() {
        val root = tempFolder.newFolder("pdf_b7")
        val cancelled = AtomicBoolean(false)

        // 1) Cancellation mid-copy
        val multiChunkStream = object : InputStream() {
            private var reads = 0
            override fun read(): Int = -1
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                reads++
                if (reads == 1) {
                    val hdr = "%PDF-1.7\n".toByteArray()
                    System.arraycopy(hdr, 0, b, off, hdr.size)
                    return hdr.size
                }
                cancelled.set(true)
                return 16
            }
        }
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = multiChunkStream,
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                checkCancelled = { if (cancelled.get()) throw CancellationException("cancelled mid-copy") },
                openDocument = { _, _, _ -> fakeHandle(emptyList(), AtomicBoolean()) }
            )
            fail("Expected CancellationException mid-copy")
        } catch (_: CancellationException) {
            // Expected
        }
        assertTempRootEmpty(root)

        // 2) Cancellation mid-page (also checks close() is called!)
        cancelled.set(false)
        val closed = AtomicBoolean(false)
        val visited = mutableListOf<Int>()
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                checkCancelled = { if (cancelled.get()) throw CancellationException("cancelled mid-page") },
                openDocument = { _, scratchDir, _ ->
                    File(scratchDir, "active.tmp").writeText("data")
                    fakeHandle(List(10) { "page" }, closed, visited) { page, writer, _ ->
                        if (page == 2) cancelled.set(true)
                        writer.write("hello")
                    }
                }
            )
            fail("Expected CancellationException mid-page")
        } catch (_: CancellationException) {
            // Expected
        }
        assertEquals(listOf(1, 2), visited)
        assertTrue(closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B8_readAndWriteIoErrorsFailCleanlyAndCleanUpTempFiles() {
        val root = tempFolder.newFolder("pdf_b8")

        // 1) Stream read IOException mid-transfer
        val failingStream = object : InputStream() {
            private var first = true
            override fun read(): Int = throw IOException("Disk read failure")
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (first) {
                    first = false
                    val hdr = "%PDF-1.7\n".toByteArray()
                    System.arraycopy(hdr, 0, b, off, hdr.size)
                    return hdr.size
                }
                throw IOException("Underlying ContentProvider disconnected")
            }
        }
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = failingStream,
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ -> fakeHandle(emptyList(), AtomicBoolean()) }
            )
            fail("Expected read IOException")
        } catch (_: IOException) {
            // Expected
        }
        assertTempRootEmpty(root)

        // 2) Write IOException: tempRootDir is actually a regular file, not a directory
        val regularFileAsRoot = tempFolder.newFile("not_a_dir")
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = regularFileAsRoot,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ -> fakeHandle(emptyList(), AtomicBoolean()) }
            )
            fail("Expected write IOException when tempRootDir is a regular file")
        } catch (_: IOException) {
            // Expected
        }
        assertTrue(regularFileAsRoot.isFile)
    }

    @Test
    fun B9_lowHeapHeadroomPreflightAndPerPageChecksAbortSafely() {
        val root = tempFolder.newFolder("pdf_b9")
        val openCalled = AtomicBoolean(false)

        // 1) Pre-flight low heap rejects before opening PDFBox
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 12L * 1024L * 1024L),
                heapHeadroomProvider = HeapHeadroomProvider { 4L * 1024L * 1024L },
                openDocument = { _, _, _ ->
                    openCalled.set(true)
                    fakeHandle(emptyList(), AtomicBoolean())
                }
            )
            fail("Expected PdfMemoryLimitExceededException pre-flight")
        } catch (e: PdfMemoryLimitExceededException) {
            assertEquals(PdfSafetyFailureReason.LOW_HEAP_HEADROOM, e.reason)
        }
        assertFalse(openCalled.get())
        assertTempRootEmpty(root)

        // 2) Heap drops below headroom between page 1 and page 2 -> aborts & closes cleanly
        val heapBytes = AtomicInteger(20 * 1024 * 1024)
        val closed = AtomicBoolean(false)
        val visited = mutableListOf<Int>()
        try {
            PdfSafeExtractor.extractWithManagedResources(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 12L * 1024L * 1024L),
                heapHeadroomProvider = HeapHeadroomProvider { heapBytes.get().toLong() },
                openDocument = { _, _, _ ->
                    fakeHandle(listOf("p1", "p2", "p3"), closed, visited) { page, writer, _ ->
                        writer.write("page-$page")
                        if (page == 1) {
                            heapBytes.set(3 * 1024 * 1024)
                        }
                    }
                }
            )
            fail("Expected PdfMemoryLimitExceededException before page 2")
        } catch (e: PdfMemoryLimitExceededException) {
            assertEquals(PdfSafetyFailureReason.LOW_HEAP_HEADROOM, e.reason)
        }
        assertEquals(listOf(1), visited)
        assertTrue(closed.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B10_outOfMemoryErrorAbortsImmediatelyCleansResourcesAndDoesNotSwallowOtherErrors() {
        val root = tempFolder.newFolder("pdf_b10")
        val closed = AtomicBoolean(false)
        val visited = mutableListOf<Int>()
        val preAllocatedMsg = "Pre-allocated OOM message"

        val outcome = PdfSafeExtractor.extractSafeOutcome(
            inputStream = ByteArrayInputStream(validPdfBytes()),
            tempRootDir = root,
            preAllocatedMemoryErrorMessage = preAllocatedMsg,
            limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
            openDocument = { _, scratchDir, _ ->
                File(scratchDir, "oom_scratch.tmp").writeBytes(ByteArray(64))
                fakeHandle(listOf("p1", "p2", "p3"), closed, visited) { page, writer, _ ->
                    if (page == 1) {
                        writer.write("ok")
                    } else {
                        throw OutOfMemoryError("Simulated PDFBox native/heap spike")
                    }
                }
            }
        )

        assertEquals(PdfSafeOutcome.MemoryExhausted(preAllocatedMsg), outcome)
        assertEquals("Must abort immediately without visiting page 3", listOf(1, 2), visited)
        assertTrue("Document handle must be closed on OutOfMemoryError", closed.get())
        assertTempRootEmpty(root)

        // Verify unrelated Error (e.g., AssertionError) is NOT caught (proves no broad catch(Throwable)!).
        val closedOnAssertion = AtomicBoolean(false)
        try {
            PdfSafeExtractor.extractSafeOutcome(
                inputStream = ByteArrayInputStream(validPdfBytes()),
                tempRootDir = root,
                preAllocatedMemoryErrorMessage = preAllocatedMsg,
                limits = PdfExtractionLimits(minHeapHeadroomBytes = 0L),
                openDocument = { _, _, _ ->
                    fakeHandle(listOf("p1"), closedOnAssertion) { _, _, _ ->
                        throw AssertionError("Must propagate untouched")
                    }
                }
            )
            fail("AssertionError must not be swallowed")
        } catch (_: AssertionError) {
            // Expected
        }
        assertTrue(closedOnAssertion.get())
        assertTempRootEmpty(root)
    }

    @Test
    fun B11_staleTempDirsCleanedWithoutTouchingUnrelatedCacheFilesOrFreshWorkDirs() {
        val root = tempFolder.newFolder("pdf_b11")
        val now = 10_000_000L
        val maxAge = 60_000L

        val staleDir = File(root, "${PdfSafeExtractor.WORK_DIR_PREFIX}stale").apply {
            mkdirs()
            File(this, "input.pdf").writeText("old")
            setLastModified(now - maxAge - 1_000L)
        }
        val freshDir = File(root, "${PdfSafeExtractor.WORK_DIR_PREFIX}fresh").apply {
            mkdirs()
            File(this, "input.pdf").writeText("active")
            setLastModified(now - 5_000L)
        }
        val unrelatedDir = File(root, "coil_image_cache").apply {
            mkdirs()
            File(this, "img.bin").writeText("keep")
            setLastModified(now - maxAge - 999_000L)
        }
        val unrelatedFile = File(root, "keep.txt").apply {
            writeText("keep")
            setLastModified(now - maxAge - 999_000L)
        }

        PdfSafeExtractor.cleanupStaleWorkDirs(root, maxAgeMs = maxAge, nowMs = now)

        assertFalse("Stale pdf work dir must be deleted", staleDir.exists())
        assertTrue("Fresh active pdf work dir must be kept", freshDir.exists())
        assertTrue("Unrelated cache directory must be kept", unrelatedDir.exists())
        assertTrue("Unrelated cache file must be kept", unrelatedFile.exists())
    }

    @Test
    fun B12_pdfSafetyConstantsPreserveBackwardCompatibility() {
        assertEquals(20L * 1024L * 1024L, AndroidDocumentExtractor.MAX_FILE_SIZE_BYTES)
        assertEquals(120_000, AndroidDocumentExtractor.MAX_EXTRACTED_CHARS)
        assertEquals(500, AndroidDocumentExtractor.MAX_PDF_PAGES)
    }
}
