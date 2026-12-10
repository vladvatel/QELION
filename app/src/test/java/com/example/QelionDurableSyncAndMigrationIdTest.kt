package com.example

import com.example.data.local.ConversationEntity
import com.example.data.local.MemoryFactEntity
import com.example.data.local.MessageEntity
import com.example.data.repository.AtomicFileMigrationIdMapStore
import com.example.data.repository.AtomicFilePendingReconciliationStore
import com.example.data.repository.CloudOperationReconciler
import com.example.data.repository.CloudReconciliationScope
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.DurableReadResult
import com.example.data.repository.LocalMigrationCoordinator
import com.example.data.repository.MigratingPendingReconciliationStore
import com.example.data.repository.MigrationEntityKind
import com.example.data.repository.MigrationIdMapStore
import com.example.data.repository.PaginatedCloudMigrationRunner
import com.example.data.repository.PendingReconciliationJournal
import com.example.data.repository.PendingReconciliationStore
import com.example.data.repository.ReconciliationHash
import com.example.data.repository.ReconciliationOrigin
import com.example.data.repository.ReconciliationOutcome
import com.example.data.repository.StableMigrationIdResolver
import com.example.data.repository.SyncPersistenceCorruptException
import com.example.data.repository.SyncPersistenceErrorKind
import com.example.data.repository.SyncPersistenceReadException
import com.example.data.repository.WriteOutcome
import com.example.data.repository.executeTrackedServerOperation
import com.example.ui.components.CloudSyncStatus
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException
import java.nio.charset.StandardCharsets

/**
 * Real disk-backed pure-JVM tests verifying the two final cloud-sync audit findings:
 * - Problema 1 (P1–P5): Durable, atomic, per-UID `fsync()` file persistence for the pending
 *   reconciliation journal, off-main-thread IO execution, rollback on disk failure, orphan `.tmp`
 *   resilience, race-free startup restore, and legacy SharedPreferences migration compatibility.
 * - Problema 2 (P6–P11): Stable, durable, per-UID Firestore ID mapping for invalid local Room IDs
 *   during migration, exact mapped-ID `Source.SERVER` verification, crash/resume without duplicates,
 *   preservation of original Room primary/foreign keys, and no premature Room clearing.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class QelionDurableSyncAndMigrationIdTest {

    @Rule
    @JvmField
    val tempFolder = TemporaryFolder()

    // =========================================================================
    // PROBLEMA 1 — Persistență durabilă reală pe disc (P1–P5)
    // =========================================================================

    @Test
    fun `P1 record is durably persisted to disk file strictly before Firebase request and IO failure blocks request`() = runBlocking {
        val journalDir = File(tempFolder.root, "sync_journal_p1")
        val events = mutableListOf<String>()
        var persistThreadName: String? = null
        val callerThreadName = Thread.currentThread().name

        val store = AtomicFilePendingReconciliationStore(
            directory = journalDir,
            syncDirectory = { dir ->
                assertEquals(journalDir.canonicalPath, dir.canonicalPath)
                events.add("dir_fsync")
            }
        )
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, store)

        val secretTitle = "Parolă bancară și diagnostic secret 12345"
        val scope = CloudReconciliationScope.RenameConversation(
            conversationId = "conv-p1",
            expectedTitleHash = ReconciliationHash.sha256Hex(secretTitle),
            expectedClientUpdatedAt = 1_700_000_000L
        )

        var fileExistedBeforeSubmit = false
        var tmpExistedBeforeSubmit = true
        var rawFileTextBeforeSubmit = ""
        var readByIndependentStoreBeforeSubmit: List<CloudReconciliationScope> = emptyList()

        // Mirrors FirestoreConversationRepository.enqueueWriteTask: durable IO strictly BEFORE submitWrite()
        val token = withContext(Dispatchers.IO) {
            persistThreadName = Thread.currentThread().name
            journal.beginPreventiveWrite("uid-alice", scope)
        }
        val submitWrite = {
            events.add("firebase_submit")
            val diskFile = store.fileForUid("uid-alice")
            val tmpFile = File(journalDir, "${diskFile.name}.tmp")
            fileExistedBeforeSubmit = diskFile.exists() && diskFile.isFile
            tmpExistedBeforeSubmit = tmpFile.exists()
            rawFileTextBeforeSubmit = diskFile.readText(StandardCharsets.UTF_8)
            // Read back using a brand-new, independent store instance directly from OS disk.
            readByIndependentStoreBeforeSubmit =
                AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice")
        }
        submitWrite()

        assertNotEquals("Durable disk write must run on Dispatchers.IO, not caller thread", callerThreadName, persistThreadName)
        assertEquals(listOf("dir_fsync", "firebase_submit"), events)
        assertTrue(fileExistedBeforeSubmit)
        assertFalse(tmpExistedBeforeSubmit)
        assertTrue(rawFileTextBeforeSubmit.startsWith(AtomicFilePendingReconciliationStore.HEADER_V1))
        assertEquals(listOf(scope), readByIndependentStoreBeforeSubmit)
        assertEquals(WriteOutcome.PENDING, token.outcome)
        assertEquals(1, tracker.pendingWriteCount)

        // Zero plaintext private conversation content on disk
        assertFalse(rawFileTextBeforeSubmit.contains("Parolă"))
        assertFalse(rawFileTextBeforeSubmit.contains("diagnostic"))
        assertFalse(rawFileTextBeforeSubmit.contains("12345"))
        assertTrue(rawFileTextBeforeSubmit.contains(scope.expectedTitleHash))

        // If durable persistence fails (e.g. target path blocked by a regular file), rollback token
        // and NEVER submit the request to Firebase.
        val blockingFile = File(tempFolder.root, "not_a_directory").apply { writeText("blocker") }
        val failingStore = AtomicFilePendingReconciliationStore(blockingFile)
        val failTracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val failJournal = PendingReconciliationJournal(failTracker, failingStore)

        var asyncFirebaseCalled = false
        var caughtIo: IOException? = null
        try {
            failJournal.beginPreventiveWrite("uid-alice", scope)
            asyncFirebaseCalled = true
        } catch (e: IOException) {
            caughtIo = e
        }
        assertTrue(caughtIo != null)
        assertFalse(asyncFirebaseCalled)
        assertEquals(0, failTracker.pendingWriteCount)
        assertEquals(0, failJournal.inFlightCount)
        assertEquals(CloudSyncStatus.ERROR, failTracker.status.value)

        // Same guarantee for executeTrackedServerOperation: onOperationStarted failure blocks block()
        val serverTracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val serverJournal = PendingReconciliationJournal(serverTracker, failingStore)
        var serverBlockCalled = false
        val serverResult = executeTrackedServerOperation(
            tracker = serverTracker,
            isSessionActive = { true },
            scope = CloudReconciliationScope.DeleteConversation("conv-x"),
            onOperationStarted = { tok -> serverJournal.recordInFlightToken(tok) }
        ) {
            serverBlockCalled = true
        }
        assertTrue(serverResult.isFailure)
        assertTrue(serverResult.exceptionOrNull() is IOException)
        assertFalse(serverBlockCalled)
        assertEquals(0, serverTracker.pendingWriteCount)
        assertEquals(0, serverJournal.inFlightCount)
    }

    @Test
    fun `P2 abrupt process kill after journaling retains entries across restart ignores orphan tmp and migrates legacy prefs`() {
        val journalDir = File(tempFolder.root, "sync_journal_p2")
        val msgScope = CloudReconciliationScope.SaveMessage("conv-1", "msg-101", 42_000L)
        val delScope = CloudReconciliationScope.DeleteConversation("conv-old")

        // Process 1: persist two operations durably on disk, then simulate SIGKILL (zero callbacks!)
        run {
            val store1 = AtomicFilePendingReconciliationStore(journalDir)
            val tracker1 = CloudSyncStateTracker(initialSessionId = "uid-alice")
            val journal1 = PendingReconciliationJournal(tracker1, store1)
            journal1.beginPreventiveWrite("uid-alice", msgScope)
            journal1.beginPreventiveWrite("uid-alice", delScope)
            assertEquals(2, journal1.inFlightCount)

            // Simulate a truncated orphan .tmp file left by a crash right during a subsequent write
            val mainFile = store1.fileForUid("uid-alice")
            File(journalDir, "${mainFile.name}.tmp").writeText("CORRUPT_HALF_WRITTEN", StandardCharsets.UTF_8)
        }

        // Process 2 (fresh instances reading strictly from disk):
        val store2 = AtomicFilePendingReconciliationStore(journalDir)
        val tracker2 = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal2 = PendingReconciliationJournal(tracker2, store2)
        journal2.restoreForSession("uid-alice")

        val restored = tracker2.pendingReconciliationRequirements
        assertEquals(2, restored.size)
        assertEquals(setOf(msgScope, delScope), restored.map { it.scope }.toSet())
        assertTrue(restored.all { it.origin == ReconciliationOrigin.RESTORED })
        assertFalse(File(journalDir, "${store2.fileForUid("uid-alice").name}.tmp").exists())

        // Generic server snapshot must NOT wipe restored disk requirements
        tracker2.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        assertEquals(CloudSyncStatus.SYNCING, tracker2.status.value)

        // Process 3: race-free startup — a NEW write arrives BEFORE background ensureRestoredForSession runs.
        // Previously persisted entries MUST NOT be overwritten, and the live in-flight write MUST NOT
        // be misclassified as RESTORED.
        val store3 = AtomicFilePendingReconciliationStore(journalDir)
        val tracker3 = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal3 = PendingReconciliationJournal(tracker3, store3)
        val liveScope = CloudReconciliationScope.DeleteMemoryFact("fact-live")
        journal3.beginPreventiveWrite("uid-alice", liveScope)
        journal3.ensureRestoredForSession("uid-alice")

        assertEquals(setOf(msgScope, delScope), tracker3.pendingReconciliationRequirements.map { it.scope }.toSet())
        assertEquals(1, tracker3.pendingWriteCount)
        assertEquals(
            setOf(msgScope, delScope, liveScope),
            AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice").toSet()
        )

        // Legacy SharedPreferences compatibility: merges legacy entries into atomic file, clears legacy
        // ONLY after durable primary save succeeds.
        val legacyDir = File(tempFolder.root, "sync_journal_legacy")
        val legacyScope = CloudReconciliationScope.DeleteAllCloudData
        val legacyBacking = mutableMapOf("uid-alice" to listOf(legacyScope))
        val migrationOrder = mutableListOf<String>()
        val primaryStore = AtomicFilePendingReconciliationStore(
            directory = legacyDir,
            syncDirectory = { migrationOrder.add("primary_fsync") }
        )
        val migratingStore = MigratingPendingReconciliationStore(
            primary = primaryStore,
            loadLegacyScopes = { uid -> legacyBacking[uid].orEmpty() },
            clearLegacyScopes = { uid ->
                migrationOrder.add("legacy_clear_commit")
                legacyBacking.remove(uid)
            }
        )
        val loaded = migratingStore.loadScopes("uid-alice")
        assertEquals(listOf(legacyScope), loaded)
        assertEquals(listOf("primary_fsync", "legacy_clear_commit"), migrationOrder)
        assertTrue(legacyBacking.isEmpty())
        assertEquals(listOf(legacyScope), AtomicFilePendingReconciliationStore(legacyDir).loadScopes("uid-alice"))

        // If primary save fails during legacy migration, legacy entry MUST remain untouched.
        val blockedLegacy = mutableMapOf("uid-alice" to listOf(legacyScope))
        val blocker = File(tempFolder.root, "legacy_blocker").apply { writeText("x") }
        val failingMigrating = MigratingPendingReconciliationStore(
            primary = AtomicFilePendingReconciliationStore(blocker),
            loadLegacyScopes = { uid -> blockedLegacy[uid].orEmpty() },
            clearLegacyScopes = { uid -> blockedLegacy.remove(uid) }
        )
        var failedMigration = false
        try {
            failingMigrating.loadScopes("uid-alice")
        } catch (_: IOException) {
            failedMigration = true
        }
        assertTrue(failedMigration)
        assertEquals(listOf(legacyScope), blockedLegacy["uid-alice"])
    }

    @Test
    fun `P3 network failure or timeout never removes operation from durable disk journal`() = runTest {
        val journalDir = File(tempFolder.root, "sync_journal_p3")
        val store = AtomicFilePendingReconciliationStore(journalDir)
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, store)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        // 1) Internal timeout during executeTrackedServerOperation
        val deleteScope = CloudReconciliationScope.DeleteConversation("conv-timeout-disk")
        val timeoutRes = executeTrackedServerOperation(
            tracker = tracker,
            isSessionActive = { true },
            scope = deleteScope,
            onOperationStarted = { tok -> journal.recordInFlightToken(tok) },
            onOperationSettled = { tok, outcome -> journal.settleTrackedServerToken(tok, outcome, true) }
        ) {
            withTimeout(100L) { delay(500L) }
        }
        assertTrue(timeoutRes.isFailure)
        assertTrue(timeoutRes.exceptionOrNull() is TimeoutCancellationException)

        // 2) Uncertain async network error (IOException)
        val msgScope = CloudReconciliationScope.SaveMessage("conv-1", "msg-net", 99L)
        val msgTok = journal.beginPreventiveWrite("uid-alice", msgScope)
        assertTrue(PendingReconciliationJournal.isUncertainWriteFailure(IOException("network down")))
        assertTrue(journal.completeTimedOut(msgTok, isSessionActive = true))

        // 3) Cancelled async write
        val factScope = CloudReconciliationScope.DeleteMemoryFact("fact-cancel")
        val factTok = journal.beginPreventiveWrite("uid-alice", factScope)
        assertTrue(journal.completeCancelled(factTok, isSessionActive = true))

        // 4) Failed verification attempts (IOException, Timeout, PERMISSION_DENIED)
        val deleteReq = tracker.pendingReconciliationRequirements.first { it.scope == deleteScope }
        assertEquals(ReconciliationOrigin.TIMED_OUT, deleteReq.origin)

        val ioOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = deleteReq,
            isSessionActive = { true },
            onReconciled = { journal.syncAfterReconciled("uid-alice") }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { throw IOException("offline") },
                conversationExistsOnServer = { false },
                isSessionActive = { true }
            )
        }
        assertTrue(ioOutcome is ReconciliationOutcome.Failed)

        val permOutcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker,
            requirement = deleteReq,
            isSessionActive = { true },
            onReconciled = { journal.syncAfterReconciled("uid-alice") }
        ) {
            CloudOperationReconciler.reconcileDeleteConversation(
                hasMessagesOnServer = { throw SecurityException("PERMISSION_DENIED") },
                conversationExistsOnServer = { false },
                isSessionActive = { true }
            )
        }
        assertTrue(permOutcome is ReconciliationOutcome.Failed && permOutcome.isPermissionError)

        // Independent fresh store instance reading straight from disk confirms ALL 3 scopes survived
        val onDisk = AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice")
        assertEquals(setOf(deleteScope, msgScope, factScope), onDisk.toSet())
        assertEquals(3, onDisk.size)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
    }

    @Test
    fun `P4 entry is removed from durable disk journal only after confirmed success`() {
        val journalDir = File(tempFolder.root, "sync_journal_p4")
        val store = AtomicFilePendingReconciliationStore(journalDir)
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, store)
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)

        val scopeA = CloudReconciliationScope.SaveMessage("c1", "mA", 1L)
        val scopeB = CloudReconciliationScope.SaveMessage("c1", "mB", 2L)
        val scopeC = CloudReconciliationScope.DeleteMemoryFact("fC")

        val tokA = journal.beginPreventiveWrite("uid-alice", scopeA)
        val tokB = journal.beginPreventiveWrite("uid-alice", scopeB)
        val tokC = journal.beginPreventiveWrite("uid-alice", scopeC)

        // Simply submitting requests keeps all 3 on disk
        assertEquals(
            setOf(scopeA, scopeB, scopeC),
            AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice").toSet()
        )

        // Mark tokC timed out; delayed success callback on tokC MUST NOT remove scopeC from disk
        assertTrue(journal.completeTimedOut(tokC, isSessionActive = true))
        assertFalse(journal.completeSuccess(tokC, isSessionActive = true))
        assertTrue(scopeC in AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice"))

        // Confirmed success on tokA removes ONLY scopeA from disk
        assertTrue(journal.completeSuccess(tokA, isSessionActive = true))
        assertEquals(
            setOf(scopeB, scopeC),
            AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice").toSet()
        )

        // Confirmed success on tokB removes ONLY scopeB; scopeC remains until reconciled
        assertTrue(journal.completeSuccess(tokB, isSessionActive = true))
        assertEquals(
            listOf(scopeC),
            AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice")
        )
        assertTrue(store.fileForUid("uid-alice").exists())
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // Reconcile scopeC -> journal file is removed cleanly from disk -> SYNCED
        val reqC = tracker.pendingReconciliationRequirements.single()
        assertTrue(tracker.markReconciled(reqC.id, "uid-alice"))
        journal.syncAfterReconciled("uid-alice")

        assertTrue(AtomicFilePendingReconciliationStore(journalDir).loadScopes("uid-alice").isEmpty())
        assertFalse(store.fileForUid("uid-alice").exists())
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `P5 strict per-UID disk isolation prevents cross-user leakage and path traversal`() {
        val journalDir = File(tempFolder.root, "sync_journal_p5")
        val store = AtomicFilePendingReconciliationStore(journalDir)

        val aliceUid = "uid-alice-123"
        val bobUid = "uid-bob-456"
        val hostileUid = "../../outside/escape"

        val aliceScope = CloudReconciliationScope.DeleteConversation("alice-conv")
        val bobScope = CloudReconciliationScope.SaveMessage("bob-conv", "bob-msg", 77L)
        val hostileScope = CloudReconciliationScope.DeleteMemoryFact("hostile-fact")

        val tracker = CloudSyncStateTracker(initialSessionId = aliceUid)
        val journal = PendingReconciliationJournal(tracker, store)

        val aliceTok = journal.beginPreventiveWrite(aliceUid, aliceScope)
        store.saveScopes(bobUid, listOf(bobScope))
        store.saveScopes(hostileUid, listOf(hostileScope))

        // Every UID maps to a distinct file strictly inside journalDir (no path traversal)
        val aliceFile = store.fileForUid(aliceUid).canonicalFile
        val bobFile = store.fileForUid(bobUid).canonicalFile
        val hostileFile = store.fileForUid(hostileUid).canonicalFile
        assertEquals(journalDir.canonicalFile, aliceFile.parentFile)
        assertEquals(journalDir.canonicalFile, bobFile.parentFile)
        assertEquals(journalDir.canonicalFile, hostileFile.parentFile)
        assertEquals(3, setOf(aliceFile, bobFile, hostileFile).size)

        // Switch session to Bob; late cancel callback for Alice keeps Alice's scope under Alice ONLY
        // and never leaks into Bob's tracker or Bob's disk file.
        tracker.switchSession(bobUid)
        journal.restoreForSession(bobUid)
        assertFalse(journal.completeCancelled(aliceTok, isSessionActive = false))

        val freshStore = AtomicFilePendingReconciliationStore(journalDir)
        assertEquals(listOf(aliceScope), freshStore.loadScopes(aliceUid))
        assertEquals(listOf(bobScope), freshStore.loadScopes(bobUid))
        assertEquals(listOf(hostileScope), freshStore.loadScopes(hostileUid))
        assertEquals(listOf(bobScope), tracker.pendingReconciliationRequirements.map { it.scope })

        // Clearing Alice removes ONLY Alice's file
        store.clear(aliceUid)
        assertFalse(aliceFile.exists())
        assertTrue(bobFile.exists())
        assertTrue(hostileFile.exists())
        assertEquals(listOf(bobScope), freshStore.loadScopes(bobUid))
    }

    // =========================================================================
    // PROBLEMA 2 — Identificatori invalizi în timpul migrării (P6–P11)
    // =========================================================================

    @Test
    fun `P6 migrates records with invalid Firestore local IDs persisting durable mapping before upload without plaintext`() = runTest {
        // Validation guards
        assertTrue(LocalMigrationCoordinator.isValidFirestoreId("550e8400-e29b-41d4-a716-446655440000"))
        assertTrue(LocalMigrationCoordinator.isValidFirestoreId("abc_123-XYZ"))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId(""))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("."))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId(".."))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("bad/conv 1"))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("legacy:msg/2"))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId(" padded "))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("__reserved__"))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("____"))
        assertFalse(LocalMigrationCoordinator.isValidFirestoreId("a".repeat(129)))

        val mapDir = File(tempFolder.root, "mig_map_p6")
        val events = mutableListOf<String>()
        val mapStore = AtomicFileMigrationIdMapStore(
            directory = mapDir,
            syncDirectory = { events.add("map_fsync") }
        )

        // Valid IDs pass through unchanged without creating any mapping file on disk
        val validResolver = StableMigrationIdResolver("uid-valid", mapStore)
        validResolver.prepareMappings(
            conversationIds = listOf("550e8400-e29b-41d4-a716-446655440000"),
            messageIds = listOf("msg-valid-1"),
            factIds = listOf("fact_valid_2")
        )
        assertFalse(mapStore.fileForUid("uid-valid").exists())
        assertEquals(
            "550e8400-e29b-41d4-a716-446655440000",
            validResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "550e8400-e29b-41d4-a716-446655440000")
        )

        // Invalid local Room IDs receive durable valid Firestore IDs persisted BEFORE upload
        val convInvalid = ConversationEntity(id = "bad/conv secret 1", title = "T1", createdAt = 1L, updatedAt = 2L)
        val msgInvalid1 = MessageEntity(id = "legacy:msg/1", conversationId = convInvalid.id, role = "USER", content = "Hi", createdAt = 1L)
        val msgInvalid2 = MessageEntity(id = "__reserved__", conversationId = convInvalid.id, role = "ASSISTANT", content = "Hello", createdAt = 2L)
        val factInvalid = MemoryFactEntity(id = "fact.with.dots", factKey = "k", factValue = "v", sourceConversationId = convInvalid.id, updatedAt = 3L)

        var seq = 0
        val resolver = StableMigrationIdResolver(
            uid = "uid-alice",
            store = mapStore,
            idGenerator = { "mapped-uuid-${++seq}" }
        )

        val uploadedConvs = mutableListOf<String>()
        val uploadedMsgs = mutableListOf<Pair<String, String>>()
        val uploadedFacts = mutableListOf<Pair<String, String?>>()
        var mapFileExistedBeforeFirstUpload = false

        resolver.prepareMappings(
            conversationIds = listOf(convInvalid.id),
            messageIds = emptyList(),
            factIds = listOf(factInvalid.id)
        )

        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = listOf(convInvalid),
            facts = listOf(factInvalid),
            targetConversationIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, it.id) },
            targetMessageIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.MESSAGE, it.id) },
            targetFactIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, it.id) },
            fetchExistingConversationIds = { emptySet() },
            fetchExistingMessageIds = { emptySet() },
            fetchExistingFactIds = { emptySet() },
            loadLocalMessages = { c ->
                assertEquals("bad/conv secret 1", c.id)
                val msgs = listOf(msgInvalid1, msgInvalid2)
                resolver.prepareMappings(emptyList(), msgs.map { it.id }, emptyList())
                msgs
            },
            writeConversationBatch = { chunk ->
                events.add("upload_conv")
                mapFileExistedBeforeFirstUpload = mapStore.fileForUid("uid-alice").exists()
                uploadedConvs.addAll(chunk.map { it.first })
            },
            writeMessageBatch = { targetConvId, chunk ->
                events.add("upload_msg")
                chunk.forEach { (targetMsgId, _) -> uploadedMsgs.add(targetConvId to targetMsgId) }
            },
            writeFactBatch = { chunk ->
                events.add("upload_fact")
                chunk.forEach { (targetFactId, fact) ->
                    val resolvedSrc = fact.sourceConversationId?.let { src ->
                        resolver.lookupExisting(MigrationEntityKind.CONVERSATION, src)
                    }
                    uploadedFacts.add(targetFactId to resolvedSrc)
                }
            },
            clearLocalStorage = { /* keep file for inspection below */ }
        )

        assertTrue(mapFileExistedBeforeFirstUpload)
        assertEquals("map_fsync", events.first())
        assertTrue(events.indexOf("map_fsync") < events.indexOf("upload_conv"))
        assertEquals(listOf("mapped-uuid-1"), uploadedConvs)
        assertEquals(listOf("mapped-uuid-1" to "mapped-uuid-3", "mapped-uuid-1" to "mapped-uuid-4"), uploadedMsgs)
        assertEquals(listOf("mapped-uuid-2" to "mapped-uuid-1"), uploadedFacts)
        assertTrue(uploadedConvs.all(LocalMigrationCoordinator::isValidFirestoreId))
        assertTrue(uploadedMsgs.all { LocalMigrationCoordinator.isValidFirestoreId(it.second) })
        assertTrue(uploadedFacts.all { LocalMigrationCoordinator.isValidFirestoreId(it.first) })

        // Zero raw local IDs / sensitive strings written in plaintext on disk
        val rawMapText = mapStore.fileForUid("uid-alice").readText(StandardCharsets.UTF_8)
        assertTrue(rawMapText.startsWith(AtomicFileMigrationIdMapStore.HEADER_V1))
        assertFalse(rawMapText.contains("bad/conv"))
        assertFalse(rawMapText.contains("secret"))
        assertFalse(rawMapText.contains("legacy:msg"))
        assertFalse(rawMapText.contains("__reserved__"))
        assertFalse(rawMapText.contains("fact.with.dots"))
    }

    @Test
    fun `P7 created documents are verified against Source SERVER using exact allocated Firestore IDs`() = runTest {
        val mapDir = File(tempFolder.root, "mig_map_p7")
        val conv = ConversationEntity(id = "conv/legacy:7", title = "Legacy", createdAt = 1L, updatedAt = 1L)
        val msg = MessageEntity(id = "msg with spaces", conversationId = conv.id, role = "USER", content = "Salut", createdAt = 2L)
        val fact = MemoryFactEntity(id = "__fact__", factKey = "oras", factValue = "Cluj", sourceConversationId = conv.id, updatedAt = 3L)

        val mappedConvId: String
        val mappedMsgId: String
        val mappedFactId: String

        // Session 1: allocate & upload, simulate crash right before Room clear
        run {
            val resolver1 = StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(mapDir))
            resolver1.prepareMappings(listOf(conv.id), listOf(msg.id), listOf(fact.id))
            mappedConvId = resolver1.resolveOrAllocate(MigrationEntityKind.CONVERSATION, conv.id)
            mappedMsgId = resolver1.resolveOrAllocate(MigrationEntityKind.MESSAGE, msg.id)
            mappedFactId = resolver1.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, fact.id)
        }

        // Session 2 (fresh disk-backed store & resolver after restart):
        val store2 = AtomicFileMigrationIdMapStore(mapDir)
        val resolver2 = StableMigrationIdResolver("uid-alice", store2)
        val queriedServerConvIdsForMessages = mutableListOf<String>()
        var roomCleared = false

        // 1) If server only contains some unrelated random ID (not mappedConvId), MUST stay StillPending
        val mismatchOutcome = CloudOperationReconciler.reconcileLocalToCloudMigration(
            profileExistsOnServer = { true },
            loadLocalConversations = { listOf(conv) },
            loadLocalMessages = { listOf(msg) },
            loadLocalFacts = { listOf(fact) },
            conversationIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
            messageIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
            factIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
            fetchServerConversationIds = { setOf("unrelated-random-uuid") },
            fetchServerMessageIds = { emptySet() },
            fetchServerFactIds = { setOf(mappedFactId) },
            clearLocalStorage = { roomCleared = true },
            isSessionActive = { true }
        )
        assertEquals(ReconciliationOutcome.StillPending("conversations_missing_on_server"), mismatchOutcome)
        assertFalse(roomCleared)

        // 2) Server contains the exact mapped Firestore IDs -> verified using EXACT mapped IDs -> Reconciled
        val matchOutcome = CloudOperationReconciler.reconcileLocalToCloudMigration(
            profileExistsOnServer = { true },
            loadLocalConversations = { listOf(conv) },
            loadLocalMessages = { listOf(msg) },
            loadLocalFacts = { listOf(fact) },
            conversationIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
            messageIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
            factIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
            fetchServerConversationIds = { setOf(mappedConvId) },
            fetchServerMessageIds = { serverConvId ->
                queriedServerConvIdsForMessages.add(serverConvId)
                if (serverConvId == mappedConvId) setOf(mappedMsgId) else emptySet()
            },
            fetchServerFactIds = { setOf(mappedFactId) },
            clearLocalStorage = {
                roomCleared = true
                resolver2.clear()
            },
            isSessionActive = { true }
        )

        assertEquals(ReconciliationOutcome.Reconciled, matchOutcome)
        assertEquals(listOf(mappedConvId), queriedServerConvIdsForMessages)
        assertNotEquals(conv.id, queriedServerConvIdsForMessages.single())
        assertTrue(roomCleared)
        assertFalse(store2.fileForUid("uid-alice").exists())
    }

    @Test
    fun `P8 interrupts migration after partial transfer simulates restart and resumes remaining invalid-ID records`() = runTest {
        val storageDir = File(tempFolder.root, "mig_resume_p8")
        val conv = ConversationEntity(id = "legacy/conv", title = "Istoric", createdAt = 1L, updatedAt = 1L)
        val localMsgs = listOf(
            MessageEntity("m/1", conv.id, "USER", "1", createdAt = 1L),
            MessageEntity("m/2", conv.id, "ASSISTANT", "2", createdAt = 2L),
            MessageEntity("m/3", conv.id, "USER", "3", createdAt = 3L),
            MessageEntity("m/4", conv.id, "ASSISTANT", "4", createdAt = 4L)
        )
        val localFacts = listOf(
            MemoryFactEntity("f:1", "k1", "v1", conv.id, 10L),
            MemoryFactEntity("f:2", "k2", "v2", conv.id, 20L)
        )

        val serverConvs = mutableListOf<String>()
        val serverMsgs = mutableMapOf<String, MutableList<String>>()
        val serverFacts = mutableListOf<String>()
        var roomCleared = false

        // Session 1: transfer conversation + first 2 messages, then cancel before batch 2 (m/3, m/4) & facts
        run {
            val journalStore1 = AtomicFilePendingReconciliationStore(storageDir)
            val mapStore1 = AtomicFileMigrationIdMapStore(storageDir)
            val tracker1 = CloudSyncStateTracker(initialSessionId = "uid-alice")
            val journal1 = PendingReconciliationJournal(tracker1, journalStore1)
            val resolver1 = StableMigrationIdResolver("uid-alice", mapStore1)
            val batch2Gate = CompletableDeferred<Unit>()

            val job = launch {
                executeTrackedServerOperation(
                    tracker = tracker1,
                    isSessionActive = { true },
                    scope = CloudReconciliationScope.LocalToCloudMigration,
                    onOperationStarted = { tok -> journal1.recordInFlightToken(tok) },
                    onOperationSettled = { tok, outcome -> journal1.settleTrackedServerToken(tok, outcome, true) }
                ) {
                    resolver1.prepareMappings(listOf(conv.id), emptyList(), localFacts.map { it.id })
                    PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                        conversations = listOf(conv),
                        facts = localFacts,
                        batchSize = 2,
                        targetConversationIdOf = { resolver1.resolveOrAllocate(MigrationEntityKind.CONVERSATION, it.id) },
                        targetMessageIdOf = { resolver1.resolveOrAllocate(MigrationEntityKind.MESSAGE, it.id) },
                        targetFactIdOf = { resolver1.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, it.id) },
                        fetchExistingConversationIds = { serverConvs.toSet() },
                        fetchExistingMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                        fetchExistingFactIds = { serverFacts.toSet() },
                        loadLocalMessages = {
                            resolver1.prepareMappings(emptyList(), localMsgs.map { m -> m.id }, emptyList())
                            localMsgs
                        },
                        writeConversationBatch = { chunk -> serverConvs.addAll(chunk.map { it.first }) },
                        writeMessageBatch = { targetConvId, chunk ->
                            if (chunk.any { it.second.id == "m/3" }) {
                                batch2Gate.complete(Unit)
                                awaitCancellation()
                            }
                            serverMsgs.getOrPut(targetConvId) { mutableListOf() }.addAll(chunk.map { it.first })
                        },
                        writeFactBatch = { chunk -> serverFacts.addAll(chunk.map { it.first }) },
                        clearLocalStorage = { roomCleared = true }
                    )
                }
            }
            batch2Gate.await()
            job.cancel()
            job.join()
        }

        assertFalse(roomCleared)
        assertEquals(1, serverConvs.size)
        val firstConvServerId = serverConvs.single()
        assertEquals(2, serverMsgs[firstConvServerId]?.size)
        assertTrue(serverFacts.isEmpty())

        // Session 2 (after process restart): restore journal + ID mapping from disk & resume!
        val journalStore2 = AtomicFilePendingReconciliationStore(storageDir)
        val mapStore2 = AtomicFileMigrationIdMapStore(storageDir)
        val tracker2 = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker2.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        val journal2 = PendingReconciliationJournal(tracker2, journalStore2)
        journal2.restoreForSession("uid-alice")
        val resolver2 = StableMigrationIdResolver("uid-alice", mapStore2)

        val req = tracker2.pendingReconciliationRequirements.single()
        assertEquals(CloudReconciliationScope.LocalToCloudMigration, req.scope)

        val outcome = CloudOperationReconciler.verifyAndApplyToTracker(
            tracker = tracker2,
            requirement = req,
            isSessionActive = { true },
            onReconciled = { journal2.syncAfterReconciled("uid-alice") }
        ) {
            CloudOperationReconciler.reconcileLocalToCloudMigration(
                profileExistsOnServer = { true },
                loadLocalConversations = { listOf(conv) },
                loadLocalMessages = { localMsgs },
                loadLocalFacts = { localFacts },
                conversationIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
                messageIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
                factIdOf = { resolver2.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
                fetchServerConversationIds = { serverConvs.toSet() },
                fetchServerMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                fetchServerFactIds = { serverFacts.toSet() },
                canResumeUnmappedIds = true,
                resumeMigration = {
                    assertFalse(roomCleared)
                    resolver2.prepareMappings(listOf(conv.id), localMsgs.map { it.id }, localFacts.map { it.id })
                    PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                        conversations = listOf(conv),
                        facts = localFacts,
                        batchSize = 2,
                        targetConversationIdOf = { resolver2.resolveOrAllocate(MigrationEntityKind.CONVERSATION, it.id) },
                        targetMessageIdOf = { resolver2.resolveOrAllocate(MigrationEntityKind.MESSAGE, it.id) },
                        targetFactIdOf = { resolver2.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, it.id) },
                        fetchExistingConversationIds = { serverConvs.toSet() },
                        fetchExistingMessageIds = { cid -> serverMsgs[cid].orEmpty().toSet() },
                        fetchExistingFactIds = { serverFacts.toSet() },
                        loadLocalMessages = { localMsgs },
                        writeConversationBatch = { chunk -> serverConvs.addAll(chunk.map { it.first }) },
                        writeMessageBatch = { targetConvId, chunk ->
                            serverMsgs.getOrPut(targetConvId) { mutableListOf() }.addAll(chunk.map { it.first })
                        },
                        writeFactBatch = { chunk -> serverFacts.addAll(chunk.map { it.first }) },
                        clearLocalStorage = { /* never clear inside resumeMigration */ }
                    )
                    assertFalse(roomCleared)
                },
                clearLocalStorage = {
                    roomCleared = true
                    resolver2.clear()
                },
                isSessionActive = { true }
            )
        }

        assertEquals(ReconciliationOutcome.Reconciled, outcome)
        assertTrue(roomCleared)
        assertEquals(listOf(firstConvServerId), serverConvs)
        assertEquals(4, serverMsgs[firstConvServerId]?.size)
        assertEquals(4, serverMsgs[firstConvServerId]?.distinct()?.size)
        assertEquals(2, serverFacts.size)
        assertEquals(CloudSyncStatus.SYNCED, tracker2.status.value)
        assertFalse(journalStore2.fileForUid("uid-alice").exists())
        assertFalse(mapStore2.fileForUid("uid-alice").exists())

        // Bonus: crash BEFORE any ID mapping was allocated at all (canResumeUnmappedIds = true)
        val unmappedDir = File(tempFolder.root, "mig_unmapped_p8")
        val freshResolver = StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(unmappedDir))
        val unmappedServerConvs = mutableSetOf<String>()
        var unmappedCleared = false
        val unmappedOutcome = CloudOperationReconciler.reconcileLocalToCloudMigration<ConversationEntity, MessageEntity, MemoryFactEntity>(
            profileExistsOnServer = { true },
            loadLocalConversations = { listOf(conv) },
            loadLocalMessages = { emptyList() },
            loadLocalFacts = { emptyList() },
            conversationIdOf = { freshResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
            messageIdOf = { freshResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
            factIdOf = { freshResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
            fetchServerConversationIds = { unmappedServerConvs.toSet() },
            fetchServerMessageIds = { emptySet() },
            fetchServerFactIds = { emptySet() },
            canResumeUnmappedIds = true,
            resumeMigration = {
                val allocated = freshResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, conv.id)
                unmappedServerConvs.add(allocated)
            },
            clearLocalStorage = {
                unmappedCleared = true
                freshResolver.clear()
            },
            isSessionActive = { true }
        )
        assertEquals(ReconciliationOutcome.Reconciled, unmappedOutcome)
        assertTrue(unmappedCleared)
        assertEquals(1, unmappedServerConvs.size)
        assertTrue(LocalMigrationCoordinator.isValidFirestoreId(unmappedServerConvs.single()))
    }

    @Test
    fun `P9 repeated resumes across restarts reuse exact allocated IDs create zero duplicates and isolate UIDs`() = runTest {
        val mapDir = File(tempFolder.root, "mig_map_p9")
        var generatorCalls = 0
        val generator = { "stable-id-${++generatorCalls}" }

        val convId = "conv/with/slashes"
        val msgId = "msg:with:colons"
        val factId = "fact with spaces"

        val serverConvs = mutableListOf<String>()
        val serverMsgs = mutableListOf<String>()
        val serverFacts = mutableListOf<String>()

        // Restart #1: allocates 3 IDs once and uploads all 3
        val r1 = StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(mapDir), generator)
        val c1 = r1.resolveOrAllocate(MigrationEntityKind.CONVERSATION, convId)
        val m1 = r1.resolveOrAllocate(MigrationEntityKind.MESSAGE, msgId)
        val f1 = r1.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, factId)
        assertEquals(3, generatorCalls)

        // Run migration 3 separate times across 3 fresh resolver instances (simulating 3 restarts)
        repeat(3) {
            val freshResolver = StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(mapDir), generator)
            PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
                conversations = listOf(convId),
                facts = listOf(factId),
                targetConversationIdOf = { freshResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, it) },
                targetMessageIdOf = { freshResolver.resolveOrAllocate(MigrationEntityKind.MESSAGE, it) },
                targetFactIdOf = { freshResolver.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, it) },
                fetchExistingConversationIds = { serverConvs.toSet() },
                fetchExistingMessageIds = { serverMsgs.toSet() },
                fetchExistingFactIds = { serverFacts.toSet() },
                loadLocalMessages = { listOf(msgId) },
                writeConversationBatch = { chunk -> serverConvs.addAll(chunk.map { it.first }) },
                writeMessageBatch = { _, chunk -> serverMsgs.addAll(chunk.map { it.first }) },
                writeFactBatch = { chunk -> serverFacts.addAll(chunk.map { it.first }) },
                clearLocalStorage = {}
            )
            assertEquals(c1, freshResolver.lookupExisting(MigrationEntityKind.CONVERSATION, convId))
            assertEquals(m1, freshResolver.lookupExisting(MigrationEntityKind.MESSAGE, msgId))
            assertEquals(f1, freshResolver.lookupExisting(MigrationEntityKind.MEMORY_FACT, factId))
        }

        // Generator was NEVER called again after initial allocation, and server has ZERO duplicates
        assertEquals(3, generatorCalls)
        assertEquals(listOf(c1), serverConvs)
        assertEquals(listOf(m1), serverMsgs)
        assertEquals(listOf(f1), serverFacts)

        // Per-UID isolation: Bob gets his own completely independent mapping file
        val bobResolver = StableMigrationIdResolver("uid-bob", AtomicFileMigrationIdMapStore(mapDir), generator)
        assertNull(bobResolver.lookupExisting(MigrationEntityKind.CONVERSATION, convId))
        val bobConv = bobResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, convId)
        assertNotEquals(c1, bobConv)
        bobResolver.clear()
        // Alice's persisted mapping remains untouched when Bob clears his
        assertEquals(
            c1,
            StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(mapDir))
                .lookupExisting(MigrationEntityKind.CONVERSATION, convId)
        )
    }

    @Test
    fun `P10 original local Room primary and foreign keys remain completely unmodified during migration and resume`() = runTest {
        val mapDir = File(tempFolder.root, "mig_map_p10")
        val roomConversations = mutableListOf(
            ConversationEntity(id = "conv/orig:1", title = "Chat 1", createdAt = 100L, updatedAt = 200L)
        )
        val roomMessagesByFk = mapOf(
            "conv/orig:1" to listOf(
                MessageEntity(id = "msg/orig:1", conversationId = "conv/orig:1", role = "USER", content = "A", createdAt = 101L),
                MessageEntity(id = "msg/orig:2", conversationId = "conv/orig:1", role = "ASSISTANT", content = "B", createdAt = 102L)
            )
        )
        val roomFacts = listOf(
            MemoryFactEntity(id = "fact/orig:1", factKey = "nume", factValue = "Ana", sourceConversationId = "conv/orig:1", updatedAt = 103L)
        )

        val expectedConvsSnapshot = roomConversations.map { it.copy() }
        val expectedMsgsSnapshot = roomMessagesByFk.getValue("conv/orig:1").map { it.copy() }
        val expectedFactsSnapshot = roomFacts.map { it.copy() }

        val resolver = StableMigrationIdResolver("uid-alice", AtomicFileMigrationIdMapStore(mapDir))
        val queriedRoomFks = mutableListOf<String>()
        val firestoreConvIds = mutableSetOf<String>()

        PaginatedCloudMigrationRunner.migrateWithoutNPlusOne(
            conversations = roomConversations,
            facts = roomFacts,
            targetConversationIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, it.id) },
            targetMessageIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.MESSAGE, it.id) },
            targetFactIdOf = { resolver.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, it.id) },
            fetchExistingConversationIds = { emptySet() },
            fetchExistingMessageIds = { emptySet() },
            fetchExistingFactIds = { emptySet() },
            loadLocalMessages = { conv ->
                queriedRoomFks.add(conv.id)
                roomMessagesByFk.getValue(conv.id)
            },
            writeConversationBatch = { chunk -> firestoreConvIds.addAll(chunk.map { it.first }) },
            writeMessageBatch = { _, _ -> },
            writeFactBatch = { _ -> },
            clearLocalStorage = { /* do not clear yet */ }
        )

        // Room queries used the original foreign key, and Room entity keys were never mutated
        assertEquals(listOf("conv/orig:1"), queriedRoomFks)
        assertEquals(expectedConvsSnapshot, roomConversations)
        assertEquals(expectedMsgsSnapshot, roomMessagesByFk.getValue("conv/orig:1"))
        assertEquals(expectedFactsSnapshot, roomFacts)
        assertNotEquals("conv/orig:1", firestoreConvIds.single())
        assertTrue(LocalMigrationCoordinator.isValidFirestoreId(firestoreConvIds.single()))
    }

    @Test
    fun `P11 incomplete or unverified migrations with invalid IDs are never finalized and never clear Room prematurely`() = runTest {
        val storageDir = File(tempFolder.root, "mig_map_p11")
        val mapStore = AtomicFileMigrationIdMapStore(storageDir)
        val journalStore = AtomicFilePendingReconciliationStore(storageDir)
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        tracker.onSnapshotMetadata(isFromCache = false, hasPendingWrites = false)
        val journal = PendingReconciliationJournal(tracker, journalStore)

        val tok = journal.beginPreventiveWrite("uid-alice", CloudReconciliationScope.LocalToCloudMigration)
        journal.completeCancelled(tok, isSessionActive = true)
        val req = tracker.pendingReconciliationRequirements.single()

        val conv = ConversationEntity("bad/conv", "T", 1L, 1L)
        val msg1 = MessageEntity("bad/m1", conv.id, "USER", "1", createdAt = 1L)
        val msg2 = MessageEntity("bad/m2", conv.id, "USER", "2", createdAt = 2L)

        // 1) Verify-only (resumeMigration = null) when no mapping exists yet -> StillPending, Room intact
        val unmappedResolver = StableMigrationIdResolver("uid-alice", mapStore)
        var roomCleared = false
        val unmappedVerify = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileLocalToCloudMigration<ConversationEntity, MessageEntity, MemoryFactEntity>(
                profileExistsOnServer = { true },
                loadLocalConversations = { listOf(conv) },
                loadLocalMessages = { listOf(msg1, msg2) },
                loadLocalFacts = { emptyList() },
                conversationIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
                messageIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
                factIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
                fetchServerConversationIds = { emptySet() },
                fetchServerMessageIds = { emptySet() },
                fetchServerFactIds = { emptySet() },
                resumeMigration = null,
                canResumeUnmappedIds = true,
                clearLocalStorage = { roomCleared = true },
                isSessionActive = { true }
            )
        }
        assertEquals(ReconciliationOutcome.StillPending("non_deterministic_conversation_id"), unmappedVerify)
        assertFalse(roomCleared)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 2) Resume leaves msg2 missing on server -> post-resume check returns StillPending(resumeAttempted = true)
        unmappedResolver.prepareMappings(listOf(conv.id), listOf(msg1.id, msg2.id), emptyList())
        val mappedConv = unmappedResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, conv.id)
        val mappedMsg1 = unmappedResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, msg1.id)

        val partialAfterResume = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileLocalToCloudMigration<ConversationEntity, MessageEntity, MemoryFactEntity>(
                profileExistsOnServer = { true },
                loadLocalConversations = { listOf(conv) },
                loadLocalMessages = { listOf(msg1, msg2) },
                loadLocalFacts = { emptyList() },
                conversationIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
                messageIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
                factIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
                fetchServerConversationIds = { setOf(mappedConv) },
                fetchServerMessageIds = { setOf(mappedMsg1) }, // msg2 still absent!
                fetchServerFactIds = { emptySet() },
                resumeMigration = { /* incomplete server write */ },
                clearLocalStorage = { roomCleared = true },
                isSessionActive = { true }
            )
        }
        assertEquals(
            ReconciliationOutcome.StillPending("messages_missing_on_server", resumeAttempted = true),
            partialAfterResume
        )
        assertFalse(roomCleared)
        assertTrue(mapStore.fileForUid("uid-alice").exists())
        assertEquals(
            listOf(CloudReconciliationScope.LocalToCloudMigration),
            AtomicFilePendingReconciliationStore(storageDir).loadScopes("uid-alice")
        )

        // 3) Network IOException during post-resume Source.SERVER verification -> Failed, Room & files intact
        var msgVerifyAttempt = 0
        val postVerifyFail = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            CloudOperationReconciler.reconcileLocalToCloudMigration<ConversationEntity, MessageEntity, MemoryFactEntity>(
                profileExistsOnServer = { true },
                loadLocalConversations = { listOf(conv) },
                loadLocalMessages = { listOf(msg1, msg2) },
                loadLocalFacts = { emptyList() },
                conversationIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, it.id) },
                messageIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MESSAGE, it.id) },
                factIdOf = { unmappedResolver.lookupOrOriginal(MigrationEntityKind.MEMORY_FACT, it.id) },
                fetchServerConversationIds = { setOf(mappedConv) },
                fetchServerMessageIds = {
                    msgVerifyAttempt += 1
                    if (msgVerifyAttempt == 2) throw IOException("post-verify timeout")
                    setOf(mappedMsg1)
                },
                fetchServerFactIds = { emptySet() },
                resumeMigration = { /* claims done, but post-verify fails */ },
                clearLocalStorage = { roomCleared = true },
                isSessionActive = { true }
            )
        }
        assertTrue(postVerifyFail is ReconciliationOutcome.Failed)
        assertFalse(roomCleared)
        assertTrue(mapStore.fileForUid("uid-alice").exists())
        assertTrue(tracker.hasPendingReconciliations.value)
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)

        // 4) If persisting a newly allocated mapping fails with IOException, resolver does NOT cache it
        val failingMapStore = object : MigrationIdMapStore {
            override fun loadMappings(uid: String): Map<String, String> = emptyMap()
            override fun saveMappings(uid: String, mappings: Map<String, String>) {
                throw IOException("disk full")
            }
            override fun clear(uid: String) = Unit
        }
        val failingResolver = StableMigrationIdResolver("uid-alice", failingMapStore)
        var mapSaveFailed = false
        try {
            failingResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/new")
        } catch (_: IOException) {
            mapSaveFailed = true
        }
        assertTrue(mapSaveFailed)
        assertNull(failingResolver.lookupExisting(MigrationEntityKind.CONVERSATION, "bad/new"))
    }

    // -------------------------------------------------------------------------
    // Read-safety and recovery hardening tests (R1–R10)
    // -------------------------------------------------------------------------

    @Test
    fun `R1 absent journal and ID map initialize legitimately without error`() {
        val storageDir = File(tempFolder.root, "read_safety_r1_absent")
        val journalStore = AtomicFilePendingReconciliationStore(storageDir)
        val mapStore = AtomicFileMigrationIdMapStore(storageDir)

        assertEquals(DurableReadResult.Absent, journalStore.readScopesDetailed("uid-alice"))
        assertEquals(emptyList<CloudReconciliationScope>(), journalStore.loadScopes("uid-alice"))
        assertEquals(DurableReadResult.Absent, mapStore.readMappingsDetailed("uid-alice"))
        assertEquals(emptyMap<String, String>(), mapStore.loadMappings("uid-alice"))

        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, journalStore)
        journal.restoreForSession("uid-alice")

        assertFalse(journal.isJournalUnreadable("uid-alice"))
        assertNull(journal.lastReadError("uid-alice"))
        assertFalse(tracker.hasJournalPersistenceError)
        assertFalse(tracker.hasPendingReconciliations.value)

        tracker.onSnapshotMetadata(hasPendingWrites = false, isFromCache = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
    }

    @Test
    fun `R2 valid journal and ID map read cleanly and preserve previous verified copy as backup`() {
        val storageDir = File(tempFolder.root, "read_safety_r2_valid")
        val journalStore = AtomicFilePendingReconciliationStore(storageDir)
        val mapStore = AtomicFileMigrationIdMapStore(storageDir)

        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.SaveMessage("conv-1", "msg-9", 1234L)
        journalStore.saveScopes("uid-alice", listOf(s1))
        assertFalse(journalStore.backupFileForUid("uid-alice").exists())

        journalStore.saveScopes("uid-alice", listOf(s1, s2))
        val bakFile = journalStore.backupFileForUid("uid-alice")
        assertTrue("Second write must preserve prior verified journal as .bak", bakFile.exists())
        val bakLines = bakFile.readLines(StandardCharsets.UTF_8)
        assertEquals(listOf(AtomicFilePendingReconciliationStore.HEADER_V1, s1.serialize()), bakLines)

        val reloadedJournal = AtomicFilePendingReconciliationStore(storageDir)
        assertEquals(
            DurableReadResult.Valid(listOf(s1, s2)),
            reloadedJournal.readScopesDetailed("uid-alice")
        )

        val k1 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.CONVERSATION, "bad/1")
        val k2 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.MESSAGE, "bad/2")
        mapStore.saveMappings("uid-alice", mapOf(k1 to "valid-conv-1"))
        mapStore.saveMappings("uid-alice", mapOf(k1 to "valid-conv-1", k2 to "valid-msg-2"))
        assertTrue(mapStore.backupFileForUid("uid-alice").exists())

        val reloadedMap = AtomicFileMigrationIdMapStore(storageDir)
        assertEquals(
            DurableReadResult.Valid(mapOf(k1 to "valid-conv-1", k2 to "valid-msg-2")),
            reloadedMap.readMappingsDetailed("uid-alice")
        )
    }

    @Test
    fun `R3 corrupt primary journal or ID map recovers safely from valid backup`() {
        val s1 = CloudReconciliationScope.DeleteConversation("conv-backup-ok")
        val s2 = CloudReconciliationScope.DeleteAllCloudData

        val corruptionPayloads = listOf(
            "garbage_truncated" to "NOT_A_HEADER\n@@@broken\u0000",
            "header_only" to "${AtomicFilePendingReconciliationStore.HEADER_V1}\n"
        )

        for ((caseName, corruptPayload) in corruptionPayloads) {
            val dir = File(tempFolder.root, "read_safety_r3_$caseName")
            val store = AtomicFilePendingReconciliationStore(dir)
            store.saveScopes("uid-alice", listOf(s1))
            store.saveScopes("uid-alice", listOf(s1, s2))

            val primary = store.fileForUid("uid-alice")
            val backup = store.backupFileForUid("uid-alice")
            val backupBytesBefore = backup.readBytes()
            primary.writeText(corruptPayload, StandardCharsets.UTF_8)

            val freshStore = AtomicFilePendingReconciliationStore(dir)
            val result = freshStore.readScopesDetailed("uid-alice")
            assertEquals("Case $caseName must recover from .bak", DurableReadResult.RecoveredFromBackup(listOf(s1)), result)
            assertTrue("Backup file must remain intact after recovery ($caseName)", backup.exists())
            assertArrayEquals(backupBytesBefore, backup.readBytes())
            assertArrayEquals(
                "Recovered backup bytes should be promoted back to primary ($caseName)",
                backupBytesBefore,
                primary.readBytes()
            )
            assertEquals(
                "Subsequent read after promotion should be Valid ($caseName)",
                DurableReadResult.Valid(listOf(s1)),
                freshStore.readScopesDetailed("uid-alice")
            )
        }

        // Unknown/unparseable lines with a valid HEADER_V1 are skipped forward-compatibly
        val fwdDir = File(tempFolder.root, "read_safety_r3_forward_compat")
        val fwdStore = AtomicFilePendingReconciliationStore(fwdDir)
        fwdStore.saveScopes("uid-alice", listOf(s1))
        fwdStore.fileForUid("uid-alice").writeText(
            "${AtomicFilePendingReconciliationStore.HEADER_V1}\n${s2.serialize()}\nv1|del_conv|extra|bad\n",
            StandardCharsets.UTF_8
        )
        assertEquals(
            DurableReadResult.Valid(listOf(s2)),
            AtomicFilePendingReconciliationStore(fwdDir).readScopesDetailed("uid-alice")
        )

        // Also verify AtomicFileMigrationIdMapStore recovers from valid .bak when primary is corrupt
        val mapDir = File(tempFolder.root, "read_safety_r3_map")
        val mapStore = AtomicFileMigrationIdMapStore(mapDir)
        val k1 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.CONVERSATION, "bad/conv")
        val k2 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.MESSAGE, "bad/msg")
        mapStore.saveMappings("uid-alice", mapOf(k1 to "mapped-conv-1"))
        mapStore.saveMappings("uid-alice", mapOf(k1 to "mapped-conv-1", k2 to "mapped-msg-2"))
        mapStore.fileForUid("uid-alice").writeText("CORRUPT_MAP\nbad", StandardCharsets.UTF_8)

        val freshMapStore = AtomicFileMigrationIdMapStore(mapDir)
        assertEquals(
            DurableReadResult.RecoveredFromBackup(mapOf(k1 to "mapped-conv-1")),
            freshMapStore.readMappingsDetailed("uid-alice")
        )
        assertEquals(
            DurableReadResult.Valid(mapOf(k1 to "mapped-conv-1")),
            freshMapStore.readMappingsDetailed("uid-alice")
        )
    }

    @Test
    fun `R4 absent primary file recovers safely from valid backup`() {
        val dir = File(tempFolder.root, "read_safety_r4_absent_primary")
        val journalStore = AtomicFilePendingReconciliationStore(dir)
        val s1 = CloudReconciliationScope.LocalToCloudMigration
        val s2 = CloudReconciliationScope.DeleteMemoryFact("fact-7")
        journalStore.saveScopes("uid-alice", listOf(s1))
        journalStore.saveScopes("uid-alice", listOf(s1, s2))

        val primary = journalStore.fileForUid("uid-alice")
        val backup = journalStore.backupFileForUid("uid-alice")
        val backupBytes = backup.readBytes()
        assertTrue(primary.delete())
        assertFalse(primary.exists())

        val freshJournal = AtomicFilePendingReconciliationStore(dir)
        assertEquals(
            DurableReadResult.RecoveredFromBackup(listOf(s1)),
            freshJournal.readScopesDetailed("uid-alice")
        )
        assertTrue("Primary file should be restored from backup", primary.exists())
        assertArrayEquals(backupBytes, primary.readBytes())
        assertTrue(backup.exists())
        assertEquals(DurableReadResult.Valid(listOf(s1)), freshJournal.readScopesDetailed("uid-alice"))

        // Same guarantee for migration ID map store
        val mapStore = AtomicFileMigrationIdMapStore(dir)
        val k1 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.MEMORY_FACT, "fact:bad")
        val k2 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.MEMORY_FACT, "fact:bad2")
        mapStore.saveMappings("uid-alice", mapOf(k1 to "mapped-fact-1"))
        mapStore.saveMappings("uid-alice", mapOf(k1 to "mapped-fact-1", k2 to "mapped-fact-2"))
        assertTrue(mapStore.fileForUid("uid-alice").delete())

        val freshMap = AtomicFileMigrationIdMapStore(dir)
        assertEquals(
            DurableReadResult.RecoveredFromBackup(mapOf(k1 to "mapped-fact-1")),
            freshMap.readMappingsDetailed("uid-alice")
        )
        assertTrue(mapStore.fileForUid("uid-alice").exists())
    }

    @Test
    fun `R5 all copies corrupt throws explicit error preserves all files and blocks writes and SYNCED`() {
        val dir = File(tempFolder.root, "read_safety_r5_all_corrupt")
        val store = AtomicFilePendingReconciliationStore(dir)
        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.DeleteConversation("conv-2")
        store.saveScopes("uid-alice", listOf(s1))
        store.saveScopes("uid-alice", listOf(s1, s2))

        val primary = store.fileForUid("uid-alice")
        val backup = store.backupFileForUid("uid-alice")
        val tmp = store.tempFileForUid("uid-alice")
        val primaryBytes = "BAD_PRIMARY\n123".toByteArray(StandardCharsets.UTF_8)
        val backupBytes = "BAD_BACKUP\n456".toByteArray(StandardCharsets.UTF_8)
        val tmpBytes = "BAD_TMP\n789".toByteArray(StandardCharsets.UTF_8)
        primary.writeBytes(primaryBytes)
        backup.writeBytes(backupBytes)
        tmp.writeBytes(tmpBytes)

        var storeError: SyncPersistenceCorruptException? = null
        try {
            store.loadScopes("uid-alice")
        } catch (e: SyncPersistenceCorruptException) {
            storeError = e
        }
        assertNotNull("All corrupt copies must throw SyncPersistenceCorruptException", storeError)
        assertEquals(SyncPersistenceErrorKind.CORRUPT_DATA, storeError!!.kind)

        // Non-quarantinable store keeps throwing, blocks writes/sync, and blocks SYNCED
        val nonQuarantinableStore = object : PendingReconciliationStore by store {
            override fun quarantineCorrupt(uid: String): Boolean = false
        }
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, nonQuarantinableStore)
        var restoreError: SyncPersistenceCorruptException? = null
        try {
            journal.restoreForSession("uid-alice")
        } catch (e: SyncPersistenceCorruptException) {
            restoreError = e
        }
        assertNotNull(restoreError)
        assertTrue(journal.isJournalUnreadable("uid-alice"))
        assertTrue(tracker.hasJournalPersistenceError)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // Authoritative server snapshot MUST NOT clear journal persistence error into SYNCED
        tracker.onSnapshotMetadata(hasPendingWrites = false, isFromCache = false)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // New preventive write must be blocked without touching Firebase or overwriting disk
        var writeBlocked = false
        try {
            journal.beginPreventiveWrite("uid-alice", CloudReconciliationScope.DeleteAllCloudData)
        } catch (_: SyncPersistenceCorruptException) {
            writeBlocked = true
        }
        assertTrue(writeBlocked)
        assertEquals(0, tracker.pendingWriteCount)
        assertEquals(0, journal.inFlightCount)

        // syncAfterReconciled must refuse to clear or overwrite corrupt files
        var syncBlocked = false
        try {
            journal.syncAfterReconciled("uid-alice")
        } catch (_: SyncPersistenceReadException) {
            syncBlocked = true
        }
        assertTrue(syncBlocked)

        // All 3 files remain byte-for-byte identical on disk when not quarantined
        assertArrayEquals(primaryBytes, primary.readBytes())
        assertArrayEquals(backupBytes, backup.readBytes())
        assertArrayEquals(tmpBytes, tmp.readBytes())

        // With real AtomicFilePendingReconciliationStore, restore quarantines corrupt files cleanly
        // into *.corrupt.* preserving bytes and recovers the session without permanent lock-out.
        val recoveredTracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val recoveredJournal = PendingReconciliationJournal(recoveredTracker, store)
        recoveredJournal.restoreForSession("uid-alice")
        assertFalse(recoveredJournal.isJournalUnreadable("uid-alice"))
        assertFalse(recoveredTracker.hasJournalPersistenceError)
        assertFalse(primary.exists())
        assertFalse(backup.exists())
        assertFalse(tmp.exists())
        val quarantinedFiles = dir.listFiles().orEmpty().filter { ".corrupt." in it.name }
        assertEquals(3, quarantinedFiles.size)
        assertTrue(quarantinedFiles.any { it.readBytes().contentEquals(primaryBytes) })
        assertTrue(quarantinedFiles.any { it.readBytes().contentEquals(backupBytes) })
        assertTrue(quarantinedFiles.any { it.readBytes().contentEquals(tmpBytes) })
        val postRecoveryToken = recoveredJournal.beginPreventiveWrite("uid-alice", s1)
        assertTrue(postRecoveryToken.id > 0L)

        // Forward compatibility: unknown scope lines inside a valid HEADER_V1 file are skipped cleanly
        val partialDir = File(tempFolder.root, "read_safety_r5_partial")
        val partialStore = AtomicFilePendingReconciliationStore(partialDir)
        partialDir.mkdirs()
        val partialFile = partialStore.fileForUid("uid-alice")
        val partialPayload = "${AtomicFilePendingReconciliationStore.HEADER_V1}\n${s1.serialize()}\nv1|unknown_type|broken\n"
            .toByteArray(StandardCharsets.UTF_8)
        partialFile.writeBytes(partialPayload)
        assertEquals(listOf(s1), partialStore.loadScopes("uid-alice"))
    }

    @Test
    fun `R6 IOException during read leaves existing disk data intact and recovers when IO resumes`() {
        // (a) Non-regular file at primary path (directory) deterministically triggers IO_ERROR even under root
        val dirCase = File(tempFolder.root, "read_safety_r6_dir_collision")
        val dirStore = AtomicFilePendingReconciliationStore(dirCase)
        val primaryAsDir = dirStore.fileForUid("uid-alice")
        assertTrue(primaryAsDir.mkdirs())
        val sentinelChild = File(primaryAsDir, "keep.txt").apply { writeText("keep", StandardCharsets.UTF_8) }

        var dirError: SyncPersistenceReadException? = null
        try {
            dirStore.loadScopes("uid-alice")
        } catch (e: SyncPersistenceReadException) {
            dirError = e
        }
        assertNotNull(dirError)
        assertEquals(SyncPersistenceErrorKind.IO_ERROR, dirError!!.kind)
        assertTrue(primaryAsDir.isDirectory)
        assertEquals("keep", sentinelChild.readText(StandardCharsets.UTF_8))

        // (b) Transient IOException on read preserves real persisted journal bytes and recovers cleanly
        val realDir = File(tempFolder.root, "read_safety_r6_transient_eio")
        val realStore = AtomicFilePendingReconciliationStore(realDir)
        val pendingScope = CloudReconciliationScope.DeleteConversation("conv-keep-safe")
        realStore.saveScopes("uid-alice", listOf(pendingScope))
        val realFile = realStore.fileForUid("uid-alice")
        val originalBytes = realFile.readBytes()

        var failReads = true
        val flakyStore = object : PendingReconciliationStore {
            override fun loadScopes(uid: String): List<CloudReconciliationScope> {
                if (failReads) throw IOException("simulated EIO")
                return realStore.loadScopes(uid)
            }
            override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) =
                realStore.saveScopes(uid, scopes)
            override fun clear(uid: String) = realStore.clear(uid)
        }

        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, flakyStore)

        var restoreThrew = false
        try {
            journal.restoreForSession("uid-alice")
        } catch (_: IOException) {
            restoreThrew = true
        }
        assertTrue(restoreThrew)
        assertTrue(journal.isJournalUnreadable("uid-alice"))
        assertTrue(tracker.hasJournalPersistenceError)
        tracker.onSnapshotMetadata(hasPendingWrites = false, isFromCache = false)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        var writeThrew = false
        try {
            journal.beginPreventiveWrite("uid-alice", CloudReconciliationScope.DeleteMemoryFact("f1"))
        } catch (_: IOException) {
            writeThrew = true
        }
        assertTrue(writeThrew)

        var clearThrew = false
        try {
            journal.syncAfterReconciled("uid-alice")
        } catch (_: SyncPersistenceReadException) {
            clearThrew = true
        }
        assertTrue(clearThrew)
        assertArrayEquals(originalBytes, realFile.readBytes())

        // Once the transient I/O error resolves, ensureRestoredForSession retries and recovers the scope
        failReads = false
        journal.ensureRestoredForSession("uid-alice")
        assertFalse(journal.isJournalUnreadable("uid-alice"))
        assertFalse(tracker.hasJournalPersistenceError)
        assertEquals(
            listOf(pendingScope),
            tracker.pendingReconciliationRequirements.map { it.scope }
        )
        assertEquals(CloudSyncStatus.SYNCING, tracker.status.value)
        assertArrayEquals(originalBytes, realFile.readBytes())
    }

    @Test
    fun `R7 interrupted write scenarios recover safely and never promote uncommitted tmp alone`() {
        val s1 = CloudReconciliationScope.DeleteConversation("conv-stable")
        val s2 = CloudReconciliationScope.SaveMessage("conv-stable", "msg-new", 555L)

        // (a) Primary valid + .bak valid + truncated .tmp -> returns Valid and cleans orphan .tmp AFTER verification
        val dirA = File(tempFolder.root, "read_safety_r7_a")
        val storeA = AtomicFilePendingReconciliationStore(dirA)
        storeA.saveScopes("uid-alice", listOf(s1))
        storeA.saveScopes("uid-alice", listOf(s1, s2))
        val tmpA = storeA.tempFileForUid("uid-alice")
        tmpA.writeText("${AtomicFilePendingReconciliationStore.HEADER_V1}\nv1|save_msg|trunc", StandardCharsets.UTF_8)

        assertEquals(DurableReadResult.Valid(listOf(s1, s2)), storeA.readScopesDetailed("uid-alice"))
        assertFalse("Orphan .tmp should be cleaned only after primary passes validation", tmpA.exists())
        assertTrue(storeA.backupFileForUid("uid-alice").exists())

        // (b) Primary truncated mid-swap + valid .bak + truncated .tmp -> recovers from .bak, promotes, cleans .tmp
        val dirB = File(tempFolder.root, "read_safety_r7_b")
        val storeB = AtomicFilePendingReconciliationStore(dirB)
        storeB.saveScopes("uid-alice", listOf(s1))
        storeB.saveScopes("uid-alice", listOf(s1, s2))
        storeB.fileForUid("uid-alice").writeBytes(ByteArray(0)) // 0-byte truncated primary
        val tmpB = storeB.tempFileForUid("uid-alice")
        tmpB.writeText("HALF_WRITTEN_TMP", StandardCharsets.UTF_8)

        assertEquals(DurableReadResult.RecoveredFromBackup(listOf(s1)), storeB.readScopesDetailed("uid-alice"))
        assertFalse(tmpB.exists())
        assertEquals(DurableReadResult.Valid(listOf(s1)), storeB.readScopesDetailed("uid-alice"))

        // (c) First write interrupted before rename: ONLY .tmp exists (even with valid-looking line)
        // Must NOT blindly promote uncommitted .tmp and must NOT treat journal as legitimately empty.
        val dirC = File(tempFolder.root, "read_safety_r7_c")
        dirC.mkdirs()
        val storeC = AtomicFilePendingReconciliationStore(dirC)
        val tmpC = storeC.tempFileForUid("uid-alice")
        val tmpCBytes = "${AtomicFilePendingReconciliationStore.HEADER_V1}\n${s1.serialize()}\n"
            .toByteArray(StandardCharsets.UTF_8)
        tmpC.writeBytes(tmpCBytes)
        assertFalse(storeC.fileForUid("uid-alice").exists())
        assertFalse(storeC.backupFileForUid("uid-alice").exists())

        var onlyTmpError: SyncPersistenceCorruptException? = null
        try {
            storeC.readScopesDetailed("uid-alice")
        } catch (e: SyncPersistenceCorruptException) {
            onlyTmpError = e
        }
        assertNotNull("Uncommitted .tmp alone must throw SyncPersistenceCorruptException", onlyTmpError)
        assertTrue("Uncommitted .tmp must remain preserved on disk", tmpC.exists())
        assertArrayEquals(tmpCBytes, tmpC.readBytes())
    }

    @Test
    fun `R8 legacy SharedPreferences migration stays compatible and preserves legacy data on corruption`() {
        val sPrimary = CloudReconciliationScope.DeleteConversation("conv-primary")
        val sLegacy = CloudReconciliationScope.DeleteMemoryFact("fact-legacy")

        // (a) Normal merge clears legacy only AFTER durable primary save succeeds
        val dirOk = File(tempFolder.root, "read_safety_r8_ok")
        val primaryOk = AtomicFilePendingReconciliationStore(dirOk)
        primaryOk.saveScopes("uid-alice", listOf(sPrimary))
        var legacyClearedCount = 0
        val legacyMap = mutableMapOf("uid-alice" to listOf(sLegacy))
        val migratingOk = MigratingPendingReconciliationStore(
            primary = primaryOk,
            loadLegacyScopes = { uid -> legacyMap[uid].orEmpty() },
            clearLegacyScopes = { uid ->
                // Assert merged payload is already durable on disk BEFORE legacy clear runs
                assertEquals(listOf(sPrimary, sLegacy), AtomicFilePendingReconciliationStore(dirOk).loadScopes(uid))
                legacyMap.remove(uid)
                legacyClearedCount += 1
            }
        )
        assertEquals(listOf(sPrimary, sLegacy), migratingOk.loadScopes("uid-alice"))
        assertEquals(1, legacyClearedCount)
        assertFalse(legacyMap.containsKey("uid-alice"))

        // (b) Corrupt primary journal propagates exception and does NOT clear or read-away legacy data
        val dirCorrupt = File(tempFolder.root, "read_safety_r8_corrupt_primary")
        dirCorrupt.mkdirs()
        val primaryCorrupt = AtomicFilePendingReconciliationStore(dirCorrupt)
        val corruptBytes = "CORRUPT_HEADER\nbad".toByteArray(StandardCharsets.UTF_8)
        primaryCorrupt.fileForUid("uid-alice").writeBytes(corruptBytes)
        var legacyClearedOnCorrupt = false
        val migratingCorrupt = MigratingPendingReconciliationStore(
            primary = primaryCorrupt,
            loadLegacyScopes = { listOf(sLegacy) },
            clearLegacyScopes = { legacyClearedOnCorrupt = true }
        )
        var threwCorrupt = false
        try {
            migratingCorrupt.loadScopes("uid-alice")
        } catch (_: SyncPersistenceCorruptException) {
            threwCorrupt = true
        }
        assertTrue(threwCorrupt)
        assertFalse("Legacy SharedPreferences must NOT be deleted when primary is corrupt", legacyClearedOnCorrupt)
        assertArrayEquals(corruptBytes, primaryCorrupt.fileForUid("uid-alice").readBytes())

        // (c) Malformed legacy SharedPreferences payload propagates exception without clearing legacy or overwriting primary
        val dirBadLegacy = File(tempFolder.root, "read_safety_r8_corrupt_legacy")
        val primaryGood = AtomicFilePendingReconciliationStore(dirBadLegacy)
        primaryGood.saveScopes("uid-alice", listOf(sPrimary))
        val primaryBefore = primaryGood.fileForUid("uid-alice").readBytes()
        var legacyClearedOnBadLegacy = false
        val migratingBadLegacy = MigratingPendingReconciliationStore(
            primary = primaryGood,
            loadLegacyScopes = { throw SyncPersistenceCorruptException("Malformed legacy SharedPreferences entry") },
            clearLegacyScopes = { legacyClearedOnBadLegacy = true }
        )
        var threwBadLegacy = false
        try {
            migratingBadLegacy.loadScopes("uid-alice")
        } catch (_: SyncPersistenceCorruptException) {
            threwBadLegacy = true
        }
        assertTrue(threwBadLegacy)
        assertFalse(legacyClearedOnBadLegacy)
        assertArrayEquals(primaryBefore, primaryGood.fileForUid("uid-alice").readBytes())
    }

    @Test
    fun `R9 user isolation prevents one corrupt journal from affecting another user`() {
        val dir = File(tempFolder.root, "read_safety_r9_isolation")
        val store = AtomicFilePendingReconciliationStore(dir)
        val aliceScope = CloudReconciliationScope.DeleteConversation("alice-conv")
        val bobScope = CloudReconciliationScope.DeleteConversation("bob-conv")

        store.saveScopes("uid-alice", listOf(aliceScope))
        store.saveScopes("uid-alice", listOf(aliceScope, CloudReconciliationScope.DeleteAllCloudData))
        store.saveScopes("uid-bob", listOf(bobScope))

        // Corrupt BOTH primary and backup for Alice only
        val alicePrimary = store.fileForUid("uid-alice")
        val aliceBackup = store.backupFileForUid("uid-alice")
        val aliceCorruptBytes = "ALICE_CORRUPT".toByteArray(StandardCharsets.UTF_8)
        alicePrimary.writeBytes(aliceCorruptBytes)
        aliceBackup.writeBytes(aliceCorruptBytes)

        val nonQuarantinableStore = object : PendingReconciliationStore by store {
            override fun quarantineCorrupt(uid: String): Boolean = false
        }
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, nonQuarantinableStore)

        var aliceFailed = false
        try {
            journal.restoreForSession("uid-alice")
        } catch (_: SyncPersistenceCorruptException) {
            aliceFailed = true
        }
        assertTrue(aliceFailed)
        assertTrue(journal.isJournalUnreadable("uid-alice"))
        assertTrue(tracker.hasJournalPersistenceError)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // Switching to Bob clears Alice's session error; Bob reads, writes, completes, and reaches SYNCED
        assertEquals(DurableReadResult.Valid(listOf(bobScope)), store.readScopesDetailed("uid-bob"))
        tracker.switchSession("uid-bob")
        assertFalse(tracker.hasJournalPersistenceError)
        journal.restoreForSession("uid-bob")
        assertFalse(journal.isJournalUnreadable("uid-bob"))
        assertEquals(listOf(bobScope), tracker.pendingReconciliationRequirements.map { it.scope })

        val bobNewScope = CloudReconciliationScope.DeleteMemoryFact("bob-fact")
        val bobTok = journal.beginPreventiveWrite("uid-bob", bobNewScope)
        journal.completeSuccess(bobTok, isSessionActive = true)
        tracker.pendingReconciliationRequirements.forEach { tracker.markReconciled(it.id, "uid-bob") }
        journal.syncAfterReconciled("uid-bob")
        tracker.onSnapshotMetadata(hasPendingWrites = false, isFromCache = false)
        assertEquals(CloudSyncStatus.SYNCED, tracker.status.value)
        assertEquals(DurableReadResult.Absent, store.readScopesDetailed("uid-bob"))

        // Alice's corrupt files were NEVER touched or deleted by Bob's session
        assertArrayEquals(aliceCorruptBytes, alicePrimary.readBytes())
        assertArrayEquals(aliceCorruptBytes, aliceBackup.readBytes())
        assertTrue(journal.isJournalUnreadable("uid-alice"))

        // Quarantining Alice's corrupt files ALSO leaves Bob's files completely untouched
        store.saveScopes("uid-bob", listOf(bobScope))
        val aliceQuarantineTracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val aliceQuarantineJournal = PendingReconciliationJournal(aliceQuarantineTracker, store)
        aliceQuarantineJournal.restoreForSession("uid-alice")
        assertFalse(aliceQuarantineJournal.isJournalUnreadable("uid-alice"))
        assertEquals(DurableReadResult.Valid(listOf(bobScope)), store.readScopesDetailed("uid-bob"))
    }

    @Test
    fun `R10 corrupt or unreadable migration ID map never allocates a replacement UUID`() = runTest {
        val dir = File(tempFolder.root, "read_safety_r10_corrupt_map")
        val mapStore = AtomicFileMigrationIdMapStore(dir)
        val initialResolver = StableMigrationIdResolver(
            uid = "uid-alice",
            store = mapStore,
            idGenerator = { "mapped-orig-1" }
        )
        assertEquals("mapped-orig-1", initialResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv:1"))

        val mapFile = mapStore.fileForUid("uid-alice")
        val corruptBytes = "${AtomicFileMigrationIdMapStore.HEADER_V1}\nconv|not_a_sha|invalid/id\n"
            .toByteArray(StandardCharsets.UTF_8)
        mapFile.writeBytes(corruptBytes)
        mapStore.backupFileForUid("uid-alice").delete()

        var generatedCount = 0
        val corruptResolver = StableMigrationIdResolver(
            uid = "uid-alice",
            store = mapStore,
            idGenerator = {
                generatedCount += 1
                "unexpected-new-uuid-$generatedCount"
            }
        )

        fun assertThrowsCorrupt(block: () -> Unit) {
            var caught: SyncPersistenceCorruptException? = null
            try {
                block()
            } catch (e: SyncPersistenceCorruptException) {
                caught = e
            }
            assertNotNull("Expected SyncPersistenceCorruptException", caught)
        }

        assertThrowsCorrupt { corruptResolver.ensureLoaded() }
        assertThrowsCorrupt { corruptResolver.lookupExisting(MigrationEntityKind.CONVERSATION, "bad/conv:1") }
        assertThrowsCorrupt { corruptResolver.lookupOrOriginal(MigrationEntityKind.CONVERSATION, "bad/conv:1") }
        assertThrowsCorrupt { corruptResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv:1") }
        assertThrowsCorrupt { corruptResolver.prepareMappings(listOf("bad/conv:1"), listOf("bad/msg:1"), emptyList()) }

        assertEquals("idGenerator MUST NEVER be called when map is corrupt", 0, generatedCount)
        assertTrue(corruptResolver.isCorruptOrUnreadable)
        assertNotNull(corruptResolver.lastReadError)
        assertArrayEquals("Corrupt map file must stay byte-for-byte intact", corruptBytes, mapFile.readBytes())

        var clearBlocked = false
        try {
            corruptResolver.clear()
        } catch (_: SyncPersistenceReadException) {
            clearBlocked = true
        }
        assertTrue("clear() must refuse to delete a corrupt/unreadable map", clearBlocked)
        assertArrayEquals(corruptBytes, mapFile.readBytes())

        // Reconciler keeps migration pending and never clears Room when map is corrupt
        var roomCleared = false
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val req = requireNotNull(
            tracker.registerRestoredReconciliation(
                CloudReconciliationScope.LocalToCloudMigration,
                "uid-alice"
            )
        )
        val outcome = CloudOperationReconciler.verifyAndApplyToTracker(tracker, req, { true }) {
            try {
                corruptResolver.ensureLoaded()
                roomCleared = true
                ReconciliationOutcome.Reconciled
            } catch (e: IOException) {
                ReconciliationOutcome.Failed(error = e, isPermissionError = false)
            }
        }
        assertTrue(outcome is ReconciliationOutcome.Failed)
        assertFalse(roomCleared)
        assertTrue(tracker.hasPendingReconciliations.value)
        assertEquals(0, generatedCount)

        // Transient IOException on MigrationIdMapStore also never invokes idGenerator and recovers cleanly
        val transientDir = File(tempFolder.root, "read_safety_r10_transient_map")
        val realMapStore = AtomicFileMigrationIdMapStore(transientDir)
        StableMigrationIdResolver("uid-alice", realMapStore, idGenerator = { "mapped-orig-1" })
            .resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv:1")
        var failMapRead = true
        val flakyMapStore = object : MigrationIdMapStore {
            override fun loadMappings(uid: String): Map<String, String> {
                if (failMapRead) throw IOException("simulated map EIO")
                return realMapStore.loadMappings(uid)
            }
            override fun saveMappings(uid: String, mappings: Map<String, String>) =
                realMapStore.saveMappings(uid, mappings)
            override fun clear(uid: String) = realMapStore.clear(uid)
        }
        var transientGenCount = 0
        val transientResolver = StableMigrationIdResolver(
            uid = "uid-alice",
            store = flakyMapStore,
            idGenerator = {
                transientGenCount += 1
                "should-not-allocate-$transientGenCount"
            }
        )
        var threwIo = false
        try {
            transientResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv:1")
        } catch (_: IOException) {
            threwIo = true
        }
        assertTrue(threwIo)
        assertEquals(0, transientGenCount)
        assertTrue(transientResolver.isCorruptOrUnreadable)

        failMapRead = false
        assertEquals("mapped-orig-1", transientResolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv:1"))
        assertEquals(0, transientGenCount)
        assertFalse(transientResolver.isCorruptOrUnreadable)

        // Conflicting duplicate keys inside a single mapping file must be rejected as corrupt
        val dupDir = File(tempFolder.root, "read_safety_r10_dup_key")
        dupDir.mkdirs()
        val dupStore = AtomicFileMigrationIdMapStore(dupDir)
        val key = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.CONVERSATION, "bad/conv:dup")
        val dupPayload = "${AtomicFileMigrationIdMapStore.HEADER_V1}\n$key|valid-id-1\n$key|valid-id-2\n"
            .toByteArray(StandardCharsets.UTF_8)
        dupStore.fileForUid("uid-alice").writeBytes(dupPayload)
        var dupRejected = false
        try {
            dupStore.loadMappings("uid-alice")
        } catch (_: SyncPersistenceCorruptException) {
            dupRejected = true
        }
        assertTrue("Conflicting duplicate keys must be rejected as corrupt", dupRejected)
        assertArrayEquals(dupPayload, dupStore.fileForUid("uid-alice").readBytes())
    }
}
