package com.example

import com.example.data.repository.AtomicFileMigrationIdMapStore
import com.example.data.repository.AtomicFilePendingReconciliationStore
import com.example.data.repository.CloudReconciliationScope
import com.example.data.repository.CloudSyncStateTracker
import com.example.data.repository.DefaultDurableFileSystem
import com.example.data.repository.DurableFileSystem
import com.example.data.repository.DurableReadResult
import com.example.data.repository.FileProbeResult
import com.example.data.repository.MigratingPendingReconciliationStore
import com.example.data.repository.MigrationEntityKind
import com.example.data.repository.PendingReconciliationJournal
import com.example.data.repository.StableMigrationIdResolver
import com.example.data.repository.SyncPersistenceAccessException
import com.example.data.repository.SyncPersistenceCorruptException
import com.example.data.repository.SyncPersistenceErrorKind
import com.example.data.repository.SyncPersistenceReadException
import com.example.ui.components.CloudSyncStatus
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException
import java.nio.charset.StandardCharsets

/**
 * Mandatory deterministic unit tests (S1–S10) verifying:
 * 1. Explicit differentiation between confirmed-absent, valid, corrupt, inaccessible, and I/O
 *    probe failure states (without relying on `File.exists()` or OS `chmod` under `root`).
 * 2. Strict refusal to overwrite or delete corrupt or inaccessible durable files while preserving
 *    both original files and existing backups byte-for-byte intact.
 * 3. Safe write ordering (`tmp` fsync -> `.bak` fsync + rename + dir sync -> primary rename + dir
 *    sync) and explicit failure propagation on simulated write interruptions.
 */
class QelionPersistenceSafetyTest {

    @Rule
    @JvmField
    val tempFolder = TemporaryFolder()

    /**
     * Minimal delegating [DurableFileSystem] allowing deterministic fault injection and exact
     * operation-order recording independent of OS user privileges (works reliably under `root`).
     */
    private class FaultInjectingFileSystem(
        private val delegate: DurableFileSystem = DefaultDurableFileSystem
    ) : DurableFileSystem {
        val events = mutableListOf<String>()
        var writeCount = 0
        var createDirCount = 0
        var renameCount = 0
        var deleteCount = 0

        var probeOverride: ((File) -> FileProbeResult?)? = null
        var readOverride: ((File) -> ByteArray?)? = null
        var writeOverride: ((File, ByteArray) -> Boolean)? = null
        var createDirOverride: ((File) -> Boolean)? = null
        var renameOverride: ((File, File) -> Boolean?)? = null
        var deleteOverride: ((File) -> Boolean?)? = null

        override fun probe(file: File): FileProbeResult {
            val result = probeOverride?.invoke(file) ?: delegate.probe(file)
            events.add("probe:${file.name}:${result::class.simpleName}")
            return result
        }

        override fun readBytes(file: File): ByteArray {
            events.add("read:${file.name}")
            return readOverride?.invoke(file) ?: delegate.readBytes(file)
        }

        override fun writeBytesSynced(file: File, bytes: ByteArray) {
            writeCount += 1
            events.add("write:${file.name}")
            if (writeOverride?.invoke(file, bytes) == true) return
            delegate.writeBytesSynced(file, bytes)
        }

        override fun createDirectories(directory: File) {
            createDirCount += 1
            events.add("mkdirs:${directory.name}")
            if (createDirOverride?.invoke(directory) == true) return
            delegate.createDirectories(directory)
        }

        override fun rename(source: File, target: File): Boolean {
            renameCount += 1
            events.add("rename:${source.name}->${target.name}")
            return renameOverride?.invoke(source, target) ?: delegate.rename(source, target)
        }

        override fun delete(file: File): Boolean {
            deleteCount += 1
            events.add("delete:${file.name}")
            return deleteOverride?.invoke(file) ?: delegate.delete(file)
        }
    }

    @Test
    fun `S1 confirmed absent file allows initial creation and blocks fresh write if backup or tmp exists`() {
        val dir = File(tempFolder.root, "safety_s1_absent")
        val fs = FaultInjectingFileSystem()
        val journalStore = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
        val mapStore = AtomicFileMigrationIdMapStore(dir, fileSystem = fs)

        assertEquals(DurableReadResult.Absent, journalStore.readScopesDetailed("uid-alice"))
        assertEquals(DurableReadResult.Absent, mapStore.readMappingsDetailed("uid-alice"))

        val s1 = CloudReconciliationScope.DeleteConversation("conv-first")
        journalStore.saveScopes("uid-alice", listOf(s1))
        assertEquals(DurableReadResult.Valid(listOf(s1)), journalStore.readScopesDetailed("uid-alice"))

        val k1 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.CONVERSATION, "bad/conv")
        mapStore.saveMappings("uid-alice", mapOf(k1 to "valid-id-1"))
        assertEquals(
            DurableReadResult.Valid(mapOf(k1 to "valid-id-1")),
            mapStore.readMappingsDetailed("uid-alice")
        )

        // Fresh creation MUST be refused when primary is absent but an unrecovered .bak exists
        val dirWithBak = File(tempFolder.root, "safety_s1_unrecovered_bak")
        val storeBak = AtomicFilePendingReconciliationStore(dirWithBak)
        val s2 = CloudReconciliationScope.DeleteAllCloudData
        storeBak.saveScopes("uid-alice", listOf(s1))
        storeBak.saveScopes("uid-alice", listOf(s1, s2))
        val bakBytes = storeBak.backupFileForUid("uid-alice").readBytes()
        assertTrue(storeBak.fileForUid("uid-alice").delete())

        var threwBak = false
        try {
            storeBak.saveScopes("uid-alice", listOf(s2))
        } catch (_: SyncPersistenceCorruptException) {
            threwBak = true
        }
        assertTrue("Must refuse fresh creation while unrecovered .bak exists", threwBak)
        assertFalse(storeBak.fileForUid("uid-alice").exists())
        assertArrayEquals(bakBytes, storeBak.backupFileForUid("uid-alice").readBytes())

        // Fresh creation MUST be refused when primary is absent and an uncommitted .tmp exists
        val dirWithTmp = File(tempFolder.root, "safety_s1_uncommitted_tmp").apply { mkdirs() }
        val storeTmp = AtomicFilePendingReconciliationStore(dirWithTmp)
        val tmpFile = storeTmp.tempFileForUid("uid-alice")
        val tmpBytes = "${AtomicFilePendingReconciliationStore.HEADER_V1}\n${s1.serialize()}\n"
            .toByteArray(StandardCharsets.UTF_8)
        tmpFile.writeBytes(tmpBytes)

        var threwTmp = false
        try {
            storeTmp.saveScopes("uid-alice", listOf(s2))
        } catch (_: SyncPersistenceCorruptException) {
            threwTmp = true
        }
        assertTrue("Must refuse fresh creation while uncommitted .tmp exists", threwTmp)
        assertFalse(storeTmp.fileForUid("uid-alice").exists())
        assertArrayEquals(tmpBytes, tmpFile.readBytes())
    }

    @Test
    fun `S2 valid existing file allows update in strict safe order preserving prior backup`() {
        val dir = File(tempFolder.root, "safety_s2_valid_update")
        val fs = FaultInjectingFileSystem()
        val syncEvents = mutableListOf<String>()
        val store = AtomicFilePendingReconciliationStore(
            directory = dir,
            syncDirectory = { syncEvents.add("dir_fsync"); fs.events.add("dir_fsync") },
            fileSystem = fs
        )

        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.SaveMessage("conv-1", "msg-2", 9001L)
        store.saveScopes("uid-alice", listOf(s1))
        val v1Bytes = store.fileForUid("uid-alice").readBytes()

        fs.events.clear()
        store.saveScopes("uid-alice", listOf(s1, s2))

        val baseName = store.fileForUid("uid-alice").name
        val readIdx = fs.events.indexOf("read:$baseName")
        val writeTmpIdx = fs.events.indexOf("write:$baseName.tmp")
        val writeBakTmpIdx = fs.events.indexOf("write:$baseName.bak.tmp")
        val renameBakIdx = fs.events.indexOf("rename:$baseName.bak.tmp->$baseName.bak")
        val renamePrimaryIdx = fs.events.indexOf("rename:$baseName.tmp->$baseName")
        val firstDirSyncIdx = fs.events.indexOf("dir_fsync")
        val lastDirSyncIdx = fs.events.lastIndexOf("dir_fsync")

        assertTrue("Existing primary must be read/validated before any write", readIdx in 0 until writeTmpIdx)
        assertTrue("New payload .tmp must be synced before updating .bak", writeTmpIdx < writeBakTmpIdx)
        assertTrue(".bak.tmp must be written before renaming to .bak", writeBakTmpIdx < renameBakIdx)
        assertTrue("Parent dir must sync after .bak rename and before primary rename", renameBakIdx < firstDirSyncIdx && firstDirSyncIdx < renamePrimaryIdx)
        assertTrue("Parent dir must sync again after primary rename", renamePrimaryIdx < lastDirSyncIdx)

        assertEquals(DurableReadResult.Valid(listOf(s1, s2)), store.readScopesDetailed("uid-alice"))
        assertArrayEquals(v1Bytes, store.backupFileForUid("uid-alice").readBytes())
    }

    @Test
    fun `S3 corrupt existing file refuses overwrite and deletion directly and mid-session`() {
        val payloads = listOf(
            "invalid_header" to "WRONG_HEADER\nv1|del_all\n".toByteArray(StandardCharsets.UTF_8),
            "empty_bytes" to ByteArray(0),
            "header_only" to "${AtomicFilePendingReconciliationStore.HEADER_V1}\n".toByteArray(StandardCharsets.UTF_8),
            "invalid_utf8" to byteArrayOf(0xFF.toByte(), 0xFE.toByte(), 0x80.toByte(), 0xC0.toByte())
        )
        val newScope = CloudReconciliationScope.DeleteConversation("conv-new")

        for ((name, corruptBytes) in payloads) {
            val dir = File(tempFolder.root, "safety_s3_$name").apply { mkdirs() }
            val store = AtomicFilePendingReconciliationStore(dir)
            val primary = store.fileForUid("uid-alice")
            primary.writeBytes(corruptBytes)

            var saveErr: SyncPersistenceCorruptException? = null
            try {
                store.saveScopes("uid-alice", listOf(newScope))
            } catch (e: SyncPersistenceCorruptException) {
                saveErr = e
            }
            assertNotNull("saveScopes must refuse corrupt primary ($name)", saveErr)
            assertEquals(SyncPersistenceErrorKind.CORRUPT_DATA, saveErr!!.kind)

            var emptySaveErr: SyncPersistenceCorruptException? = null
            try {
                store.saveScopes("uid-alice", emptyList())
            } catch (e: SyncPersistenceCorruptException) {
                emptySaveErr = e
            }
            assertNotNull("saveScopes(emptyList) must refuse wiping corrupt primary ($name)", emptySaveErr)

            var clearErr: SyncPersistenceCorruptException? = null
            try {
                store.clear("uid-alice")
            } catch (e: SyncPersistenceCorruptException) {
                clearErr = e
            }
            assertNotNull("clear() must refuse deleting corrupt primary ($name)", clearErr)
            assertArrayEquals(corruptBytes, primary.readBytes())
        }

        // Forward compatibility: valid header with an unknown future scope line skips only unknown line
        val partialDir = File(tempFolder.root, "safety_s3_partial_line").apply { mkdirs() }
        val partialStore = AtomicFilePendingReconciliationStore(partialDir)
        partialStore.fileForUid("uid-alice").writeBytes(
            "${AtomicFilePendingReconciliationStore.HEADER_V1}\nv1|del_all\nv1|future_unknown|payload\n"
                .toByteArray(StandardCharsets.UTF_8)
        )
        assertEquals(
            DurableReadResult.Valid(listOf(CloudReconciliationScope.DeleteAllCloudData)),
            partialStore.readScopesDetailed("uid-alice")
        )

        // Migration ID map store also refuses overwriting/clearing corrupt primary directly
        val mapDir = File(tempFolder.root, "safety_s3_map").apply { mkdirs() }
        val mapStore = AtomicFileMigrationIdMapStore(mapDir)
        val corruptMapBytes = "CORRUPT_MAP_HEADER\nbad".toByteArray(StandardCharsets.UTF_8)
        mapStore.fileForUid("uid-alice").writeBytes(corruptMapBytes)
        val k1 = StableMigrationIdResolver.opaqueKey(MigrationEntityKind.CONVERSATION, "bad/1")
        var mapSaveRefused = false
        try {
            mapStore.saveMappings("uid-alice", mapOf(k1 to "valid-1"))
        } catch (_: SyncPersistenceCorruptException) {
            mapSaveRefused = true
        }
        assertTrue(mapSaveRefused)
        assertArrayEquals(corruptMapBytes, mapStore.fileForUid("uid-alice").readBytes())

        // Mid-session corruption (file was valid at startup restore, corrupted later before next write)
        val midDir = File(tempFolder.root, "safety_s3_mid_session")
        val midStore = AtomicFilePendingReconciliationStore(midDir)
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, midStore)
        journal.restoreForSession("uid-alice")
        journal.beginPreventiveWrite("uid-alice", CloudReconciliationScope.DeleteConversation("conv-init"))

        val midCorruptBytes = "MID_SESSION_CORRUPT".toByteArray(StandardCharsets.UTF_8)
        midStore.fileForUid("uid-alice").writeBytes(midCorruptBytes)

        var midWriteRefused = false
        try {
            journal.beginPreventiveWrite("uid-alice", CloudReconciliationScope.DeleteAllCloudData)
        } catch (_: SyncPersistenceCorruptException) {
            midWriteRefused = true
        }
        assertTrue(midWriteRefused)
        assertTrue(journal.isJournalUnreadable("uid-alice"))
        assertTrue(tracker.hasJournalPersistenceError)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)
        assertArrayEquals(midCorruptBytes, midStore.fileForUid("uid-alice").readBytes())
    }

    @Test
    fun `S4 inaccessible file or parent directory is never treated as absent`() {
        val dir = File(tempFolder.root, "safety_s4_inaccessible").apply { mkdirs() }
        val s1 = CloudReconciliationScope.DeleteConversation("conv-secret")
        val s2 = CloudReconciliationScope.DeleteAllCloudData
        val seedStore = AtomicFilePendingReconciliationStore(dir)
        seedStore.saveScopes("uid-alice", listOf(s1))
        seedStore.saveScopes("uid-alice", listOf(s1, s2)) // ensures valid .bak also exists

        val primary = seedStore.fileForUid("uid-alice")
        val backup = seedStore.backupFileForUid("uid-alice")
        val tmp = seedStore.tempFileForUid("uid-alice")
        val primaryBytes = primary.readBytes()
        val backupBytes = backup.readBytes()

        val eacces = SecurityException("simulated EACCES")

        // (a) probe(primary) returns Inaccessible -> never Absent and never silently rolls back to .bak
        val fsPrimaryDenied = FaultInjectingFileSystem().apply {
            probeOverride = { f -> if (f == primary) FileProbeResult.Inaccessible(eacces) else null }
        }
        val storePrimaryDenied = AtomicFilePendingReconciliationStore(dir, fileSystem = fsPrimaryDenied)
        assertThrowsAccess { storePrimaryDenied.readScopesDetailed("uid-alice") }
        assertThrowsAccess { storePrimaryDenied.loadScopes("uid-alice") }
        assertThrowsAccess { storePrimaryDenied.saveScopes("uid-alice", listOf(s1)) }
        assertThrowsAccess { storePrimaryDenied.clear("uid-alice") }
        assertEquals(0, fsPrimaryDenied.writeCount)

        // (b) probe(parent) returns Inaccessible -> never Absent
        val fsParentDenied = FaultInjectingFileSystem().apply {
            probeOverride = { f -> if (f == dir) FileProbeResult.Inaccessible(eacces) else null }
        }
        val storeParentDenied = AtomicFilePendingReconciliationStore(dir, fileSystem = fsParentDenied)
        assertThrowsAccess { storeParentDenied.readScopesDetailed("uid-alice") }
        assertThrowsAccess { storeParentDenied.saveScopes("uid-alice", listOf(s1)) }
        assertThrowsAccess { storeParentDenied.clear("uid-alice") }
        assertEquals(0, fsParentDenied.createDirCount)
        assertEquals(0, fsParentDenied.writeCount)

        // (c) probe(primary) says RegularFile, readBytes throws AccessException (e.g. mode 0000 / SELinux)
        val fsReadDenied = FaultInjectingFileSystem().apply {
            readOverride = { f ->
                if (f == primary) throw SyncPersistenceAccessException("EACCES on open", eacces) else null
            }
        }
        val storeReadDenied = AtomicFilePendingReconciliationStore(dir, fileSystem = fsReadDenied)
        assertThrowsAccess { storeReadDenied.readScopesDetailed("uid-alice") }
        assertThrowsAccess { storeReadDenied.saveScopes("uid-alice", listOf(s1)) }
        assertThrowsAccess { storeReadDenied.clear("uid-alice") }

        // (d) probe(bak) returns Inaccessible while primary is ConfirmedAbsent
        val fsBakDenied = FaultInjectingFileSystem().apply {
            probeOverride = { f ->
                when (f) {
                    primary -> FileProbeResult.ConfirmedAbsent
                    backup -> FileProbeResult.Inaccessible(eacces)
                    else -> null
                }
            }
        }
        val storeBakDenied = AtomicFilePendingReconciliationStore(dir, fileSystem = fsBakDenied)
        assertThrowsAccess { storeBakDenied.readScopesDetailed("uid-alice") }
        assertThrowsAccess { storeBakDenied.saveScopes("uid-alice", listOf(s1)) }
        assertThrowsAccess { storeBakDenied.clear("uid-alice") }

        // (e) probe(tmp) returns Inaccessible while primary and backup are ConfirmedAbsent
        val fsTmpDenied = FaultInjectingFileSystem().apply {
            probeOverride = { f ->
                when (f) {
                    primary, backup -> FileProbeResult.ConfirmedAbsent
                    tmp -> FileProbeResult.Inaccessible(eacces)
                    else -> null
                }
            }
        }
        val storeTmpDenied = AtomicFilePendingReconciliationStore(dir, fileSystem = fsTmpDenied)
        assertThrowsAccess { storeTmpDenied.readScopesDetailed("uid-alice") }
        assertThrowsAccess { storeTmpDenied.saveScopes("uid-alice", listOf(s1)) }

        assertArrayEquals(primaryBytes, primary.readBytes())
        assertArrayEquals(backupBytes, backup.readBytes())
    }

    @Test
    fun `S5 probe IO errors propagate with original cause and non-regular entries are not treated as absent`() {
        val dir = File(tempFolder.root, "safety_s5_probe_io").apply { mkdirs() }
        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.DeleteConversation("conv-2")
        val seedStore = AtomicFilePendingReconciliationStore(dir)
        seedStore.saveScopes("uid-alice", listOf(s1))
        seedStore.saveScopes("uid-alice", listOf(s1, s2))

        val primary = seedStore.fileForUid("uid-alice")
        val backup = seedStore.backupFileForUid("uid-alice")
        val tmp = seedStore.tempFileForUid("uid-alice")
        val eio = IOException("simulated EIO during stat")

        // probe(parent) IOError
        val fsParentIo = FaultInjectingFileSystem().apply {
            probeOverride = { f -> if (f == dir) FileProbeResult.IoError(eio) else null }
        }
        val errParent = assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsParentIo).loadScopes("uid-alice") }
        assertSame(eio, errParent.cause)
        assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsParentIo).saveScopes("uid-alice", listOf(s1)) }
        assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsParentIo).clear("uid-alice") }

        // probe(primary) IOError (even with valid .bak present, must propagate error)
        val fsPrimaryIo = FaultInjectingFileSystem().apply {
            probeOverride = { f -> if (f == primary) FileProbeResult.IoError(eio) else null }
        }
        val errPrimary = assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsPrimaryIo).readScopesDetailed("uid-alice") }
        assertSame(eio, errPrimary.cause)
        assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsPrimaryIo).saveScopes("uid-alice", listOf(s1)) }

        // probe(bak) IOError when primary is absent
        val fsBakIo = FaultInjectingFileSystem().apply {
            probeOverride = { f ->
                when (f) {
                    primary -> FileProbeResult.ConfirmedAbsent
                    backup -> FileProbeResult.IoError(eio)
                    else -> null
                }
            }
        }
        val errBak = assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsBakIo).readScopesDetailed("uid-alice") }
        assertSame(eio, errBak.cause)

        // probe(tmp) IOError when primary and bak are absent
        val fsTmpIo = FaultInjectingFileSystem().apply {
            probeOverride = { f ->
                when (f) {
                    primary, backup -> FileProbeResult.ConfirmedAbsent
                    tmp -> FileProbeResult.IoError(eio)
                    else -> null
                }
            }
        }
        val errTmp = assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsTmpIo).readScopesDetailed("uid-alice") }
        assertSame(eio, errTmp.cause)

        // OtherNonRegular (e.g. broken symlink / FIFO) must NOT be treated as ConfirmedAbsent
        val fsOther = FaultInjectingFileSystem().apply {
            probeOverride = { f -> if (f == primary) FileProbeResult.OtherNonRegular else null }
        }
        assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsOther).readScopesDetailed("uid-alice") }
        assertThrowsIo { AtomicFilePendingReconciliationStore(dir, fileSystem = fsOther).saveScopes("uid-alice", listOf(s1)) }
    }

    @Test
    fun `S6 refused write preserves corrupt original bytes and performs zero disk writes`() {
        val dir = File(tempFolder.root, "safety_s6_preserve_corrupt").apply { mkdirs() }
        val fs = FaultInjectingFileSystem()
        val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
        val primary = store.fileForUid("uid-alice")
        val corruptBytes = byteArrayOf(
            0x00, 0xFF.toByte(), 0x42, 0x13, 0x37, 0xFE.toByte(), 'X'.code.toByte(), '\n'.code.toByte()
        )
        primary.writeBytes(corruptBytes)

        var threw = false
        try {
            store.saveScopes("uid-alice", listOf(CloudReconciliationScope.DeleteConversation("conv-overwrite")))
        } catch (_: SyncPersistenceCorruptException) {
            threw = true
        }
        assertTrue(threw)
        assertEquals("No temp or backup file may be written when primary is corrupt", 0, fs.writeCount)
        assertEquals(0, fs.renameCount)
        assertEquals(0, fs.deleteCount)
        assertArrayEquals(corruptBytes, primary.readBytes())
        assertFalse(store.tempFileForUid("uid-alice").exists())
        assertFalse(store.backupFileForUid("uid-alice").exists())
    }

    @Test
    fun `S7 existing backups remain intact byte-for-byte after every failed write mode`() {
        val s0 = CloudReconciliationScope.DeleteConversation("conv-v0")
        val s1 = CloudReconciliationScope.DeleteConversation("conv-v1")
        val s2 = CloudReconciliationScope.DeleteConversation("conv-v2")

        // (a) Corrupt primary with valid .bak (V0) -> saveScopes(V2) fails, BOTH untouched
        run {
            val dir = File(tempFolder.root, "safety_s7_a")
            val store = AtomicFilePendingReconciliationStore(dir)
            store.saveScopes("uid-alice", listOf(s0))
            store.saveScopes("uid-alice", listOf(s1))
            val v0BakBytes = store.backupFileForUid("uid-alice").readBytes()
            val corruptPrimaryBytes = "CORRUPT_V1".toByteArray(StandardCharsets.UTF_8)
            store.fileForUid("uid-alice").writeBytes(corruptPrimaryBytes)

            var refused = false
            try {
                store.saveScopes("uid-alice", listOf(s2))
            } catch (_: SyncPersistenceCorruptException) {
                refused = true
            }
            assertTrue(refused)
            assertArrayEquals(corruptPrimaryBytes, store.fileForUid("uid-alice").readBytes())
            assertArrayEquals(v0BakBytes, store.backupFileForUid("uid-alice").readBytes())
        }

        // (b) Failure while writing new .tmp (ENOSPC) -> BOTH primary (V1) and previous .bak (V0) untouched
        run {
            val dir = File(tempFolder.root, "safety_s7_b")
            val seed = AtomicFilePendingReconciliationStore(dir)
            seed.saveScopes("uid-alice", listOf(s0))
            seed.saveScopes("uid-alice", listOf(s1))
            val v1Bytes = seed.fileForUid("uid-alice").readBytes()
            val v0BakBytes = seed.backupFileForUid("uid-alice").readBytes()

            val fs = FaultInjectingFileSystem().apply {
                writeOverride = { file, _ ->
                    if (file.name.endsWith(".tmp") && !file.name.endsWith(".bak.tmp")) {
                        throw IOException("ENOSPC writing tmp")
                    }
                    false
                }
            }
            val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
            var failed = false
            try {
                store.saveScopes("uid-alice", listOf(s2))
            } catch (_: IOException) {
                failed = true
            }
            assertTrue(failed)
            assertArrayEquals(v1Bytes, seed.fileForUid("uid-alice").readBytes())
            assertArrayEquals(v0BakBytes, seed.backupFileForUid("uid-alice").readBytes())
        }

        // (c) Failure while renaming .bak.tmp -> .bak -> BOTH primary (V1) and prior .bak (V0) untouched, temps cleaned
        run {
            val dir = File(tempFolder.root, "safety_s7_c")
            val seed = AtomicFilePendingReconciliationStore(dir)
            seed.saveScopes("uid-alice", listOf(s0))
            seed.saveScopes("uid-alice", listOf(s1))
            val v1Bytes = seed.fileForUid("uid-alice").readBytes()
            val v0BakBytes = seed.backupFileForUid("uid-alice").readBytes()

            val fs = FaultInjectingFileSystem().apply {
                renameOverride = { src, _ ->
                    if (src.name.endsWith(".bak.tmp")) false else null
                }
            }
            val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
            var failed = false
            try {
                store.saveScopes("uid-alice", listOf(s2))
            } catch (_: IOException) {
                failed = true
            }
            assertTrue(failed)
            assertArrayEquals(v1Bytes, seed.fileForUid("uid-alice").readBytes())
            assertArrayEquals(v0BakBytes, seed.backupFileForUid("uid-alice").readBytes())
            assertFalse(seed.tempFileForUid("uid-alice").exists())
            assertFalse(File(dir, "${seed.fileForUid("uid-alice").name}.bak.tmp").exists())
        }

        // (d) Failure while renaming .tmp -> primary -> primary (V1) untouched, .bak holds valid V1, no .swap created
        run {
            val dir = File(tempFolder.root, "safety_s7_d")
            val seed = AtomicFilePendingReconciliationStore(dir)
            seed.saveScopes("uid-alice", listOf(s0))
            seed.saveScopes("uid-alice", listOf(s1))
            val v1Bytes = seed.fileForUid("uid-alice").readBytes()
            val primary = seed.fileForUid("uid-alice")

            val fs = FaultInjectingFileSystem().apply {
                renameOverride = { _, dst ->
                    if (dst == primary) false else null
                }
            }
            val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
            var failed = false
            try {
                store.saveScopes("uid-alice", listOf(s2))
            } catch (_: IOException) {
                failed = true
            }
            assertTrue(failed)
            assertArrayEquals(v1Bytes, primary.readBytes())
            assertArrayEquals(v1Bytes, seed.backupFileForUid("uid-alice").readBytes())
            assertFalse(File(dir, "${primary.name}.swap").exists())
            assertFalse(seed.tempFileForUid("uid-alice").exists())
        }
    }

    @Test
    fun `S8 simulated interruption during write never produces a false success state`() {
        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.DeleteMemoryFact("fact-2")

        // (a) Mid-write crash leaving partial .tmp on very first write
        run {
            val dir = File(tempFolder.root, "safety_s8_first_crash")
            val fs = FaultInjectingFileSystem().apply {
                writeOverride = { file, bytes ->
                    // Simulate abrupt process/power interruption leaving truncated payload on disk
                    file.writeBytes(bytes.copyOf(bytes.size / 2))
                    throw IOException("simulated abrupt crash mid-write")
                }
            }
            val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
            val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
            val journal = PendingReconciliationJournal(tracker, store)

            var firebaseSubmitted = false
            var threw = false
            try {
                journal.beginPreventiveWrite("uid-alice", s1)
                firebaseSubmitted = true
            } catch (_: IOException) {
                threw = true
            }
            assertTrue(threw)
            assertFalse(firebaseSubmitted)
            assertEquals(0, tracker.pendingWriteCount)
            assertEquals(0, journal.inFlightCount)
            assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

            // Fresh restart must NOT treat the leftover partial .tmp as an empty journal
            var restartCorrupt = false
            try {
                AtomicFilePendingReconciliationStore(dir).readScopesDetailed("uid-alice")
            } catch (_: SyncPersistenceCorruptException) {
                restartCorrupt = true
            }
            assertTrue(restartCorrupt)
            assertTrue(store.tempFileForUid("uid-alice").exists())
        }

        // (b) Interruption during final parent directory fsync must propagate (no silent success)
        run {
            val dir = File(tempFolder.root, "safety_s8_dir_sync_crash")
            val store = AtomicFilePendingReconciliationStore(
                directory = dir,
                syncDirectory = { throw IOException("simulated EIO on parent dir fsync") }
            )
            val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
            val journal = PendingReconciliationJournal(tracker, store)

            var threw = false
            try {
                journal.beginPreventiveWrite("uid-alice", s1)
            } catch (_: IOException) {
                threw = true
            }
            assertTrue(threw)
            assertEquals(0, tracker.pendingWriteCount)
            assertEquals(0, journal.inFlightCount)
            assertEquals(CloudSyncStatus.ERROR, tracker.status.value)
        }

        // (c) Interruption during update rename rolls back journal token and keeps prior primary
        run {
            val dir = File(tempFolder.root, "safety_s8_rename_crash")
            val seed = AtomicFilePendingReconciliationStore(dir)
            seed.saveScopes("uid-alice", listOf(s1))
            val primary = seed.fileForUid("uid-alice")
            val fs = FaultInjectingFileSystem().apply {
                renameOverride = { _, dst -> if (dst == primary) throw IOException("EIO on rename") else null }
            }
            val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
            val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
            val journal = PendingReconciliationJournal(tracker, store)
            journal.restoreForSession("uid-alice")

            var threw = false
            try {
                journal.beginPreventiveWrite("uid-alice", s2)
            } catch (_: IOException) {
                threw = true
            }
            assertTrue(threw)
            assertEquals(0, tracker.pendingWriteCount)
            assertEquals(0, journal.inFlightCount)
            assertEquals(CloudSyncStatus.ERROR, tracker.status.value)
            assertEquals(listOf(s1), AtomicFilePendingReconciliationStore(dir).loadScopes("uid-alice"))
        }

        // (d) Interruption during migration ID map write does not cache unpersisted ID
        run {
            val dir = File(tempFolder.root, "safety_s8_map_crash")
            val fs = FaultInjectingFileSystem().apply {
                writeOverride = { _, _ -> throw IOException("simulated map write crash") }
            }
            val mapStore = AtomicFileMigrationIdMapStore(dir, fileSystem = fs)
            val resolver = StableMigrationIdResolver("uid-alice", mapStore, idGenerator = { "mapped-1" })
            var threw = false
            try {
                resolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/conv")
            } catch (_: IOException) {
                threw = true
            }
            assertTrue(threw)
            assertEquals(null, resolver.lookupExisting(MigrationEntityKind.CONVERSATION, "bad/conv"))
        }
    }

    @Test
    fun `S9 access errors never initialize an empty journal or clear legacy preferences or allocate IDs`() {
        val dir = File(tempFolder.root, "safety_s9_no_empty_init")
        val fs = FaultInjectingFileSystem().apply {
            probeOverride = { FileProbeResult.Inaccessible(SecurityException("EACCES")) }
        }
        val store = AtomicFilePendingReconciliationStore(dir, fileSystem = fs)
        val tracker = CloudSyncStateTracker(initialSessionId = "uid-alice")
        val journal = PendingReconciliationJournal(tracker, store)

        assertThrowsAccess { journal.restoreForSession("uid-alice") }
        assertTrue(journal.isJournalUnreadable("uid-alice"))
        assertTrue(tracker.hasJournalPersistenceError)
        tracker.onSnapshotMetadata(hasPendingWrites = false, isFromCache = false)
        assertEquals(CloudSyncStatus.ERROR, tracker.status.value)

        // Legacy SharedPreferences migration MUST NOT initialize an empty file or clear legacy entries
        var legacyCleared = false
        val migrating = MigratingPendingReconciliationStore(
            primary = store,
            loadLegacyScopes = { listOf(CloudReconciliationScope.DeleteAllCloudData) },
            clearLegacyScopes = { legacyCleared = true }
        )
        assertThrowsAccess { migrating.loadScopes("uid-alice") }
        assertFalse(legacyCleared)

        // Migration ID resolver MUST NOT allocate a replacement UUID on access error
        val mapStore = AtomicFileMigrationIdMapStore(dir, fileSystem = fs)
        var generated = 0
        val resolver = StableMigrationIdResolver(
            uid = "uid-alice",
            store = mapStore,
            idGenerator = { generated += 1; "unexpected-$generated" }
        )
        assertThrowsAccess { resolver.ensureLoaded() }
        assertThrowsAccess { resolver.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/1") }
        assertEquals(0, generated)
        assertTrue(resolver.isCorruptOrUnreadable)

        // Zero directories or files were created
        assertEquals(0, fs.createDirCount)
        assertEquals(0, fs.writeCount)
        assertFalse(dir.exists())
    }

    @Test
    fun `S10 normal write corruption refusal explicit backup recovery update and clear lifecycle works`() {
        val dir = File(tempFolder.root, "safety_s10_full_lifecycle")
        val store = AtomicFilePendingReconciliationStore(dir)
        val s1 = CloudReconciliationScope.DeleteConversation("conv-1")
        val s2 = CloudReconciliationScope.DeleteMemoryFact("fact-2")
        val s3 = CloudReconciliationScope.SaveMessage("conv-3", "msg-3", 777L)

        // 1) Legitimately absent -> initial creation -> valid update (creates .bak = [s1])
        assertEquals(DurableReadResult.Absent, store.readScopesDetailed("uid-alice"))
        store.saveScopes("uid-alice", listOf(s1))
        assertEquals(DurableReadResult.Valid(listOf(s1)), store.readScopesDetailed("uid-alice"))
        store.saveScopes("uid-alice", listOf(s1, s2))
        assertEquals(DurableReadResult.Valid(listOf(s1, s2)), store.readScopesDetailed("uid-alice"))

        // 2) Corrupt primary -> direct overwrite MUST be refused while corrupt
        store.fileForUid("uid-alice").writeText("CORRUPT_PRIMARY", StandardCharsets.UTF_8)
        var refused = false
        try {
            store.saveScopes("uid-alice", listOf(s3))
        } catch (_: SyncPersistenceCorruptException) {
            refused = true
        }
        assertTrue(refused)

        // 3) Explicit read recovers safely from valid .bak ([s1]) and promotes it back to primary
        assertEquals(DurableReadResult.RecoveredFromBackup(listOf(s1)), store.readScopesDetailed("uid-alice"))
        assertEquals(DurableReadResult.Valid(listOf(s1)), store.readScopesDetailed("uid-alice"))

        // 4) Subsequent update now succeeds cleanly, updating .bak to [s1] and primary to [s1, s3]
        store.saveScopes("uid-alice", listOf(s1, s3))
        assertEquals(DurableReadResult.Valid(listOf(s1, s3)), store.readScopesDetailed("uid-alice"))

        // 5) Normal clear removes primary and backup cleanly
        store.clear("uid-alice")
        assertEquals(DurableReadResult.Absent, store.readScopesDetailed("uid-alice"))
        assertFalse(store.fileForUid("uid-alice").exists())
        assertFalse(store.backupFileForUid("uid-alice").exists())

        // Same lifecycle for AtomicFileMigrationIdMapStore + StableMigrationIdResolver
        val mapStore = AtomicFileMigrationIdMapStore(dir)
        val r1 = StableMigrationIdResolver("uid-alice", mapStore, idGenerator = { "id-1" })
        assertEquals("id-1", r1.resolveOrAllocate(MigrationEntityKind.CONVERSATION, "bad/1"))
        val r2 = StableMigrationIdResolver("uid-alice", mapStore, idGenerator = { "id-2" })
        assertEquals("id-2", r2.resolveOrAllocate(MigrationEntityKind.MESSAGE, "bad/2"))

        // Corrupt primary map -> recover id-1 from .bak -> allocate id-3 -> clear
        mapStore.fileForUid("uid-alice").writeBytes(byteArrayOf(0xFF.toByte(), 0x00))
        val recoveredResolver = StableMigrationIdResolver("uid-alice", mapStore, idGenerator = { "id-3" })
        assertEquals("id-1", recoveredResolver.lookupExisting(MigrationEntityKind.CONVERSATION, "bad/1"))
        assertEquals("id-3", recoveredResolver.resolveOrAllocate(MigrationEntityKind.MEMORY_FACT, "bad/3"))
        recoveredResolver.clear()
        assertEquals(DurableReadResult.Absent, mapStore.readMappingsDetailed("uid-alice"))
    }

    private fun assertThrowsAccess(block: () -> Unit): SyncPersistenceAccessException {
        try {
            block()
        } catch (e: SyncPersistenceAccessException) {
            assertEquals(SyncPersistenceErrorKind.ACCESS_DENIED, e.kind)
            return e
        }
        throw AssertionError("Expected SyncPersistenceAccessException")
    }

    private fun assertThrowsIo(block: () -> Unit): SyncPersistenceReadException {
        try {
            block()
        } catch (e: SyncPersistenceReadException) {
            assertEquals(SyncPersistenceErrorKind.IO_ERROR, e.kind)
            return e
        }
        throw AssertionError("Expected SyncPersistenceReadException")
    }
}
