package com.example.data.repository

import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.UUID

/**
 * Pure-JVM, API 24+ compatible atomic file persistence helper using temp-file + `flush()` +
 * `FileDescriptor.sync()` + same-directory atomic rename (`rename(2)` on POSIX/Android).
 *
 * Guarantees that a crash or process kill (`SIGKILL`) at any point leaves either the complete
 * previous file or the complete new file on disk — never a truncated half-written file.
 */
internal object AtomicFileIo {
    private const val TMP_SUFFIX = ".tmp"
    private const val BAK_SUFFIX = ".bak"

    fun writeUtf8Atomic(
        targetFile: File,
        lines: List<String>,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
            ?: throw IOException("Target file has no parent directory: ${targetFile.path}")
        if (!parent.exists() && !parent.mkdirs() && !parent.isDirectory) {
            throw IOException("Could not create durable sync directory: ${parent.path}")
        }

        val tmpFile = File(parent, "${targetFile.name}$TMP_SUFFIX")
        val payload = buildString {
            for (line in lines) {
                append(line)
                append('\n')
            }
        }.toByteArray(StandardCharsets.UTF_8)

        try {
            FileOutputStream(tmpFile, false).use { fos ->
                fos.write(payload)
                fos.flush()
                fos.fd.sync()
            }
        } catch (t: Throwable) {
            runCatching { tmpFile.delete() }
            if (t is IOException) throw t
            throw IOException("Failed to durably write temp file: ${tmpFile.name}", t)
        }

        if (!tmpFile.renameTo(targetFile)) {
            // On Linux/Android ext4/f2fs, rename(2) atomically replaces targetFile in one step.
            // This backup-swap fallback handles non-POSIX filesystems (e.g., Windows hosts).
            val bakFile = File(parent, "${targetFile.name}$BAK_SUFFIX")
            if (bakFile.exists()) bakFile.delete()
            val movedExisting = targetFile.exists() && targetFile.renameTo(bakFile)
            if (!tmpFile.renameTo(targetFile)) {
                if (movedExisting) bakFile.renameTo(targetFile)
                runCatching { tmpFile.delete() }
                throw IOException("Failed to atomically replace durable file: ${targetFile.name}")
            }
            if (movedExisting) runCatching { bakFile.delete() }
        }

        syncDirectory(parent)
    }

    fun readUtf8Lines(targetFile: File): List<String> {
        val parent = targetFile.parentFile
        if (parent != null) {
            // An orphan .tmp file indicates an interrupted write before rename; discard it.
            val orphanTmp = File(parent, "${targetFile.name}$TMP_SUFFIX")
            if (orphanTmp.exists()) {
                runCatching { orphanTmp.delete() }
            }
            val bakFile = File(parent, "${targetFile.name}$BAK_SUFFIX")
            if (!targetFile.exists() && bakFile.exists()) {
                bakFile.renameTo(targetFile)
            } else if (targetFile.exists() && bakFile.exists()) {
                runCatching { bakFile.delete() }
            }
        }
        if (!targetFile.exists() || !targetFile.isFile) {
            return emptyList()
        }
        return targetFile.readLines(StandardCharsets.UTF_8)
    }

    fun deleteDurable(
        targetFile: File,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
        if (parent != null) {
            val tmpFile = File(parent, "${targetFile.name}$TMP_SUFFIX")
            if (tmpFile.exists()) runCatching { tmpFile.delete() }
            val bakFile = File(parent, "${targetFile.name}$BAK_SUFFIX")
            if (bakFile.exists()) runCatching { bakFile.delete() }
        }
        if (targetFile.exists()) {
            if (!targetFile.delete()) {
                throw IOException("Failed to delete durable file: ${targetFile.name}")
            }
            if (parent != null) {
                syncDirectory(parent)
            }
        }
    }
}

/**
 * Durable, atomic, per-UID file-backed [PendingReconciliationStore].
 *
 * - Each Firebase UID is isolated in its own file (`scopes_<sha256(uid)>.journal`), avoiding
 *   cross-user file contention, path traversal, and single-XML corruption risks.
 * - Every write calls `flush()` + `FileDescriptor.sync()` on a temp file in the same directory
 *   before atomic rename (`rename(2)`), plus optional best-effort parent directory `fsync`.
 * - Throws [IOException] if durable persistence fails so callers never submit an unjournaled
 *   mutation to Firebase.
 * - Stores ONLY versioned [CloudReconciliationScope.serialize] lines (IDs, timestamps, flags,
 *   SHA-256 digests — zero plaintext user conversation content).
 */
class AtomicFilePendingReconciliationStore(
    private val directory: File,
    private val syncDirectory: (File) -> Unit = {}
) : PendingReconciliationStore {
    private val lock = Any()

    override fun loadScopes(uid: String): List<CloudReconciliationScope> {
        if (uid.isBlank()) return emptyList()
        return synchronized(lock) {
            val lines = runCatching { AtomicFileIo.readUtf8Lines(fileForUid(uid)) }
                .getOrElse { emptyList() }
            if (lines.isEmpty() || lines.first().trim() != HEADER_V1) {
                return@synchronized emptyList()
            }
            lines.drop(1)
                .asSequence()
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .mapNotNull(CloudReconciliationScope::deserialize)
                .distinct()
                .toList()
        }
    }

    override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
        require(uid.isNotBlank()) { "uid must not be blank" }
        synchronized(lock) {
            val target = fileForUid(uid)
            if (scopes.isEmpty()) {
                AtomicFileIo.deleteDurable(target, syncDirectory)
            } else {
                val serialized = scopes.map(CloudReconciliationScope::serialize).distinct()
                val lines = ArrayList<String>(serialized.size + 1)
                lines.add(HEADER_V1)
                lines.addAll(serialized)
                AtomicFileIo.writeUtf8Atomic(target, lines, syncDirectory)
            }
        }
    }

    override fun clear(uid: String) {
        if (uid.isBlank()) return
        synchronized(lock) {
            AtomicFileIo.deleteDurable(fileForUid(uid), syncDirectory)
        }
    }

    internal fun fileForUid(uid: String): File =
        File(directory, "$FILE_PREFIX${ReconciliationHash.sha256Hex(uid)}$FILE_SUFFIX")

    companion object {
        internal const val HEADER_V1 = "QELION_JOURNAL_V1"
        private const val FILE_PREFIX = "scopes_"
        private const val FILE_SUFFIX = ".journal"
    }
}

/**
 * Transparent one-time migration wrapper that imports any legacy `SharedPreferences` entries
 * written by previous QELION releases into [primary] (durable atomic file store), clearing the
 * legacy record ONLY AFTER [primary.saveScopes] completes durably without throwing.
 */
class MigratingPendingReconciliationStore(
    private val primary: PendingReconciliationStore,
    private val loadLegacyScopes: (uid: String) -> List<CloudReconciliationScope>,
    private val clearLegacyScopes: (uid: String) -> Unit
) : PendingReconciliationStore {
    private val lock = Any()
    private val migratedUids = HashSet<String>()

    override fun loadScopes(uid: String): List<CloudReconciliationScope> = synchronized(lock) {
        val current = primary.loadScopes(uid)
        if (uid in migratedUids || uid.isBlank()) {
            return@synchronized current
        }
        val legacy = loadLegacyScopes(uid)
        if (legacy.isEmpty()) {
            migratedUids.add(uid)
            return@synchronized current
        }
        val merged = (current + legacy).distinct()
        primary.saveScopes(uid, merged)
        // Only remove legacy entries after the primary durable write has succeeded.
        runCatching { clearLegacyScopes(uid) }
        migratedUids.add(uid)
        merged
    }

    override fun saveScopes(uid: String, scopes: List<CloudReconciliationScope>) {
        synchronized(lock) {
            primary.saveScopes(uid, scopes)
        }
    }

    override fun clear(uid: String) {
        synchronized(lock) {
            primary.clear(uid)
            if (uid !in migratedUids && uid.isNotBlank()) {
                runCatching { clearLegacyScopes(uid) }
                migratedUids.add(uid)
            }
        }
    }
}

/**
 * Entity categories whose local Room primary keys may need a stable mapped Firestore document ID
 * when a legacy or externally created local ID is invalid for Firestore.
 */
enum class MigrationEntityKind(val code: String) {
    CONVERSATION("conv"),
    MESSAGE("msg"),
    MEMORY_FACT("fact")
}

/**
 * Per-UID durable mapping store between hashed local Room IDs (`"<kind>|<sha256(localId)>"`)
 * and allocated valid Firestore document IDs.
 *
 * Raw local IDs are never written in plaintext so arbitrary legacy keys cannot leak sensitive
 * text or break line-delimited serialization.
 */
interface MigrationIdMapStore {
    fun loadMappings(uid: String): Map<String, String>
    fun saveMappings(uid: String, mappings: Map<String, String>)
    fun clear(uid: String)
}

/**
 * Durable, atomic, per-UID file-backed [MigrationIdMapStore].
 */
class AtomicFileMigrationIdMapStore(
    private val directory: File,
    private val syncDirectory: (File) -> Unit = {}
) : MigrationIdMapStore {
    private val lock = Any()

    override fun loadMappings(uid: String): Map<String, String> {
        if (uid.isBlank()) return emptyMap()
        return synchronized(lock) {
            val lines = runCatching { AtomicFileIo.readUtf8Lines(fileForUid(uid)) }
                .getOrElse { emptyList() }
            if (lines.isEmpty() || lines.first().trim() != HEADER_V1) {
                return@synchronized emptyMap()
            }
            val result = LinkedHashMap<String, String>()
            for (raw in lines.drop(1)) {
                val trimmed = raw.trim()
                if (trimmed.isEmpty()) continue
                val parts = trimmed.split('|')
                if (parts.size != 3) continue
                val key = "${parts[0]}|${parts[1]}"
                val targetId = parts[2]
                if (KEY_REGEX.matches(key) && LocalMigrationCoordinator.isValidFirestoreId(targetId)) {
                    result[key] = targetId
                }
            }
            result
        }
    }

    override fun saveMappings(uid: String, mappings: Map<String, String>) {
        require(uid.isNotBlank()) { "uid must not be blank" }
        synchronized(lock) {
            val target = fileForUid(uid)
            if (mappings.isEmpty()) {
                AtomicFileIo.deleteDurable(target, syncDirectory)
                return
            }
            val lines = ArrayList<String>(mappings.size + 1)
            lines.add(HEADER_V1)
            for ((key, targetId) in mappings) {
                require(KEY_REGEX.matches(key)) { "Invalid opaque migration mapping key" }
                require(LocalMigrationCoordinator.isValidFirestoreId(targetId)) {
                    "Mapped target ID must be a valid Firestore document ID"
                }
                lines.add("$key|$targetId")
            }
            AtomicFileIo.writeUtf8Atomic(target, lines, syncDirectory)
        }
    }

    override fun clear(uid: String) {
        if (uid.isBlank()) return
        synchronized(lock) {
            AtomicFileIo.deleteDurable(fileForUid(uid), syncDirectory)
        }
    }

    internal fun fileForUid(uid: String): File =
        File(directory, "$FILE_PREFIX${ReconciliationHash.sha256Hex(uid)}$FILE_SUFFIX")

    companion object {
        internal const val HEADER_V1 = "QELION_MIG_ID_MAP_V1"
        private const val FILE_PREFIX = "mig_ids_"
        private const val FILE_SUFFIX = ".map"
        private val KEY_REGEX = Regex("^(conv|msg|fact)\\|[0-9a-f]{64}$")
    }
}

/**
 * Thread-safe, per-UID stable ID resolver for Room -> Firestore migration.
 *
 * Guarantees:
 * - Already-valid Firestore IDs pass through unchanged (zero disk overhead, full compatibility).
 * - Invalid local IDs receive a single stable valid Firestore ID saved **durably** via [store]
 *   **before** being returned to the migration uploader.
 * - Original Room primary keys are never mutated.
 * - Retries and process restarts reload and reuse the exact same Firestore document ID so neither
 *   duplicate uploads nor permanently stuck `Source.SERVER` verifications occur.
 * - If durable persistence fails ([IOException]), no unpersisted ID is cached or returned.
 */
class StableMigrationIdResolver(
    private val uid: String,
    private val store: MigrationIdMapStore?,
    private val idGenerator: () -> String = { UUID.randomUUID().toString() }
) {
    private val lock = Any()
    private var loaded = false
    private val cachedMappings = LinkedHashMap<String, String>()

    fun ensureLoaded() {
        synchronized(lock) {
            ensureLoadedLocked()
        }
    }

    /**
     * Returns [localId] if already valid for Firestore, or the persisted mapped Firestore ID if
     * one has already been allocated for ([kind], [localId]); otherwise `null`.
     */
    fun lookupExisting(kind: MigrationEntityKind, localId: String): String? {
        if (LocalMigrationCoordinator.isValidFirestoreId(localId)) return localId
        return synchronized(lock) {
            ensureLoadedLocked()
            cachedMappings[opaqueKey(kind, localId)]
        }
    }

    /**
     * Returns [lookupExisting] or falls back to [localId] (which remains recognizable as invalid
     * by `LocalMigrationCoordinator.isValidFirestoreId`).
     */
    fun lookupOrOriginal(kind: MigrationEntityKind, localId: String): String =
        lookupExisting(kind, localId) ?: localId

    /**
     * Resolves [localId] to a valid Firestore document ID, allocating and durably persisting a
     * stable mapping on first encounter for invalid local IDs.
     */
    fun resolveOrAllocate(kind: MigrationEntityKind, localId: String): String {
        if (LocalMigrationCoordinator.isValidFirestoreId(localId)) return localId
        synchronized(lock) {
            ensureLoadedLocked()
            val key = opaqueKey(kind, localId)
            cachedMappings[key]?.let { return it }

            val candidate = LinkedHashMap(cachedMappings)
            val usedTargets = HashSet(candidate.values)
            val allocated = allocateUniqueValidId(usedTargets)
            candidate[key] = allocated

            store?.saveMappings(uid, candidate)
            cachedMappings[key] = allocated
            return allocated
        }
    }

    /**
     * Pre-allocates and durably persists mappings for any unmapped invalid IDs across a batch in
     * a **single** atomic `fsync()` write strictly before Firestore batch uploads begin.
     */
    fun prepareMappings(
        conversationIds: Collection<String>,
        messageIds: Collection<String>,
        factIds: Collection<String>
    ) {
        synchronized(lock) {
            ensureLoadedLocked()
            var candidate: LinkedHashMap<String, String>? = null
            var usedTargets: HashSet<String>? = null

            fun ensureEntry(kind: MigrationEntityKind, localId: String) {
                if (LocalMigrationCoordinator.isValidFirestoreId(localId)) return
                val key = opaqueKey(kind, localId)
                val currentMap = candidate ?: cachedMappings
                if (key in currentMap) return

                val targetMap = candidate ?: LinkedHashMap(cachedMappings).also { candidate = it }
                val targets = usedTargets ?: HashSet(targetMap.values).also { usedTargets = it }
                val allocated = allocateUniqueValidId(targets)
                targetMap[key] = allocated
                targets.add(allocated)
            }

            conversationIds.forEach { ensureEntry(MigrationEntityKind.CONVERSATION, it) }
            messageIds.forEach { ensureEntry(MigrationEntityKind.MESSAGE, it) }
            factIds.forEach { ensureEntry(MigrationEntityKind.MEMORY_FACT, it) }

            val updated = candidate ?: return
            store?.saveMappings(uid, updated)
            cachedMappings.clear()
            cachedMappings.putAll(updated)
        }
    }

    /**
     * Deletes persisted mappings for [uid] **only after** local Room migration has been confirmed
     * on `Source.SERVER` and local Room tables have been cleared.
     */
    fun clear() {
        synchronized(lock) {
            store?.clear(uid)
            cachedMappings.clear()
            loaded = true
        }
    }

    private fun ensureLoadedLocked() {
        if (loaded) return
        cachedMappings.clear()
        store?.loadMappings(uid)?.let { cachedMappings.putAll(it) }
        loaded = true
    }

    private fun allocateUniqueValidId(usedTargets: Set<String>): String {
        repeat(MAX_ALLOCATION_ATTEMPTS) {
            val candidate = idGenerator()
            if (LocalMigrationCoordinator.isValidFirestoreId(candidate) && candidate !in usedTargets) {
                return candidate
            }
        }
        throw IllegalStateException("Could not allocate a unique valid Firestore document ID")
    }

    companion object {
        private const val MAX_ALLOCATION_ATTEMPTS = 16

        fun opaqueKey(kind: MigrationEntityKind, localId: String): String =
            "${kind.code}|${ReconciliationHash.sha256Hex(localId)}"
    }
}
