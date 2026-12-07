package com.example.data.repository

import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.UUID

/**
 * Classifies controlled durable-persistence read failures so callers never mistake an unreadable
 * or corrupted file for a legitimately absent (empty) journal or ID map.
 */
enum class SyncPersistenceErrorKind {
    IO_ERROR,
    CORRUPT_DATA
}

/**
 * Controlled exception raised when durable reconciliation/migration files cannot be safely read
 * or recovered from a verified backup. Extends [IOException] for interoperability with I/O callers.
 */
open class SyncPersistenceException(
    val kind: SyncPersistenceErrorKind,
    message: String,
    cause: Throwable? = null
) : IOException(message, cause)

/** Raised when all available durable copies are corrupt, truncated, or contain invalid records. */
class SyncPersistenceCorruptException(
    message: String,
    cause: Throwable? = null
) : SyncPersistenceException(SyncPersistenceErrorKind.CORRUPT_DATA, message, cause)

/** Raised when durable files exist (or the path is invalid) but cannot be read due to I/O errors. */
class SyncPersistenceReadException(
    message: String,
    cause: Throwable? = null
) : SyncPersistenceException(SyncPersistenceErrorKind.IO_ERROR, message, cause)

/**
 * Explicit outcome distinguishing a legitimately absent durable file from a verified valid file
 * or a safe recovery from a verified backup copy.
 *
 * Unreadable or completely corrupted stores never return [Absent]; they throw
 * [SyncPersistenceReadException] or [SyncPersistenceCorruptException] while leaving existing files
 * untouched on disk.
 */
sealed interface DurableReadResult<out T> {
    /** No primary, backup, or temporary file exists for this key (legitimately empty). */
    data object Absent : DurableReadResult<Nothing>

    /** Primary file exists and passed strict header + record validation. */
    data class Valid<T>(val value: T) : DurableReadResult<T>

    /**
     * Primary file was missing, corrupt, or unreadable, but the backup copy passed strict
     * validation and was recovered safely (and best-effort promoted back to primary).
     */
    data class RecoveredFromBackup<T>(val value: T) : DurableReadResult<T>
}

/**
 * Pure-JVM, API 24+ compatible atomic file persistence and recovery helper using temp-file +
 * `flush()` + `FileChannel.force(true)` (data + metadata `fsync`) + same-directory atomic rename
 * (`rename(2)` on POSIX/Android) + last-known-good `.bak` preservation across updates.
 *
 * Durability note: `FileChannel.force(true)` and best-effort parent-directory `fsync` request the
 * OS to flush file data, metadata, and directory entries to storage; actual power-loss durability
 * remains subject to OS kernel, filesystem mount options, and device flash controller guarantees.
 */
internal object AtomicFileIo {
    internal const val TMP_SUFFIX = ".tmp"
    internal const val BAK_SUFFIX = ".bak"
    private const val BAK_TMP_SUFFIX = ".bak.tmp"
    private const val RECOVER_TMP_SUFFIX = ".recover.tmp"

    internal sealed interface ParseAttempt<out T> {
        data class Parsed<T>(val value: T) : ParseAttempt<T>
        data class Corrupt(val reason: String) : ParseAttempt<Nothing>
        data class IoFailure(val error: Throwable) : ParseAttempt<Nothing>
    }

    fun tmpFileFor(targetFile: File): File =
        File(targetFile.parentFile, "${targetFile.name}$TMP_SUFFIX")

    fun bakFileFor(targetFile: File): File =
        File(targetFile.parentFile, "${targetFile.name}$BAK_SUFFIX")

    fun <T> writeUtf8Atomic(
        targetFile: File,
        lines: List<String>,
        parseExisting: (List<String>) -> ParseAttempt<T>,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
            ?: throw IOException("Target file has no parent directory: ${targetFile.path}")
        if (parent.exists() && !parent.isDirectory) {
            throw IOException("Durable sync path is not a directory: ${parent.path}")
        }
        if (!parent.exists() && !parent.mkdirs() && !parent.isDirectory) {
            throw IOException("Could not create durable sync directory: ${parent.path}")
        }

        // Preserve the previous verified-valid primary file as a durable .bak BEFORE replacing it.
        // Never overwrite an existing valid backup with a corrupted primary file.
        if (targetFile.exists() && targetFile.isFile) {
            val existingAttempt = readAndParse(targetFile, parseExisting)
            if (existingAttempt is ParseAttempt.Parsed) {
                val existingBytes = runCatching { targetFile.readBytes() }.getOrNull()
                if (existingBytes != null) {
                    val bakFile = bakFileFor(targetFile)
                    val bakTmp = File(parent, "${targetFile.name}$BAK_TMP_SUFFIX")
                    writeBytesSynced(bakTmp, existingBytes)
                    replaceAtomically(bakTmp, bakFile, preserveExistingAsBackup = false)
                }
            }
        }

        val tmpFile = tmpFileFor(targetFile)
        val payload = encodeLines(lines)
        writeBytesSynced(tmpFile, payload)
        replaceAtomically(tmpFile, targetFile, preserveExistingAsBackup = true)
        syncDirectory(parent)
    }

    /**
     * Reads and strictly validates [targetFile], recovering safely from `.bak` when primary is
     * missing, corrupt, or unreadable.
     *
     * Guarantees:
     * - Returns [DurableReadResult.Absent] **only** when primary, `.bak`, and `.tmp` are all absent.
     * - Never deletes `.bak` or `.tmp` **before** confirming a verified valid copy exists.
     * - When no valid copy exists, preserves **all** existing files byte-for-byte intact and throws
     *   [SyncPersistenceReadException] (on I/O failure) or [SyncPersistenceCorruptException]
     *   (on corrupt/truncated/incomplete files).
     * - Does not blindly promote an uncommitted `.tmp` file (because the existing V1 line format
     *   has no commit trailer/checksum, so a `.tmp` could be truncated after a partial subset of
     *   valid lines).
     */
    fun <T> readValidatedWithRecovery(
        targetFile: File,
        label: String,
        parse: (List<String>) -> ParseAttempt<T>,
        syncDirectory: (File) -> Unit = {}
    ): DurableReadResult<T> {
        val parent = targetFile.parentFile
            ?: throw SyncPersistenceReadException("$label path has no parent directory: ${targetFile.name}")
        if (parent.exists() && !parent.isDirectory) {
            throw SyncPersistenceReadException("$label parent path is not a directory: ${parent.name}")
        }

        val bakFile = bakFileFor(targetFile)
        val tmpFile = tmpFileFor(targetFile)
        val bakTmpFile = File(parent, "${targetFile.name}$BAK_TMP_SUFFIX")
        val recoverTmpFile = File(parent, "${targetFile.name}$RECOVER_TMP_SUFFIX")

        val primaryExists = targetFile.exists()
        val bakExists = bakFile.exists()
        val tmpExists = tmpFile.exists()

        if (!primaryExists && !bakExists && !tmpExists) {
            // Best-effort cleanup of abandoned internal staging temps when no journal exists.
            if (bakTmpFile.exists()) runCatching { bakTmpFile.delete() }
            if (recoverTmpFile.exists()) runCatching { recoverTmpFile.delete() }
            return DurableReadResult.Absent
        }

        // 1) Inspect primary file first (authoritative newest version when valid).
        var primaryFailure: ParseAttempt<Nothing>? = null
        if (primaryExists) {
            when (val attempt = readAndParse(targetFile, parse)) {
                is ParseAttempt.Parsed -> {
                    // Only AFTER confirming primary is valid, remove leftover staging/temp files.
                    cleanupTempFiles(tmpFile, bakTmpFile, recoverTmpFile)
                    return DurableReadResult.Valid(attempt.value)
                }
                is ParseAttempt.Corrupt -> primaryFailure = attempt
                is ParseAttempt.IoFailure -> primaryFailure = attempt
            }
        }

        // 2) Primary absent, corrupt, or unreadable -> validate backup copy BEFORE touching anything.
        var bakFailure: ParseAttempt<Nothing>? = null
        if (bakExists) {
            when (val attempt = readAndParse(bakFile, parse)) {
                is ParseAttempt.Parsed -> {
                    // Best-effort atomic promotion of verified backup back to primary.
                    // Never delete bakFile here; if promotion fails, bakFile remains intact.
                    if (!targetFile.exists() || targetFile.isFile) {
                        runCatching {
                            val backupBytes = bakFile.readBytes()
                            writeBytesSynced(recoverTmpFile, backupBytes)
                            replaceAtomically(recoverTmpFile, targetFile, preserveExistingAsBackup = false)
                            syncDirectory(parent)
                        }.onFailure {
                            runCatching { recoverTmpFile.delete() }
                        }
                    }
                    // Verified backup exists -> safe to discard incomplete orphan .tmp files.
                    cleanupTempFiles(tmpFile, bakTmpFile, recoverTmpFile)
                    return DurableReadResult.RecoveredFromBackup(attempt.value)
                }
                is ParseAttempt.Corrupt -> bakFailure = attempt
                is ParseAttempt.IoFailure -> bakFailure = attempt
            }
        }

        // 3) No verified valid copy exists -> PRESERVE ALL existing files intact and throw explicitly.
        val ioCause = (primaryFailure as? ParseAttempt.IoFailure)?.error
            ?: (bakFailure as? ParseAttempt.IoFailure)?.error
        if (ioCause != null) {
            throw SyncPersistenceReadException(
                message = "$label could not be read (${targetFile.name}): ${ioCause.javaClass.simpleName}",
                cause = ioCause
            )
        }

        val reasonSummary = buildList {
            if (primaryFailure is ParseAttempt.Corrupt) add("primary=${primaryFailure.reason}")
            if (bakFailure is ParseAttempt.Corrupt) add("backup=${bakFailure.reason}")
            if (!primaryExists && !bakExists && tmpExists) {
                add("only_uncommitted_tmp_present")
            }
        }.joinToString(", ").ifEmpty { "corrupt_or_unrecoverable" }

        throw SyncPersistenceCorruptException(
            message = "$label is corrupt and no valid backup is available (${targetFile.name}: $reasonSummary)"
        )
    }

    fun deleteDurable(
        targetFile: File,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
        var deletedAny = false
        if (parent != null) {
            val auxFiles = listOf(
                tmpFileFor(targetFile),
                File(parent, "${targetFile.name}$BAK_TMP_SUFFIX"),
                File(parent, "${targetFile.name}$RECOVER_TMP_SUFFIX")
            )
            for (aux in auxFiles) {
                if (aux.exists()) {
                    runCatching { aux.delete() }
                }
            }
            val bakFile = bakFileFor(targetFile)
            if (bakFile.exists()) {
                if (!bakFile.delete()) {
                    throw IOException("Failed to delete durable backup file: ${bakFile.name}")
                }
                deletedAny = true
            }
        }
        if (targetFile.exists()) {
            if (!targetFile.delete()) {
                throw IOException("Failed to delete durable file: ${targetFile.name}")
            }
            deletedAny = true
        }
        if (deletedAny && parent != null) {
            syncDirectory(parent)
        }
    }

    private fun encodeLines(lines: List<String>): ByteArray = buildString {
        for (line in lines) {
            append(line)
            append('\n')
        }
    }.toByteArray(StandardCharsets.UTF_8)

    private fun writeBytesSynced(file: File, bytes: ByteArray) {
        try {
            FileOutputStream(file, false).use { fos ->
                fos.write(bytes)
                fos.flush()
                // FileChannel.force(true) invokes fsync on both file contents and metadata (API 1+).
                fos.channel.force(true)
            }
        } catch (t: Throwable) {
            runCatching { file.delete() }
            if (t is IOException) throw t
            throw IOException("Failed to durably write temp file: ${file.name}", t)
        }
    }

    private fun replaceAtomically(
        sourceTmp: File,
        target: File,
        preserveExistingAsBackup: Boolean
    ) {
        if (sourceTmp.renameTo(target)) {
            return
        }
        // Fallback for non-POSIX filesystems (e.g. Windows hosts) where rename over existing fails.
        // On Linux/Android ext4/f2fs, rename(2) atomically replaces target above in a single call.
        val parent = target.parentFile
            ?: throw IOException("Target file has no parent directory: ${target.name}")
        val swapFile = File(parent, "${target.name}.swap")
        if (swapFile.exists()) swapFile.delete()
        val movedExisting = target.exists() && target.renameTo(swapFile)
        if (!sourceTmp.renameTo(target)) {
            if (movedExisting) swapFile.renameTo(target)
            runCatching { sourceTmp.delete() }
            throw IOException("Failed to atomically replace durable file: ${target.name}")
        }
        if (movedExisting) {
            if (preserveExistingAsBackup && !bakFileFor(target).exists()) {
                if (!swapFile.renameTo(bakFileFor(target))) {
                    runCatching { swapFile.delete() }
                }
            } else {
                runCatching { swapFile.delete() }
            }
        }
    }

    private fun <T> readAndParse(
        file: File,
        parse: (List<String>) -> ParseAttempt<T>
    ): ParseAttempt<T> {
        if (!file.isFile) {
            return ParseAttempt.IoFailure(IOException("Path is not a regular file: ${file.name}"))
        }
        val lines = try {
            file.readLines(StandardCharsets.UTF_8)
        } catch (t: IOException) {
            return ParseAttempt.IoFailure(t)
        } catch (t: SecurityException) {
            return ParseAttempt.IoFailure(t)
        }
        return parse(lines)
    }

    private fun cleanupTempFiles(vararg files: File) {
        for (file in files) {
            if (file.exists()) {
                runCatching { file.delete() }
            }
        }
    }
}

/**
 * Durable, atomic, per-UID file-backed [PendingReconciliationStore].
 *
 * - Each Firebase UID is isolated in its own file (`scopes_<sha256(uid)>.journal`), avoiding
 *   cross-user file contention, path traversal, and single-XML corruption risks.
 * - Preserves the last verified-valid file as `.bak` before replacing the primary copy.
 * - Every write calls `flush()` + `FileChannel.force(true)` on a temp file in the same directory
 *   before atomic rename (`rename(2)`), plus optional best-effort parent directory `fsync`.
 * - **Never** masks I/O errors or corruption as an empty list: [loadScopes] and
 *   [readScopesDetailed] recover safely from a verified `.bak` when primary is missing/corrupt,
 *   and throw [SyncPersistenceReadException] or [SyncPersistenceCorruptException] while leaving
 *   all existing files intact when no valid copy exists.
 * - Stores ONLY versioned [CloudReconciliationScope.serialize] lines (IDs, timestamps, flags,
 *   SHA-256 digests — zero plaintext user conversation content).
 */
class AtomicFilePendingReconciliationStore(
    private val directory: File,
    private val syncDirectory: (File) -> Unit = {}
) : PendingReconciliationStore {
    private val lock = Any()

    /**
     * Reads scopes with full status distinction ([DurableReadResult.Absent],
     * [DurableReadResult.Valid], or [DurableReadResult.RecoveredFromBackup]).
     * Throws [SyncPersistenceReadException] or [SyncPersistenceCorruptException] on failure.
     */
    fun readScopesDetailed(uid: String): DurableReadResult<List<CloudReconciliationScope>> {
        if (uid.isBlank()) return DurableReadResult.Absent
        return synchronized(lock) {
            AtomicFileIo.readValidatedWithRecovery(
                targetFile = fileForUid(uid),
                label = "Reconciliation journal",
                parse = ::parseScopeLines,
                syncDirectory = syncDirectory
            )
        }
    }

    override fun loadScopes(uid: String): List<CloudReconciliationScope> =
        when (val result = readScopesDetailed(uid)) {
            DurableReadResult.Absent -> emptyList()
            is DurableReadResult.Valid -> result.value
            is DurableReadResult.RecoveredFromBackup -> result.value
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
                AtomicFileIo.writeUtf8Atomic(
                    targetFile = target,
                    lines = lines,
                    parseExisting = ::parseScopeLines,
                    syncDirectory = syncDirectory
                )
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

    internal fun backupFileForUid(uid: String): File =
        AtomicFileIo.bakFileFor(fileForUid(uid))

    internal fun tempFileForUid(uid: String): File =
        AtomicFileIo.tmpFileFor(fileForUid(uid))

    private fun parseScopeLines(lines: List<String>): AtomicFileIo.ParseAttempt<List<CloudReconciliationScope>> {
        if (lines.isEmpty()) {
            return AtomicFileIo.ParseAttempt.Corrupt("empty_file")
        }
        val header = lines.first().trim()
        if (header != HEADER_V1) {
            return AtomicFileIo.ParseAttempt.Corrupt("invalid_header")
        }
        val dataLines = lines.drop(1).map { it.trim() }.filter { it.isNotEmpty() }
        if (dataLines.isEmpty()) {
            return AtomicFileIo.ParseAttempt.Corrupt("missing_entries")
        }
        val scopes = ArrayList<CloudReconciliationScope>(dataLines.size)
        for ((idx, line) in dataLines.withIndex()) {
            val parsed = CloudReconciliationScope.deserialize(line)
                ?: return AtomicFileIo.ParseAttempt.Corrupt("malformed_entry_line_${idx + 2}")
            scopes.add(parsed)
        }
        return AtomicFileIo.ParseAttempt.Parsed(scopes.distinct())
    }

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
 *
 * If [primary.loadScopes] throws (e.g. corrupt/unreadable journal), the exception propagates
 * immediately without touching or deleting the legacy `SharedPreferences` data.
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
 *
 * Never masks I/O errors or corrupt mapping files as an empty map; recovers safely from `.bak`
 * when primary is missing/corrupt and throws [SyncPersistenceReadException] or
 * [SyncPersistenceCorruptException] while preserving all files intact if no valid copy exists.
 */
class AtomicFileMigrationIdMapStore(
    private val directory: File,
    private val syncDirectory: (File) -> Unit = {}
) : MigrationIdMapStore {
    private val lock = Any()

    /**
     * Reads mappings with full status distinction ([DurableReadResult.Absent],
     * [DurableReadResult.Valid], or [DurableReadResult.RecoveredFromBackup]).
     * Throws [SyncPersistenceReadException] or [SyncPersistenceCorruptException] on failure.
     */
    fun readMappingsDetailed(uid: String): DurableReadResult<Map<String, String>> {
        if (uid.isBlank()) return DurableReadResult.Absent
        return synchronized(lock) {
            AtomicFileIo.readValidatedWithRecovery(
                targetFile = fileForUid(uid),
                label = "Migration ID map",
                parse = ::parseMappingLines,
                syncDirectory = syncDirectory
            )
        }
    }

    override fun loadMappings(uid: String): Map<String, String> =
        when (val result = readMappingsDetailed(uid)) {
            DurableReadResult.Absent -> emptyMap()
            is DurableReadResult.Valid -> result.value
            is DurableReadResult.RecoveredFromBackup -> result.value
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
            AtomicFileIo.writeUtf8Atomic(
                targetFile = target,
                lines = lines,
                parseExisting = ::parseMappingLines,
                syncDirectory = syncDirectory
            )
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

    internal fun backupFileForUid(uid: String): File =
        AtomicFileIo.bakFileFor(fileForUid(uid))

    internal fun tempFileForUid(uid: String): File =
        AtomicFileIo.tmpFileFor(fileForUid(uid))

    private fun parseMappingLines(lines: List<String>): AtomicFileIo.ParseAttempt<Map<String, String>> {
        if (lines.isEmpty()) {
            return AtomicFileIo.ParseAttempt.Corrupt("empty_file")
        }
        val header = lines.first().trim()
        if (header != HEADER_V1) {
            return AtomicFileIo.ParseAttempt.Corrupt("invalid_header")
        }
        val dataLines = lines.drop(1).map { it.trim() }.filter { it.isNotEmpty() }
        if (dataLines.isEmpty()) {
            return AtomicFileIo.ParseAttempt.Corrupt("missing_entries")
        }
        val result = LinkedHashMap<String, String>(dataLines.size)
        for ((idx, trimmed) in dataLines.withIndex()) {
            val parts = trimmed.split('|')
            if (parts.size != 3) {
                return AtomicFileIo.ParseAttempt.Corrupt("malformed_entry_line_${idx + 2}")
            }
            val key = "${parts[0]}|${parts[1]}"
            val targetId = parts[2]
            if (!KEY_REGEX.matches(key) || !LocalMigrationCoordinator.isValidFirestoreId(targetId)) {
                return AtomicFileIo.ParseAttempt.Corrupt("invalid_mapping_line_${idx + 2}")
            }
            val previous = result.put(key, targetId)
            if (previous != null && previous != targetId) {
                return AtomicFileIo.ParseAttempt.Corrupt("conflicting_duplicate_key_line_${idx + 2}")
            }
        }
        return AtomicFileIo.ParseAttempt.Parsed(result)
    }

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
 * - **Never** treats an unreadable or corrupted mapping store as empty: propagates the read error
 *   without invoking [idGenerator] and without overwriting or deleting existing disk files.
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
    private var lastReadFailure: Throwable? = null
    private val cachedMappings = LinkedHashMap<String, String>()

    val isCorruptOrUnreadable: Boolean
        get() = synchronized(lock) { lastReadFailure != null }

    val lastReadError: Throwable?
        get() = synchronized(lock) { lastReadFailure }

    fun ensureLoaded() {
        synchronized(lock) {
            ensureLoadedLocked()
        }
    }

    /**
     * Returns [localId] if already valid for Firestore, or the persisted mapped Firestore ID if
     * one has already been allocated for ([kind], [localId]); otherwise `null`.
     *
     * Throws [SyncPersistenceException] / [IOException] if an existing mapping file is corrupt or
     * unreadable — never returns `null` to mask a read error.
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
     *
     * Propagates read errors instead of treating a corrupt map as unmapped.
     */
    fun lookupOrOriginal(kind: MigrationEntityKind, localId: String): String =
        lookupExisting(kind, localId) ?: localId

    /**
     * Resolves [localId] to a valid Firestore document ID, allocating and durably persisting a
     * stable mapping on first encounter for invalid local IDs.
     *
     * Never invokes [idGenerator] and never overwrites disk if the existing mapping store fails
     * to load cleanly.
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
     *
     * Always verifies that existing mappings can be loaded cleanly first so a corrupt/unreadable
     * map halts migration rather than generating duplicate UUIDs.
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
     *
     * Refuses to delete files while [lastReadError] indicates an unreadable/corrupt mapping store.
     */
    fun clear() {
        synchronized(lock) {
            val activeFailure = lastReadFailure
            if (!loaded && activeFailure != null) {
                throw SyncPersistenceReadException(
                    "Refusing to clear unreadable/corrupt migration ID map",
                    activeFailure
                )
            }
            store?.clear(uid)
            cachedMappings.clear()
            loaded = true
            lastReadFailure = null
        }
    }

    private fun ensureLoadedLocked() {
        if (loaded) return
        val backingStore = store
        if (backingStore == null) {
            loaded = true
            lastReadFailure = null
            return
        }
        val loadedMap = try {
            backingStore.loadMappings(uid)
        } catch (t: Throwable) {
            lastReadFailure = t
            throw t
        }
        cachedMappings.clear()
        cachedMappings.putAll(loadedMap)
        loaded = true
        lastReadFailure = null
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
