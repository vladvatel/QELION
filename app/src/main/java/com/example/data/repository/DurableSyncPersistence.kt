package com.example.data.repository

import java.io.File
import java.io.FileInputStream
import java.io.FileNotFoundException
import java.io.FileOutputStream
import java.io.IOException
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.util.UUID

/**
 * Classifies controlled durable-persistence failures so callers never mistake an inaccessible,
 * unreadable, or corrupted file for a legitimately absent (empty) journal or ID map.
 */
enum class SyncPersistenceErrorKind {
    IO_ERROR,
    ACCESS_DENIED,
    CORRUPT_DATA
}

/**
 * Controlled exception raised when durable reconciliation/migration files cannot be safely read,
 * verified, written, or recovered from a verified backup. Extends [IOException] for
 * interoperability with I/O callers.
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

/** Raised when a durable file or ancestor directory is inaccessible due to permission/security denial. */
class SyncPersistenceAccessException(
    message: String,
    cause: Throwable? = null
) : SyncPersistenceException(SyncPersistenceErrorKind.ACCESS_DENIED, message, cause)

/** Raised when durable files exist (or their state cannot be verified) due to I/O errors. */
class SyncPersistenceReadException(
    message: String,
    cause: Throwable? = null
) : SyncPersistenceException(SyncPersistenceErrorKind.IO_ERROR, message, cause)

/**
 * Explicit filesystem path-probe outcome avoiding the ambiguous boolean contract of
 * `java.io.File.exists()`, which returns `false` not only for `ENOENT` but also for `EACCES`,
 * `EPERM`, `EIO`, `ENOTDIR`, and `ELOOP`.
 */
sealed interface FileProbeResult {
    /** The path was reliably confirmed absent (`ENOENT`), with all existing ancestors traversable. */
    data object ConfirmedAbsent : FileProbeResult

    /** The path exists and resolves to a regular file. */
    data object RegularFile : FileProbeResult

    /** The path exists and resolves to a directory. */
    data object Directory : FileProbeResult

    /** The path exists as a non-regular, non-directory entry (e.g. broken symlink, FIFO, socket). */
    data object OtherNonRegular : FileProbeResult

    /** Access to the path or an ancestor directory was denied (`EACCES`/`EPERM`/`SecurityException`). */
    data class Inaccessible(val cause: Throwable) : FileProbeResult

    /** Probing failed due to an I/O or path-resolution error (`EIO`, `ENOTDIR`, `ELOOP`, etc.). */
    data class IoError(val cause: Throwable) : FileProbeResult
}

/**
 * Minimal injectable filesystem abstraction for durable journal and migration ID map stores.
 *
 * Production Android code wires an `android.system.Os` implementation (API 21+, exact kernel
 * `errno` semantics). Pure-JVM defaults to [DefaultDurableFileSystem] using `java.nio.file`
 * attribute probing (or reflective `android.system.Os` on API 24–25) without falling back to
 * `File.exists()`. Tests can supply a deterministic fake implementation to simulate access denied,
 * probe I/O errors, or mid-write interruptions regardless of OS user privileges (e.g. `root`).
 */
interface DurableFileSystem {
    /** Probes [file] explicitly without conflating absence with permission or I/O errors. */
    fun probe(file: File): FileProbeResult

    /** Reads all bytes from [file], throwing [SyncPersistenceAccessException] or [SyncPersistenceReadException] on failure. */
    fun readBytes(file: File): ByteArray

    /** Writes [bytes] to [file], flushes buffers, and invokes `fsync` on contents and metadata. */
    fun writeBytesSynced(file: File, bytes: ByteArray)

    /** Creates [directory] (and missing parents) and verifies it probes as [FileProbeResult.Directory]. */
    fun createDirectories(directory: File)

    /** Atomically renames [source] to [target] within the same directory. */
    fun rename(source: File, target: File): Boolean

    /** Deletes [file], returning `true` if deleted. Throws [SyncPersistenceAccessException] / [IOException] on failure. */
    fun delete(file: File): Boolean
}

/**
 * Pure-JVM & Android API 24+ compatible [DurableFileSystem] that never relies on the ambiguous
 * boolean returned by `java.io.File.exists()`.
 *
 * Probing strategy:
 * 1. `java.nio.file.Files.readAttributes` (with `NOFOLLOW_LINKS`, following symlinks explicitly so
 *    broken symlinks are reported as [FileProbeResult.OtherNonRegular] rather than absent) — active
 *    on desktop JVM 7+ and Android API 26+.
 * 2. Reflective `android.system.Os.lstat` / `Os.stat` — active on Android API 24–25 if a caller
 *    instantiates a store directly without passing the dedicated Android POSIX filesystem.
 * 3. Fails closed with [FileProbeResult.IoError] if neither probing mechanism is available.
 */
object DefaultDurableFileSystem : DurableFileSystem {
    private val pathProber: ((File) -> FileProbeResult)? by lazy {
        NioPathProber.tryCreate() ?: AndroidOsReflectiveProber.tryCreate()
    }

    override fun probe(file: File): FileProbeResult {
        val prober = pathProber
            ?: return FileProbeResult.IoError(
                IOException("Cannot reliably probe path state without NIO or POSIX stat: ${file.name}")
            )
        return prober(file)
    }

    override fun readBytes(file: File): ByteArray = try {
        FileInputStream(file).use { it.readBytes() }
    } catch (e: SecurityException) {
        throw SyncPersistenceAccessException("Access denied reading ${file.name}", e)
    } catch (e: FileNotFoundException) {
        if (isPermissionDeniedMessage(e.message) || probe(file) is FileProbeResult.Inaccessible) {
            throw SyncPersistenceAccessException("Access denied reading ${file.name}", e)
        }
        throw SyncPersistenceReadException("Failed to open ${file.name}", e)
    } catch (e: SyncPersistenceException) {
        throw e
    } catch (e: IOException) {
        throw SyncPersistenceReadException("I/O error reading ${file.name}", e)
    }

    override fun writeBytesSynced(file: File, bytes: ByteArray) {
        var opened = false
        try {
            FileOutputStream(file, false).use { fos ->
                opened = true
                fos.write(bytes)
                fos.flush()
                // FileChannel.force(true) invokes fsync on both file contents and metadata (API 1+).
                fos.channel.force(true)
            }
        } catch (t: Throwable) {
            if (opened) {
                runCatching { file.delete() }
            }
            when (t) {
                is SyncPersistenceException -> throw t
                is SecurityException -> throw SyncPersistenceAccessException(
                    "Access denied writing ${file.name}",
                    t
                )
                is FileNotFoundException -> {
                    if (isPermissionDeniedMessage(t.message) || probe(file) is FileProbeResult.Inaccessible) {
                        throw SyncPersistenceAccessException("Access denied writing ${file.name}", t)
                    }
                    throw SyncPersistenceReadException("Failed to durably write temp file: ${file.name}", t)
                }
                is IOException -> throw t
                else -> throw IOException("Failed to durably write temp file: ${file.name}", t)
            }
        }
    }

    override fun createDirectories(directory: File) {
        try {
            directory.mkdirs()
        } catch (e: SecurityException) {
            throw SyncPersistenceAccessException(
                "Access denied creating durable sync directory: ${directory.name}",
                e
            )
        }
        when (val after = probe(directory)) {
            FileProbeResult.Directory -> return
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "Durable sync directory is inaccessible: ${directory.name}",
                after.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "Could not verify durable sync directory: ${directory.name}",
                after.cause
            )
            FileProbeResult.RegularFile,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "Durable sync path is not a directory: ${directory.name}"
            )
            FileProbeResult.ConfirmedAbsent -> throw SyncPersistenceReadException(
                "Could not create durable sync directory: ${directory.name}"
            )
        }
    }

    override fun rename(source: File, target: File): Boolean = try {
        source.renameTo(target)
    } catch (e: SecurityException) {
        throw SyncPersistenceAccessException(
            "Access denied renaming ${source.name} to ${target.name}",
            e
        )
    }

    override fun delete(file: File): Boolean = try {
        file.delete()
    } catch (e: SecurityException) {
        throw SyncPersistenceAccessException("Access denied deleting ${file.name}", e)
    }

    internal fun isPermissionDeniedMessage(message: String?): Boolean {
        if (message.isNullOrEmpty()) return false
        return message.contains("Permission denied", ignoreCase = true) ||
            message.contains("Access is denied", ignoreCase = true) ||
            message.contains("Operation not permitted", ignoreCase = true)
    }

    private object NioPathProber {
        fun tryCreate(): ((File) -> FileProbeResult)? = runCatching {
            val fileToPath: Method = File::class.java.getMethod("toPath")
            val pathClass: Class<*> = Class.forName("java.nio.file.Path")
            val filesClass: Class<*> = Class.forName("java.nio.file.Files")
            val basicAttrsClass: Class<*> = Class.forName("java.nio.file.attribute.BasicFileAttributes")
            val linkOptionClass: Class<*> = Class.forName("java.nio.file.LinkOption")
            val linkOptionArrayClass: Class<*> = java.lang.reflect.Array.newInstance(linkOptionClass, 0).javaClass
            val readAttributes: Method = filesClass.getMethod(
                "readAttributes",
                pathClass,
                Class::class.java,
                linkOptionArrayClass
            )
            val noFollowOptions: Any = java.lang.reflect.Array.newInstance(linkOptionClass, 1).also { arr ->
                val noFollow = linkOptionClass.getField("NOFOLLOW_LINKS").get(null)
                java.lang.reflect.Array.set(arr, 0, noFollow)
            }
            val followOptions: Any = java.lang.reflect.Array.newInstance(linkOptionClass, 0)
            val isRegularFile: Method = basicAttrsClass.getMethod("isRegularFile")
            val isDirectory: Method = basicAttrsClass.getMethod("isDirectory")
            val isSymbolicLink: Method = basicAttrsClass.getMethod("isSymbolicLink")
            val noSuchFileClass: Class<*> = Class.forName("java.nio.file.NoSuchFileException")
            val accessDeniedClass: Class<*> = Class.forName("java.nio.file.AccessDeniedException")

            fun classifyAttrs(attrs: Any): FileProbeResult = when {
                isRegularFile.invoke(attrs) == true -> FileProbeResult.RegularFile
                isDirectory.invoke(attrs) == true -> FileProbeResult.Directory
                else -> FileProbeResult.OtherNonRegular
            }

            fun mapThrowable(file: File, raw: Throwable, treatNoSuchFileAsBrokenLink: Boolean): FileProbeResult {
                val cause = if (raw is InvocationTargetException && raw.targetException != null) {
                    raw.targetException
                } else {
                    raw
                }
                return when {
                    noSuchFileClass.isInstance(cause) -> {
                        if (treatNoSuchFileAsBrokenLink) FileProbeResult.OtherNonRegular
                        else FileProbeResult.ConfirmedAbsent
                    }
                    accessDeniedClass.isInstance(cause) || cause is SecurityException ->
                        FileProbeResult.Inaccessible(cause)
                    cause is IOException -> FileProbeResult.IoError(cause)
                    else -> FileProbeResult.IoError(
                        IOException("Unexpected error probing ${file.name}: ${cause.javaClass.simpleName}", cause)
                    )
                }
            }

            { file: File ->
                val path = try {
                    fileToPath.invoke(file)
                } catch (t: Throwable) {
                    val cause = (t as? InvocationTargetException)?.targetException ?: t
                    null to FileProbeResult.IoError(
                        IOException("Invalid path ${file.name}: ${cause.javaClass.simpleName}", cause)
                    )
                }
                if (path is Pair<*, *>) {
                    path.second as FileProbeResult
                } else {
                    try {
                        val attrs = readAttributes.invoke(null, path, basicAttrsClass, noFollowOptions)
                        if (attrs == null) {
                            FileProbeResult.IoError(IOException("Null file attributes for ${file.name}"))
                        } else if (isSymbolicLink.invoke(attrs) == true) {
                            try {
                                val targetAttrs = readAttributes.invoke(null, path, basicAttrsClass, followOptions)
                                if (targetAttrs == null) {
                                    FileProbeResult.IoError(IOException("Null symlink target attributes for ${file.name}"))
                                } else {
                                    classifyAttrs(targetAttrs)
                                }
                            } catch (t: Throwable) {
                                mapThrowable(file, t, treatNoSuchFileAsBrokenLink = true)
                            }
                        } else {
                            classifyAttrs(attrs)
                        }
                    } catch (t: Throwable) {
                        mapThrowable(file, t, treatNoSuchFileAsBrokenLink = false)
                    }
                }
            }
        }.getOrNull()
    }

    private object AndroidOsReflectiveProber {
        fun tryCreate(): ((File) -> FileProbeResult)? = runCatching {
            val osClass = Class.forName("android.system.Os")
            val osConstantsClass = Class.forName("android.system.OsConstants")
            val errnoExClass = Class.forName("android.system.ErrnoException")
            val structStatClass = Class.forName("android.system.StructStat")
            val lstat = osClass.getMethod("lstat", String::class.java)
            val stat = osClass.getMethod("stat", String::class.java)
            val isReg = osConstantsClass.getMethod("S_ISREG", Int::class.javaPrimitiveType)
            val isDir = osConstantsClass.getMethod("S_ISDIR", Int::class.javaPrimitiveType)
            val isLnk = osConstantsClass.getMethod("S_ISLNK", Int::class.javaPrimitiveType)
            val stModeField = structStatClass.getField("st_mode")
            val errnoField = errnoExClass.getField("errno")
            val enoent = osConstantsClass.getField("ENOENT").getInt(null)
            val eacces = osConstantsClass.getField("EACCES").getInt(null)
            val eperm = osConstantsClass.getField("EPERM").getInt(null)

            fun classifyMode(mode: Int): FileProbeResult = when {
                isReg.invoke(null, mode) == true -> FileProbeResult.RegularFile
                isDir.invoke(null, mode) == true -> FileProbeResult.Directory
                else -> FileProbeResult.OtherNonRegular
            }

            fun mapThrowable(file: File, raw: Throwable, brokenLinkOnEnoent: Boolean): FileProbeResult {
                val cause = (raw as? InvocationTargetException)?.targetException ?: raw
                if (cause is SecurityException) return FileProbeResult.Inaccessible(cause)
                if (errnoExClass.isInstance(cause)) {
                    val errno = errnoField.getInt(cause)
                    return when (errno) {
                        enoent -> if (brokenLinkOnEnoent) FileProbeResult.OtherNonRegular else FileProbeResult.ConfirmedAbsent
                        eacces, eperm -> FileProbeResult.Inaccessible(cause)
                        else -> FileProbeResult.IoError(
                            IOException("stat failed for ${file.name} (errno=$errno)", cause)
                        )
                    }
                }
                return FileProbeResult.IoError(
                    IOException("Unexpected stat failure for ${file.name}", cause)
                )
            }

            { file: File ->
                try {
                    val st = lstat.invoke(null, file.path)
                    val mode = stModeField.getInt(st)
                    if (isLnk.invoke(null, mode) == true) {
                        try {
                            val targetSt = stat.invoke(null, file.path)
                            classifyMode(stModeField.getInt(targetSt))
                        } catch (t: Throwable) {
                            mapThrowable(file, t, brokenLinkOnEnoent = true)
                        }
                    } else {
                        classifyMode(mode)
                    }
                } catch (t: Throwable) {
                    mapThrowable(file, t, brokenLinkOnEnoent = false)
                }
            }
        }.getOrNull()
    }
}

/**
 * Explicit outcome distinguishing a legitimately confirmed-absent durable file from a verified
 * valid file or a safe recovery from a verified backup copy.
 *
 * Inaccessible, unreadable, or completely corrupted stores never return [Absent]; they throw
 * [SyncPersistenceAccessException], [SyncPersistenceReadException], or
 * [SyncPersistenceCorruptException] while leaving existing files untouched on disk.
 */
sealed interface DurableReadResult<out T> {
    /** Parent directory or all of primary, backup, and temp files are confirmed absent (`ENOENT`). */
    data object Absent : DurableReadResult<Nothing>

    /** Primary file exists and passed strict header + record validation. */
    data class Valid<T>(val value: T) : DurableReadResult<T>

    /**
     * Primary file was confirmed absent or corrupt, and the backup copy passed strict
     * validation and was recovered safely (with best-effort atomic promotion back to primary).
     */
    data class RecoveredFromBackup<T>(val value: T) : DurableReadResult<T>
}

/**
 * Pure-JVM, API 24+ compatible atomic file persistence and recovery helper using explicit path
 * probing ([FileProbeResult]), strict UTF-8 decoding, temp-file + `flush()` + `fsync` +
 * same-directory atomic rename (`rename(2)` on POSIX/Android) + last-known-good `.bak`
 * preservation across updates.
 *
 * Safety invariants:
 * - Never relies on `java.io.File.exists()` to decide absence, recovery, overwrite, or deletion.
 * - Allows creating a new file **only** when primary, `.bak`, and `.tmp` are all confirmed absent.
 * - Allows updating or deleting an existing file **only** after verifying it is a readable, valid
 *   regular file; corrupt or inaccessible files are never overwritten or deleted.
 * - On updates, writes and fsyncs the new `.tmp` **before** updating `.bak`, then syncs `.bak`
 *   and the parent directory **before** atomically replacing the primary file, so failures during
 *   temp or backup writes leave both primary and previous backup completely untouched byte-for-byte.
 *
 * Durability note: `FileChannel.force(true)` / `Os.fsync` and best-effort parent-directory `fsync`
 * request the OS to flush file data, metadata, and directory entries to storage; actual power-loss
 * durability remains subject to OS kernel, filesystem mount options, and device flash controller
 * guarantees.
 */
internal object AtomicFileIo {
    internal const val TMP_SUFFIX = ".tmp"
    internal const val BAK_SUFFIX = ".bak"
    private const val BAK_TMP_SUFFIX = ".bak.tmp"
    private const val RECOVER_TMP_SUFFIX = ".recover.tmp"

    internal sealed interface ParseAttempt<out T> {
        data class Parsed<T>(val value: T, val rawBytes: ByteArray = ByteArray(0)) : ParseAttempt<T>
        data class Corrupt(val reason: String) : ParseAttempt<Nothing>
        data class AccessDenied(val error: Throwable) : ParseAttempt<Nothing>
        data class IoFailure(val error: Throwable) : ParseAttempt<Nothing>
    }

    fun tmpFileFor(targetFile: File): File =
        File(targetFile.parentFile, "${targetFile.name}$TMP_SUFFIX")

    fun bakFileFor(targetFile: File): File =
        File(targetFile.parentFile, "${targetFile.name}$BAK_SUFFIX")

    fun <T> writeUtf8Atomic(
        targetFile: File,
        label: String,
        lines: List<String>,
        parseExisting: (List<String>) -> ParseAttempt<T>,
        fileSystem: DurableFileSystem = DefaultDurableFileSystem,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
            ?: throw SyncPersistenceReadException("$label path has no parent directory: ${targetFile.path}")

        when (val parentProbe = fileSystem.probe(parent)) {
            FileProbeResult.Directory -> Unit
            FileProbeResult.ConfirmedAbsent -> fileSystem.createDirectories(parent)
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label parent directory is inaccessible: ${parent.name}",
                parentProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label parent directory state could not be verified: ${parent.name}",
                parentProbe.cause
            )
            FileProbeResult.RegularFile,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label parent path is not a directory: ${parent.name}"
            )
        }

        val bakFile = bakFileFor(targetFile)
        val tmpFile = tmpFileFor(targetFile)
        val bakTmpFile = File(parent, "${targetFile.name}$BAK_TMP_SUFFIX")

        // 1) Strictly verify existing state BEFORE creating or writing any file.
        val existingValidBytes: ByteArray? = when (val primaryProbe = fileSystem.probe(targetFile)) {
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label target file is inaccessible; refusing to overwrite (${targetFile.name})",
                primaryProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label target file state could not be verified; refusing to overwrite (${targetFile.name})",
                primaryProbe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label target path is not a regular file; refusing to overwrite (${targetFile.name})"
            )
            FileProbeResult.RegularFile -> {
                when (val existingAttempt = readAndParse(targetFile, parseExisting, fileSystem)) {
                    is ParseAttempt.Parsed -> existingAttempt.rawBytes
                    is ParseAttempt.AccessDenied -> throw SyncPersistenceAccessException(
                        "$label target file is inaccessible; refusing to overwrite (${targetFile.name})",
                        existingAttempt.error
                    )
                    is ParseAttempt.IoFailure -> throw SyncPersistenceReadException(
                        "$label target file could not be read; refusing to overwrite (${targetFile.name})",
                        existingAttempt.error
                    )
                    is ParseAttempt.Corrupt -> throw SyncPersistenceCorruptException(
                        "$label target file is corrupt (${existingAttempt.reason}); refusing to overwrite (${targetFile.name})"
                    )
                }
            }
            FileProbeResult.ConfirmedAbsent -> {
                // Allow initial creation ONLY when backup and temp files are also confirmed absent.
                ensureConfirmedAbsentForFreshAction(bakFile, "$label backup", "create new file", fileSystem)
                ensureConfirmedAbsentForFreshAction(tmpFile, "$label uncommitted temp file", "create new file", fileSystem)
                null
            }
        }

        // 2) Verify staging and backup target paths are accessible regular files or absent BEFORE writing.
        if (existingValidBytes != null) {
            ensureReplaceablePath(bakFile, "$label backup", fileSystem)
            ensureReplaceablePath(bakTmpFile, "$label backup staging file", fileSystem)
            ensureReplaceablePath(tmpFile, "$label temp file", fileSystem)
        }

        // 3) Stage & fsync the new payload first so any write/ENOSPC/IO interruption leaves both the
        //    existing primary file AND any prior backup file completely untouched byte-for-byte.
        val payload = encodeLines(lines)
        fileSystem.writeBytesSynced(tmpFile, payload)

        // 4) If updating an existing valid primary, durably snapshot its verified bytes into .bak
        //    and sync the parent directory BEFORE atomically replacing primary.
        if (existingValidBytes != null) {
            try {
                fileSystem.writeBytesSynced(bakTmpFile, existingValidBytes)
                replaceAtomically(bakTmpFile, bakFile, preserveExistingAsBackup = false, fileSystem = fileSystem)
                syncDirectory(parent)
            } catch (t: Throwable) {
                bestEffortDeleteRegular(bakTmpFile, fileSystem)
                bestEffortDeleteRegular(tmpFile, fileSystem)
                throw t
            }
        }

        // 5) Atomically replace targetFile with the fsynced tmpFile, then sync the directory entry.
        try {
            replaceAtomically(tmpFile, targetFile, preserveExistingAsBackup = true, fileSystem = fileSystem)
        } catch (t: Throwable) {
            // Preserve existing targetFile and bakFile untouched; discard only uncommitted tmpFile.
            bestEffortDeleteRegular(tmpFile, fileSystem)
            throw t
        }
        syncDirectory(parent)
    }

    /**
     * Reads and strictly validates [targetFile], recovering safely from `.bak` only when primary
     * is confirmed absent or corrupt.
     *
     * Guarantees:
     * - Returns [DurableReadResult.Absent] **only** when the parent directory is confirmed absent,
     *   or when primary, `.bak`, and `.tmp` are ALL confirmed absent (`ENOENT`).
     * - Never masks [FileProbeResult.Inaccessible] or [FileProbeResult.IoError] as absent and never
     *   silently downgrades over an inaccessible/unreadable primary file.
     * - Never deletes `.bak` or `.tmp` **before** confirming a verified valid copy exists.
     * - When no valid copy exists, preserves **all** existing files byte-for-byte intact and throws
     *   [SyncPersistenceAccessException], [SyncPersistenceReadException], or
     *   [SyncPersistenceCorruptException].
     * - Does not blindly promote an uncommitted `.tmp` file (because the existing V1 line format
     *   has no commit trailer/checksum, so a `.tmp` could be truncated after a partial subset of
     *   valid lines).
     */
    fun <T> readValidatedWithRecovery(
        targetFile: File,
        label: String,
        parse: (List<String>) -> ParseAttempt<T>,
        fileSystem: DurableFileSystem = DefaultDurableFileSystem,
        syncDirectory: (File) -> Unit = {}
    ): DurableReadResult<T> {
        val parent = targetFile.parentFile
            ?: throw SyncPersistenceReadException("$label path has no parent directory: ${targetFile.name}")

        when (val parentProbe = fileSystem.probe(parent)) {
            FileProbeResult.ConfirmedAbsent -> return DurableReadResult.Absent
            FileProbeResult.Directory -> Unit
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label parent directory is inaccessible: ${parent.name}",
                parentProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label parent directory state could not be verified: ${parent.name}",
                parentProbe.cause
            )
            FileProbeResult.RegularFile,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label parent path is not a directory: ${parent.name}"
            )
        }

        val bakFile = bakFileFor(targetFile)
        val tmpFile = tmpFileFor(targetFile)
        val bakTmpFile = File(parent, "${targetFile.name}$BAK_TMP_SUFFIX")
        val recoverTmpFile = File(parent, "${targetFile.name}$RECOVER_TMP_SUFFIX")

        // 1) Inspect primary file first (authoritative newest version when valid).
        val primaryProbe = fileSystem.probe(targetFile)
        val primaryCorruptReason: String? = when (primaryProbe) {
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label is inaccessible (${targetFile.name}): ${primaryProbe.cause.javaClass.simpleName}",
                primaryProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label state could not be verified (${targetFile.name}): ${primaryProbe.cause.javaClass.simpleName}",
                primaryProbe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label path is not a regular file (${targetFile.name})"
            )
            FileProbeResult.RegularFile -> {
                when (val attempt = readAndParse(targetFile, parse, fileSystem)) {
                    is ParseAttempt.Parsed -> {
                        // Only AFTER confirming primary is valid, remove leftover staging/temp files.
                        cleanupTempFiles(fileSystem, tmpFile, bakTmpFile, recoverTmpFile)
                        return DurableReadResult.Valid(attempt.value)
                    }
                    is ParseAttempt.AccessDenied -> throw SyncPersistenceAccessException(
                        "$label could not be accessed (${targetFile.name}): ${attempt.error.javaClass.simpleName}",
                        attempt.error
                    )
                    is ParseAttempt.IoFailure -> throw SyncPersistenceReadException(
                        "$label could not be read (${targetFile.name}): ${attempt.error.javaClass.simpleName}",
                        attempt.error
                    )
                    is ParseAttempt.Corrupt -> attempt.reason
                }
            }
            FileProbeResult.ConfirmedAbsent -> null
        }

        // 2) Primary is confirmed absent or corrupt -> inspect backup copy BEFORE touching anything.
        val bakProbe = fileSystem.probe(bakFile)
        val bakCorruptReason: String? = when (bakProbe) {
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label backup is inaccessible (${bakFile.name}): ${bakProbe.cause.javaClass.simpleName}",
                bakProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label backup state could not be verified (${bakFile.name}): ${bakProbe.cause.javaClass.simpleName}",
                bakProbe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label backup path is not a regular file (${bakFile.name})"
            )
            FileProbeResult.RegularFile -> {
                when (val attempt = readAndParse(bakFile, parse, fileSystem)) {
                    is ParseAttempt.Parsed -> {
                        // Best-effort atomic promotion of verified backup back to primary.
                        // Never delete bakFile here; if promotion fails, bakFile remains intact.
                        runCatching {
                            fileSystem.writeBytesSynced(recoverTmpFile, attempt.rawBytes)
                            replaceAtomically(
                                recoverTmpFile,
                                targetFile,
                                preserveExistingAsBackup = false,
                                fileSystem = fileSystem
                            )
                            syncDirectory(parent)
                        }.onFailure {
                            bestEffortDeleteRegular(recoverTmpFile, fileSystem)
                        }
                        // Verified backup exists -> safe to discard incomplete orphan .tmp files.
                        cleanupTempFiles(fileSystem, tmpFile, bakTmpFile, recoverTmpFile)
                        return DurableReadResult.RecoveredFromBackup(attempt.value)
                    }
                    is ParseAttempt.AccessDenied -> throw SyncPersistenceAccessException(
                        "$label backup could not be accessed (${bakFile.name}): ${attempt.error.javaClass.simpleName}",
                        attempt.error
                    )
                    is ParseAttempt.IoFailure -> throw SyncPersistenceReadException(
                        "$label backup could not be read (${bakFile.name}): ${attempt.error.javaClass.simpleName}",
                        attempt.error
                    )
                    is ParseAttempt.Corrupt -> attempt.reason
                }
            }
            FileProbeResult.ConfirmedAbsent -> null
        }

        // 3) Neither primary nor backup yielded a valid copy.
        if (primaryProbe is FileProbeResult.ConfirmedAbsent && bakProbe is FileProbeResult.ConfirmedAbsent) {
            when (val tmpProbe = fileSystem.probe(tmpFile)) {
                FileProbeResult.ConfirmedAbsent -> {
                    // Best-effort cleanup of abandoned internal staging temps when confirmed empty.
                    cleanupTempFiles(fileSystem, bakTmpFile, recoverTmpFile)
                    return DurableReadResult.Absent
                }
                is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                    "$label temp file is inaccessible (${tmpFile.name}): ${tmpProbe.cause.javaClass.simpleName}",
                    tmpProbe.cause
                )
                is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                    "$label temp file state could not be verified (${tmpFile.name}): ${tmpProbe.cause.javaClass.simpleName}",
                    tmpProbe.cause
                )
                FileProbeResult.Directory,
                FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                    "$label temp path is not a regular file (${tmpFile.name})"
                )
                FileProbeResult.RegularFile -> throw SyncPersistenceCorruptException(
                    "$label is corrupt and no valid backup is available (${targetFile.name}: only_uncommitted_tmp_present)"
                )
            }
        }

        val reasonSummary = buildList {
            if (primaryCorruptReason != null) add("primary=$primaryCorruptReason")
            if (bakCorruptReason != null) add("backup=$bakCorruptReason")
        }.joinToString(", ").ifEmpty { "corrupt_or_unrecoverable" }

        throw SyncPersistenceCorruptException(
            message = "$label is corrupt and no valid backup is available (${targetFile.name}: $reasonSummary)"
        )
    }

    /**
     * Deletes a verified-valid (or confirmed-absent) durable file and its backup/temp companions.
     * Refuses to delete corrupt, inaccessible, or unrecovered backup/temp files so data cannot be
     * silently wiped when state is unsafe.
     */
    fun <T> deleteDurable(
        targetFile: File,
        label: String,
        parseExisting: (List<String>) -> ParseAttempt<T>,
        fileSystem: DurableFileSystem = DefaultDurableFileSystem,
        syncDirectory: (File) -> Unit = {}
    ) {
        val parent = targetFile.parentFile
            ?: throw SyncPersistenceReadException("$label path has no parent directory: ${targetFile.name}")

        when (val parentProbe = fileSystem.probe(parent)) {
            FileProbeResult.ConfirmedAbsent -> return
            FileProbeResult.Directory -> Unit
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label parent directory is inaccessible: ${parent.name}",
                parentProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label parent directory state could not be verified: ${parent.name}",
                parentProbe.cause
            )
            FileProbeResult.RegularFile,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label parent path is not a directory: ${parent.name}"
            )
        }

        val bakFile = bakFileFor(targetFile)
        val tmpFile = tmpFileFor(targetFile)
        val bakTmpFile = File(parent, "${targetFile.name}$BAK_TMP_SUFFIX")
        val recoverTmpFile = File(parent, "${targetFile.name}$RECOVER_TMP_SUFFIX")

        when (val primaryProbe = fileSystem.probe(targetFile)) {
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label target file is inaccessible; refusing to delete (${targetFile.name})",
                primaryProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label target file state could not be verified; refusing to delete (${targetFile.name})",
                primaryProbe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label target path is not a regular file; refusing to delete (${targetFile.name})"
            )
            FileProbeResult.RegularFile -> {
                when (val attempt = readAndParse(targetFile, parseExisting, fileSystem)) {
                    is ParseAttempt.Parsed -> Unit
                    is ParseAttempt.AccessDenied -> throw SyncPersistenceAccessException(
                        "$label target file is inaccessible; refusing to delete (${targetFile.name})",
                        attempt.error
                    )
                    is ParseAttempt.IoFailure -> throw SyncPersistenceReadException(
                        "$label target file could not be read; refusing to delete (${targetFile.name})",
                        attempt.error
                    )
                    is ParseAttempt.Corrupt -> throw SyncPersistenceCorruptException(
                        "$label target file is corrupt (${attempt.reason}); refusing to delete (${targetFile.name})"
                    )
                }
            }
            FileProbeResult.ConfirmedAbsent -> {
                ensureConfirmedAbsentForFreshAction(bakFile, "$label backup", "delete", fileSystem)
                ensureConfirmedAbsentForFreshAction(tmpFile, "$label uncommitted temp file", "delete", fileSystem)
                cleanupTempFiles(fileSystem, bakTmpFile, recoverTmpFile)
                return
            }
        }

        // Authoritative primary was verified valid; verify backup path before deleting.
        var deletedAny = false
        when (val bakProbe = fileSystem.probe(bakFile)) {
            FileProbeResult.ConfirmedAbsent -> Unit
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$label backup is inaccessible; refusing to delete (${bakFile.name})",
                bakProbe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$label backup state could not be verified; refusing to delete (${bakFile.name})",
                bakProbe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$label backup path is not a regular file; refusing to delete (${bakFile.name})"
            )
            FileProbeResult.RegularFile -> {
                if (!fileSystem.delete(bakFile)) {
                    throw IOException("Failed to delete durable backup file: ${bakFile.name}")
                }
                deletedAny = true
            }
        }

        if (!fileSystem.delete(targetFile)) {
            throw IOException("Failed to delete durable file: ${targetFile.name}")
        }
        deletedAny = true

        cleanupTempFiles(fileSystem, tmpFile, bakTmpFile, recoverTmpFile)
        if (deletedAny) {
            syncDirectory(parent)
        }
    }

    private fun ensureConfirmedAbsentForFreshAction(
        file: File,
        description: String,
        action: String,
        fileSystem: DurableFileSystem
    ) {
        when (val probe = fileSystem.probe(file)) {
            FileProbeResult.ConfirmedAbsent -> Unit
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$description is inaccessible; refusing to $action (${file.name})",
                probe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$description state could not be verified; refusing to $action (${file.name})",
                probe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$description path is not a regular file; refusing to $action (${file.name})"
            )
            FileProbeResult.RegularFile -> throw SyncPersistenceCorruptException(
                "$description exists while primary file is absent; refusing to $action before recovery (${file.name})"
            )
        }
    }

    private fun ensureReplaceablePath(
        file: File,
        description: String,
        fileSystem: DurableFileSystem
    ) {
        when (val probe = fileSystem.probe(file)) {
            FileProbeResult.ConfirmedAbsent,
            FileProbeResult.RegularFile -> Unit
            is FileProbeResult.Inaccessible -> throw SyncPersistenceAccessException(
                "$description is inaccessible (${file.name})",
                probe.cause
            )
            is FileProbeResult.IoError -> throw SyncPersistenceReadException(
                "$description state could not be verified (${file.name})",
                probe.cause
            )
            FileProbeResult.Directory,
            FileProbeResult.OtherNonRegular -> throw SyncPersistenceReadException(
                "$description path is not a regular file (${file.name})"
            )
        }
    }

    private fun encodeLines(lines: List<String>): ByteArray = buildString {
        for (line in lines) {
            append(line)
            append('\n')
        }
    }.toByteArray(StandardCharsets.UTF_8)

    private fun replaceAtomically(
        sourceTmp: File,
        target: File,
        preserveExistingAsBackup: Boolean,
        fileSystem: DurableFileSystem
    ) {
        if (fileSystem.rename(sourceTmp, target)) {
            return
        }
        // On POSIX/Linux/Android, rename(2) atomically replaces an existing regular target in a
        // single syscall. Never disturb the existing valid target via a non-atomic swap on POSIX.
        if (File.separatorChar != '\\') {
            throw IOException("Failed to atomically replace durable file: ${target.name}")
        }
        // Fallback strictly for Windows hosts where File.renameTo over an existing file fails.
        val parent = target.parentFile
            ?: throw IOException("Target file has no parent directory: ${target.name}")
        val swapFile = File(parent, "${target.name}.swap")
        if (fileSystem.probe(swapFile) is FileProbeResult.RegularFile) {
            fileSystem.delete(swapFile)
        }
        val movedExisting = fileSystem.probe(target) is FileProbeResult.RegularFile &&
            fileSystem.rename(target, swapFile)
        if (!fileSystem.rename(sourceTmp, target)) {
            if (movedExisting) {
                runCatching { fileSystem.rename(swapFile, target) }
            }
            throw IOException("Failed to atomically replace durable file: ${target.name}")
        }
        if (movedExisting) {
            val bak = bakFileFor(target)
            if (preserveExistingAsBackup && fileSystem.probe(bak) is FileProbeResult.ConfirmedAbsent) {
                if (!runCatching { fileSystem.rename(swapFile, bak) }.getOrDefault(false)) {
                    bestEffortDeleteRegular(swapFile, fileSystem)
                }
            } else {
                bestEffortDeleteRegular(swapFile, fileSystem)
            }
        }
    }

    private fun <T> readAndParse(
        file: File,
        parse: (List<String>) -> ParseAttempt<T>,
        fileSystem: DurableFileSystem
    ): ParseAttempt<T> {
        val bytes = try {
            fileSystem.readBytes(file)
        } catch (e: SyncPersistenceAccessException) {
            return ParseAttempt.AccessDenied(e)
        } catch (e: SecurityException) {
            return ParseAttempt.AccessDenied(e)
        } catch (e: IOException) {
            return ParseAttempt.IoFailure(e)
        }
        val text = try {
            StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString()
        } catch (_: CharacterCodingException) {
            return ParseAttempt.Corrupt("invalid_utf8")
        }
        val lines = if (text.isEmpty()) emptyList() else text.lines()
        return when (val parsed = parse(lines)) {
            is ParseAttempt.Parsed -> ParseAttempt.Parsed(parsed.value, bytes)
            is ParseAttempt.Corrupt -> parsed
            is ParseAttempt.AccessDenied -> parsed
            is ParseAttempt.IoFailure -> parsed
        }
    }

    private fun cleanupTempFiles(fileSystem: DurableFileSystem, vararg files: File) {
        for (file in files) {
            bestEffortDeleteRegular(file, fileSystem)
        }
    }

    private fun bestEffortDeleteRegular(file: File, fileSystem: DurableFileSystem) {
        runCatching {
            if (fileSystem.probe(file) is FileProbeResult.RegularFile) {
                fileSystem.delete(file)
            }
        }
    }
}

/**
 * Durable, atomic, per-UID file-backed [PendingReconciliationStore].
 *
 * - Each Firebase UID is isolated in its own file (`scopes_<sha256(uid)>.journal`), avoiding
 *   cross-user file contention, path traversal, and single-XML corruption risks.
 * - Uses explicit path probing ([DurableFileSystem.probe]) so inaccessible or unreadable files are
 *   never mistaken for legitimately absent journals.
 * - Preserves the last verified-valid file as `.bak` before replacing the primary copy, and refuses
 *   to overwrite or delete a corrupt or inaccessible primary/backup file.
 * - Every write calls `flush()` + `fsync` on a temp file in the same directory before atomic
 *   rename (`rename(2)`), plus optional parent directory `fsync`.
 * - Stores ONLY versioned [CloudReconciliationScope.serialize] lines (IDs, timestamps, flags,
 *   SHA-256 digests — zero plaintext user conversation content).
 */
class AtomicFilePendingReconciliationStore(
    private val directory: File,
    private val syncDirectory: (File) -> Unit = {},
    private val fileSystem: DurableFileSystem = DefaultDurableFileSystem
) : PendingReconciliationStore {
    private val lock = Any()

    /**
     * Reads scopes with full status distinction ([DurableReadResult.Absent],
     * [DurableReadResult.Valid], or [DurableReadResult.RecoveredFromBackup]).
     * Throws [SyncPersistenceAccessException], [SyncPersistenceReadException], or
     * [SyncPersistenceCorruptException] on failure.
     */
    fun readScopesDetailed(uid: String): DurableReadResult<List<CloudReconciliationScope>> {
        if (uid.isBlank()) return DurableReadResult.Absent
        return synchronized(lock) {
            AtomicFileIo.readValidatedWithRecovery(
                targetFile = fileForUid(uid),
                label = LABEL,
                parse = ::parseScopeLines,
                fileSystem = fileSystem,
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
                AtomicFileIo.deleteDurable(
                    targetFile = target,
                    label = LABEL,
                    parseExisting = ::parseScopeLines,
                    fileSystem = fileSystem,
                    syncDirectory = syncDirectory
                )
            } else {
                val serialized = scopes.map(CloudReconciliationScope::serialize).distinct()
                val lines = ArrayList<String>(serialized.size + 1)
                lines.add(HEADER_V1)
                lines.addAll(serialized)
                AtomicFileIo.writeUtf8Atomic(
                    targetFile = target,
                    label = LABEL,
                    lines = lines,
                    parseExisting = ::parseScopeLines,
                    fileSystem = fileSystem,
                    syncDirectory = syncDirectory
                )
            }
        }
    }

    override fun clear(uid: String) {
        if (uid.isBlank()) return
        synchronized(lock) {
            AtomicFileIo.deleteDurable(
                targetFile = fileForUid(uid),
                label = LABEL,
                parseExisting = ::parseScopeLines,
                fileSystem = fileSystem,
                syncDirectory = syncDirectory
            )
        }
    }

    override fun quarantineCorrupt(uid: String): Boolean {
        if (uid.isBlank()) return false
        return synchronized(lock) {
            val stamp = System.currentTimeMillis()
            val files = listOf(fileForUid(uid), backupFileForUid(uid), tempFileForUid(uid))
            var movedAny = false
            for (file in files) {
                when (fileSystem.probe(file)) {
                    FileProbeResult.ConfirmedAbsent -> Unit
                    FileProbeResult.RegularFile -> {
                        val dest = File(file.parentFile, "${file.name}.corrupt.$stamp")
                        if (!fileSystem.rename(file, dest)) {
                            return@synchronized false
                        }
                        movedAny = true
                    }
                    is FileProbeResult.Inaccessible,
                    is FileProbeResult.IoError,
                    FileProbeResult.Directory,
                    FileProbeResult.OtherNonRegular -> return@synchronized false
                }
            }
            if (movedAny) {
                syncDirectory(directory)
            }
            true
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
        for (line in dataLines) {
            val parsed = CloudReconciliationScope.deserialize(line) ?: continue
            scopes.add(parsed)
        }
        return AtomicFileIo.ParseAttempt.Parsed(scopes.distinct())
    }

    companion object {
        internal const val HEADER_V1 = "QELION_JOURNAL_V1"
        private const val LABEL = "Reconciliation journal"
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

    override fun quarantineCorrupt(uid: String): Boolean = synchronized(lock) {
        primary.quarantineCorrupt(uid)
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
    private val syncDirectory: (File) -> Unit = {},
    private val fileSystem: DurableFileSystem = DefaultDurableFileSystem
) : MigrationIdMapStore {
    private val lock = Any()

    /**
     * Reads mappings with full status distinction ([DurableReadResult.Absent],
     * [DurableReadResult.Valid], or [DurableReadResult.RecoveredFromBackup]).
     * Throws [SyncPersistenceAccessException], [SyncPersistenceReadException], or
     * [SyncPersistenceCorruptException] on failure.
     */
    fun readMappingsDetailed(uid: String): DurableReadResult<Map<String, String>> {
        if (uid.isBlank()) return DurableReadResult.Absent
        return synchronized(lock) {
            AtomicFileIo.readValidatedWithRecovery(
                targetFile = fileForUid(uid),
                label = LABEL,
                parse = ::parseMappingLines,
                fileSystem = fileSystem,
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
                AtomicFileIo.deleteDurable(
                    targetFile = target,
                    label = LABEL,
                    parseExisting = ::parseMappingLines,
                    fileSystem = fileSystem,
                    syncDirectory = syncDirectory
                )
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
                label = LABEL,
                lines = lines,
                parseExisting = ::parseMappingLines,
                fileSystem = fileSystem,
                syncDirectory = syncDirectory
            )
        }
    }

    override fun clear(uid: String) {
        if (uid.isBlank()) return
        synchronized(lock) {
            AtomicFileIo.deleteDurable(
                targetFile = fileForUid(uid),
                label = LABEL,
                parseExisting = ::parseMappingLines,
                fileSystem = fileSystem,
                syncDirectory = syncDirectory
            )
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
        private const val LABEL = "Migration ID map"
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
