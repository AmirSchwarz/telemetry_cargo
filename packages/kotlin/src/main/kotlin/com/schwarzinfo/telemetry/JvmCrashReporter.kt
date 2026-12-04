package com.schwarzinfo.telemetry

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE
import java.nio.file.attribute.PosixFileAttributeView
import java.nio.file.attribute.PosixFileAttributes
import java.nio.file.attribute.PosixFilePermissions
import java.util.UUID
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

enum class CrashRecovery { NoReport, Discarded, Uploaded }

/**
 * Explicit opt-in JVM uncaught-exception handler. Keep a single instance per process
 * and use a separate app-private POSIX directory for each process and app ID.
 */
class JvmCrashReporter private constructor(
    private val directory: Path,
    private val guard: FileChannel,
    private val lease: FileLock,
    private val report: ErrorReport,
    private val appId: String,
    private val appVersion: String,
    private val host: Thread.UncaughtExceptionHandler,
) : AutoCloseable {
    private val lock = ReentrantLock()
    private val pending = directory.resolve("telemetry-jvm-crash.v1.json")
    private val partial = directory.resolve(PARTIAL_NAME)
    private var closed = false
    private var hook: Thread.UncaughtExceptionHandler? = null

    /** Call after initializing SDK consent on launch. A failed enqueue or flush leaves the report pending. */
    fun recover(telemetry: Telemetry, timeoutMs: Long = 2_000): CrashRecovery = lock.withLock {
        check(!closed) { "Crash reporter is closed" }
        val command = readPending() ?: return CrashRecovery.NoReport
        when (telemetry.command(command)) {
            """{"queued":false}""" -> {
                Files.delete(pending)
                CrashRecovery.Discarded
            }
            """{"queued":true}""" -> {
                telemetry.flush(timeoutMs)
                Files.delete(pending)
                CrashRecovery.Uploaded
            }
            else -> error("Invalid crash recovery reply")
        }
    }

    /** Install only after the user has granted extended support consent. */
    fun install() = lock.withLock {
        check(!closed && hook == null) { "Crash reporter cannot be installed" }
        check(Thread.getDefaultUncaughtExceptionHandler() == host) { "Default exception handler changed" }
        val installed = Thread.UncaughtExceptionHandler { thread, error ->
            try {
                if (lock.tryLock()) {
                    try {
                        if (!closed && hook != null) record(error)
                    } finally {
                        lock.unlock()
                    }
                }
            } catch (_: Throwable) {
                // Capture is best effort. Preserve the host's termination behavior even after a capture failure.
            } finally {
                host.uncaughtException(thread, error)
            }
        }
        Thread.setDefaultUncaughtExceptionHandler(installed)
        hook = installed
    }

    /** Stop capturing and erase the saved report on consent withdrawal. */
    fun withdraw() = lock.withLock {
        check(!closed) { "Crash reporter is closed" }
        disarm()
        discardPending()
    }

    /** Clear an undeliverable saved report while leaving an installed capture hook active. */
    fun discardPending() = lock.withLock {
        check(!closed) { "Crash reporter is closed" }
        Files.deleteIfExists(pending)
        Files.deleteIfExists(partial)
        Unit
    }

    override fun close() = lock.withLock {
        if (!closed) {
            disarm()
            closed = true
            try {
                lease.close()
            } finally {
                guard.close()
            }
        }
    }

    private fun disarm() {
        val installed = hook
        hook = null
        if (installed != null && Thread.getDefaultUncaughtExceptionHandler() == installed) {
            Thread.setDefaultUncaughtExceptionHandler(host)
        }
    }

    private fun readPending(): String? {
        if (!Files.exists(pending, NOFOLLOW_LINKS)) return null
        val attributes = privateFile(directory, pending)
        if (attributes.lastModifiedTime().toMillis() < System.currentTimeMillis() - REPORT_TTL_MILLIS) {
            Files.delete(pending)
            return null
        }
        val buffer = ByteBuffer.allocate(MAX_REPORT_BYTES + 1)
        FileChannel.open(pending, READ, NOFOLLOW_LINKS).use { file ->
            while (buffer.hasRemaining() && file.read(buffer) > 0) Unit
        }
        check(buffer.position() in 1..MAX_REPORT_BYTES) { "Invalid pending crash report size" }
        return buffer.array().decodeToString(endIndex = buffer.position(), throwOnInvalidSequence = true)
    }

    private fun record(error: Throwable) {
        if (Files.exists(pending, NOFOLLOW_LINKS)) return
        val stack = canonicalStack(error)
        val stackProperty = if (stack.isEmpty()) "" else ""","stacktrace":${jsonString(stack)}"""
        val occurrence = """{"event_id":"${UUID.randomUUID()}","occurred_at":${System.currentTimeMillis()},"app_id":${jsonString(appId)},"app_version":${jsonString(appVersion)}}"""
        val payload = """{"op":"report_recovered_crash","report":${report.toJson()},"occurrence":$occurrence$stackProperty}""".encodeToByteArray()
        if (payload.size > MAX_REPORT_BYTES) return
        Files.createFile(partial, FILE_MODE)
        try {
            FileChannel.open(partial, WRITE, NOFOLLOW_LINKS).use { file ->
                val buffer = ByteBuffer.wrap(payload)
                while (buffer.hasRemaining()) file.write(buffer)
                file.force(true)
            }
            Files.move(partial, pending, ATOMIC_MOVE)
        } finally {
            Files.deleteIfExists(partial)
        }
    }

    companion object {
        private const val MAX_REPORT_BYTES = 8192
        private const val REPORT_TTL_MILLIS = 7L * 24 * 60 * 60 * 1000
        private const val PARTIAL_NAME = "telemetry-jvm-crash.v1.partial"
        private val DIR_PERMISSIONS = PosixFilePermissions.fromString("rwx------")
        private val FILE_PERMISSIONS = PosixFilePermissions.fromString("rw-------")
        private val FILE_MODE = PosixFilePermissions.asFileAttribute(FILE_PERMISSIONS)
        private val ID = Regex("[A-Za-z0-9._-]{1,96}")
        private val VERSION = Regex("[A-Za-z0-9._+-]{1,128}")

        /**
         * Open an existing private directory. Android normally provides a default
         * exception handler. On a standalone JVM, install the app's own delegate first.
         */
        fun open(directory: Path, appId: String, appVersion: String, report: ErrorReport): JvmCrashReporter {
            require(report.severity == ErrorSeverity.Fatal && VERSION.matches(appVersion))
            require(listOf(appId, report.code, report.component, report.operation).all(ID::matches))
            val host = checkNotNull(Thread.getDefaultUncaughtExceptionHandler()) {
                "Install an application exception handler first"
            }
            val dir = Files.readAttributes(directory, PosixFileAttributes::class.java, NOFOLLOW_LINKS)
            require(dir.isDirectory && dir.permissions() == DIR_PERMISSIONS) {
                "Crash directory must be private and use mode 0700"
            }
            val guardPath = directory.resolve("telemetry-jvm-crash.lock")
            val guard = FileChannel.open(guardPath, setOf(CREATE, WRITE, NOFOLLOW_LINKS), FILE_MODE)
            try {
                privateFile(directory, guardPath)
                val lease = checkNotNull(guard.tryLock()) { "Crash directory is in use" }
                Files.deleteIfExists(directory.resolve(PARTIAL_NAME))
                return JvmCrashReporter(directory, guard, lease, report, appId, appVersion, host)
            } catch (error: Throwable) {
                guard.close()
                throw error
            }
        }

        private fun privateFile(directory: Path, file: Path): PosixFileAttributes {
            val attributes = Files.getFileAttributeView(file, PosixFileAttributeView::class.java, NOFOLLOW_LINKS)
                .readAttributes()
            val links = Files.getAttribute(file, "unix:nlink", NOFOLLOW_LINKS)
            check(attributes.isRegularFile && attributes.permissions() == FILE_PERMISSIONS &&
                attributes.owner() == Files.getOwner(directory, NOFOLLOW_LINKS) && links == 1) {
                "Crash file must be private"
            }
            return attributes
        }
    }
}
