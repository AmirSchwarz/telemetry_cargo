package com.schwarzinfo.telemetry

internal object NativeTelemetry {
    init {
        System.loadLibrary("telemetry_ffi")
        System.loadLibrary("telemetry_jni")
    }
    external fun init(config: ByteArray): Long
    external fun command(handle: Long, command: ByteArray): ByteArray
    external fun destroy(handle: Long)
}

enum class ErrorSeverity(internal val wire: String) {
    Error("error"), Critical("critical"), Fatal("fatal"),
}

enum class Recoverability(internal val wire: String) {
    Unknown("unknown"), Recoverable("recoverable"), Unrecoverable("unrecoverable"),
}

data class ErrorReport(
    val code: String,
    val component: String,
    val operation: String,
    val severity: ErrorSeverity = ErrorSeverity.Error,
    val recoverability: Recoverability = Recoverability.Unknown,
) {
    internal fun toJson(): String =
        """{"code":${jsonString(code)},"component":${jsonString(component)},"operation":${jsonString(operation)},"severity":${jsonString(severity.wire)},"recoverability":${jsonString(recoverability.wire)}}"""
}

/** JNI calls execute synchronously. Run flush and consent changes off the UI thread. */
class Telemetry(configJson: String) : AutoCloseable {
    private var handle = NativeTelemetry.init(configJson.encodeToByteArray())

    @Synchronized
    fun command(commandJson: String): String {
        check(handle != 0L) { "Telemetry is closed" }
        return NativeTelemetry.command(handle, commandJson.encodeToByteArray()).decodeToString()
    }

    fun setExtendedSupport(enabled: Boolean) {
        command("""{"op":"set_consent","category":"extended_support","enabled":$enabled}""")
    }

    fun reportError(report: ErrorReport, error: Throwable) {
        val stack = canonicalStack(error)
        if (stack.isEmpty()) {
            command("""{"op":"report_error","report":${report.toJson()}}""")
        } else {
            command("""{"op":"report_error_with_stack","report":${report.toJson()},"stacktrace":${jsonString(stack)}}""")
        }
    }

    fun flush(timeoutMs: Long = 2_000): String {
        require(timeoutMs >= 0)
        return command("""{"op":"flush","timeout_ms":$timeoutMs}""")
    }

    @Synchronized
    override fun close() {
        val current = handle
        handle = 0
        if (current != 0L) NativeTelemetry.destroy(current)
    }
}

internal fun jsonString(value: String): String = buildString(value.length + 2) {
    append('"')
    for (character in value) {
        when (character) {
            '"' -> append("\\\"")
            '\\' -> append("\\\\")
            '\n' -> append("\\n")
            '\r' -> append("\\r")
            '\t' -> append("\\t")
            else -> if (character < ' ') {
                append("\\u")
                append(character.code.toString(16).padStart(4, '0'))
            } else {
                append(character)
            }
        }
    }
    append('"')
}

private val JVM_SYMBOL = Regex("[A-Za-z0-9_$.<>-]{1,128}")
private val SOURCE_FILE = Regex("[A-Za-z0-9_.-]{1,64}")
private val JVM_SOURCE_EXTENSIONS = setOf("kt", "java")

/** Build output from JVM frame fields only. Throwable.message and frame arguments are not used. */
internal fun canonicalStack(error: Throwable): String = buildString {
    var frames = 0
    for (element in error.stackTrace) {
        if (frames == 32) break
        val symbol = "${element.className}.${element.methodName}"
        if (!JVM_SYMBOL.matches(symbol) || symbol.startsWith("0x") || symbol.none(Char::isLetter)) continue
        val file = element.fileName?.takeIf {
            SOURCE_FILE.matches(it) && it.substringAfterLast('.') in JVM_SOURCE_EXTENSIONS
        }
        val line = if (file != null && element.lineNumber > 0) {
            "at $symbol ($file:${element.lineNumber})"
        } else {
            "at $symbol"
        }
        if (length + line.length + 1 > 4096) break
        if (frames > 0) append('\n')
        append(line)
        frames++
    }
}
