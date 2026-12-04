package com.schwarzinfo.telemetry

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.nio.file.attribute.PosixFilePermissions

private val report = ErrorReport(
    "app.jvm_uncaught", "app", "run", ErrorSeverity.Fatal, Recoverability.Unrecoverable,
)

fun main(args: Array<String>) {
    val directory = Path.of(args[0])
    if (args.getOrNull(1) == "crash") {
        Thread.setDefaultUncaughtExceptionHandler { _, _ -> Runtime.getRuntime().halt(62) }
        JvmCrashReporter.open(directory, "sample.app", "1.0.0", report).install()
        error("application-owned exception text")
    }

    val java = Path.of(System.getProperty("java.home"), "bin", "java").toString()
    val child = ProcessBuilder(
        java,
        "-Djava.library.path=${System.getProperty("java.library.path")}",
        "-cp",
        System.getProperty("java.class.path"),
        "com.schwarzinfo.telemetry.SmokeKt",
        directory.toString(),
        "crash",
    ).inheritIO().start()
    check(child.waitFor() == 62)

    val pending = directory.resolve("telemetry-jvm-crash.v1.json")
    val saved = Files.readString(pending)
    check(Files.getPosixFilePermissions(pending) == PosixFilePermissions.fromString("rw-------"))
    check(saved.contains("com.schwarzinfo.telemetry.SmokeKt.main"))
    check(saved.contains("Smoke.kt:"))
    check(saved.contains(""""app_id":"sample.app","app_version":"1.0.0""""))
    check(!saved.contains("application-owned exception text"))
    val previous = Thread.getDefaultUncaughtExceptionHandler()
    Thread.setDefaultUncaughtExceptionHandler { _, _ -> error("unexpected fatal error") }
    try {
        Telemetry("""{"app_id":"sample.app","app_version":"2.0.0"}""").use { sdk ->
            sdk.command("""{"op":"capabilities"}""")
            sdk.setExtendedSupport(true)
            sdk.reportError(report.copy(severity = ErrorSeverity.Error), IllegalStateException("private"))
            JvmCrashReporter.open(directory, "sample.app", "2.0.0", report).use { reporter ->
                check(sdk.command("""{"op":"diagnostics"}""").contains(""""queue_depth":1"""))
            // No exporter configured. A failed flush must leave the saved report untouched.
                check(runCatching { reporter.recover(sdk) }.isFailure)
                check(Files.readString(pending) == saved)
                check(sdk.command("""{"op":"diagnostics"}""").contains(""""queue_depth":2"""))
                Telemetry("""{"app_id":"wrong.app","app_version":"2.0.0","consent":{"extended_support":true}}""").use { wrong ->
                    check(runCatching { reporter.recover(wrong) }.isFailure)
                    check(wrong.command("""{"op":"diagnostics"}""").contains(""""queue_depth":0"""))
                    check(Files.readString(pending) == saved)
                }
                sdk.setExtendedSupport(false)
                check(reporter.recover(sdk) == CrashRecovery.Discarded)
                check(!Files.exists(pending))
                Files.createFile(
                    pending, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")),
                )
                Files.writeString(pending, saved)
                Files.setLastModifiedTime(pending, FileTime.fromMillis(System.currentTimeMillis() - 8L * 86_400_000))
                check(reporter.recover(sdk) == CrashRecovery.NoReport)
                check(!Files.exists(pending))
            }
        }
    } finally {
        Thread.setDefaultUncaughtExceptionHandler(previous)
    }
}
