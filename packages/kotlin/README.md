# Kotlin and Android telemetry

The Kotlin wrapper uses the repository's Rust engine through the C ABI and a
small JNI library. It has no additional runtime dependencies beyond the Kotlin
standard library. Android needs a matching `libtelemetry_ffi.so` and
`libtelemetry_jni.so` per ABI. The managed crash reporter uses private POSIX
files and Android API 26 or newer. [Android file API](https://developer.android.com/reference/java/nio/file/Files#getPosixFilePermissions(java.nio.file.Path,%20java.nio.file.LinkOption...))

## Build and integrate

From the repository root, an Android ARM64 build with the target already
installed and `ANDROID_NDK_HOME` pointing to your NDK looks like this.

```sh
ndk_bin="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin"
CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$ndk_bin/aarch64-linux-android26-clang" \
CC_aarch64_linux_android="$ndk_bin/aarch64-linux-android26-clang" \
AR_aarch64_linux_android="$ndk_bin/llvm-ar" \
  cargo build --locked --release -p telemetry-ffi --target aarch64-linux-android

cmake -S packages/kotlin -B target/telemetry-jni-arm64 \
  -DCMAKE_TOOLCHAIN_FILE="$ANDROID_NDK_HOME/build/cmake/android.toolchain.cmake" \
  -DANDROID_ABI=arm64-v8a -DANDROID_PLATFORM=android-26 \
  -DTELEMETRY_FFI_LIBRARY="$PWD/target/aarch64-linux-android/release/libtelemetry_ffi.so"
cmake --build target/telemetry-jni-arm64
```

Include the Kotlin files under `src/main/kotlin` in your app or library module and
put both output libraries in `src/main/jniLibs/arm64-v8a/`. Repeat for any other
ABI your app ships. Add the Android `INTERNET` permission for HTTPS telemetry. If
you customize R8 rules, keep the JNI class and its native methods by adding
`-keep class com.schwarzinfo.telemetry.NativeTelemetry { *; }`.

## Report handled exceptions

```kotlin
val sdk = Telemetry(configJson)
sdk.setExtendedSupport(extendedSupportConsentFromSettings)
val report = ErrorReport(
    code = "import.failed",
    component = "documents",
    operation = "import",
    recoverability = Recoverability.Recoverable,
)
try {
    importDocument()
} catch (error: Exception) {
    sdk.reportError(report, error)
}
```

The configuration uses the shared native JSON format. Register each error's
code, component, and operation in the app's ingress vocabulary. JVM frame
symbols and source basenames go through the shared sanitizer. Treat labels and
symbols as developer-defined, and keep user data out of them. Run consent
changes, flushes, and close on a worker thread.

## Recover uncaught JVM exceptions after a restart

Open a dedicated app-private directory with mode `0700` for one app and
process. On Android create it under your app's internal storage, such as
`noBackupFilesDir`. Keep the reporter instance while capture is enabled.

```kotlin
val crashes = JvmCrashReporter.open(
    directory = appPrivateCrashDirectory,
    appId = "example.app",
    appVersion = "1.0.0",
    report = ErrorReport(
        "app.jvm_uncaught", "app", "run",
        ErrorSeverity.Fatal, Recoverability.Unrecoverable,
    ),
)
sdk.setExtendedSupport(extendedSupportConsentFromSettings)
runCatching { crashes.recover(sdk) }
if (extendedSupportConsentFromSettings) crashes.install()
```

Recovery keeps the oldest pending report if submission or flush fails. It
drops reports after seven days based on the saved file time. Call
`crashes.discardPending()` to explicitly clear a report that cannot be sent. The
saved report carries a stable event UUID and the app version at the time of the
crash. The default uncaught handler stays in the chain, and the crash hook only
writes one bounded local file. Run recovery off the UI thread. On withdrawal,
call `crashes.withdraw()` and `sdk.setExtendedSupport(false)`. Use
`crashes.close()` on normal disarm to release its private directory lock. This
hook observes JVM uncaught exceptions, which can include failures on background
threads without terminating a desktop JVM. Android native signals and forced process termination provide no JVM
exception for it to capture.

## Host JVM smoke check

On Linux, build `telemetry-ffi`, set `JAVA_HOME` to a JDK, and configure CMake
with the absolute path to the host `libtelemetry_ffi.so`. Put both shared
libraries together next to one another. Compile the main and test Kotlin source
trees with `kotlinc -include-runtime -d telemetry-kotlin-smoke.jar`, then run
`java -Djava.library.path=/path/to/libraries -jar telemetry-kotlin-smoke.jar "$(mktemp -d)"`.
The smoke test checks actual JNI calls, child-process crash persistence, retry
after a failed flush, and consent withdrawal.
