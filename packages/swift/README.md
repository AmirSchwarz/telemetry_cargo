# Swift and SwiftUI telemetry

This SwiftPM source package wraps the repository's Rust engine through the C
ABI. It targets iOS 15+ and macOS 12+. Supply a native build of
`libtelemetry_ffi.a` for each Apple platform and architecture your app uses.

## Build and integrate

On macOS, build the matching Rust target. For example, build
`aarch64-apple-ios` for an ARM64 iOS device and `aarch64-apple-ios-sim`
for an ARM64 simulator.

```sh
cargo build --locked --release -p telemetry-ffi --target aarch64-apple-ios
cargo rustc --locked --release -p telemetry-ffi --target aarch64-apple-ios \
  --lib -- --print native-static-libs
```

Add the local package at `packages/swift` in Xcode and link its `Telemetry`
product to the app. Set the app's Library Search Paths for each SDK to the
directory containing that target's native library. Add the system libraries
and frameworks listed by `--print native-static-libs` to the app's linker
settings. The package's C module uses the canonical `include/telemetry.h` from
this checkout, so keep the package within the repository.

## Report handled errors

```swift
import Foundation
import Telemetry

let telemetry = try Telemetry(configuration: configData)
try telemetry.setExtendedSupport(extendedSupportConsentFromSettings)
do {
    try importDocument()
} catch {
    try telemetry.reportError(
        ErrorReport(
            code: "import.failed",
            component: "documents",
            operation: "import",
            recoverability: .recoverable
        ),
        frames: StackFrame.captureCurrent()
    )
}
```

Register each error's code, component, and operation in the app's ingress
vocabulary. `StackFrame.captureCurrent()` takes available symbols from the
current thread. If the failure already carries symbolized frames, supply those
instead. The Swift wrapper drops absolute paths and addresses before forwarding
frames to the shared sanitizer. The [SwiftUI example](Examples/ImportView.swift)
runs application work and telemetry delivery off the UI thread.

## Import prior crash reports

If your app receives a previous-process crash report from its crash reporter,
call `recoverCrash` on a worker thread after setting the current consent. Pass
only the occurrence metadata and symbolized frames from that report.

```swift
let outcome = try telemetry.recoverCrash(
    ErrorReport(
        code: "app.crash",
        component: "app",
        operation: "run",
        severity: .fatal,
        recoverability: .unrecoverable
    ),
    eventID: savedStableV4UUID,
    occurredAtMilliseconds: savedCrashTimeMs,
    appID: savedCrashAppID,
    priorAppVersion: savedCrashRelease,
    frames: savedSymbolizedFrames
)
```

Clear the pending report when this returns `.uploaded` or `.discarded`. Keep the
same UUID if submission fails and the report is retried. Consent denial
discards the report, and a mismatch between the saved app ID and the running
SDK rejects it. A metadata-only report can pass an empty frame list.

This wrapper does not install an iOS or macOS fatal signal handler. Its import
method operates on app-provided, symbolized reports during normal execution.
