# Support and implementation limits

Version 0.1 is an unpublished, source-built SDK. Capability discovery describes the implementation available to an instance; callers should check it before enabling optional instrumentation. A successful build on one host does not establish support for other operating systems or CPU architectures.

| Target | Integration | Delivery and limits |
|---|---|---|
| Rust | Direct `telemetry-rust` crate, library name `telemetry` | Native engine; optional HTTP, SQLite and tracing integrations. UI toolkit supplies normalized lifecycle state. |
| C/C++ | Versioned `telemetry_v1_*` ABI | Build `telemetry-ffi`; opaque numeric handles and owned response buffers. No prebuilt libraries. |
| Python | PyO3 extension and Python package | Source build using Cargo or maturin. Optional logging handler; explicit lifecycle calls. No published wheels. |
| Node.js | napi-rs addon and ESM wrapper | Source-built addon. Initialization and every public method dispatch native work asynchronously and return promises. No published platform binaries. |
| Go | cgo wrapper over the C ABI | Requires cgo, a C toolchain and a matching native library. Pure-Go fallback is not implemented. |
| Dart/native Flutter | `dart:ffi` wrapper over the C ABI | Requires a matching native library. Application supplies lifecycle and screen events. Mobile binary packaging and automatic Flutter lifecycle plugins are not provided. |
| Kotlin/JVM and Android | Kotlin wrapper over JNI and the C ABI | Source integration. Explicit JVM uncaught-exception capture can use a private crash record for next-launch recovery. Android needs a native build for each target ABI. |
| Swift and SwiftUI | SwiftPM wrapper over the C ABI | Source integration. Accepts handled stacks and symbolized reports from a host-owned crash collector. Requires an Apple-target native library. |
| Browser | wasm-bindgen subset and JavaScript adapter | Shared schema/privacy/queue logic, memory queue and explicit JSON export. Session/lifecycle, screen/workflow tracking, SQLite, OS process metrics, IndexedDB and native aggregation commands are unavailable. |

## Shared native behavior

Native bindings delegate event validation, consent, error redaction and bounded queue handling to Rust. The engine supports typed actions and errors, counters, spans, screen entry/leave, workflows, explicit lifecycle events, diagnostics and manual flush/shutdown. It does not infer input content or install global keyboard hooks.

OTLP/HTTP JSON is the default network protocol. Native and browser exporters use the shared Rust mapping for logs, delta metrics and standalone traces. They can target an existing OpenTelemetry Collector, including the collector used by ClickStack. The previous custom batch API remains available only through `export_protocol: "legacy_json"`. See [setup and signal mapping](opentelemetry.md).

This is OTLP export compatibility. It does not install OpenTelemetry auto-instrumentation, implement the full OpenTelemetry SDK API, propagate W3C trace context, or create parent/child traces across services. It does not deploy a collector or ClickStack instance.

The native `aggregates()` API exposes bounded local counter and span snapshots. Counter and span maps each allow 256 names and are cleared when the corresponding consent is withdrawn. The Rust SDK can also opt into 60-second DELTA counter and span histogram exports. Windowed metrics and typed diagnostic reports are available through the native JSON command interface in the [versioned schema](../schemas/commands-v1.schema.json). Language wrappers expose their existing public methods.

Rust, Python and Go APIs can perform synchronous SQLite I/O. Node offloads all native calls; Dart offloads them to an isolate. Framework integration should account for these calling-thread differences.

Lifecycle flags come from the application's UI framework. Running, foreground/visible, focused, interaction-active and idle time have separate meanings. A focused window alone is not evidence of interaction. App-level totals account for multiple windows without adding overlapping time twice.

The `telemetry-platform` crate's optional `process-metrics` feature reads Linux current-process RSS and cumulative CPU clock ticks. CPU ticks are not CPU percent or seconds; converting them requires the host's clock-tick rate. No automatic sampling is installed. CPU utilization, GPU, energy, native crash dumps and automatic window detection are unsupported.

### Stack traces and crash reports

Enable `extended_support` to queue and send stack-bearing error reports. The SDK keeps up to 32 sanitized frames and 4 KiB per stack. It drops exception messages, argument values, absolute paths and raw addresses, and keeps recognizable symbols and source file basenames with line numbers. The OTLP log uses `exception.stacktrace`. The admin error report shows the stack from a matching retained occurrence, and grouping continues to use the registered error code, component, and grouping key.

The server uses the same `error` vocabulary for stack-bearing and ordinary diagnostics. Include the code, component, operation, and app releases needed by the apps you run, including previous releases for crash reports that arrive after an update. Upgrade the receiver before sending the new event format.

General log entries use the `log` event and their own `log` vocabulary on the server. They need the same receiver upgrade before an app sends them.

The original Unix crash marker records exit state. The opt-in Rust recovery path handles observed panics that survive an unclean exit, and the Kotlin integration handles JVM uncaught exceptions. These paths save a bounded private report and make it available for retry on the next launch. Swift and Flutter can submit reports recovered by an application or platform crash collector. Native fatal signal unwinding, symbolication and minidumps remain outside these integrations.

## Platform validation and remaining limits

The server, local DuckDB analysis and read-only MCP aggregates are available in this repository. See the [validation report](validation.md) for synthetic recovery, native Linux and Windows 11 runs, Android emulator and Chromium browser evidence. macOS and iOS runtime validation remain open.

- Production deployment, hosted collector/ClickStack persistence and target VPS performance remain unverified.
- Signed releases, published packages, complete OS/architecture build matrices, mobile store distribution or measured battery/performance budgets.
- Partial-session restoration and encrypted persistence remain unavailable.
- Pure-Go collection without cgo, automatic Flutter plugin instrumentation or browser IndexedDB persistence.
- A guarantee that termination, page close or mobile suspension uploads pending events.

Do not report these as supported based on the presence of an API or a sample. Platform validation evidence should name the exact build, runtime and command used.
