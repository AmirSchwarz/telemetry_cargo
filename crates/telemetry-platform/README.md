# Telemetry platform

`capabilities()` explicitly reports supported low-level measurements. The default
build has all sampling disabled. The `process-metrics` feature enables Linux
current-process RSS bytes and cumulative user-plus-system CPU clock ticks.
No background sampling is started. Call `ProcessSampler::sample()` only after
the application's performance consent gate has allowed collection, and at a
coarse interval such as 30–60 seconds.

`ProcessSample` contains monotonic `elapsed_ms`, `rss_bytes`, and `cpu_ticks`.
CPU ticks cover the process, including its threads; they are not CPU utilization
or milliseconds. Converting ticks to seconds requires this host's `CLK_TCK`.
The sampler deliberately makes no fixed tick-rate assumption. Linux procfs
must be mounted and readable; unavailable or invalid measurements return errors.

Other operating systems, CPU percentage, GPU, battery/energy, crash dumps, and
automatic UI/window state detection are explicitly unsupported. UI adapters
must supply normalized lifecycle state. Sampling never returns paths, process
IDs, executable names, device IDs, or other applications' measurements.

## Local crash markers

On Unix, the Rust facade exposes `telemetry::platform::crash` for explicitly
consented local crash markers. Create a private application state directory
owned by the application account, with mode `0700` and a filesystem that
supports exclusive file locking and durable file and directory sync. The
default consent is denied and performs no marker I/O.

```rust
use telemetry::platform::crash::{CrashMarker, CrashMarkerConsent};

let marker = CrashMarker::start(private_state, CrashMarkerConsent::Granted)?;
if let Some(marker) = marker {
    // Read marker.previous_exit() during startup.
    // Install this wrapper only when the host wants Rust panic observation.
    let host_hook = std::panic::take_hook();
    std::panic::set_hook(marker.wrap_panic_hook(host_hook));

    // Run the application, then explicitly mark a clean shutdown.
    marker.finish()?;
}
```

The marker is a private `crash-marker.v1` file with fixed running or
Rust-panic state. It contains no panic payload, location, identifiers, or
timestamps in its record. Startup distinguishes a prior unclean exit from
an unclean session in which the Rust hook ran. A caught panic followed by
an unrelated termination can produce the latter result. Native fatal
signals and crashes are not handled, and no marker is transmitted.

Use `withdraw()` to disarm recording and durably empty the marker. It retains
an empty inode so another process cannot bypass a running session's inode
lock. If consent was revoked outside the prior session, the host may also
call `discard_previous()` without arming collection. Dropping the handle
disarms its panic wrapper but leaves the marker for recovery. The host hook
still runs on every invocation of the wrapper. The marker write is best
effort on a Rust panic and may wait for filesystem sync.

Tested on Linux x86_64 with synthetic process exits and Rust panics. Other
Unix targets have not been validated. Starting a consented marker on a
non-Unix target returns `Unsupported`.

## Upload a terminal Rust panic on the next launch

Unix applications can opt in to a bounded crash report with
`telemetry::crash::CrashRecovery`. Enable Extended Support consent in the SDK
configuration, then grant local crash capture consent. Use a private, per-app
state directory with mode `0700`. Keep the prior app version in the server's
accepted releases while crash reports from it can still arrive. The report uses
error code `crash.rust_panic`, component `runtime`, operation `app.run`, and
severity `fatal`. Register the code, component, and operation in the app's error
vocabulary.

```rust
use std::time::Duration;
use telemetry::crash::CrashRecovery;
use telemetry::platform::crash::CrashMarkerConsent;

let recovery = CrashRecovery::start(private_state, &config, CrashMarkerConsent::Granted)?;
let sdk = telemetry::init(config)?;

if let Some(recovery) = recovery {
    // A failed export leaves the pending report available for a later retry.
    let recovery_result = recovery.upload_previous(&sdk, Duration::from_secs(2));
    // Handle or log recovery_result without disrupting app startup.

    let host_hook = std::panic::take_hook();
    std::panic::set_hook(recovery.wrap_panic_hook(host_hook));
    recovery.run(run_application);
    recovery.finish()?;
} else {
    run_application();
}
```

Wrap the outermost application entry point. Panics recovered inside that boundary
do not create a crash report. A panic that escapes it leaves one
`crash-report.v1` file for the next launch. Its bounded stack contains recognized
frame symbols and source basenames. Capturing the stack is best effort. The
original capture timestamp, app release, and event ID let the receiver group and
deduplicate retries. The local file stays until export succeeds, and the oldest
pending report takes precedence if the app panics again before it can export.
Reports expire after seven days and are discarded on recovery or replaced by
a newer terminal panic.

Call `withdraw()` when disabling local capture and turn off Extended Support to
purge queued reports. If the user withdrew consent between launches, call
`CrashRecovery::discard_previous(private_state)`. This recovery covers Rust panics
that reach the configured boundary. Native signals, forced termination, and
panics on threads outside the boundary have no automatic stack capture here.
