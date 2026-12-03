# 0002 Record contracts and delivery identity

Use the versioned SDK registry and shared OTLP fixtures for compatibility.
Normalize individual records into schema-validated data before journaling.
Use explicit per-signal fields for times, severities, metric temporality,
point values, trace identity and duration. Do not retain arbitrary OTLP
attributes. Account for rejected records by signal in OTLP partial success.

Scope delivery identity to application and signal. SDK logs use their event
UUID. Spans use trace ID plus span ID. The first accepted delivery of an
identity is authoritative under the initial immutable-span policy. Standard
metric points lack a delivery identity and may be delivered more than once.
A later SDK identity extension needs explicit opt-in and a documented
retry horizon.

Delivery identity and error fingerprint are separate. A fingerprint v1
hashes a versioned, length-prefixed tuple of app ID, component, semantic
error code and registered grouping key with BLAKE3. Version, platform and
severity are affected dimensions outside the identity. Pin the final byte
encoding in a fixture before implementing the error state engine.
