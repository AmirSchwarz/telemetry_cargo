use crate::analysis::{Projection, Query};
use serde::Deserialize;
use serde_json::{json, Map, Value};

const MODERN: &str = "2026-07-28";
const LEGACY_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const VERSION_KEY: &str = "io.modelcontextprotocol/protocolVersion";
const CAPABILITIES_KEY: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER_INFO_KEY: &str = "io.modelcontextprotocol/serverInfo";
const INSTRUCTIONS: &str =
    "Analyze aggregate telemetry for the configured application's verified local cache.";
const MAX_ID_BYTES: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
enum LegacyState {
    New,
    Handshake,
    Ready,
}

pub struct Session<F> {
    legacy: LegacyState,
    run: F,
    remote_enabled: bool,
}

impl<F> Session<F>
where
    F: FnMut(Query) -> Result<Value, &'static str>,
{
    pub fn new(run: F, remote_enabled: bool) -> Self {
        Self {
            legacy: LegacyState::New,
            run,
            remote_enabled,
        }
    }

    pub fn handle(&mut self, line: &[u8]) -> Option<Value> {
        let message = match serde_json::from_slice::<Value>(line) {
            Ok(message) => message,
            Err(_) => return Some(error(&Value::Null, -32700, "Parse error")),
        };
        let request_id = message.get("id").filter(|id| valid_request_id(id));
        if message["jsonrpc"] != "2.0"
            || message["method"].as_str().is_none()
            || (message.get("id").is_some() && request_id.is_none())
        {
            return Some(error(
                request_id.unwrap_or(&Value::Null),
                -32600,
                "Invalid request",
            ));
        }
        let method = message["method"].as_str().expect("checked method");
        let Some(id) = request_id else {
            if method == "notifications/initialized" && self.legacy == LegacyState::Handshake {
                self.legacy = LegacyState::Ready;
            }
            return None;
        };

        let empty = Map::new();
        let params = match message.get("params") {
            Some(Value::Object(params)) => params,
            None => &empty,
            Some(_) => return Some(error(id, -32602, "Expected a params object")),
        };
        if method == "initialize" {
            return Some(self.initialize(id, params));
        }
        let meta = params.get("_meta");
        let version = meta.and_then(|m| m.get(VERSION_KEY));
        let modern = version.is_some() || method == "server/discover";
        if modern {
            let Some(version) = version.and_then(Value::as_str) else {
                return Some(error(id, -32602, "Missing protocol version"));
            };
            if version != MODERN {
                return Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32022,
                        "message": "Unsupported protocol version",
                        "data": {"supported": [MODERN], "requested": version.chars().take(40).collect::<String>()}
                    }
                }));
            }
            if !meta
                .and_then(|m| m.get(CAPABILITIES_KEY))
                .is_some_and(Value::is_object)
            {
                return Some(error(id, -32602, "Missing client capabilities"));
            }
        } else if method != "ping" && self.legacy != LegacyState::Ready {
            return Some(error(id, -32602, "Initialize the MCP connection"));
        }

        let result = match method {
            "server/discover" if only_metadata(params) => json!({
                "supportedVersions": [MODERN],
                "capabilities": tools_capability(),
                "instructions": INSTRUCTIONS
            }),
            "ping" if only_metadata(params) => json!({}),
            "tools/list" if only_metadata(params) => {
                json!({"tools": tool_list(self.remote_enabled)})
            }
            "tools/call" => match parse_tool_call(params, self.remote_enabled) {
                Ok((query, projection)) => match (self.run)(query)
                    .and_then(|data| projection.render(data))
                {
                    Ok(aggregate) => {
                        let text = serde_json::to_string(&aggregate).expect("serializable JSON");
                        json!({
                            "content": [{"type": "text", "text": text}],
                            "structuredContent": aggregate,
                            "isError": false
                        })
                    }
                    Err(message) => {
                        json!({"content": [{"type": "text", "text": message}], "isError": true})
                    }
                },
                Err(message) => return Some(error(id, -32602, message)),
            },
            "server/discover" | "ping" | "tools/list" => {
                return Some(error(id, -32602, "Unexpected parameters"));
            }
            _ => return Some(error(id, -32601, "Method not found")),
        };
        Some(success(id, result, modern))
    }

    fn initialize(&mut self, id: &Value, params: &Map<String, Value>) -> Value {
        if self.legacy != LegacyState::New
            || !params.get("capabilities").is_some_and(Value::is_object)
            || !params.get("clientInfo").is_some_and(Value::is_object)
        {
            return error(id, -32602, "Invalid initialize request");
        }
        let Some(version) = params.get("protocolVersion").and_then(Value::as_str) else {
            return error(id, -32602, "Missing protocol version");
        };
        let negotiated = LEGACY_VERSIONS
            .iter()
            .copied()
            .find(|legacy| *legacy == version)
            .unwrap_or(LEGACY_VERSIONS[0]);
        self.legacy = LegacyState::Handshake;
        success(
            id,
            json!({
                "protocolVersion": negotiated,
                "capabilities": tools_capability(),
                "serverInfo": server_info(),
                "instructions": INSTRUCTIONS
            }),
            false,
        )
    }
}

fn server_info() -> Value {
    json!({"name": "telemetry-mcp", "version": env!("CARGO_PKG_VERSION")})
}

fn tools_capability() -> Value {
    json!({"tools": {"listChanged": false}})
}

fn valid_request_id(id: &Value) -> bool {
    id.as_str().is_some_and(|id| id.len() <= MAX_ID_BYTES) || id.is_i64() || id.is_u64()
}

fn only_metadata(params: &Map<String, Value>) -> bool {
    params.keys().all(|key| key == "_meta")
}

fn success(id: &Value, mut result: Value, modern: bool) -> Value {
    if modern {
        result["resultType"] = json!("complete");
        result["_meta"] = json!({ (SERVER_INFO_KEY): server_info() });
    }
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

pub fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filters {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Comparison {
    baseline: String,
    release: String,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CountFilters {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    release: Option<String>,
    signal: Option<Signal>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseFilters {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    release: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Signal {
    Logs,
    Metrics,
    Traces,
}

impl Signal {
    fn as_name(&self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Metrics => "metrics",
            Self::Traces => "traces",
        }
    }
}

fn check_release(release: Option<&str>) -> Result<(), &'static str> {
    if release.is_some_and(|release| !crate::valid_id(release, 128, true)) {
        return Err("Invalid release filter");
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErrorCursor {
    after: Option<String>,
}

fn parse_tool_call(
    params: &Map<String, Value>,
    remote_enabled: bool,
) -> Result<(Query, Projection), &'static str> {
    if params
        .keys()
        .any(|key| !matches!(key.as_str(), "name" | "arguments" | "_meta"))
    {
        return Err("Unexpected tool call parameters");
    }
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !arguments.is_object() {
        return Err("Expected a tool arguments object");
    }
    let call = match params.get("name").and_then(Value::as_str) {
        Some("telemetry_sync") if remote_enabled => {
            if !arguments.as_object().is_some_and(Map::is_empty) {
                return Err("This tool takes no arguments");
            }
            (Query::Sync, Projection::Full)
        }
        Some("telemetry_list_errors") if remote_enabled => {
            let cursor: ErrorCursor =
                serde_json::from_value(arguments).map_err(|_| "Invalid error-group cursor")?;
            if !cursor
                .after
                .as_deref()
                .is_none_or(crate::remote::valid_cursor)
            {
                return Err("Invalid error-group cursor");
            }
            (
                Query::ListErrors {
                    after: cursor.after.map(|after| after.to_ascii_lowercase()),
                },
                Projection::Full,
            )
        }
        Some(name @ ("telemetry_list_apps" | "telemetry_schema")) => {
            if !arguments.as_object().is_some_and(Map::is_empty) {
                return Err("This tool takes no arguments");
            }
            let query = if name == "telemetry_list_apps" {
                Query::ListApps
            } else {
                Query::Schema
            };
            (query, Projection::Full)
        }
        Some(name @ ("telemetry_summary" | "telemetry_list_releases")) => {
            let filters: Filters =
                serde_json::from_value(arguments).map_err(|_| "Invalid time filters")?;
            let projection = if name == "telemetry_summary" {
                Projection::Full
            } else {
                Projection::Releases
            };
            (
                Query::Summary {
                    from_ms: filters.from_ms,
                    to_ms: filters.to_ms,
                },
                projection,
            )
        }
        Some("telemetry_query") => {
            let filters: CountFilters =
                serde_json::from_value(arguments).map_err(|_| "Invalid aggregate filters")?;
            check_release(filters.release.as_deref())?;
            (
                Query::Summary {
                    from_ms: filters.from_ms,
                    to_ms: filters.to_ms,
                },
                Projection::Counts {
                    release: filters.release,
                    signal: filters.signal.map(|signal| signal.as_name()),
                },
            )
        }
        Some(
            name @ ("telemetry_error_counts"
            | "telemetry_performance_summary"
            | "telemetry_workflow_summary"),
        ) => {
            let filters: ReleaseFilters = serde_json::from_value(arguments)
                .map_err(|_| "Invalid release and time filters")?;
            check_release(filters.release.as_deref())?;
            if name == "telemetry_error_counts" {
                (
                    Query::Summary {
                        from_ms: filters.from_ms,
                        to_ms: filters.to_ms,
                    },
                    Projection::DiagnosticErrors {
                        release: filters.release,
                    },
                )
            } else if name == "telemetry_workflow_summary" {
                (
                    Query::Workflow {
                        release: filters.release,
                        from_ms: filters.from_ms,
                        to_ms: filters.to_ms,
                    },
                    Projection::Full,
                )
            } else {
                (
                    Query::Performance {
                        release: filters.release,
                        from_ms: filters.from_ms,
                        to_ms: filters.to_ms,
                    },
                    Projection::Full,
                )
            }
        }
        Some("telemetry_compare") => {
            let comparison: Comparison =
                serde_json::from_value(arguments).map_err(|_| "Invalid comparison arguments")?;
            if !crate::valid_id(&comparison.baseline, 128, true)
                || !crate::valid_id(&comparison.release, 128, true)
                || comparison.baseline == comparison.release
            {
                return Err("Expected two distinct release versions");
            }
            (
                Query::Compare {
                    baseline: comparison.baseline,
                    release: comparison.release,
                    from_ms: comparison.from_ms,
                    to_ms: comparison.to_ms,
                },
                Projection::Full,
            )
        }
        _ => return Err("Unknown telemetry tool"),
    };
    let (from_ms, to_ms) = call.0.time_range();
    if from_ms.zip(to_ms).is_some_and(|(from, to)| from >= to)
        || [from_ms, to_ms]
            .into_iter()
            .flatten()
            .any(|value| value > i64::MAX as u64)
    {
        return Err("Invalid received-time range");
    }
    Ok(call)
}

fn tool_list(remote_enabled: bool) -> Value {
    let timestamp = json!({
        "type": "integer",
        "minimum": 0,
        "maximum": i64::MAX
    });
    let version = json!({
        "type": "string",
        "minLength": 1,
        "maxLength": 128,
        "pattern": "^[A-Za-z0-9._+-]+$"
    });
    let annotations = json!({"readOnlyHint": true, "openWorldHint": false});
    let mut tools = json!([
        {
            "name": "telemetry_summary",
            "description": "Count records and diagnostics by release and signal in the verified local cache. Received-time bounds use Unix milliseconds, start inclusive and end exclusive.",
            "inputSchema": {
                "type": "object",
                "properties": {"from_ms": timestamp, "to_ms": timestamp},
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_compare",
            "description": "Compare counts by signal for two named releases in the verified local cache. Received-time bounds use Unix milliseconds, start inclusive and end exclusive.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "baseline": version, "release": version,
                    "from_ms": timestamp, "to_ms": timestamp
                },
                "required": ["baseline", "release"],
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_list_releases",
            "description": "List distinct release labels observed in the verified cache within the received-time bounds.",
            "inputSchema": {
                "type": "object",
                "properties": {"from_ms": timestamp, "to_ms": timestamp},
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_query",
            "description": "Return record and diagnostic counts grouped by release and signal. Filter by an optional exact release, signal, and received-time range.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "release": version,
                    "signal": {"type": "string", "enum": ["logs", "metrics", "traces"]},
                    "from_ms": timestamp, "to_ms": timestamp
                },
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_error_counts",
            "description": "Return observed log counts and diagnostic error counts by release. Use an optional exact release and received-time range.",
            "inputSchema": {
                "type": "object",
                "properties": {"release": version, "from_ms": timestamp, "to_ms": timestamp},
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_performance_summary",
            "description": "Return sample count, p50, p95, mean and maximum durations in milliseconds for archived performance spans. Use an optional exact release and received-time range.",
            "inputSchema": {
                "type": "object",
                "properties": {"release": version, "from_ms": timestamp, "to_ms": timestamp},
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_workflow_summary",
            "description": "Count observed workflow start, step, and end events and explicit end outcomes. Use an optional exact release and received-time range.",
            "inputSchema": {
                "type": "object",
                "properties": {"release": version, "from_ms": timestamp, "to_ms": timestamp},
                "additionalProperties": false
            },
            "annotations": annotations
        },
        {
            "name": "telemetry_list_apps",
            "description": "List the application configured for this local MCP process.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": annotations
        },
        {
            "name": "telemetry_schema",
            "description": "Read the canonical built-in telemetry event registry and schema version.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": annotations
        }
    ]);
    if remote_enabled {
        tools.as_array_mut().expect("tool list is an array").extend([
            json!({
                "name": "telemetry_sync",
                "description": "Refresh the configured local cache from the configured telemetry server.",
                "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": true
                }
            }),
            json!({
                "name": "telemetry_list_errors",
                "description": "List one page of error group summaries for the configured application's read API. Pass next_after as the cursor to continue.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"after": {"type": "string", "pattern": "^[0-9A-Fa-f]{64}$"}},
                    "additionalProperties": false
                },
                "annotations": {"readOnlyHint": true, "openWorldHint": true}
            }),
        ]);
    }
    tools
}
