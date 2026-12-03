use crate::{analysis::Query, serve, MAX_REQUEST_BYTES};
use serde_json::{json, Value};
use std::io::Cursor;

fn exchange(
    requests: &[Value],
    run: impl FnMut(Query) -> Result<Value, &'static str>,
) -> Vec<Value> {
    exchange_with_remote(requests, false, run)
}

fn exchange_with_remote(
    requests: &[Value],
    remote_enabled: bool,
    run: impl FnMut(Query) -> Result<Value, &'static str>,
) -> Vec<Value> {
    let mut input = Vec::new();
    for request in requests {
        serde_json::to_writer(&mut input, request).unwrap();
        input.push(b'\n');
    }
    let mut output = Vec::new();
    serve(Cursor::new(input), &mut output, remote_enabled, run).unwrap();
    String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn modern(id: i32, method: &str, mut params: Value) -> Value {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {}
    });
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

#[test]
fn modern_discovery_pings_and_dispatches_fixed_tool_calls() {
    let replies = exchange(
        &[
            modern(1, "server/discover", json!({})),
            modern(2, "tools/list", json!({})),
            modern(3, "ping", json!({})),
            modern(
                4,
                "tools/call",
                json!({"name":"telemetry_compare","arguments":{
                    "baseline": "1.2.3", "release": "1.2.4+release", "from_ms": 100
                }}),
            ),
        ],
        |query| {
            assert_eq!(
                query,
                Query::Compare {
                    baseline: "1.2.3".into(),
                    release: "1.2.4+release".into(),
                    from_ms: Some(100),
                    to_ms: None
                }
            );
            Ok(json!({"rows":[]}))
        },
    );
    assert_eq!(replies.len(), 4);
    assert_eq!(
        replies[0]["result"]["supportedVersions"],
        json!(["2026-07-28"])
    );
    assert_eq!(replies[1]["result"]["tools"].as_array().unwrap().len(), 9);
    assert_eq!(replies[2]["result"]["resultType"], "complete");
    assert_eq!(replies[3]["result"]["isError"], false);
    assert_eq!(replies[3]["result"]["structuredContent"]["rows"], json!([]));
}

#[test]
fn legacy_initialization_gates_tools_and_does_not_reply_to_notifications() {
    let answers = exchange(
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
            json!({"jsonrpc":"2.0","id":2,"method":"initialize","params":{
                "protocolVersion":"2025-11-25","capabilities": {},"clientInfo":{"name":"fixture","version":"0"}
            }}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"telemetry_summary"}}),
        ],
        |_| Err("Synthetic analysis failure"),
    );
    assert_eq!(answers.len(), 3);
    assert_eq!(answers[0]["error"]["code"], -32602);
    assert_eq!(answers[1]["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(answers[2]["result"]["isError"], true);
    assert_eq!(
        answers[2]["result"]["content"][0]["text"],
        "Synthetic analysis failure"
    );
}

#[test]
fn rejects_scope_changes_sql_invalid_versions_and_time_ranges() {
    let mut unsupported = modern(1, "server/discover", json!({}));
    unsupported["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2030-01-01");
    let answers = exchange(
        &[
            unsupported,
            modern(
                2,
                "tools/call",
                json!({"name":"telemetry_summary",
                "arguments":{"app":"another.app","sql":"SELECT 1"}}),
            ),
            modern(
                3,
                "tools/call",
                json!({"name":"telemetry_summary",
                "arguments":{"from_ms":100,"to_ms":100}}),
            ),
            modern(
                4,
                "tools/call",
                json!({"name":"telemetry_compare",
                "arguments":{"baseline":"../../private","release":"1.0"}}),
            ),
            modern(
                5,
                "tools/call",
                json!({"name":"telemetry_summary",
                "arguments":{"cache":"/another/cache"}}),
            ),
            modern(
                6,
                "tools/call",
                json!({"name":"telemetry_summary","arguments":[null,null]}),
            ),
        ],
        |_| panic!("unexpected local analysis invocation"),
    );
    assert_eq!(answers[0]["error"]["code"], -32022);
    assert!(answers[1..]
        .iter()
        .all(|answer| answer["error"]["code"] == -32602));
}

#[test]
fn stops_on_oversized_stdio_frame_and_bounds_the_error_reply() {
    let mut input = vec![b'x'; MAX_REQUEST_BYTES + 10];
    input.push(b'\n');
    let mut output = Vec::new();
    serve(Cursor::new(input), &mut output, false, |_| unreachable!()).unwrap();
    let error: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(error["error"]["code"], -32700);
    assert!(output.len() < 512);
}

#[test]
fn projects_release_lists_filtered_counts_and_observed_signals() {
    let calls = [
        ("telemetry_list_releases", json!({})),
        (
            "telemetry_query",
            json!({"release":"2.0","signal":"metrics","from_ms":2,"to_ms":3}),
        ),
        ("telemetry_error_counts", json!({"release":"1.0"})),
    ];
    let requests: Vec<_> = calls
        .into_iter()
        .enumerate()
        .map(|(index, (name, arguments))| {
            modern(
                index as i32,
                "tools/call",
                json!({"name": name, "arguments": arguments}),
            )
        })
        .collect();
    let mut executed = 0;
    let replies = exchange(&requests, |query| {
        assert_eq!(
            query.time_range(),
            if executed == 1 {
                (Some(2), Some(3))
            } else {
                (None, None)
            }
        );
        executed += 1;
        Ok(json!({
            "app_id": "example.app", "through_id": 41, "files": 3,
            "rows": [
                {"app_version":"2.0", "signal":"metrics", "records":5, "diagnostic_errors":0},
                {"app_version":"1.0", "signal":"logs", "records":10, "diagnostic_errors":2},
                {"app_version":"2.0", "signal":"traces", "records":12, "diagnostic_errors":0},
                {"app_version":null, "signal":"traces", "records":1, "diagnostic_errors":0},
            ]
        }))
    });
    let content: Vec<_> = replies
        .iter()
        .map(|reply| &reply["result"]["structuredContent"])
        .collect();
    assert_eq!(executed, 3);
    assert_eq!(content[0]["releases"], json!(["1.0", "2.0"]));
    assert_eq!(
        content[1]["rows"],
        json!([
            {"app_version":"2.0", "signal":"metrics", "records":5, "diagnostic_errors":0}
        ])
    );
    assert_eq!(
        content[2]["rows"],
        json!([
            {"app_version":"1.0", "observed_logs":10, "diagnostic_errors":2}
        ])
    );
    assert!(content
        .iter()
        .all(|result| result["app_id"] == "example.app" && result["through_id"] == 41));
}

#[test]
fn new_views_reject_unknown_fields_and_unsupported_filters_before_execution() {
    let requests = [
        modern(
            1,
            "tools/call",
            json!({"name":"telemetry_query", "arguments":{"signal":"histograms"}}),
        ),
        modern(
            2,
            "tools/call",
            json!({"name":"telemetry_query", "arguments":{"sql":"SELECT 1"}}),
        ),
        modern(
            3,
            "tools/call",
            json!({"name":"telemetry_error_counts", "arguments":{"release":"../other"}}),
        ),
        modern(
            4,
            "tools/call",
            json!({"name":"telemetry_performance_summary", "arguments":{"from_ms":3,"to_ms":2}}),
        ),
        modern(
            5,
            "tools/call",
            json!({"name":"telemetry_list_releases", "arguments":{"cache":"/other"}}),
        ),
    ];
    let replies = exchange(&requests, |_| {
        panic!("unexpected local analysis invocation")
    });
    assert_eq!(replies.len(), 5);
    assert!(replies.iter().all(|reply| reply["error"]["code"] == -32602));
}

#[test]
fn static_views_use_only_the_configured_app_and_builtin_schema() {
    let scope = crate::Scope {
        app: "fixture.app".into(),
        cache: std::path::PathBuf::from("nonexistent-cache"),
        analysis_executable: std::path::PathBuf::from("nonexistent-sidecar"),
        remote: None,
    };
    let replies = exchange(
        &[
            modern(1, "tools/call", json!({"name":"telemetry_list_apps"})),
            modern(2, "tools/call", json!({"name":"telemetry_schema"})),
            modern(
                3,
                "tools/call",
                json!({"name":"telemetry_list_apps","arguments":{"app":"other.app"}}),
            ),
        ],
        |query| crate::analysis::run(&scope, query),
    );
    assert_eq!(
        replies[0]["result"]["structuredContent"],
        json!({"apps":["fixture.app"]})
    );
    let schema = &replies[1]["result"]["structuredContent"];
    assert_eq!(schema["version"], 1);
    let canonical: Value =
        serde_json::from_str(include_str!("../../../schemas/registry-v1.json")).unwrap();
    assert_eq!(schema["events"], canonical);
    assert_eq!(replies[2]["error"]["code"], -32602);
}

#[test]
fn performance_view_passes_only_release_and_received_time_bounds() {
    let replies = exchange(
        &[modern(
            1,
            "tools/call",
            json!({
                "name":"telemetry_performance_summary",
                "arguments":{"release":"2.0.0+build","from_ms":1,"to_ms":5000}
            }),
        )],
        |query| {
            assert_eq!(
                query,
                Query::Performance {
                    release: Some("2.0.0+build".into()),
                    from_ms: Some(1),
                    to_ms: Some(5000),
                }
            );
            Ok(json!({
                "app_id":"fixture.app","through_id":2,"files":1,"span_samples":3,
                "p50_ms":1.5,"p95_ms":2.5,"mean_ms":1.7,"max_ms":3.0
            }))
        },
    );
    assert_eq!(replies[0]["result"]["structuredContent"]["span_samples"], 3);
    assert_eq!(replies[0]["result"]["structuredContent"]["p95_ms"], 2.5);
}

#[test]
fn remote_tools_require_owner_opt_in_and_keep_target_arguments_out_of_mcp() {
    let calls = [
        modern(1, "tools/list", json!({})),
        modern(2, "tools/call", json!({"name":"telemetry_sync"})),
        modern(
            3,
            "tools/call",
            json!({"name":"telemetry_list_errors","arguments":{"after":"A".repeat(64)}}),
        ),
        modern(
            4,
            "tools/call",
            json!({"name":"telemetry_sync","arguments":{"endpoint":"https://other.invalid"}}),
        ),
        modern(
            5,
            "tools/call",
            json!({"name":"telemetry_list_errors","arguments":{"after":"../bad"}}),
        ),
    ];
    let disabled = exchange(&calls, |_| {
        panic!("remote operation in local-only MCP process")
    });
    assert_eq!(disabled[0]["result"]["tools"].as_array().unwrap().len(), 9);
    assert!(disabled[1..]
        .iter()
        .all(|reply| reply["error"]["code"] == -32602));
    let enabled = exchange_with_remote(&calls, true, |query| match query {
        Query::Sync => Ok(json!({"files":2,"through_id":3,"downloaded":1})),
        Query::ListErrors { after } => {
            assert_eq!(after, Some("a".repeat(64)));
            Ok(json!({"errors":[],"next_after":null}))
        }
        _ => panic!("unexpected local analysis invocation"),
    });
    let tools = enabled[0]["result"]["tools"].as_array().unwrap();
    let sync = tools
        .iter()
        .find(|tool| tool["name"] == "telemetry_sync")
        .unwrap();
    let errors = tools
        .iter()
        .find(|tool| tool["name"] == "telemetry_list_errors")
        .unwrap();
    assert_eq!(sync["annotations"]["readOnlyHint"], false);
    assert_eq!(errors["annotations"]["readOnlyHint"], true);
    assert_eq!(enabled[1]["result"]["structuredContent"]["downloaded"], 1);
    assert_eq!(
        enabled[2]["result"]["structuredContent"]["errors"],
        json!([])
    );
    assert_eq!(enabled[3]["error"]["code"], -32602);
    assert_eq!(enabled[4]["error"]["code"], -32602);
}

#[test]
fn remote_scope_configuration_is_all_or_nothing() {
    let args = ["--app", "fixture.app", "--cache", "/absolute/cache"];
    let configure =
        |extra: &[&str]| crate::scope(args.iter().chain(extra).map(std::ffi::OsString::from));
    assert!(configure(&[]).unwrap().remote.is_none());
    assert!(configure(&["--endpoint", "https://example.test"]).is_err());
    assert!(configure(&["--allow-insecure-loopback"]).is_err());
    assert!(configure(&[
        "--endpoint",
        "https://example.test",
        "--token-file",
        "relative"
    ])
    .is_err());
    let remote = configure(&[
        "--endpoint",
        "https://example.test",
        "--token-file",
        "/absolute/key",
    ])
    .unwrap()
    .remote
    .unwrap();
    assert_eq!(remote.endpoint, "https://example.test");
    assert_eq!(remote.token_file, std::path::Path::new("/absolute/key"));
    assert!(!remote.allow_insecure_loopback);
}

#[test]
fn workflow_view_passes_only_release_and_received_time_bounds() {
    let requests = [
        modern(1, "tools/list", json!({})),
        modern(
            2,
            "tools/call",
            json!({
                "name":"telemetry_workflow_summary", "arguments":{"release":"2.0","from_ms":1,"to_ms":5000}
            }),
        ),
        modern(
            3,
            "tools/call",
            json!({"name":"telemetry_workflow_summary", "arguments":{"workflow_id":"fixture"}}),
        ),
        modern(
            4,
            "tools/call",
            json!({"name":"telemetry_workflow_summary", "arguments":{"from_ms":100,"to_ms":100}}),
        ),
    ];
    let replies = exchange(&requests, |query| {
        assert_eq!(
            query,
            Query::Workflow {
                release: Some("2.0".into()),
                from_ms: Some(1),
                to_ms: Some(5000),
            }
        );
        Ok(json!({
            "app_id":"fixture.app","through_id":1,"files":1,
            "observed_starts":3,"observed_steps":1,"observed_ends":2,
            "end_outcomes":{"complete":1,"cancelled":0,"failed":0,"timeout":0}
        }))
    });
    let tools = replies[0]["result"]["tools"].as_array().unwrap();
    let workflow = tools
        .iter()
        .find(|tool| tool["name"] == "telemetry_workflow_summary")
        .unwrap();
    assert_eq!(workflow["annotations"]["readOnlyHint"], true);
    assert_eq!(
        replies[1]["result"]["structuredContent"]["observed_starts"],
        3
    );
    assert_eq!(
        replies[1]["result"]["structuredContent"]["end_outcomes"]["failed"],
        0
    );
    assert!(replies[2..]
        .iter()
        .all(|reply| reply["error"]["code"] == -32602));
}
