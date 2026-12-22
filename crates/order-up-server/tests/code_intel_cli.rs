//! End-to-end CLI and stdio MCP integration tests for `order-up code-intel` (`LAB-377`).

use std::io::Write;
use std::process::{Command, Stdio};

use order_up_code_intel::scip::{
    encode_index, ScipDocument, ScipIndex, ScipMetadata, ScipOccurrence, ScipRelationship,
    ScipSignature, ScipSymbolInformation, ScipToolInfo, SourceSpan,
};
use serde_json::{json, Value};

fn order_up_bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up")
}

#[test]
fn code_intel_cli_build_status_query_and_stdio_mcp_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let repo_root = dir.path().join("repo");
    std::fs::create_dir_all(repo_root.join("src")).expect("create src dir");
    std::fs::write(repo_root.join("src/lib.rs"), "pub struct OrderBook;\n").expect("write lib.rs");
    std::fs::write(repo_root.join("Cargo.lock"), "# lockfile\n").expect("write Cargo.lock");

    let scip_path = dir.path().join("index.scip");
    let db_path = dir.path().join("workspace.sqlite");

    let index = ScipIndex {
        metadata: Some(ScipMetadata {
            version: 0,
            tool_info: Some(ScipToolInfo {
                name: "rust-analyzer".to_owned(),
                version: "0.3.test".to_owned(),
                arguments: vec!["scip".to_owned()],
            }),
            project_root: format!("file://{}", repo_root.display()),
            text_document_encoding: 1,
        }),
        documents: vec![ScipDocument {
            relative_path: "src/lib.rs".to_owned(),
            language: "rust".to_owned(),
            position_encoding: 1,
            occurrences: vec![
                ScipOccurrence {
                    legacy_range: vec![],
                    typed_range: Some(SourceSpan {
                        start_line: 0,
                        start_col: 11,
                        end_line: 0,
                        end_col: 20,
                    }),
                    symbol: "rust-analyzer cargo order-book 0.1.0 OrderBook#".to_owned(),
                    symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                    override_documentation: vec![],
                    ..Default::default()
                },
                ScipOccurrence {
                    legacy_range: vec![5, 4, 13],
                    typed_range: None,
                    symbol: "rust-analyzer cargo order-book 0.1.0 OrderBook#".to_owned(),
                    symbol_roles: ScipOccurrence::ROLE_READ_ACCESS,
                    override_documentation: vec![],
                    ..Default::default()
                },
            ],
            symbols: vec![ScipSymbolInformation {
                symbol: "rust-analyzer cargo order-book 0.1.0 OrderBook#".to_owned(),
                documentation: vec!["Deterministic matching order book.".to_owned()],
                relationships: vec![ScipRelationship {
                    symbol: "rust-analyzer cargo core 1.0.0 fmt/Debug#".to_owned(),
                    is_reference: false,
                    is_implementation: true,
                    is_type_definition: false,
                    is_definition: false,
                }],
                kind: 49,
                display_name: "OrderBook".to_owned(),
                signature_documentation: Some(ScipSignature {
                    language: "rust".to_owned(),
                    text: "pub struct OrderBook".to_owned(),
                }),
                enclosing_symbol: String::new(),
            }],
        }],
        external_symbols: vec![],
    };
    std::fs::write(&scip_path, encode_index(&index)).expect("write index.scip");

    // 1. Build static SQLite FTS5 index via single `order-up` binary.
    let build = Command::new(order_up_bin())
        .args([
            "code-intel",
            "build",
            "--scip",
            scip_path.to_str().unwrap(),
            "--output",
            db_path.to_str().unwrap(),
            "--repo-root",
            repo_root.to_str().unwrap(),
            "--git-sha",
            "0123456789abcdef",
            "--lockfile",
            repo_root.join("Cargo.lock").to_str().unwrap(),
        ])
        .output()
        .expect("run order-up code-intel build");
    assert!(
        build.status.success(),
        "build failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );
    let build_json: Value = serde_json::from_slice(&build.stdout).expect("parse build JSON");
    assert_eq!(build_json["files"], 1);
    assert_eq!(build_json["symbols"], 1);

    // 2. Reject unknown query flag cleanly.
    let bad_query = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            db_path.to_str().unwrap(),
            "search",
            "OrderBook",
            "--bogus-flag",
        ])
        .output()
        .expect("run bad query");
    assert!(!bad_query.status.success());

    // 3. Check status before and after mutating src/lib.rs.
    let status_fresh = Command::new(order_up_bin())
        .args([
            "code-intel",
            "status",
            "--db",
            db_path.to_str().unwrap(),
            "--repo-root",
            repo_root.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run status");
    assert!(status_fresh.status.success());
    let status_json: Value = serde_json::from_slice(&status_fresh.stdout).expect("status JSON");
    assert_eq!(status_json["stale_files_count"], 0);
    assert_eq!(status_json["databases"][0]["git_sha"], "0123456789abcdef");

    std::fs::write(
        repo_root.join("src/lib.rs"),
        "pub struct OrderBook { dirty: bool }\n",
    )
    .expect("mutate lib.rs");

    // 4. Exercise stdio MCP server over real process stdin/stdout.
    let mut child = Command::new(order_up_bin())
        .args([
            "code-intel",
            "serve",
            "--db",
            db_path.to_str().unwrap(),
            "--repo-root",
            repo_root.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn order-up code-intel serve");

    {
        let stdin = child.stdin.as_mut().expect("stdin");
        let payload = [
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": { "name": "cli-test", "version": "1.0" }
                }
            })
            .to_string(),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_symbol","arguments":{"symbol":"OrderBook"}}}).to_string(),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"find_implementations","arguments":{"symbol":"rust-analyzer cargo core 1.0.0 fmt/Debug#"}}}).to_string(),
        ]
        .join("\n")
            + "\n";
        stdin.write_all(payload.as_bytes()).expect("write stdin");
    }

    let output = child.wait_with_output().expect("wait serve");
    assert!(
        output.status.success(),
        "serve failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let responses: Vec<Value> = String::from_utf8(output.stdout)
        .expect("utf8 stdout")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse rpc line"))
        .collect();
    assert_eq!(responses.len(), 3);
    assert_eq!(
        responses[0]["result"]["serverInfo"]["name"],
        "order-up-code-intel"
    );
    assert_eq!(
        responses[1]["result"]["structuredContent"]["status"],
        "found"
    );
    assert_eq!(responses[1]["result"]["structuredContent"]["stale"], true);
    assert_eq!(
        responses[1]["result"]["structuredContent"]["freshness"]["state"],
        "modified"
    );
    assert_eq!(
        responses[2]["result"]["structuredContent"]["items"][0]["from_symbol"],
        "rust-analyzer cargo order-book 0.1.0 OrderBook#"
    );
}
