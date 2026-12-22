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

#[test]
fn code_intel_cli_cache_path_and_polyglot_extractors_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).expect("cache dir");
    let lockfile = dir.path().join("Cargo.lock");
    std::fs::write(&lockfile, "version = 4\n").expect("write lockfile");

    // 1. Resolve deterministic lockfile cache path (initially miss).
    let cache_out = Command::new(order_up_bin())
        .args([
            "code-intel",
            "cache-path",
            "--cache-dir",
            cache_dir.to_str().unwrap(),
            "--ecosystem",
            "cargo",
            "--lockfile",
            lockfile.to_str().unwrap(),
        ])
        .output()
        .expect("run cache-path");
    assert!(
        cache_out.status.success(),
        "cache-path failed: {}",
        String::from_utf8_lossy(&cache_out.stderr)
    );
    let cache_json: Value = serde_json::from_slice(&cache_out.stdout).expect("cache JSON");
    assert_eq!(cache_json["exists"], false);
    let cached_db = cache_json["path"].as_str().unwrap().to_owned();

    // 2. Extract rustdoc JSON directly into that lockfile-keyed cache path.
    let rustdoc_path = dir.path().join("tokio.json");
    std::fs::write(
        &rustdoc_path,
        json!({
            "format_version": 42,
            "root": 0,
            "crate_version": "1.54.1",
            "index": {
                "0": { "name": "tokio", "visibility": "public", "inner": { "module": {} } },
                "1": {
                    "name": "spawn",
                    "visibility": "public",
                    "docs": "Spawns a new asynchronous task.",
                    "inner": { "function": { "sig": { "inputs": [], "output": null } } }
                }
            },
            "paths": { "1": { "path": ["tokio", "spawn"] } }
        })
        .to_string(),
    )
    .expect("write rustdoc json");

    let ext_rust = Command::new(order_up_bin())
        .args([
            "code-intel",
            "extract",
            "--format",
            "rustdoc",
            "--input",
            rustdoc_path.to_str().unwrap(),
            "--output",
            &cached_db,
            "--lockfile",
            lockfile.to_str().unwrap(),
        ])
        .output()
        .expect("run extract rustdoc");
    assert!(
        ext_rust.status.success(),
        "extract rustdoc failed: {}",
        String::from_utf8_lossy(&ext_rust.stderr)
    );

    // Cache path now reports exists=true.
    let cache_hit = Command::new(order_up_bin())
        .args([
            "code-intel",
            "cache-path",
            "--cache-dir",
            cache_dir.to_str().unwrap(),
            "--ecosystem",
            "cargo",
            "--lockfile",
            lockfile.to_str().unwrap(),
        ])
        .output()
        .expect("run cache-path hit");
    assert!(cache_hit.status.success());
    let hit_json: Value = serde_json::from_slice(&cache_hit.stdout).expect("cache hit JSON");
    assert_eq!(hit_json["exists"], true);

    // 3. Extract an OpenAPI contract into a separate contract DB and query across both via `--deps-db`.
    let openapi_path = dir.path().join("voltage-api.json");
    let contract_db = dir.path().join("contracts.sqlite");
    std::fs::write(
        &openapi_path,
        json!({
            "openapi": "3.1.0",
            "info": { "title": "voltage-api", "version": "1.0.0" },
            "paths": {
                "/v1/health": {
                    "get": {
                        "operationId": "healthCheck",
                        "summary": "Service liveness probe",
                        "responses": { "200": {} }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write openapi");

    let ext_api = Command::new(order_up_bin())
        .args([
            "code-intel",
            "extract",
            "--format",
            "openapi",
            "--input",
            openapi_path.to_str().unwrap(),
            "--output",
            contract_db.to_str().unwrap(),
        ])
        .output()
        .expect("run extract openapi");
    assert!(
        ext_api.status.success(),
        "extract openapi failed: {}",
        String::from_utf8_lossy(&ext_api.stderr)
    );

    let search = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            contract_db.to_str().unwrap(),
            "--deps-db",
            &cached_db,
            "search",
            "healthCheck",
            "--scope",
            "contract",
        ])
        .output()
        .expect("run dual-db search");
    assert!(search.status.success());
    let search_json: Value = serde_json::from_slice(&search.stdout).expect("search JSON");
    assert_eq!(search_json["items"][0]["name"], "healthCheck");
    assert_eq!(search_json["items"][0]["scope"], "contract");

    // 4. Repeated CLI `--input` files sharing a basename preserve distinct relative paths.
    let proto_a = dir.path().join("a/service.proto");
    let proto_b = dir.path().join("b/service.proto");
    std::fs::create_dir_all(proto_a.parent().unwrap()).expect("mkdir a");
    std::fs::create_dir_all(proto_b.parent().unwrap()).expect("mkdir b");
    std::fs::write(
        &proto_a,
        "syntax = \"proto3\";\npackage alpha.v1;\nmessage AlphaMsg { string id = 1; }\n",
    )
    .expect("write proto a");
    std::fs::write(
        &proto_b,
        "syntax = \"proto3\";\npackage beta.v1;\nmessage BetaMsg { string id = 1; }\n",
    )
    .expect("write proto b");

    let proto_db = dir.path().join("protos.sqlite");
    let ext_protos = Command::new(order_up_bin())
        .args([
            "code-intel",
            "extract",
            "--format",
            "proto",
            "--input",
            proto_a.to_str().unwrap(),
            "--input",
            proto_b.to_str().unwrap(),
            "--output",
            proto_db.to_str().unwrap(),
        ])
        .output()
        .expect("run extract repeated protos");
    assert!(
        ext_protos.status.success(),
        "extract protos failed: {}",
        String::from_utf8_lossy(&ext_protos.stderr)
    );
    let ext_protos_json: Value =
        serde_json::from_slice(&ext_protos.stdout).expect("parse extract protos JSON");
    assert_eq!(ext_protos_json["files"], 2);

    let sym_a = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            proto_db.to_str().unwrap(),
            "symbol",
            "AlphaMsg",
        ])
        .output()
        .expect("query AlphaMsg");
    assert!(sym_a.status.success());
    let sym_a_json: Value = serde_json::from_slice(&sym_a.stdout).expect("AlphaMsg JSON");
    assert_eq!(sym_a_json["file"], "a/service.proto");

    let sym_b = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            proto_db.to_str().unwrap(),
            "symbol",
            "BetaMsg",
        ])
        .output()
        .expect("query BetaMsg");
    assert!(sym_b.status.success());
    let sym_b_json: Value = serde_json::from_slice(&sym_b.stdout).expect("BetaMsg JSON");
    assert_eq!(sym_b_json["file"], "b/service.proto");

    // Passing `a/../b/service.proto` and `b/service.proto` (same resolved file) must be rejected.
    let dotdot_dup = Command::new(order_up_bin())
        .current_dir(dir.path())
        .args([
            "code-intel",
            "extract",
            "--format",
            "proto",
            "--input",
            "a/../b/service.proto",
            "--input",
            "b/service.proto",
            "--output",
            dir.path().join("dup.sqlite").to_str().unwrap(),
        ])
        .output()
        .expect("run dotdot dup proto");
    assert!(!dotdot_dup.status.success());

    // Passing `a/../b/service.proto` and `a/b/service.proto` (distinct files!) must succeed with distinct labels.
    let proto_ab = dir.path().join("a/b/service.proto");
    std::fs::create_dir_all(proto_ab.parent().unwrap()).expect("mkdir a/b");
    std::fs::write(
        &proto_ab,
        "syntax = \"proto3\";\npackage ab.v1;\nmessage NestedAbMsg { string id = 1; }\n",
    )
    .expect("write proto a/b");
    let dotdot_distinct_db = dir.path().join("dotdot_distinct.sqlite");
    let dotdot_ok = Command::new(order_up_bin())
        .current_dir(dir.path())
        .args([
            "code-intel",
            "extract",
            "--format",
            "proto",
            "--input",
            "a/../b/service.proto",
            "--input",
            "a/b/service.proto",
            "--output",
            dotdot_distinct_db.to_str().unwrap(),
        ])
        .output()
        .expect("run dotdot distinct protos");
    assert!(
        dotdot_ok.status.success(),
        "dotdot distinct failed: {}",
        String::from_utf8_lossy(&dotdot_ok.stderr)
    );
    let sym_b2 = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            dotdot_distinct_db.to_str().unwrap(),
            "symbol",
            "BetaMsg",
        ])
        .output()
        .expect("query BetaMsg dotdot");
    assert!(sym_b2.status.success());
    let sym_b2_json: Value = serde_json::from_slice(&sym_b2.stdout).expect("BetaMsg JSON");
    assert_eq!(sym_b2_json["file"], "b/service.proto");

    let sym_ab = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            dotdot_distinct_db.to_str().unwrap(),
            "symbol",
            "NestedAbMsg",
        ])
        .output()
        .expect("query NestedAbMsg");
    assert!(sym_ab.status.success());
    let sym_ab_json: Value = serde_json::from_slice(&sym_ab.stdout).expect("NestedAbMsg JSON");
    assert_eq!(sym_ab_json["file"], "a/b/service.proto");

    // 5. Standalone root JSON Schema and grouped Go `const (` / `var (` (including multi-ident `A, B = 1, 2`) via CLI search.
    let root_schema_path = dir.path().join("webhook.schema.json");
    let root_schema_db = dir.path().join("root-schema.sqlite");
    std::fs::write(
        &root_schema_path,
        json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "WebhookPayload",
            "type": "object",
            "properties": { "id": { "type": "string" } }
        })
        .to_string(),
    )
    .expect("write root schema");
    assert!(Command::new(order_up_bin())
        .args([
            "code-intel",
            "extract",
            "--format",
            "json-schema",
            "--input",
            root_schema_path.to_str().unwrap(),
            "--output",
            root_schema_db.to_str().unwrap(),
        ])
        .status()
        .expect("extract root schema")
        .success());
    let schema_search = Command::new(order_up_bin())
        .args([
            "code-intel",
            "query",
            "--db",
            root_schema_db.to_str().unwrap(),
            "search",
            "WebhookPayload",
        ])
        .output()
        .expect("search WebhookPayload");
    assert!(schema_search.status.success());
    let schema_search_json: Value =
        serde_json::from_slice(&schema_search.stdout).expect("schema search JSON");
    assert_eq!(schema_search_json["items"][0]["name"], "WebhookPayload");

    let godoc_path = dir.path().join("channel.godoc.txt");
    let godoc_db = dir.path().join("godoc.sqlite");
    std::fs::write(
        &godoc_path,
        "package channel // import \"example.com/channel\"\n\nconst (\n    DefaultTimeout = 30\n    AlphaConst, BetaConst = 1, 2\n)\n\nvar (\n    ErrClosed = errors.New(\"closed\")\n)\n",
    )
    .expect("write godoc");
    assert!(Command::new(order_up_bin())
        .args([
            "code-intel",
            "extract",
            "--format",
            "go-doc",
            "--input",
            godoc_path.to_str().unwrap(),
            "--output",
            godoc_db.to_str().unwrap(),
        ])
        .status()
        .expect("extract godoc")
        .success());
    for expected in ["DefaultTimeout", "AlphaConst", "BetaConst", "ErrClosed"] {
        let go_search = Command::new(order_up_bin())
            .args([
                "code-intel",
                "query",
                "--db",
                godoc_db.to_str().unwrap(),
                "search",
                expected,
            ])
            .output()
            .expect("search godoc");
        assert!(go_search.status.success());
        let go_json: Value = serde_json::from_slice(&go_search.stdout).expect("go search JSON");
        assert_eq!(go_json["items"][0]["name"], expected);
    }
}
