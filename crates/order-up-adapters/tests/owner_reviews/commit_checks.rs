use super::*;
use order_up_adapters::github::{CommitChecksReport, ACTIONS_APP_ID};
use serde_json::Value;

fn page(head: &str, endpoint: &str, body: Value) -> RawPage {
    RawPage::json(
        format!("repos/{REPO}/commits/{head}/{endpoint}?per_page=100"),
        body.to_string(),
    )
}

fn run(id: u64) -> Value {
    json!({"id":id, "name":"CI Result", "app":{"id":ACTIONS_APP_ID}, "head_sha":sha('a'),
           "status":"completed", "conclusion":"success"})
}

fn runs(rows: &[Value]) -> Value {
    json!({"total_count":rows.len(), "check_runs":rows})
}

fn status(state: &str, rows: &[Value]) -> Value {
    json!({"sha":sha('a'), "total_count":rows.len(), "state":state, "statuses":rows})
}

fn split(mut first: RawPage, second: Value) -> [RawPage; 2] {
    let path = format!("{}&page=2", first.path_and_query);
    first = first.with_links(vec![&format!("<{{BASE}}/{path}>; rel=\"next\"")]);
    [first, RawPage::json(path, second.to_string())]
}

async fn both(head: &str, pages: Vec<RawPage>) -> AdapterResult<CommitChecksReport> {
    let expected = pages
        .iter()
        .map(|p| p.path_and_query.clone())
        .collect::<Vec<_>>();
    let cli_reqs = Arc::default();
    let cli = GhCliClient::new(Arc::new(MockGhRunner {
        pages: pages.clone(),
        requests: Arc::clone(&cli_reqs),
    }));
    let left = cli.commit_checks(REPO, head).await;
    let (base, http_reqs, handle) = spawn_http_fixture_server(pages).await;
    let right = http_fixture_client(base).commit_checks(REPO, head).await;
    handle.abort();
    assert_eq!(*cli_reqs.lock().unwrap(), expected);
    assert_eq!(*http_reqs.lock().unwrap(), expected);
    match (&left, &right) {
        (Ok(a), Ok(b)) => assert_eq!(a, b),
        (Err(AdapterError::Malformed { .. }), Err(AdapterError::Malformed { .. })) => {}
        _ => panic!("unexpected results: CLI {left:?}, HTTP {right:?}"),
    }
    left
}

#[tokio::test]
async fn paginated_rerun_cannot_hide_failed_legacy_context_of_same_name() {
    let head = sha('a');
    let mut old = run(1);
    old["conclusion"] = json!("failure");
    let [first, second] = split(page(&head, "check-runs", runs(&[old])), runs(&[run(2)]));
    let [third, fourth] = split(
        page(
            &head,
            "status",
            status("failure", &[json!({"context":"lint","state":"pending"})]),
        ),
        status("failure", &[json!({"context":"CI Result","state":"error"})]),
    );
    let mut pages = vec![first, second, third, fourth];
    for p in &mut pages {
        let mut body: Value = serde_json::from_slice(&p.body).unwrap();
        body["total_count"] = json!(2);
        p.body = body.to_string().into_bytes();
    }
    let report = both(&head, pages.clone()).await.unwrap();
    assert_eq!(report.actions_runs["CI Result"].check_run_id, Some(2));
    assert_eq!(report.passed, ["CI Result"]);
    assert_eq!(report.pending, ["lint"]);
    assert_eq!(report.failed[0].name, "CI Result");
    for (index, key, value) in [
        (1, "total_count", json!(1)),
        (3, "sha", json!(sha('b'))),
        (3, "state", json!("pending")),
    ] {
        let mut changed = pages.clone();
        let mut body: Value = serde_json::from_slice(&changed[index].body).unwrap();
        body[key] = value;
        changed[index].body = body.to_string().into_bytes();
        both(&head, changed).await.unwrap_err();
    }
}

#[tokio::test]
async fn complete_pending_and_empty_evidence_remains_distinct_from_failure() {
    let head = sha('a');
    for (aggregate, rows, expected) in [
        ("pending", vec![], None),
        (
            "pending",
            vec![json!({"context":"lint","state":"pending"})],
            Some("pending"),
        ),
        (
            "success",
            vec![json!({"context":"lint","state":"success"})],
            Some("success"),
        ),
    ] {
        let report = both(
            &head,
            vec![
                page(&head, "check-runs", runs(&[run(1)])),
                page(&head, "status", status(aggregate, &rows)),
            ],
        )
        .await
        .unwrap();
        assert!(report.failed.is_empty());
        assert_eq!(
            report.pending.iter().any(|name| name == "lint"),
            expected == Some("pending")
        );
        assert_eq!(
            report.passed.iter().any(|name| name == "lint"),
            expected == Some("success")
        );
        assert_eq!(report.total(), 1 + rows.len());
    }
}

#[tokio::test]
async fn only_a_confirmed_same_app_rerun_can_supersede_failure() {
    let head = sha('a');
    for (old_app, new_app, failures) in [
        (None, None, 1),
        (None, Some(ACTIONS_APP_ID), 1),
        (Some(42), Some(ACTIONS_APP_ID), 1),
        (Some(42), Some(42), 0),
        (Some(ACTIONS_APP_ID), Some(ACTIONS_APP_ID), 0),
    ] {
        let mut rows = [run(1), run(2)];
        rows[0]["conclusion"] = json!("failure");
        for (row, app) in rows.iter_mut().zip([old_app, new_app]) {
            if let Some(id) = app {
                row["app"]["id"] = json!(id);
            } else {
                row.as_object_mut().unwrap().remove("app");
            }
        }
        let report = both(
            &head,
            vec![
                page(&head, "check-runs", runs(&rows)),
                page(&head, "status", status("pending", &[])),
            ],
        )
        .await
        .unwrap();
        assert_eq!(report.failed.len(), failures, "{report:?}");
        assert_eq!(report.passed, ["CI Result"]);
        assert_eq!(
            report.actions_runs.contains_key("CI Result"),
            new_app == Some(ACTIONS_APP_ID)
        );
    }
}

#[tokio::test]
async fn terminal_conclusions_are_exact_even_on_superseded_runs() {
    let head = sha('a');
    for bad in [
        "SUCCESS",
        " success",
        "success ",
        "SKIPPED",
        "NEUTRAL",
        "unexpected",
        "",
    ] {
        let mut row = run(1);
        row["conclusion"] = json!(bad);
        for rows in [vec![row.clone()], vec![row, run(2)]] {
            both(
                &head,
                vec![
                    page(&head, "check-runs", runs(&rows)),
                    page(&head, "status", status("pending", &[])),
                ],
            )
            .await
            .unwrap_err();
        }
    }
    let mut rows = Vec::new();
    for (id, conclusion) in (1..).zip([
        "success",
        "neutral",
        "skipped",
        "failure",
        "action_required",
        "cancelled",
        "stale",
        "timed_out",
        "startup_failure",
    ]) {
        let mut row = run(id);
        row["name"] = json!(conclusion);
        row["conclusion"] = json!(conclusion);
        rows.push(row);
    }
    let mut waiting = run(10);
    waiting["status"] = json!("queued");
    waiting["conclusion"] = Value::Null;
    rows.push(waiting);
    let report = both(
        &head,
        vec![
            page(&head, "check-runs", runs(&rows)),
            page(&head, "status", status("pending", &[])),
        ],
    )
    .await
    .unwrap();
    assert_eq!(report.passed, ["neutral", "skipped", "success"]);
    assert_eq!(report.failed.len(), 6);
    assert_eq!(report.pending, ["CI Result"]);
}

#[tokio::test]
async fn branch_is_one_encoded_path_component_before_pinned_reread() {
    let head = sha('a');
    for (branch, encoded) in [
        ("feature/release#42", "feature%2Frelease%2342"),
        ("feature%2Frelease", "feature%252Frelease"),
        ("r1.0-qa_é+fix", "r1.0-qa_%C3%A9%2Bfix"),
        ("a?per_page=1", "a%3Fper_page%3D1"),
    ] {
        let report = both(
            branch,
            vec![
                page(encoded, "check-runs", runs(&[])),
                page(encoded, "status", status("pending", &[])),
                page(&head, "check-runs", runs(&[run(1)])),
            ],
        )
        .await
        .unwrap();
        assert_eq!(report.passed, ["CI Result"]);
    }
    for invalid in ["", ".", ".."] {
        both(invalid, vec![]).await.unwrap_err();
    }
}

#[tokio::test]
async fn malformed_or_incomplete_rows_never_yield_a_named_success() {
    let head = sha('a');
    let mut bad_runs = vec![
        runs(&[run(1), run(1)]),
        runs(&[run(0)]),
        json!({"check_runs":[run(1)]}),
    ];
    for (key, value) in [
        ("status", json!(42)),
        ("status", json!("unknown")),
        ("status", json!("in_progress")),
        ("conclusion", Value::Null),
        ("head_sha", json!(sha('b'))),
        ("name", json!(" ")),
        ("app", json!({"id":"bad"})),
    ] {
        let mut bad = run(1);
        bad[key] = value;
        if key == "status" {
            bad["conclusion"] = json!("failure");
        }
        bad_runs.push(runs(&[bad, run(2)]));
    }
    for key in ["status", "conclusion"] {
        let mut bad = run(1);
        bad.as_object_mut().unwrap().remove(key);
        bad_runs.push(runs(&[bad, run(2)]));
    }
    let mut conflict = runs(&[run(1), run(1)]);
    conflict["total_count"] = json!(1);
    conflict["check_runs"][0]["conclusion"] = json!("failure");
    bad_runs.push(conflict);
    for body in bad_runs {
        both(
            &head,
            vec![
                page(&head, "check-runs", body),
                page(&head, "status", status("pending", &[])),
            ],
        )
        .await
        .unwrap_err();
    }
    let green = json!({"context":"lint","state":"success"});
    for body in [
        status("success", &[green.clone(), green.clone()]),
        status("pending", &[green]),
        status("success", &[]),
        status("success", &[json!({"context":"lint","state":"failure"})]),
        status("pending", &[json!({"context":"lint","state":"unknown"})]),
        json!({"sha":sha('b'),"state":"pending","total_count":0,"statuses":[]}),
    ] {
        both(
            &head,
            vec![
                page(&head, "check-runs", runs(&[run(1)])),
                page(&head, "status", body),
            ],
        )
        .await
        .unwrap_err();
    }
}

#[tokio::test]
async fn original_later_and_branch_pinned_pages_reject_duplicate_keys_before_projection() {
    let head = sha('a');
    let empty = page("main", "check-runs", runs(&[]));
    let pending = page("main", "status", status("pending", &[]));
    let mut failed = run(1);
    failed["conclusion"] = json!("failure");
    let pinned = page(&head, "check-runs", runs(&[failed]));
    let pages = vec![empty, pending, pinned];
    let report = both("main", pages.clone()).await.unwrap();
    assert_eq!(report.failed[0].name, "CI Result");
    let [first, second] = split(page(&head, "check-runs", runs(&[run(1)])), runs(&[run(1)]));
    let success = status("success", &[json!({"context":"lint","state":"success"})]);
    let [third, fourth] = split(page(&head, "status", success.clone()), success);
    for (rev, sequence) in [
        ("main", pages),
        (head.as_str(), vec![first, second, third, fourth]),
    ] {
        for i in 0..sequence.len() {
            let mut truncated = sequence[..=i].to_vec();
            let page = &mut truncated[i];
            let body = String::from_utf8(page.body.clone()).unwrap();
            page.body = body
                .replacen('{', r#"{"extra":{"key":0,"key":1},"#, 1)
                .into_bytes();
            both(rev, truncated).await.unwrap_err();
        }
    }
}
