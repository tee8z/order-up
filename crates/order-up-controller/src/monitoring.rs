//! Live application monitoring and daily owner triage
//! report composition.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::OffsetDateTime;

use order_up_adapters::tracker::{CreateIssueRequest, Issue, Tracker};
use order_up_core::format_utc_seconds;

/// Triage title prefixes accepted by readers; writers emit `TRIAGE_TITLES[0]`.
pub const TRIAGE_TITLES: &[&str] = &["order up triage · ", "Kitchen triage · "];
pub const TRIAGE_SOURCES: &[&str] = &["order-up:triage:", "kitchen:triage:"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriageSchedule {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_hour")]
    pub hour: u8,
    #[serde(default)]
    pub minute: u8,
    #[serde(default = "default_tz")]
    pub timezone: String,
    #[serde(default)]
    pub last: Option<String>,
}

fn default_hour() -> u8 {
    9
}
fn default_tz() -> String {
    "America/New_York".to_owned()
}

impl Default for TriageSchedule {
    fn default() -> Self {
        Self {
            enabled: false,
            hour: 9,
            minute: 0,
            timezone: default_tz(),
            last: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MonitoringConfig {
    pub version: i64,
    #[serde(default)]
    pub sources: BTreeMap<String, String>,
    #[serde(default)]
    pub dashboards: BTreeMap<String, String>,
    #[serde(default)]
    pub monitors: BTreeMap<String, MonitorSpec>,
    /// Explicitly enrolled target -> integration name -> repository-relative source path.
    #[serde(default)]
    pub discovery: BTreeMap<String, BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorSpec {
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub app: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub location: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
}

impl MonitorSpec {
    pub fn display_label(&self) -> String {
        match self.project.as_deref().filter(|s| !s.is_empty()) {
            Some(proj) => format!("{} [{proj}]", self.name),
            None => self.name.clone(),
        }
    }
}

pub fn load_monitoring_config(path: &Path) -> Result<MonitoringConfig> {
    let raw = std::fs::read_to_string(path)?;
    let cfg: MonitoringConfig = toml::from_str(&raw)?;
    ensure!(cfg.version == 1, "Unsupported monitoring.toml version");
    Ok(cfg)
}

pub fn is_triage_issue(issue: &Issue) -> bool {
    TRIAGE_TITLES.iter().any(|p| issue.title.starts_with(p))
        || issue
            .source
            .as_deref()
            .is_some_and(|s| TRIAGE_SOURCES.iter().any(|p| s.starts_with(p)))
}

pub fn is_triage_for_day(issue: &Issue, day: &str) -> bool {
    TRIAGE_TITLES
        .iter()
        .any(|prefix| issue.title == format!("{prefix}{day}"))
}

pub fn superseded_triage_issues<'a>(issues: &'a [Issue], day: &str) -> Vec<&'a Issue> {
    let mut stale = Vec::new();
    for issue in issues {
        for prefix in TRIAGE_TITLES {
            if let Some(rest) = issue.title.strip_prefix(prefix) {
                if rest.trim() < day {
                    stale.push(issue);
                    break;
                }
            }
        }
    }
    stale
}

pub fn issue_needs_owner(issue: &Issue, owner: &str) -> bool {
    let needs_human = issue
        .extra
        .get("needs_human")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let assignees = issue.extra.get("assignees").and_then(Value::as_array);
    let assigned_match = match assignees {
        None => true,
        Some(list) if list.is_empty() => true,
        Some(list) => list
            .iter()
            .any(|a| a.get("username").and_then(Value::as_str) == Some(owner)),
    };
    let wait_match = !owner.is_empty()
        && issue.waits.iter().any(|w| {
            w.username.as_deref() == Some(owner)
                && w.state.as_deref().is_none_or(|state| state == "holding")
        });
    (needs_human && assigned_match) || wait_match
}

/// Probe configured monitors and render the daily triage markdown body.
pub async fn collect_and_render_report(
    config: &MonitoringConfig,
    collected_at: OffsetDateTime,
) -> String {
    collect_report(config, collected_at).await.0
}

/// Only structured failures enter discovery. Never pass tracker prose, URLs or logs.
#[derive(Default)]
pub(crate) struct DiscoveryInputs {
    pub targets: BTreeMap<String, BTreeMap<String, String>>,
    pub signals: BTreeMap<String, BTreeSet<String>>,
}

impl DiscoveryInputs {
    fn observe(&mut self, mon: &MonitorSpec, key: &str, signal: &str) {
        if let Some(project) = &mon.project {
            let signals = self.signals.entry(project.clone()).or_default();
            if signals.len() < 24
                && key.len() <= 96
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                signals.insert(format!("{key}: {signal}"));
            }
        }
    }
}

async fn collect_report(
    config: &MonitoringConfig,
    collected_at: OffsetDateTime,
) -> (String, DiscoveryInputs) {
    let mut inputs = DiscoveryInputs {
        targets: config.discovery.clone(),
        ..Default::default()
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .ok();
    let mut lines = Vec::new();
    let mut gaps = Vec::new();
    let mut notes = Vec::new();
    let mut active_kinds = BTreeSet::new();

    for (key, mon) in &config.monitors {
        active_kinds.insert(mon.kind.clone());
        match mon.kind.as_str() {
            "readiness" => {
                let status = if let (Some(client), Some(url)) = (http.as_ref(), mon.url.as_deref())
                {
                    match client.get(url).send().await {
                        Ok(resp) => {
                            let code = resp.status().as_u16();
                            let label = match code {
                                200 => "ready",
                                401 | 403 => "access restricted",
                                500..=599 => {
                                    inputs.observe(mon, key, &format!("HTTP {code}"));
                                    "check failed"
                                }
                                _ => "check unavailable",
                            };
                            format!("{label} (HTTP {code})")
                        }
                        Err(_) => "unreachable".to_owned(),
                    }
                } else {
                    "unreachable".to_owned()
                };
                lines.push(format!("- {}: {status}.", mon.display_label()));
            }
            "lab-app" => {
                let app = mon.app.as_deref().unwrap_or(key.as_str());
                let location = mon.location.as_deref().unwrap_or("app hosts");
                if let (Some(client), Some(prom)) =
                    (http.as_ref(), config.sources.get("prometheus"))
                {
                    let role = mon.role.as_deref().unwrap_or("apps");
                    let query = format!(
                        "{{__name__=~\"up|probe_success|ALERTS|.+_build_info\",role=\"{role}\",app=\"{app}\"}}"
                    );
                    let url = format!("{prom}/api/v1/query");
                    match client.get(&url).query(&[("query", &query)]).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(body) = resp.json::<Value>().await {
                                let rows = body
                                    .pointer("/data/result")
                                    .and_then(Value::as_array)
                                    .cloned()
                                    .unwrap_or_default();
                                let mut probe_ok = Vec::new();
                                let mut scrapes = Vec::new();
                                let mut alerts = Vec::new();
                                for r in &rows {
                                    let name = r
                                        .pointer("/metric/__name__")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default();
                                    let val = r
                                        .pointer("/value/1")
                                        .and_then(Value::as_str)
                                        .and_then(|s| s.parse::<f64>().ok());
                                    if name == "probe_success" {
                                        if let Some(v) = val {
                                            probe_ok.push(v);
                                        }
                                    } else if name == "up" {
                                        if let Some(v) = val {
                                            scrapes.push(v);
                                        }
                                    } else if name == "ALERTS" {
                                        let aname = r
                                            .pointer("/metric/alertname")
                                            .and_then(Value::as_str)
                                            .unwrap_or("unknown");
                                        let state = r
                                            .pointer("/metric/alertstate")
                                            .and_then(Value::as_str)
                                            .unwrap_or("unknown")
                                            .to_ascii_uppercase();
                                        let sev = r
                                            .pointer("/metric/severity")
                                            .and_then(Value::as_str)
                                            .unwrap_or("unspecified");
                                        if state == "FIRING"
                                            && aname.len() <= 96
                                            && aname
                                                .bytes()
                                                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                                        {
                                            inputs.observe(mon, key, aname);
                                        }
                                        alerts.push(format!("  {state}: {aname} ({sev})."));
                                    }
                                }
                                let mut status = if !probe_ok.is_empty()
                                    && probe_ok.iter().all(|&v| (v - 1.0).abs() < f64::EPSILON)
                                {
                                    "readiness passing".to_owned()
                                } else if !probe_ok.is_empty() {
                                    inputs.observe(mon, key, "readiness failed");
                                    "READINESS FAILING".to_owned()
                                } else {
                                    "readiness not covered".to_owned()
                                };
                                if !scrapes.is_empty()
                                    && scrapes.iter().any(|&v| (v - 1.0).abs() >= f64::EPSILON)
                                {
                                    status.push_str("; METRICS SCRAPE FAILING");
                                } else if scrapes.is_empty() {
                                    status.push_str("; no application scrape observed");
                                }
                                lines.push(format!(
                                    "- {} on {location}: {status}.",
                                    mon.display_label()
                                ));
                                lines.extend(alerts);
                            } else {
                                gaps.push(format!(
                                    "COVERAGE GAP — metrics ({}): invalid response.",
                                    mon.name
                                ));
                            }
                        }
                        _ => {
                            gaps.push(format!(
                                "COVERAGE GAP — metrics ({}): Prometheus unreachable.",
                                mon.name
                            ));
                        }
                    }
                }
            }
            _ => {
                lines.push(format!(
                    "- {}: monitored ({}).",
                    mon.display_label(),
                    mon.kind
                ));
            }
        }
    }

    for (name, href) in &config.dashboards {
        notes.push(format!("[{name}]({href})"));
    }

    let mut out = vec![
        format!("Live application observations · {}", format_utc_seconds(collected_at)),
        format!(
            "Sources: {}.",
            active_kinds.into_iter().collect::<Vec<_>>().join(", ")
        ),
        "This is a point-in-time triage report. It does not authorize a deployment or start a coding agent.".to_owned(),
        String::new(),
    ];
    out.extend(gaps);
    out.extend(lines);
    out.push(String::new());
    out.push(
        "An HTTP 401/403 is a monitoring-access gap, not proof that the application is down."
            .to_owned(),
    );
    out.push(
        "Review firing alerts first. Treat pending alerts and log counts as investigation leads."
            .to_owned(),
    );
    if !notes.is_empty() {
        out.push(String::new());
        out.extend(notes);
    }
    (out.join("\n"), inputs)
}

/// File today's triage report if due and close earlier superseded reports.
pub async fn run_daily_triage(
    tracker: &dyn Tracker,
    schedule: &TriageSchedule,
    report_project: &str,
    owner: &str,
    health_message: &str,
    monitoring_file: Option<&Path>,
    now_utc: OffsetDateTime,
) -> Result<Option<String>> {
    Ok(triage_with_discovery(
        tracker,
        schedule,
        report_project,
        owner,
        health_message,
        monitoring_file,
        now_utc,
    )
    .await?
    .map(|(day, _)| day))
}

pub(crate) async fn triage_with_discovery(
    tracker: &dyn Tracker,
    schedule: &TriageSchedule,
    report_project: &str,
    owner: &str,
    health_message: &str,
    monitoring_file: Option<&Path>,
    now_utc: OffsetDateTime,
) -> Result<Option<(String, DiscoveryInputs)>> {
    if !schedule.enabled {
        return Ok(None);
    }
    // Use UTC weekday/hour when local timezone conversion isn't configured;
    // EST/EDT is UTC-5/-4 (approximate -5h for America/New_York weekday gating).
    let local = now_utc - time::Duration::hours(5);
    let weekday = local.weekday().number_from_monday();
    if weekday > 5 {
        return Ok(None);
    }
    let day = format!(
        "{:04}-{:02}-{:02}",
        local.year(),
        u8::from(local.month()),
        local.day()
    );
    if schedule.last.as_deref() == Some(day.as_str()) {
        return Ok(None);
    }
    if (local.hour(), local.minute()) < (schedule.hour, schedule.minute) {
        return Ok(None);
    }

    let projects = tracker.projects().await?;
    let project = projects
        .iter()
        .find(|p| p.identifier == report_project)
        .ok_or_else(|| anyhow!("Report project {report_project} is unavailable"))?;
    let issues = tracker.issues().await?;

    let already_exists = issues.iter().any(|i| is_triage_for_day(i, &day));
    let mut inputs = DiscoveryInputs::default();
    if !already_exists {
        let observations = match monitoring_file.and_then(|p| load_monitoring_config(p).ok()) {
            Some(cfg) => {
                let (report, collected) = collect_report(&cfg, now_utc).await;
                inputs = collected;
                report
            }
            None => format!(
                "Live application observations · {}\nNo monitoring.toml configured.",
                format_utc_seconds(now_utc)
            ),
        };
        let attention: Vec<&Issue> = issues
            .iter()
            .filter(|i| {
                !matches!(
                    i.status.as_str(),
                    "done" | "cancelled" | "closed" | "merged" | "completed"
                ) && issue_needs_owner(i, owner)
                    && !is_triage_issue(i)
            })
            .collect();
        let blockers = if attention.is_empty() {
            "No outstanding owner blockers.".to_owned()
        } else {
            attention
                .iter()
                .map(|i| format!("- {}: {}", i.identifier, i.title))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let description = format!(
            "Owner blockers\n{blockers}\n\nOptional shares\nReview the private workstream digest under Inbox → Needs you. Work continues without an answer.\n\n{observations}\n\n{health_message}\nProduction requires a separate, fresh approval."
        );
        tracker
            .create_issue(&CreateIssueRequest {
                project_id: project.id,
                title: format!("{}{day}", TRIAGE_TITLES[0]),
                description,
                source: format!("{}{day}", TRIAGE_SOURCES[0]),
                labels: Vec::new(),
            })
            .await?;
    }

    for stale in superseded_triage_issues(&issues, &day) {
        if let Some(seq) = stale.seq {
            let _ = tracker.update_status(stale.id, seq, "done").await;
        }
    }
    Ok(Some((day, inputs)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_uses_project_scoped_failures_without_access_errors_or_urls() {
        use std::io::{Read, Write};
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            for status in [
                "403 Forbidden",
                "503 Service Unavailable",
                "500 Internal Server Error",
            ] {
                let (mut conn, _) = server.accept().unwrap();
                let mut bytes = [0; 2048];
                assert!(conn.read(&mut bytes).unwrap() > 0);
                write!(
                    conn,
                    "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
        });
        let config: MonitoringConfig = toml::from_str(&format!(
            r#"
version=1
[monitors.access]
name="Access"
kind="readiness"
project="DEMO"
url="http://{address}/access"
[monitors.calendar]
name="Calendar"
kind="readiness"
project="DEMO"
url="http://{address}/private"
[monitors.other]
name="Other"
kind="readiness"
project="OTHER"
url="http://{address}/other"
"#
        ))
        .unwrap();
        let (report, inputs) = collect_report(&config, OffsetDateTime::now_utc()).await;
        assert!(report.contains("access restricted"));
        assert!(inputs.targets.is_empty());
        assert_eq!(
            inputs.signals["DEMO"],
            BTreeSet::from(["calendar: HTTP 503".to_owned()])
        );
        assert_eq!(
            inputs.signals["OTHER"],
            BTreeSet::from(["other: HTTP 500".to_owned()])
        );
        worker.join().unwrap();
    }
}
