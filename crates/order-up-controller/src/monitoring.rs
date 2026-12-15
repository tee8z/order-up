//! Live application monitoring (`factory/monitoring.py`) and daily owner triage
//! report composition (`factory/triage.py`).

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
pub const TRIAGE_TITLES: &[&str] = &["order up triage · ", "Factory triage · "];
pub const TRIAGE_SOURCES: &[&str] = &["order-up:triage:", "factory:triage:"];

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
        && issue
            .waits
            .iter()
            .any(|w| w.username.as_deref() == Some(owner));
    (needs_human && assigned_match) || wait_match
}

/// Probe configured monitors and render the daily triage markdown body.
pub async fn collect_and_render_report(
    config: &MonitoringConfig,
    collected_at: OffsetDateTime,
) -> String {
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
                                c if c >= 500 => "check failed",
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
                                        alerts.push(format!("  {state}: {aname} ({sev})."));
                                    }
                                }
                                let mut status = if !probe_ok.is_empty()
                                    && probe_ok.iter().all(|&v| (v - 1.0).abs() < f64::EPSILON)
                                {
                                    "readiness passing".to_owned()
                                } else if !probe_ok.is_empty() {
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
    out.join("\n")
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
    if !already_exists {
        let observations = match monitoring_file.and_then(|p| load_monitoring_config(p).ok()) {
            Some(cfg) => collect_and_render_report(&cfg, now_utc).await,
            None => format!(
                "Live application observations · {}\nNo monitoring.toml configured.",
                format_utc_seconds(now_utc)
            ),
        };
        let attention: Vec<&Issue> = issues
            .iter()
            .filter(|i| issue_needs_owner(i, owner) && !is_triage_issue(i))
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
            "{observations}\n\nOwner blockers\n{blockers}\n\n{health_message}\nProduction requires a separate, fresh approval."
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
    Ok(Some(day))
}
