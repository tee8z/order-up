//! Opt-in Linear tracker. Each team has a permanent local numeric slot.
use crate::{
    tracker::{CreateIssueRequest, Issue, Project, Tracker, WaitRecord},
    AdapterError as Error, AdapterResult as Result,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    time::Duration,
};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

const MAX_LINEAR_KEY_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinearConfig {
    pub key_file: PathBuf,
    /// Immutable Linear team UUID to permanent slot (1..=2^21-1).
    pub teams: BTreeMap<String, u32>,
    #[serde(default)]
    pub question_label: Option<String>,
}

pub struct LinearClient {
    client: reqwest::Client,
    config: LinearConfig,
    endpoint: String,
}
const ISSUES_QUERY: &str = concat!(
    "query($filter:IssueFilter!,$after:String,$first:Int!){issues(filter:$filter,after:$after,first:$first){nodes{",
    "id number identifier title description updatedAt team { id key } state { type } assignee { displayName } labels(first:100) { nodes { name } pageInfo { hasNextPage } }",
    "} pageInfo{hasNextPage endCursor}}}"
);
const COMMENTS: &str =
    "query($id:String!,$n:Int!){issue(id:$id){team{id} comments(first:$n){nodes{id body createdAt user{displayName}}}}}";
const ADD_COMMENT: &str =
    "mutation($input:CommentCreateInput!){result:commentCreate(input:$input){success}}";
const TEAMS: &str =
    "query($ids:[ID!]!){teams(first:100,filter:{id:{in:$ids}}){nodes{id key name} pageInfo{hasNextPage}}}";
const STATES_FOR_TEAM: &str =
    "query($id:String!){team(id:$id){states(first:100){nodes{id type position} pageInfo{hasNextPage}}}}";
const MOVE_ISSUE: &str =
    "mutation($id:String!,$input:IssueUpdateInput!){result:issueUpdate(id:$id,input:$input){success}}";
const LABELS: &str =
    "query($id:String!){team(id:$id){labels(first:100){nodes{id name} pageInfo{hasNextPage}}}}";
const CREATE_LABEL: &str =
    "mutation($input:IssueLabelCreateInput!){result:issueLabelCreate(input:$input){success issueLabel{id}}}";
const ADD_LABEL: &str =
    "mutation($id:String!,$label:String!){result:issueAddLabel(id:$id,labelId:$label){success}}";

const STATES: [(&str, &str); 6] = [
    ("triage", "backlog"),
    ("backlog", "backlog"),
    ("unstarted", "todo"),
    ("started", "active"),
    ("completed", "done"),
    ("canceled", "cancelled"),
];

fn invalid() -> Error {
    Error::malformed("Unexpected Linear response")
}
fn outside() -> Error {
    Error::refused(Some(403), "Issue outside configured Linear teams")
}
fn unsupported() -> Error {
    Error::refused(None, "Operation unavailable for Linear")
}
fn field<'a>(node: &'a Value, key: &str) -> Result<&'a str> {
    node[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(invalid)
}
fn nodes(value: &Value) -> Result<&[Value]> {
    value["nodes"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(invalid)
}
fn complete(value: &Value) -> Result<&[Value]> {
    if value["pageInfo"]["hasNextPage"] != false {
        return Err(Error::malformed("Incomplete Linear connection"));
    }
    nodes(value)
}
fn response(status: u16, body: &Value) -> Result<&Value> {
    let errors = &body["errors"];
    if (200..300).contains(&status)
        && (errors.is_null() || errors.as_array().is_some_and(Vec::is_empty))
    {
        return body
            .get("data")
            .filter(|d| d.is_object())
            .ok_or_else(invalid);
    }
    let code = errors[0]["extensions"]["code"].as_str().unwrap_or("");
    if matches!(status, 408 | 429 | 500..=599)
        || matches!(
            code,
            "RATELIMITED" | "INTERNAL_SERVER_ERROR" | "SERVICE_UNAVAILABLE"
        )
    {
        return Err(Error::unavailable_status(
            status,
            None,
            "Linear unavailable",
        ));
    }
    if status == 409 || matches!(code, "CONFLICT" | "STALE") {
        return Err(Error::conflict(Some(409), "Linear issue changed"));
    }
    Err(Error::refused(
        (status >= 400).then_some(status),
        "Linear refused the request",
    ))
}

impl LinearClient {
    pub fn new(config: LinearConfig) -> Result<Self> {
        let slots: HashSet<_> = config.teams.values().copied().collect();
        if slots.is_empty()
            || slots.len() > 100
            || slots.len() != config.teams.len()
            || slots.iter().any(|&n| !(1..(1 << 21)).contains(&n))
            || config
                .teams
                .keys()
                .any(|key| Uuid::parse_str(key).map_or(true, |u| u.to_string() != *key))
            || config
                .question_label
                .as_deref()
                .is_some_and(|l| l.trim().is_empty())
        {
            return Err(Error::refused(
                None,
                "Invalid Linear team mapping or question label",
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::unavailable("Cannot initialize Linear client"))?;
        Ok(Self {
            client,
            config,
            endpoint: "https://api.linear.app/graphql".into(),
        })
    }

    fn label(&self) -> &str {
        self.config
            .question_label
            .as_deref()
            .unwrap_or("needs-call")
    }

    async fn query(&self, query: &str, variables: Value) -> Result<Value> {
        let file = tokio::fs::File::open(&self.config.key_file).await?;
        let mut raw_key = Vec::new();
        file.take((MAX_LINEAR_KEY_BYTES as u64).saturating_add(1))
            .read_to_end(&mut raw_key)
            .await?;
        if raw_key.len() > MAX_LINEAR_KEY_BYTES {
            return Err(Error::refused(None, "Oversized Linear key file"));
        }
        let key = String::from_utf8(raw_key)
            .map_err(|_| Error::refused(None, "Invalid Linear key file"))?;
        if key.trim().is_empty() {
            return Err(Error::refused(None, "Missing Linear key"));
        }
        let fail = || Error::unavailable("Linear transport failed");
        let mut resp = self
            .client
            .post(&self.endpoint)
            .header("Authorization", key.trim())
            .json(&json!({"query":query,"variables":variables}))
            .send()
            .await
            .map_err(|_| fail())?;
        let status = resp.status().as_u16();
        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|_| fail())? {
            if buf.len() + chunk.len() > 8 * 1024 * 1024 {
                return Err(invalid());
            }
            buf.extend_from_slice(&chunk);
        }
        let mut body: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
        response(status, &body)?;
        Ok(body["data"].take())
    }

    fn slot(&self, team: &Value) -> Result<i64> {
        self.config
            .teams
            .get(field(team, "id")?)
            .copied()
            .map(i64::from)
            .ok_or_else(outside)
    }

    fn team(&self, id: i64) -> Result<&str> {
        self.config
            .teams
            .iter()
            .find(|(_, slot)| i64::from(**slot) == id >> 32)
            .map(|(key, _)| key.as_str())
            .ok_or_else(outside)
    }

    async fn page(&self, filter: &Value, after: Option<&str>, first: usize) -> Result<Value> {
        let mut data = self
            .query(
                ISSUES_QUERY,
                json!({"filter":filter,"after":after,"first":first}),
            )
            .await?;
        Ok(data["issues"].take())
    }
    // 21 slot bits plus 32 number bits round-trip exactly through JavaScript.
    async fn get(&self, id: i64) -> Result<Issue> {
        let filter = json!({"team":{"id":{"eq":self.team(id)?}},"number":{"eq":id as u32}});
        let page = self.page(&filter, None, 1).await?;
        let row = complete(&page)?
            .first()
            .ok_or_else(|| Error::refused(Some(404), "Linear issue missing"))?;
        let issue = self.record(row).await?;
        if issue.id != id {
            return Err(outside());
        }
        Ok(issue)
    }

    async fn record(&self, row: &Value) -> Result<Issue> {
        let project_id = self.slot(&row["team"])?;
        let number = row["number"]
            .as_u64()
            .filter(|n| (1..=u32::MAX as u64).contains(n))
            .ok_or_else(invalid)?;
        let id = (project_id << 32) | number as i64;
        let uuid = field(row, "id")?;
        let updated = field(row, "updatedAt")?;
        let seq =
            time::OffsetDateTime::parse(updated, &time::format_description::well_known::Rfc3339)
                .map_err(|_| invalid())?
                .unix_timestamp_nanos()
                / 1000;
        let labels = complete(&row["labels"])?
            .iter()
            .map(|l| field(l, "name").map(str::to_owned))
            .collect::<Result<Vec<_>>>()?;
        let mut waits = vec![];
        if labels.iter().any(|l| l == self.label()) {
            let comments = self.read_comments(uuid, 50).await?;
            let question = comments.iter().find_map(|c| {
                let text = c["content"].as_str()?;
                let user = text.split_whitespace().find_map(|s| {
                    s.strip_prefix('@')
                        .map(|s| s.trim_matches(['.', ',', ':', ';']))
                        .filter(|s| !s.is_empty())
                })?;
                Some((
                    user.to_owned(),
                    text.trim().chars().take(300).collect::<String>(),
                ))
            });
            waits.push(WaitRecord {
                kind: Some("user".into()),
                user: question.as_ref().map(|q| q.0.clone()),
                note: question.map(|q| q.1),
                can_clear: Some(false),
                ..Default::default()
            });
        }
        let state = field(&row["state"], "type")?;
        let status = STATES.iter().find(|s| s.0 == state).ok_or_else(invalid)?.1;
        let assignees: Vec<_> = row["assignee"]["displayName"]
            .as_str()
            .map(|name| json!({"username":name}))
            .into_iter()
            .collect();
        Ok(Issue {
            id,
            identifier: field(row, "identifier")?.into(),
            project_id,
            title: field(row, "title")?.into(),
            description: row["description"].as_str().map(str::to_owned),
            status: status.into(),
            seq: Some(seq.try_into().map_err(|_| invalid())?),
            source: None,
            labels,
            waits,
            extra: serde_json::Map::from_iter([
                ("linear_id".into(), json!(uuid)),
                ("updated_at".into(), json!(updated)),
                ("assignees".into(), json!(assignees)),
            ]),
        })
    }

    async fn read_comments(&self, uuid: &str, limit: usize) -> Result<Vec<Value>> {
        if limit == 0 {
            return Ok(vec![]);
        }
        let data = self
            .query(COMMENTS, json!({"id":uuid,"n":limit.min(250)}))
            .await?;
        self.slot(&data["issue"]["team"])?;
        nodes(&data["issue"]["comments"])?
            .iter()
            .map(|c| {
                Ok(json!({
                "id": c["id"],
                "content": field(c,"body")?,
                "created_at": c["createdAt"],
                "username": c["user"]["displayName"]
                }))
            })
            .collect()
    }

    async fn mutation(&self, query: &str, vars: Value) -> Result<Value> {
        let mut data = self.query(query, vars).await?;
        let result = data["result"].take();
        if result["success"] != true {
            return Err(Error::refused(None, "Linear write unsuccessful"));
        }
        Ok(result)
    }

    async fn post(&self, uuid: &str, text: &str) -> Result<Value> {
        let mut bytes = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("order-up/comment/{uuid}/{text}").as_bytes(),
        )
        .into_bytes();
        // Linear validates the UUID version on client-assigned comment IDs.
        bytes[6] = (bytes[6] & 15) | 64;
        let key = Uuid::from_bytes(bytes).to_string();
        self.mutation(
            ADD_COMMENT,
            json!({"input":{"id":key,"issueId":uuid,"body":text}}),
        )
        .await?;
        Ok(json!({"id":key,"content":text}))
    }
}
fn uuid(issue: &Issue) -> Result<&str> {
    issue
        .extra
        .get("linear_id")
        .and_then(Value::as_str)
        .ok_or_else(invalid)
}

#[async_trait]
impl Tracker for LinearClient {
    async fn projects(&self) -> Result<Vec<Project>> {
        let keys: Vec<_> = self.config.teams.keys().collect();
        let data = self.query(TEAMS, json!({"ids":keys})).await?;
        complete(&data["teams"])?
            .iter()
            .map(|t| {
                Ok(Project {
                    id: self.slot(t)?,
                    identifier: field(t, "key")?.into(),
                    name: Some(field(t, "name")?.into()),
                })
            })
            .collect()
    }

    async fn issues(&self) -> Result<Vec<Issue>> {
        let keys: Vec<_> = self.config.teams.keys().collect();
        let filter =
            json!({"team":{"id":{"in":keys}},"state":{"type":{"nin":["completed","canceled"]}}});
        let mut cursor = None;
        let mut rows = vec![];
        for _ in 0..100 {
            let page = self.page(&filter, cursor.as_deref(), 100).await?;
            for row in nodes(&page)? {
                rows.push(self.record(row).await?)
            }
            let info = &page["pageInfo"];
            if !info["hasNextPage"].as_bool().ok_or_else(invalid)? {
                return Ok(rows);
            }
            let next = field(info, "endCursor")?;
            if Some(next) == cursor.as_deref() {
                return Err(invalid());
            }
            cursor = Some(next.to_owned());
        }
        Err(Error::refused(None, "Narrow the Linear team selection"))
    }

    async fn issue(&self, id: i64, projects: Option<&[Project]>) -> Result<Issue> {
        if projects.is_some_and(|ps| !ps.iter().any(|p| p.id == id >> 32)) {
            return Err(outside());
        }
        self.get(id).await
    }

    async fn comments(&self, id: i64, limit: usize) -> Result<Vec<Value>> {
        self.read_comments(uuid(&self.get(id).await?)?, limit).await
    }

    async fn comment(&self, id: i64, text: &str) -> Result<Value> {
        self.post(uuid(&self.get(id).await?)?, text).await
    }

    async fn update_status(&self, id: i64, seq: i64, status: &str) -> Result<Issue> {
        let wanted = STATES
            .iter()
            .rev()
            .find(|s| s.1 == status)
            .ok_or_else(unsupported)?
            .0;
        let team = self.team(id)?;
        let data = self.query(STATES_FOR_TEAM, json!({"id":team})).await?;
        let state = complete(&data["team"]["states"])?
            .iter()
            .filter(|s| s["type"] == wanted)
            .min_by(|a, b| {
                a["position"]
                    .as_f64()
                    .unwrap_or_default()
                    .total_cmp(&b["position"].as_f64().unwrap_or_default())
            })
            .ok_or_else(unsupported)?;
        let current = self.get(id).await?;
        if current.seq != Some(seq) {
            return Err(Error::conflict(Some(409), "Linear issue changed"));
        }
        self.mutation(
            MOVE_ISSUE,
            json!({"id":uuid(&current)?,"input":{"stateId":field(state,"id")?}}),
        )
        .await?;
        self.get(id).await
    }

    async fn add_user_wait(&self, id: i64, user: &str, note: &str) -> Result<WaitRecord> {
        let user = user.trim().trim_start_matches('@');
        if user.is_empty() || user.contains(char::is_whitespace) || note.trim().is_empty() {
            return Err(Error::refused(None, "Missing Linear owner or question"));
        }
        let current = self.get(id).await?;
        let target = uuid(&current)?;
        if !current.labels.iter().any(|l| l == self.label()) {
            let team = self.team(id)?;
            let labels = self.query(LABELS, json!({"id":team})).await?;
            let label = match complete(&labels["team"]["labels"])?
                .iter()
                .find(|l| l["name"] == self.label())
            {
                Some(l) => field(l, "id")?.to_owned(),
                None => {
                    let made = self
                        .mutation(
                            CREATE_LABEL,
                            json!({"input":{"name":self.label(),"teamId":team}}),
                        )
                        .await?;
                    field(&made["issueLabel"], "id")?.to_owned()
                }
            };
            self.mutation(ADD_LABEL, json!({"id":target,"label":label}))
                .await?;
        }
        self.post(target, &format!("@{user} {note}")).await?;
        Ok(WaitRecord {
            kind: Some("user".into()),
            user: Some(user.into()),
            note: Some(note.into()),
            can_clear: Some(false),
            ..Default::default()
        })
    }

    async fn create_issue(&self, _: &CreateIssueRequest) -> Result<Issue> {
        Err(unsupported())
    }

    async fn resolve(&self, _: &str) -> Result<Value> {
        Err(unsupported())
    }

    async fn link(&self, _: &str, _: &str) -> Result<Value> {
        Err(unsupported())
    }

    async fn created_with(&self, _: i64, _: &str, _: &str, _: &str) -> Result<Vec<Issue>> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::HeaderMap, routing::post, Json, Router};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    const TEAM: &str = "12340000-0000-4000-8000-000000000000";
    const ID: i64 = (7 << 32) | 42;
    fn config() -> LinearConfig {
        LinearConfig {
            key_file: "unused".into(),
            teams: BTreeMap::from([(TEAM.into(), 7)]),
            question_label: None,
        }
    }

    fn page(rows: Value) -> Value {
        json!({"nodes":rows,"pageInfo":{"hasNextPage":false}})
    }

    fn row() -> Value {
        json!({"id":"issue-uuid","identifier":"DEV-42","team":{"id":TEAM,"key":"DEV"},"number":42,"title":"Example","updatedAt":"2026-01-01T00:00:00Z","state":{"type":"started"},"labels":page(json!([]))})
    }
    #[test]
    fn empty_or_ambiguous_team_mapping_fails_closed() {
        let mut cfg = config();
        cfg.teams.clear();
        assert!(LinearClient::new(cfg).is_err());
        let mut cfg = config();
        cfg.teams.insert(Uuid::new_v4().to_string(), 7);
        assert!(LinearClient::new(cfg).is_err());
    }
    #[test]
    fn errors_never_return_partial_data_or_echo_payloads() {
        for (status, code, retry) in [
            (200, "RATELIMITED", true),
            (200, "FORBIDDEN", false),
            (502, "", true),
            (401, "", false),
        ] {
            let body = json!({
                "data":{"ok":true},
                "errors":[{"message":"sensitive","extensions":{"code":code}}]
            });
            let err = response(status, &body).unwrap_err();
            assert_eq!(err.is_retryable(), retry);
            assert!(!err.to_string().contains("sensitive"));
        }
        assert!(response(409, &Value::Null).unwrap_err().is_conflict());
    }
    #[tokio::test]
    async fn identity_round_trips_and_outside_teams_are_rejected() {
        let client = LinearClient::new(config()).unwrap();
        let mut r = row();
        let issue = client.record(&r).await.unwrap();
        assert_eq!(issue.status, "active");
        assert_eq!(issue.id, ID);
        assert_eq!(client.team(ID).unwrap(), TEAM);
        assert_eq!(
            client.issue(ID, Some(&[])).await.unwrap_err().status_code(),
            Some(403)
        );
        r["team"]["id"] = json!("elsewhere");
        assert_eq!(
            client.record(&r).await.unwrap_err().status_code(),
            Some(403)
        );
    }

    async fn fixture(
        replies: Vec<Value>,
    ) -> (LinearClient, tempfile::TempDir, Arc<Mutex<Vec<Value>>>) {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.key_file = dir.path().join("key");
        std::fs::write(&cfg.key_file, "test-only\n").unwrap();
        let mut client = LinearClient::new(cfg).unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let requests = log.clone();
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let router = Router::new().route(
            "/",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let requests = requests.clone();
                let queue = queue.clone();
                async move {
                    assert_eq!(headers["authorization"], "test-only");
                    requests.lock().unwrap().push(body);
                    let data = queue.lock().unwrap().pop_front().unwrap();
                    Json(json!({"data":data}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        client.endpoint = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (client, dir, log)
    }
    #[tokio::test]
    async fn open_tasks_follow_cursors_and_extract_questions() {
        let mut r = row();
        r["labels"] = page(json!([{"name":"needs-call"}]));
        let (client,_dir,log)=fixture(vec![
 json!({"issues":{"nodes":[],"pageInfo":{"hasNextPage":true,"endCursor":"next"}}}),
 json!({"issues":page(json!([r]))}),
 json!({"issue":{"team":{"id":TEAM},"comments":{"nodes":[{"body":"@owner, choose a color"}]}}})
 ]).await;
        let tasks = client.issues().await.unwrap();
        assert_eq!(
            client.questions(&tasks[0])[0].owner.as_deref(),
            Some("owner")
        );
        let requests = log.lock().unwrap();
        assert_eq!(requests[1]["variables"]["after"], "next");
        assert_eq!(
            requests[0]["variables"]["filter"]["team"]["id"]["in"][0],
            TEAM
        );
    }
    #[tokio::test]
    async fn stale_update_stops_before_mutation() {
        let (client, _dir, log) = fixture(vec![
            json!({"team":{"states":page(json!([{"id":"done","type":"completed","position":1}]))}}),
            json!({"issues":page(json!([row()]))}),
        ])
        .await;
        assert!(client
            .update_status(ID, 1, "done")
            .await
            .unwrap_err()
            .is_conflict());
        assert_eq!(log.lock().unwrap().len(), 2);
    }
    #[tokio::test]
    async fn owner_question_adds_a_label_and_retries_the_same_comment_id() {
        let issue = json!({"issues":page(json!([row()]))});
        let ok = json!({"result":{"success":true}});
        let (client, _dir, log) = fixture(vec![
            issue.clone(),
            json!({"team":{"labels":page(json!([{"id":"label","name":"needs-call"}]))}}),
            ok.clone(),
            ok,
            issue,
            json!({"result":{"success":false}}),
        ])
        .await;
        client.add_user_wait(ID, "owner", "choose").await.unwrap();
        assert!(client
            .comment(ID, "@owner choose")
            .await
            .unwrap_err()
            .is_refused());
        let requests = log.lock().unwrap();
        assert_eq!(requests[2]["variables"]["label"], "label");
        assert_eq!(requests[3]["variables"]["input"]["issueId"], "issue-uuid");
        assert_eq!(
            requests[3]["variables"]["input"],
            requests[5]["variables"]["input"]
        );
    }
}
