//! Opt-in Linear tracker. Each team has a permanent local numeric slot.
use crate::{
    command::{CommandRunner, CommandSpec},
    tracker::{CreateIssueRequest, Issue, Project, Tracker, WaitRecord},
    AdapterError as Error, AdapterResult as Result,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinearConfig {
    pub key_file: PathBuf,
    /// Immutable Linear team UUID to permanent slot (1..=2^21-1).
    pub teams: BTreeMap<String, u32>,
    #[serde(default)]
    pub question_label: Option<String>,
}

/// Command-based installations assign slots by position. Append only.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinearSettings {
    pub teams: Vec<String>,
    #[serde(default)]
    pub program: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum LinearBackend {
    Command(LinearSettings),
    Http(LinearConfig),
}

enum Transport {
    Http {
        client: reqwest::Client,
        key_file: PathBuf,
        endpoint: String,
        question_label: String,
    },
    Command {
        runner: Arc<dyn CommandRunner>,
        program: String,
    },
}

pub struct LinearClient {
    teams: BTreeMap<String, u32>,
    transport: Transport,
}

// Configured slots are bounded to 21 bits so packed IDs survive JS JSON round trips.
fn packed_id(slot: u32, number: u32) -> i64 {
    (i64::from(slot) << 32) | i64::from(number)
}

fn unpack_id(id: i64) -> (u32, u32) {
    ((id >> 32) as u32, id as u32)
}

const SOURCE_PREFIX: &str = "Order Up source: ";

fn with_source(description: &str, source: &str) -> Result<String> {
    if source.is_empty() || source.contains(['\n', '\r']) {
        return Err(Error::refused(None, "Invalid Linear issue source"));
    }
    Ok(format!("{description}\n\n{SOURCE_PREFIX}{source}"))
}

fn split_source(description: &str) -> (&str, Option<&str>) {
    let description_end = description.trim_end_matches(['\r', '\n']);
    // A provider can trim the leading blank lines of an empty description.
    let (body, footer) = description_end
        .rsplit_once("\n\n")
        .unwrap_or(("", description_end));
    if let Some(source) = footer
        .strip_prefix(SOURCE_PREFIX)
        .filter(|s| !s.is_empty() && !s.contains(['\r', '\n']))
    {
        return (body, Some(source));
    }
    (description, None)
}

const FIELDS: &str = "id number identifier title description updatedAt team { id key } state { type } assignee { displayName } labels(first:100) { nodes { name } pageInfo { hasNextPage } }";
const COMMENTS: &str =
    "query($id:String!,$n:Int!){issue(id:$id){team{id key} comments(first:$n){nodes{id body createdAt user{displayName}}}}}";
const ADD_COMMENT: &str =
    "mutation($input:CommentCreateInput!){result:commentCreate(input:$input){success}}";
const TEAMS: &str =
    "query($filter:TeamFilter!){teams(first:100,filter:$filter){nodes{id key name} pageInfo{hasNextPage}}}";
const STATES_FOR_TEAM: &str =
    "query($id:String!){team(id:$id){states(first:100){nodes{id type position name} pageInfo{hasNextPage}}}}";
const MOVE_ISSUE: &str =
    "mutation($id:String!,$input:IssueUpdateInput!){result:issueUpdate(id:$id,input:$input){success}}";
const LABELS: &str =
    "query($id:String!){team(id:$id){labels(first:100){nodes{id name} pageInfo{hasNextPage}}}}";
const CREATE_LABEL: &str =
    "mutation($input:IssueLabelCreateInput!){result:issueLabelCreate(input:$input){success issueLabel{id}}}";
const ADD_LABEL: &str =
    "mutation($id:String!,$label:String!){result:issueAddLabel(id:$id,labelId:$label){success}}";

const TEAM_DETAILS: &str =
    "query($filter:TeamFilter!){teams(first:1,filter:$filter){nodes{id key states(first:100){nodes{id type position name} pageInfo{hasNextPage}}} pageInfo{hasNextPage}}}";
const LINK: &str =
    "mutation($input:IssueRelationCreateInput!){result:issueRelationCreate(input:$input){success}}";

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
            teams: config.teams,
            transport: Transport::Http {
                client,
                key_file: config.key_file,
                endpoint: "https://api.linear.app/graphql".into(),
                question_label: config.question_label.unwrap_or_else(|| "needs-call".into()),
            },
        })
    }

    pub fn from_command(config: LinearSettings, runner: Arc<dyn CommandRunner>) -> Result<Self> {
        let program = config.program.unwrap_or_else(|| "order-up-linear".into());
        let mut teams = BTreeMap::new();
        if !(1..=100).contains(&config.teams.len()) || program.trim().is_empty() {
            return Err(Error::refused(None, "Invalid Linear teams or program"));
        }
        for (index, key) in config.teams.into_iter().enumerate() {
            if key.is_empty()
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'-')
                || teams.insert(key, index as u32).is_some()
            {
                return Err(Error::refused(None, "Invalid or duplicate Linear team key"));
            }
        }
        Ok(Self {
            teams,
            transport: Transport::Command { runner, program },
        })
    }

    fn team_field(&self) -> &'static str {
        match self.transport {
            Transport::Command { .. } => "key",
            Transport::Http { .. } => "id",
        }
    }

    async fn query(&self, query: &str, variables: Value) -> Result<Value> {
        let payload = json!({"query":query,"variables":variables});
        let (client, endpoint, key_file) = match &self.transport {
            Transport::Command { runner, program } => {
                let spec = CommandSpec::new(program, vec![])
                    .with_stdin(payload.to_string().into_bytes())
                    .with_max_stdout(8 * 1024 * 1024)
                    .with_timeout(Duration::from_secs(20));
                let output = runner
                    .run(spec)
                    .await
                    .map_err(|_| Error::unavailable("Linear command failed"))?;
                if !output.success() {
                    return Err(Error::unavailable("Linear command failed"));
                }
                let mut body: Value =
                    serde_json::from_slice(&output.stdout).map_err(|_| invalid())?;
                response(200, &body)?;
                return Ok(body["data"].take());
            }
            Transport::Http {
                client,
                endpoint,
                key_file,
                ..
            } => (client, endpoint, key_file),
        };
        let key = tokio::fs::read_to_string(key_file).await?;
        if key.trim().is_empty() {
            return Err(Error::refused(None, "Missing Linear key"));
        }
        let fail = || Error::unavailable("Linear transport failed");
        let mut resp = client
            .post(endpoint.as_str())
            .header("Authorization", key.trim())
            .json(&payload)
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
        self.teams
            .get(field(team, self.team_field())?)
            .copied()
            .map(i64::from)
            .ok_or_else(outside)
    }

    fn team(&self, id: i64) -> Result<&str> {
        self.team_by_slot(id >> 32)
    }

    fn team_by_slot(&self, project_id: i64) -> Result<&str> {
        self.teams
            .iter()
            .find(|(_, slot)| i64::from(**slot) == project_id)
            .map(|(key, _)| key.as_str())
            .ok_or_else(outside)
    }

    async fn page(&self, filter: Value, after: Option<&str>, first: usize) -> Result<Value> {
        let q = format!("query($filter:IssueFilter!,$after:String,$first:Int!){{issues(filter:$filter,after:$after,first:$first){{nodes{{{FIELDS}}} pageInfo{{hasNextPage endCursor}}}}}}");
        let mut data = self
            .query(&q, json!({"filter":filter,"after":after,"first":first}))
            .await?;
        Ok(data["issues"].take())
    }
    async fn get(&self, id: i64) -> Result<Issue> {
        let (_, number) = unpack_id(id);
        let filter =
            json!({"team":{(self.team_field()):{"eq":self.team(id)?}},"number":{"eq":number}});
        let page = self.page(filter, None, 1).await?;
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
        let id = packed_id(project_id as u32, number as u32);
        let uuid = field(row, "id")?;
        let updated = field(row, "updatedAt")?;
        let seq =
            time::OffsetDateTime::parse(updated, &time::format_description::well_known::Rfc3339)
                .map_err(|_| invalid())?
                .unix_timestamp_nanos()
                / match self.transport {
                    Transport::Command { .. } => 1_000_000,
                    // Existing installations persist microsecond revisions.
                    Transport::Http { .. } => 1_000,
                };
        let labels = complete(&row["labels"])?
            .iter()
            .map(|l| field(l, "name").map(str::to_owned))
            .collect::<Result<Vec<_>>>()?;
        let mut waits = vec![];
        if matches!(&self.transport, Transport::Http { question_label, .. } if labels.contains(question_label))
        {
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
        let (description, source) = match row["description"].as_str() {
            Some(text) => {
                let (body, source) = split_source(text);
                (Some(body.to_owned()), source.map(str::to_owned))
            }
            None => (None, None),
        };
        Ok(Issue {
            id,
            identifier: field(row, "identifier")?.into(),
            project_id,
            title: field(row, "title")?.into(),
            description,
            status: status.into(),
            seq: Some(seq.try_into().map_err(|_| invalid())?),
            source,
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
        let data = self.query(query, vars).await?;
        let result = &data["result"];
        if result["success"] != true {
            return Err(Error::refused(None, "Linear write unsuccessful"));
        }
        Ok(result.clone())
    }

    async fn list(&self, filter: Value) -> Result<Vec<Issue>> {
        let mut cursor = None;
        let mut rows = vec![];
        for _ in 0..100 {
            let page = self.page(filter.clone(), cursor.as_deref(), 100).await?;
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

    async fn lookup(&self, identifier: &str) -> Result<Issue> {
        let query = format!("query($id:String!){{issue(id:$id){{{FIELDS}}}}}");
        let data = self.query(&query, json!({"id":identifier})).await?;
        let issue = self.record(&data["issue"]).await?;
        if issue.identifier != identifier {
            return Err(outside());
        }
        Ok(issue)
    }

    async fn details(&self, project: i64) -> Result<Value> {
        let key = self.team_by_slot(project)?;
        let filter = json!({(self.team_field()):{"eq":key}});
        let data = self.query(TEAM_DETAILS, json!({"filter":filter})).await?;
        let [team] = complete(&data["teams"])? else {
            return Err(outside());
        };
        if self.slot(team)? != project {
            return Err(outside());
        }
        Ok(team.clone())
    }

    async fn checked_issue(&self, id: i64, seq: i64) -> Result<Issue> {
        let current = self.get(id).await?;
        if current.seq != Some(seq) {
            return Err(Error::conflict(Some(409), "Linear issue changed"));
        }
        Ok(current)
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
fn state_id<'a>(team: &'a Value, status: &str) -> Result<&'a str> {
    let states = complete(&team["states"])?;
    let state = if let Some((wanted, _)) = STATES.iter().rev().find(|s| s.1 == status) {
        states
            .iter()
            .filter(|s| s["type"] == *wanted)
            .min_by(|a, b| {
                a["position"]
                    .as_f64()
                    .unwrap_or_default()
                    .total_cmp(&b["position"].as_f64().unwrap_or_default())
            })
    } else {
        states.iter().find(|s| s["name"] == status)
    }
    .ok_or_else(unsupported)?;
    field(state, "id")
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
        let keys: Vec<_> = self.teams.keys().collect();
        let data = self
            .query(TEAMS, json!({"filter":{(self.team_field()):{"in":keys}}}))
            .await?;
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
        let keys: Vec<_> = self.teams.keys().collect();
        let filter = json!({"team":{(self.team_field()):{"in":keys}},"state":{"type":{"nin":["completed","canceled"]}}});
        self.list(filter).await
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
        let team = match self.transport {
            Transport::Command { .. } => self.details(id >> 32).await?,
            Transport::Http { .. } => self
                .query(STATES_FOR_TEAM, json!({"id":self.team(id)?}))
                .await?["team"]
                .take(),
        };
        let state = state_id(&team, status)?;
        let current = self.checked_issue(id, seq).await?;
        self.mutation(
            MOVE_ISSUE,
            json!({"id":uuid(&current)?,"input":{"stateId":state}}),
        )
        .await?;
        self.get(id).await
    }

    async fn edit_issue(&self, id: i64, seq: i64, title: &str, description: &str) -> Result<Issue> {
        let current = self.checked_issue(id, seq).await?;
        let description = match current.source.as_deref() {
            Some(source) => with_source(description, source)?,
            None => description.to_owned(),
        };
        self.mutation(
            MOVE_ISSUE,
            json!({"id":uuid(&current)?, "input":{"title":title, "description":description}}),
        )
        .await?;
        self.get(id).await
    }

    async fn add_user_wait(&self, id: i64, user: &str, note: &str) -> Result<WaitRecord> {
        let Transport::Http { question_label, .. } = &self.transport else {
            return Err(unsupported());
        };
        let user = user.trim().trim_start_matches('@');
        if user.is_empty() || user.contains(char::is_whitespace) || note.trim().is_empty() {
            return Err(Error::refused(None, "Missing Linear owner or question"));
        }
        let current = self.get(id).await?;
        let target = uuid(&current)?;
        if !current.labels.contains(question_label) {
            let team = self.team(id)?;
            let labels = self.query(LABELS, json!({"id":team})).await?;
            let label = match complete(&labels["team"]["labels"])?
                .iter()
                .find(|l| l["name"] == question_label.as_str())
            {
                Some(l) => field(l, "id")?.to_owned(),
                None => {
                    let made = self
                        .mutation(
                            CREATE_LABEL,
                            json!({"input":{"name":question_label.as_str(),"teamId":team}}),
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

    async fn create_issue(&self, req: &CreateIssueRequest) -> Result<Issue> {
        let team = self.details(req.project_id).await?;
        let team_id = field(&team, "id")?;
        let mut input = json!({
            "teamId":team_id,
            "stateId":state_id(&team, "backlog")?,
            "title":req.title,
            "description":with_source(&req.description, &req.source)?,
        });
        if !req.labels.is_empty() {
            let labels = self.query(LABELS, json!({"id":team_id})).await?;
            let available = complete(&labels["team"]["labels"])?;
            let ids = req
                .labels
                .iter()
                .map(|label| {
                    let item = available
                        .iter()
                        .find(|item| item["name"] == *label)
                        .ok_or_else(|| Error::refused(None, "Linear team label missing"))?;
                    field(item, "id")
                })
                .collect::<Result<Vec<_>>>()?;
            input["labelIds"] = json!(ids);
        }
        let query = format!("mutation($input:IssueCreateInput!){{result:issueCreate(input:$input){{success issue{{{FIELDS}}}}}}}");
        let result = self.mutation(&query, json!({"input":input})).await?;
        let issue = self.record(&result["issue"]).await?;
        if issue.project_id != req.project_id {
            return Err(outside());
        }
        Ok(issue)
    }

    async fn resolve(&self, identifier: &str) -> Result<Value> {
        Ok(json!(self.lookup(identifier).await?))
    }

    async fn link(&self, identifier: &str, other: &str) -> Result<Value> {
        let from = self.lookup(identifier).await?;
        let to = self.lookup(other).await?;
        self.mutation(
            LINK,
            json!({"input":{
                "issueId":uuid(&from)?,
                "relatedIssueId":uuid(&to)?,
                "type":"related"
            }}),
        )
        .await
    }

    async fn created_with(
        &self,
        project_id: i64,
        source: &str,
        title: &str,
        marker: &str,
    ) -> Result<Vec<Issue>> {
        let team = self.team_by_slot(project_id)?;
        let filter = json!({"team":{(self.team_field()):{"eq":team}}, "description":{"contains":SOURCE_PREFIX}});
        let mut issues = self.list(filter).await?;
        issues.retain(|issue| {
            issue.project_id == project_id
                && issue.source.as_deref() == Some(source)
                && (issue.title == title
                    || (!marker.is_empty()
                        && issue
                            .description
                            .as_deref()
                            .is_some_and(|d| d.contains(marker))))
        });
        Ok(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::HeaderMap, routing::post, Json, Router};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    proptest::proptest! {
        #[test]
        fn packed_ids_round_trip(index in 0u32..(1 << 21), number in 1u32..=u32::MAX) {
            let id = packed_id(index, number);
            proptest::prop_assert_eq!(unpack_id(id), (index, number));
            proptest::prop_assert_eq!(id as f64 as i64, id);
        }
    }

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
    fn footer_survives_blank_description_and_ignores_body_text() {
        assert_eq!(split_source("Order Up source: auto"), ("", Some("auto")));
        let body = "An example\n\nOrder Up source: auto\nstill prose";
        assert_eq!(split_source(body), (body, None));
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
        let Transport::Http { endpoint, .. } = &mut client.transport else {
            unreachable!()
        };
        *endpoint = format!("http://{}/", listener.local_addr().unwrap());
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
