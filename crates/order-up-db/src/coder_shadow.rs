//! Owner diagnostic for the first implementation assignment. Only the narrow
//! result below can be serialized. No assignment JSON crosses the DB boundary.
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
pub struct ShadowCheck {
    model: &'static str,
    status: Status,
    selected_index: usize,
    expected_index: usize,
    selection_matches_policy: bool,
    recommended_index: Option<usize>,
    selected_score: Option<Score>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Disabled,
    NoComparison,
    UnresolvedModel,
    Timeout,
    Unavailable,
    InsufficientHistory,
    ScoreOnly,
    Ranked,
    Overlap,
}

#[derive(Deserialize, Serialize)]
struct Score {
    observations: u32,
    failure_probability: Option<f64>,
}

#[derive(Deserialize)]
struct Shadow {
    model: String,
    status: Status,
    recommended_index: Option<usize>,
    scores: Option<Vec<Score>>,
}

#[derive(Deserialize)]
struct Candidate {
    adapter: String,
    model: String,
    busy: Option<bool>,
}

#[derive(Deserialize)]
struct Routing {
    version: u32,
    preferences_revision: u64,
    selected_index: usize,
    reason: String,
    candidates: Vec<Candidate>,
    shadow: Shadow,
}

#[derive(Deserialize)]
struct Preferences {
    revision: u64,
    coder: Option<String>,
}

impl Routing {
    // Reconstruct the baseline from the eligible order and the *transaction's*
    // occupancy snapshot. Current availability and predictions are irrelevant.
    fn baseline(&self, pinned: bool) -> Option<(usize, &'static str)> {
        let first = self.candidates.first()?;
        if self
            .candidates
            .iter()
            .any(|c| c.busy.is_some() != first.busy.is_some())
        {
            return None;
        }
        if pinned {
            return (self.candidates.len() == 1 && first.busy.is_none()).then_some((0, "pinned"));
        }
        if first.busy == Some(true) {
            if let Some(i) = self
                .candidates
                .iter()
                .position(|c| c.adapter == "paseo-buzz" && c.busy == Some(false))
            {
                return Some((i, "prefer_idle"));
            }
        }
        Some((0, "priority"))
    }

    fn check(self, prefs: Preferences, provider: &str, model: &str) -> Option<ShadowCheck> {
        const MODEL: &str = "first_full_failure_beta_v1";
        let index = self.selected_index;
        if self.version != 1
            || self.shadow.model != MODEL
            || self.preferences_revision != prefs.revision
            || self.candidates.get(index)?.model != model
        {
            return None;
        }
        let (expected_index, reason) = self.baseline(prefs.coder.is_some())?;
        let selection_matches_policy = index == expected_index
            && self.reason == reason
            && prefs.coder.as_deref().is_none_or(|pin| pin == provider);
        let Shadow {
            status,
            recommended_index,
            scores,
            ..
        } = self.shadow;
        let n = self.candidates.len();
        let valid = match status {
            Status::Ranked => n > 1 && recommended_index.is_some_and(|i| i < n),
            _ => recommended_index.is_none(),
        };
        if !valid {
            return None;
        }
        let selected_score = match status {
            Status::Ranked | Status::ScoreOnly | Status::Overlap | Status::InsufficientHistory => {
                let mut scores = scores?;
                if scores.len() != n
                    || scores.iter().any(|s| match s.failure_probability {
                        Some(p) => s.observations < 10 || !(0.0..=1.0).contains(&p),
                        None => s.observations >= 10,
                    })
                    || matches!(status, Status::InsufficientHistory)
                        != scores.iter().any(|s| s.failure_probability.is_none())
                    || matches!(status, Status::ScoreOnly) && n != 1
                    || matches!(status, Status::Overlap) && n < 2
                {
                    return None;
                }
                Some(scores.swap_remove(index))
            }
            _ if scores.is_none() => None,
            _ => return None,
        };
        Some(ShadowCheck {
            model: MODEL,
            status,
            selected_index: index,
            expected_index,
            selection_matches_policy,
            recommended_index,
            selected_score,
        })
    }
}

pub async fn first_assignment(
    pool: &sqlx::SqlitePool,
    run_id: &str,
) -> Result<Option<ShadowCheck>, sqlx::Error> {
    let row: Option<(String, String, String, String)> = sqlx::query_as(
        "SELECT json_extract(a.detail,'$.routing'), c.preferences, c.provider, c.model
         FROM coding_sessions c JOIN rounds a ON a.run_id=c.run_id AND a.attempt=c.attempt
         WHERE c.run_id=? AND c.attempt=1 AND a.kind='coder_assignment' AND a.outcome='assigned'
           AND NOT EXISTS (SELECT 1 FROM rounds other WHERE other.run_id=a.run_id
             AND other.attempt=a.attempt AND other.kind=a.kind AND other.id<>a.id)
           AND CASE WHEN json_valid(a.detail) THEN
             json_extract(a.detail,'$.assignment_version')=1 AND json_extract(a.detail,'$.role')='implement'
             AND json_extract(a.detail,'$.session')=c.session
             AND json_extract(a.detail,'$.coder.provider')=c.provider
             AND json_extract(a.detail,'$.coder.model')=c.model
             AND json_type(a.detail,'$.routing')='object'
           ELSE 0 END"
    ).bind(run_id).fetch_optional(pool).await?;
    Ok(row.and_then(|(raw, prefs, provider, model)| {
        let routing: Routing = serde_json::from_str(&raw).ok()?;
        routing.check(serde_json::from_str(&prefs).ok()?, &provider, &model)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn coder_shadow_reconstructs_pins_and_hosted_occupancy_and_fails_closed() {
        let candidate = json!({"adapter":"paseo-buzz","model":"buzz"});
        let mut routing = json!({"version":1,"preferences_revision":1,"selected_index":0,
            "reason":"pinned","candidates":[candidate],
            "shadow":{"status":"unresolved_model","model":"first_full_failure_beta_v1"}});
        let check = |value: &serde_json::Value, pinned: bool| {
            serde_json::from_value::<Routing>(value.clone())
                .ok()?
                .check(
                    Preferences {
                        revision: 1,
                        coder: pinned.then(|| "p".to_owned()),
                    },
                    "p",
                    "buzz",
                )
        };
        assert!(check(&routing, true).unwrap().selection_matches_policy);
        routing["candidates"] = json!([
            {"adapter":"paseo-buzz","model":"buzz","busy":true},
            {"adapter":"codex","model":"m","busy":false},
            {"adapter":"paseo-buzz","model":"buzz","busy":false}
        ]);
        routing["reason"] = json!("priority");
        let mismatch = check(&routing, false).unwrap();
        assert_eq!(mismatch.expected_index, 2);
        assert!(!mismatch.selection_matches_policy);
        routing["candidates"][2]["busy"] = json!(true);
        assert!(check(&routing, false).unwrap().selection_matches_policy);
        routing["candidates"][2]["busy"] = json!(false);
        routing["selected_index"] = json!(2);
        routing["reason"] = json!("prefer_idle");
        assert!(check(&routing, false).unwrap().selection_matches_policy);
        assert!(check(&routing, true).is_none());
        routing["shadow"]["status"] = json!("unexpected private text");
        assert!(check(&routing, false).is_none());
        routing["shadow"]["status"] = json!("ranked");
        assert!(check(&routing, false).is_none());
        routing["shadow"]["status"] = json!("timeout");
        assert!(check(&routing, false).unwrap().selected_score.is_none());
        routing["selected_index"] = json!(9);
        assert!(check(&routing, false).is_none());
    }
}
