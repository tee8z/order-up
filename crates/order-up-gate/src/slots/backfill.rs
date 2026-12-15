use super::*;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backfill {
    Off,
    #[default]
    Shadow,
    Reserved,
    Timed,
}

pub(super) struct Plan {
    markers: Vec<PathBuf>,
    // None means capacity stays reserved regardless of runtime.
    pub window: Option<u64>,
}

impl Plan {
    // Called under pool.lock after checking capacity and legacy locks. A partial
    // write can only disable further bypasses, never grant an extra one.
    pub fn commit(&self) -> std::io::Result<()> {
        for marker in &self.markers {
            File::create_new(marker)?;
        }
        Ok(())
    }
}

type Ticket = Map<String, Value>;

fn reserved(older: &Ticket, active: &[Ticket], candidate: &Ticket) -> bool {
    // With at most two running jobs, enumerate every possible release order.
    fits_shared(older, std::slice::from_ref(candidate))
        && active.iter().all(|a| {
            !fits_shared(older, std::slice::from_ref(a))
                || fits_shared(older, &[a.clone(), candidate.clone()])
        })
}

fn timed_window(active: &[Ticket], candidate: &Ticket, now: f64) -> Option<u64> {
    let late = candidate.get("late_secs")?.as_u64()?;
    let mut remaining = f64::INFINITY;
    for job in active {
        let start = job.get("admitted_at")?.as_f64()?;
        if start > now {
            return None;
        }
        remaining = remaining.min(start + job.get("early_secs")?.as_u64()? as f64 - now);
    }
    // Leave a scheduling margin before the earliest expected release.
    (late > 0 && remaining >= late as f64 + 30.).then_some(remaining as u64)
}

pub(super) fn plan(
    policy: &GatePolicy,
    tickets: &[(PathBuf, Ticket)],
    request: &Path,
    active: &[Ticket],
    candidate: &Ticket,
    now: f64,
) -> Option<Plan> {
    if policy.backfill == Backfill::Off
        || active.is_empty()
        || !small_request(candidate)
        || !fits_shared(candidate, active)
        || active
            .iter()
            .any(|r| str_field(r, "lane") != Some("ordinary") || conflicts(r, candidate))
        || str_field(candidate, "class") != Some("normal")
        || policy.default_class != "normal"
    {
        return None;
    }
    let priority = policy.default_priority();
    let (_, own) = tickets.iter().find(|(p, _)| p == request)?;
    let mine = turn(Some(request), own, priority);
    let mut older: Vec<_> = tickets
        .iter()
        .filter(|(p, t)| turn(Some(p), t, priority) < mine)
        .collect();
    older.sort_by_key(|(p, t)| turn(Some(p), t, priority));
    let (_, head) = *older.first()?;
    // Never jump a runnable head, another class, or a shared lock.
    if fits_shared(head, active) || active.iter().any(|a| conflicts(head, a)) {
        return None;
    }
    let mut markers = Vec::new();
    // Two waiting jobs could start together after a release. Individual fit
    // checks cannot protect their combined reservation, so require timing.
    let mut reserve = older.len() == 1;
    for (path, ticket) in older {
        let marker = path.with_extension("passed");
        if ticket.get("priority")?.as_i64()? != priority
            || own.get("priority")?.as_i64()? != priority
            || str_field(ticket, "class") != Some("normal")
            || !matches!(str_field(ticket, "lane"), Some("ordinary" | "exclusive"))
            || conflicts(ticket, candidate)
            || marker.exists()
        {
            return None;
        }
        reserve &= reserved(ticket, active, candidate);
        markers.push(marker);
    }
    let window = if reserve {
        None
    } else {
        if policy.backfill == Backfill::Reserved {
            return None;
        }
        Some(timed_window(active, candidate, now)?)
    };
    Some(Plan { markers, window })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(order: u64, mem: u64) -> Ticket {
        json!({"class":"normal","priority":0,"order":order,"lane":"ordinary","jobs":2,"mem_gb":mem,
            "project":format!("r{order}"),"locks":[]})
        .as_object()
        .unwrap()
        .clone()
    }

    #[test]
    fn reserve_preserves_both_release_orders_and_only_passes_once() {
        let dir = tempfile::tempdir().unwrap();
        let policy = GatePolicy {
            backfill: Backfill::Reserved,
            ..GatePolicy::default_policy()
        };
        let older = job(1, 12);
        let small = job(2, 3);
        let path = dir.path().join("wait-2.json");
        let tickets = vec![
            (dir.path().join("wait-1.json"), older),
            (path.clone(), small.clone()),
        ];
        let attempt = |running: &[Ticket]| plan(&policy, &tickets, &path, running, &small, 100.);
        assert!(attempt(&[job(3, 4)]).is_none()); // head can run
        assert!(attempt(&[job(3, 10), job(4, 4)]).is_none()); // 12 + 4 + 3
        assert!(attempt(&[job(3, 16)]).is_none()); // candidate cannot fit
        let active = [job(3, 10), job(4, 3)];
        let mut pair = tickets.clone();
        pair[0].1 = job(1, 9);
        pair.push((dir.path().join("wait-0.json"), job(0, 9)));
        assert!(plan(&policy, &pair, &path, &active, &small, 100.).is_none());
        let p = attempt(&active).unwrap();
        assert!(p.window.is_none());
        p.commit().unwrap();
        assert!(attempt(&active).is_none());
        assert!(p.commit().is_err());
    }

    #[test]
    fn exclusive_waiter_requires_predictions_and_preserves_priority_and_locks() {
        let policy = GatePolicy::default_policy();
        assert_eq!(policy.backfill, Backfill::Shadow);
        let mut head = job(1, 27);
        head.insert("lane".into(), json!("exclusive"));
        let mut small = job(2, 4);
        small.insert("locks".into(), json!(["workspace"]));
        small.insert("late_secs".into(), json!(70));
        let mut active = job(3, 10);
        active.insert("admitted_at".into(), json!(50));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wait-2.json");
        let attempt = |mode, head: &Ticket, active: &Ticket, now| {
            let tickets = vec![
                (dir.path().join("wait-1.json"), head.clone()),
                (path.clone(), small.clone()),
            ];
            plan(
                &GatePolicy {
                    backfill: mode,
                    ..GatePolicy::default_policy()
                },
                &tickets,
                &path,
                std::slice::from_ref(active),
                &small,
                now,
            )
        };
        assert!(attempt(Backfill::Timed, &head, &active, 100.).is_none());
        active.insert("early_secs".into(), json!(150));
        for mode in [Backfill::Off, Backfill::Reserved] {
            assert!(attempt(mode, &head, &active, 100.).is_none());
        }
        for mode in [Backfill::Shadow, Backfill::Timed] {
            assert_eq!(
                attempt(mode, &head, &active, 100.).unwrap().window,
                Some(100)
            );
            assert!(attempt(mode, &head, &active, 101.).is_none());
        }
        for (key, v) in [
            ("priority", json!(80)),
            ("locks", json!(["workspace"])),
            ("lane", json!("background")),
            ("class", json!("release")),
        ] {
            let mut other = head.clone();
            other.insert(key.into(), v);
            assert!(attempt(Backfill::Timed, &other, &active, 100.).is_none());
        }
    }

    #[test]
    fn policy_requires_a_known_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy.toml");
        let parse = |mode: &str| {
            std::fs::write(
                &path,
                format!("backfill='{mode}'\n[classes.normal]\npriority=50\n"),
            )
            .unwrap();
            load_policy(Some(&path), true)
        };
        for (name, mode) in [
            ("off", Backfill::Off),
            ("shadow", Backfill::Shadow),
            ("reserved", Backfill::Reserved),
            ("timed", Backfill::Timed),
        ] {
            assert_eq!(parse(name).unwrap().backfill, mode);
        }
        assert!(parse("yes").is_err());
    }
}
