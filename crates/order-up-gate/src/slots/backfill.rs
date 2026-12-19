/// Legacy `backfill` policy key.
///
/// Live host-memory admission already lets a younger gate pass an older one
/// only while the ledger keeps the older request's budget, so this setting no
/// longer changes admission. It still parses so existing policy files stay valid.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backfill {
    Off,
    #[default]
    Shadow,
    Reserved,
    Timed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slots::load_policy;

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
