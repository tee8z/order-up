use super::*;
use crate::fleet_learning::tests::{snapshot, NOW};
use serde_json::json;
use std::os::unix::fs::PermissionsExt;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const REPO: &str = "org/project";

fn subscription(s: &Snapshot) -> Subscription {
    Subscription {
        repository: REPO.into(),
        channel: s.channel,
        token: "fixture-credential".into(),
        cohorts: s.estimates.iter().map(|e| e.cohort.clone()).collect(),
    }
}

#[test]
fn config_requires_a_private_file_matching_identity_and_trusted_origin() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("private");
    let kitchen = Uuid::new_v4().to_string();
    let s = snapshot(1);
    let sub = json!({"repository": REPO, "channel":s.channel, "token":"sample",
                     "cohorts":[s.estimates[0].cohort]});
    let mut config = json!({"origin":"https://fleet.example", "kitchen_id":kitchen,
                            "subscriptions":[sub]});
    std::fs::write(&path, config.to_string()).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Config::read(&path, &kitchen).is_err());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(Config::read(&path, &Uuid::new_v4().to_string()).is_err());
    let mut cfg = Config::read(&path, &kitchen).unwrap();
    assert_eq!(cfg.endpoint().unwrap().path(), "/api/v1/fleet/learning");
    for origin in [
        "http://fleet.example",
        "https://a@fleet.example",
        "https://fleet.example/path",
        "https://fleet.example/?key=secret",
        "file:///",
    ] {
        cfg.origin = origin.into();
        assert!(cfg.endpoint().is_err());
    }
    cfg.origin = "http://127.0.0.1:8742".into();
    assert!(cfg.endpoint().is_ok());
    config["subscriptions"] = json!([sub, sub]);
    std::fs::write(&path, config.to_string()).unwrap();
    assert!(Config::read(&path, &kitchen).is_err());
}

#[tokio::test]
async fn durable_floor_survives_revocation_restart_and_missed_versions() {
    let dir = tempdir().unwrap();
    let id = Uuid::new_v4();
    let cache = Cache::default();
    let mut s = snapshot(5);
    let open = || Feed::open(cache.clone(), dir.path().to_owned(), id, subscription(&s));
    let mut feed = open().await.unwrap();
    assert!(
        Store::try_open(feed.store.path.clone(), id, s.channel, REPO.to_owned())
            .unwrap()
            .is_none()
    );
    assert!(feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
    let path = feed.store.path.clone();
    let data = std::fs::read_to_string(&path).unwrap();
    assert!(!data.contains("fixture-credential") && !data.contains("estimates"));
    assert!(cache.current(REPO, NOW).is_some());
    assert!(!feed.apply(Update::Offline, NOW + 1).await.unwrap());
    assert!(cache.current(REPO, NOW + 1).is_some());
    assert!(cache.current(REPO, s.expires).is_none());
    assert!(!feed.apply(Update::Invalidate, NOW + 2).await.unwrap());
    assert!(cache.current(REPO, NOW + 2).is_none());
    drop(feed);
    let mut resumed = open().await.unwrap();
    assert_eq!(resumed.floor.version, 5);
    assert!(!resumed
        .apply(Update::Replace(s.clone()), NOW + 3)
        .await
        .unwrap());
    assert!(cache.current(REPO, NOW + 3).is_none());
    s.version = 9;
    assert!(resumed
        .apply(Update::Replace(s.clone()), NOW + 4)
        .await
        .unwrap());
    assert_eq!(cache.current(REPO, NOW + 4).unwrap().snapshot.version, 9);
    s.version = 10;
    s.estimates.clear();
    assert!(!resumed
        .apply(Update::Replace(s.clone()), NOW + 5)
        .await
        .unwrap());
    assert!(cache.current(REPO, NOW + 5).is_none());
    assert_eq!(resumed.floor.version, 9);
    drop(resumed);
    std::fs::write(&path, b"damaged").unwrap();
    assert!(
        Feed::open(cache.clone(), dir.path().to_owned(), id, subscription(&s))
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn expiry_poll_survives_map_contention_and_clock_rollback() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let dir = tempdir().unwrap();
    let cache = Cache::default();
    let mut s = snapshot(1);
    let mut feed = Feed::open(
        cache.clone(),
        dir.path().to_owned(),
        Uuid::new_v4(),
        subscription(&s),
    )
    .await
    .unwrap();
    for (update, expected) in [(Update::Offline, false), (Update::Unchanged, true)] {
        assert!(feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
        assert!(cache.current(REPO, NOW).is_some());
        {
            let _writer = cache.0.write().unwrap();
            // Neither response needs I/O. It must record expiry in this poll.
            let mut poll = std::pin::pin!(feed.apply(update, s.expires));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(poll.as_mut().poll(&mut cx), Poll::Ready(Ok(v)) if v == expected));
        }
        // The map is readable again and the monotonic deadline is still ahead.
        assert!(cache.current(REPO, NOW).is_none());
        assert_eq!(feed.floor.version, s.version);
        s.version += 1;
    }
}

#[tokio::test(start_paused = true)]
async fn observed_expiry_survives_clock_rollback_and_requires_a_new_version() {
    let dir = tempdir().unwrap();
    let cache = Cache::default();
    let mut s = snapshot(1);
    let mut feed = Feed::open(
        cache.clone(),
        dir.path().to_owned(),
        Uuid::new_v4(),
        subscription(&s),
    )
    .await
    .unwrap();
    for observation in [None, Some(Update::Unchanged), Some(Update::Offline)] {
        assert!(feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
        assert!(cache.current(REPO, NOW).is_some());
        if let Some(update) = observation {
            feed.apply(update, s.expires).await.unwrap();
        } else {
            assert!(cache.current(REPO, s.expires).is_none());
        }
        // No monotonic time needs to pass for a wall-clock expiry to stick.
        assert!(cache.current(REPO, NOW).is_none());
        assert!(!feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
        assert_eq!(feed.floor.version, s.version);
        s.version += 1;
    }
    assert!(feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
    assert_eq!(
        cache.current(REPO, NOW).unwrap().snapshot.version,
        s.version
    );
}

#[tokio::test]
async fn immediate_restart_retries_until_cancelled_save_releases_the_channel() {
    let dir = tempdir().unwrap();
    let cache = Cache::default();
    let id = Uuid::new_v4();
    let mut s = snapshot(7);
    let mut feed = Feed::open(cache.clone(), dir.path().to_owned(), id, subscription(&s))
        .await
        .unwrap();
    let (entered, paused) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let barrier = std::sync::Mutex::new(Some((entered, resume)));
    Arc::get_mut(&mut feed.store).unwrap().before_rename = Some(Box::new(move || {
        let (entered, resume) = barrier.lock().unwrap().take().unwrap();
        entered.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    }));

    let mut channels = JoinSet::new();
    let pending = s.clone();
    channels.spawn(async move { feed.apply(Update::Replace(pending), NOW).await });
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    channels.shutdown().await;
    assert!(cache.current(REPO, NOW).is_none());

    // Only release the blocked rename once the replacement has attempted
    // to acquire the very same channel and encountered real contention.
    let mut release = Some(release);
    let restart = Feed::open_with_retry(
        cache.clone(),
        dir.path().to_owned(),
        id,
        subscription(&s),
        |delay| {
            if let Some(release) = release.take() {
                release.send(()).unwrap();
            }
            tokio::time::sleep(delay)
        },
    );
    let mut resumed = tokio::time::timeout(Duration::from_secs(5), restart)
        .await
        .unwrap()
        .unwrap();
    assert!(release.is_none());
    assert_eq!(resumed.floor.version, 7);
    assert!(!resumed
        .apply(Update::Replace(s.clone()), NOW)
        .await
        .unwrap());
    assert!(cache.current(REPO, NOW).is_none());
    s.version = 8;
    assert!(resumed.apply(Update::Replace(s), NOW).await.unwrap());
    assert_eq!(cache.current(REPO, NOW).unwrap().snapshot.version, 8);
}

#[tokio::test]
async fn restart_rejects_a_newer_version_with_an_older_issue_time() {
    let dir = tempdir().unwrap();
    let id = Uuid::new_v4();
    let cache = Cache::default();
    let mut old = snapshot(8);
    let mut current = old.clone();
    current.version = 7;
    current.valid_from += order_up_core::fleet_learning::PERIOD;
    let now = current.valid_from;
    let open = || {
        Feed::open(
            cache.clone(),
            dir.path().to_owned(),
            id,
            subscription(&current),
        )
    };
    let mut feed = open().await.unwrap();
    assert!(feed
        .apply(Update::Replace(current.clone()), now)
        .await
        .unwrap());
    drop(feed);
    let mut resumed = open().await.unwrap();
    assert!(!resumed
        .apply(Update::Replace(old.clone()), now)
        .await
        .unwrap());
    assert_eq!(resumed.floor.version, 7);
    assert!(cache.current(REPO, now).is_none());
    old.valid_from = now;
    assert!(resumed.apply(Update::Replace(old), now).await.unwrap());
    assert_eq!(cache.current(REPO, now).unwrap().snapshot.version, 8);
}

#[tokio::test]
async fn failed_durable_replacement_cannot_supply_a_score() {
    let dir = tempdir().unwrap();
    let cache = Cache::default();
    let mut s = snapshot(1);
    let mut feed = Feed::open(
        cache.clone(),
        dir.path().to_owned(),
        Uuid::new_v4(),
        subscription(&s),
    )
    .await
    .unwrap();
    assert!(feed.apply(Update::Replace(s.clone()), NOW).await.unwrap());
    assert!(cache.current(REPO, NOW).is_some());
    // Preserve the prior state file and block the next atomic rename.
    std::fs::rename(&feed.store.path, dir.path().join("saved")).unwrap();
    std::fs::create_dir(&feed.store.path).unwrap();
    s.version += 1;
    assert!(feed.apply(Update::Replace(s), NOW).await.is_err());
    assert!(cache.current(REPO, NOW).is_none());
}

// A private loopback fixture uses the production request and response parser.
// Never contact a live Fleet service or disclose anything beyond the credential
// and the opaque version floor.
async fn exchange(feed: &mut Feed, status: u16, body: &str) -> bool {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Url::parse(&format!(
        "http://{}/api/v1/fleet/learning",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let expected = feed.floor.version;
    let server = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = vec![0; 4096];
        let mut len = 0;
        while !bytes[..len].ends_with(b"\r\n\r\n") {
            let n = stream.read(&mut bytes[len..]).await.unwrap();
            assert!(n > 0);
            len += n;
        }
        let request = std::str::from_utf8(&bytes[..len])
            .unwrap()
            .to_ascii_lowercase();
        assert!(request.starts_with("get /api/v1/fleet/learning http/1.1"));
        assert!(request.contains("authorization: bearer fixture-credential\r\n"));
        assert!(!request.contains(REPO));
        if expected > 0 {
            assert!(request.contains(&format!("x-fleet-after: {expected}\r\n")));
        } else {
            assert!(!request.contains("x-fleet-after:"));
        }
        let response = format!(
            "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    };
    let ((), update) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(server, feed.request(&client, &endpoint))
    })
    .await
    .unwrap();
    feed.apply(update.unwrap(), NOW).await.unwrap()
}

#[tokio::test]
async fn private_poll_invalidates_without_reusing_a_revoked_or_incompatible_estimate() {
    let dir = tempdir().unwrap();
    let cache = Cache::default();
    let mut s = snapshot(1);
    let mut feed = Feed::open(
        cache.clone(),
        dir.path().to_owned(),
        Uuid::new_v4(),
        subscription(&s),
    )
    .await
    .unwrap();
    for (code, body) in [(401, ""), (403, ""), (409, ""), (200, "{"), (200, "{}")] {
        assert!(exchange(&mut feed, 200, &serde_json::to_string(&s).unwrap()).await);
        assert!(exchange(&mut feed, 204, "").await);
        assert!(cache.current(REPO, NOW).is_some());
        assert!(!exchange(&mut feed, code, body).await);
        assert!(cache.current(REPO, NOW).is_none());
        assert_eq!(feed.floor.version, s.version);
        s.version += 1;
    }
    assert!(exchange(&mut feed, 200, &serde_json::to_string(&s).unwrap()).await);
    drop(feed);
    assert!(cache.current(REPO, NOW).is_none());
}
