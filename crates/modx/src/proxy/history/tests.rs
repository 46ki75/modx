use std::env;

use serde_json::{Value, json};

use super::{
    super::{ProxyKey, tests::PROXY_SECRET},
    *,
};

fn configured(entries: &[(&str, &str)]) -> Result<Option<Store>> {
    let settings = entries
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    Store::from_settings(&settings, &ClientAuth::LoopbackWithoutKey)
}

#[test]
fn sharing_requires_explicit_opt_in_and_dedicated_urls_take_precedence() -> Result<()> {
    let redis = "redis://127.0.0.1:6379";
    assert!(configured(&[(REDIS_URL, redis), (BUDGET, "10000")])?.is_none());
    assert!(configured(&[(REDIS_URL, redis), (SHARED, "false"), (URL, "")])?.is_none());
    let shared = configured(&[(REDIS_URL, redis), (SHARED, "true")])?.expect("shared");
    assert_eq!(shared.budget.expect("default cap").limit, 209_715_200);
    let dedicated =
        configured(&[(URL, redis), (REDIS_URL, "invalid"), (SHARED, "true")])?.expect("dedicated");
    assert!(dedicated.budget.is_none());
    let capped = configured(&[(URL, redis), (BUDGET, "12345")])?.expect("dedicated");
    assert_eq!(capped.budget.expect("explicit cap").limit, 12345);
    assert!(configured(&[(SHARED, "true")]).is_err());
    assert!(configured(&[(REDIS_URL, redis), (SHARED, "yes")]).is_err());
    for value in ["0", "-10", "100MB", "9007199254740992"] {
        assert!(configured(&[(URL, redis), (BUDGET, value)]).is_err());
    }
    Ok(())
}

#[test]
fn history_keys_match_existing_snapshots() -> Result<()> {
    let auth = ClientAuth::ApiKey(ProxyKey::new(Some(PROXY_SECRET.into()))?);
    let mut settings = BTreeMap::from([(URL.into(), "redis://127.0.0.1:6379".into())]);
    let digest = "78ae4e0948441156cac75e971d9ef5c32416f799e1015c714251062813eb2b70";
    for prefix in ["modx:history:v1:", "modx:history:{budget-v1}:thread:"] {
        let store = Store::from_settings(&settings, &auth)?.expect("history enabled");
        assert_eq!(store.turn(Uuid::nil()).key, format!("{prefix}{digest}"));
        settings.insert(BUDGET.into(), "10000".into());
    }
    Ok(())
}

fn shared_store(limit: u64) -> Result<Store> {
    let url = env::var("MODX_TEST_REDIS_URL")?;
    let mut store = configured(&[
        (REDIS_URL, &url),
        (SHARED, "true"),
        (BUDGET, &limit.to_string()),
    ])?
    .expect("shared history");
    // Concurrent test processes must never compete for the same budget.
    store.budget.as_mut().expect("budget").index =
        format!("modx:history:{{test-{}}}", Uuid::new_v4());
    Ok(store)
}

async fn save(store: &Store, snapshot: &str) -> String {
    let turn = store.create();
    let id = turn.id().to_owned();
    turn.commit(snapshot.to_owned()).await;
    id
}

fn charge(snapshot: &str) -> u64 {
    encode(&snapshot).expect("test snapshot").len() as u64 + ENTRY_OVERHEAD
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn concurrent_writers_share_the_budget_across_scopes() -> Result<()> {
    let limit = charge("one");
    let store = shared_store(limit)?;
    let mut peer = shared_store(limit)?;
    peer.budget.clone_from(&store.budget);
    let (first, second) = tokio::join!(save(&store, "one"), save(&peer, "two"));
    let (a, b) = tokio::join!(
        store.resume::<String>(&first),
        peer.resume::<String>(&second)
    );
    match (a, b) {
        (Ok((turn, _)), Err(Error::Missing)) | (Err(Error::Missing), Ok((turn, _))) => {
            turn.release().await;
        }
        _ => panic!("exactly one thread should fit"),
    }
    let index = &store.budget.as_ref().expect("budget").index;
    let used: u64 = query(&store.client, redis::cmd("HGET").arg(index).arg("bytes")).await?;
    assert_eq!(used, limit);
    for key in [index.clone(), format!("{index}:recent")] {
        let ttl: u64 = query(&store.client, redis::cmd("TTL").arg(key)).await?;
        assert!((3500..=TTL_SECONDS).contains(&ttl));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn expiry_reclaims_space_without_resurrecting_a_claim() -> Result<()> {
    let store = shared_store(2 * charge("one"))?;
    let first = save(&store, "one").await;
    let second = save(&store, "two").await;
    let (stale, _) = store.resume::<String>(&first).await.expect("first");
    let expired: bool = query(&store.client, redis::cmd("EXPIRE").arg(&stale.key).arg(0)).await?;
    assert!(expired);
    let third = save(&store, "tri").await;
    let rejected = stale.id().to_owned();
    stale.commit("old").await;
    assert_eq!(
        store.resume::<String>(&rejected).await.err(),
        Some(Error::Missing)
    );
    for id in [second, third] {
        let (turn, _) = store.resume::<String>(&id).await.expect("live thread");
        turn.release().await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn replacements_refresh_recency_without_double_charging() -> Result<()> {
    let store = shared_store(2 * charge("one"))?;
    let first = save(&store, "one").await;
    let second = save(&store, "two").await;
    let (next, _) = store.resume::<String>(&first).await.expect("first");
    let updated = next.id().to_owned();
    next.commit("new").await;
    let (turn, _) = store
        .resume::<String>(&second)
        .await
        .expect("second still fits");
    turn.release().await;
    let third = save(&store, "tri").await;
    assert_eq!(
        store.resume::<String>(&second).await.err(),
        Some(Error::Missing)
    );
    for (id, expected) in [(updated, "new"), (third, "tri")] {
        let (turn, value) = store.resume::<String>(&id).await.expect("recent history");
        assert_eq!(value, expected);
        turn.release().await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn growing_a_snapshot_can_displace_multiple_smaller_threads() -> Result<()> {
    let limit = 3 * charge("one");
    let store = shared_store(limit)?;
    let first = save(&store, "one").await;
    let second = save(&store, "two").await;
    let third = save(&store, "tri").await;
    let (turn, _) = store.resume::<String>(&third).await.expect("third");
    let updated = turn.id().to_owned();
    // Deterministic, incompressible hex content that needs both idle slots.
    let mut large = String::new();
    for i in 0_u8..64 {
        use std::fmt::Write;
        write!(large, "{:x}", HexDisplay(&Sha256::digest([i])))?;
    }
    assert!((2 * charge("one") + 1..=limit).contains(&charge(&large)));
    turn.commit(large.clone()).await;
    for id in [first, second] {
        assert_eq!(
            store.resume::<String>(&id).await.err(),
            Some(Error::Missing)
        );
    }
    let (turn, snapshot) = store.resume::<String>(&updated).await.expect("replacement");
    assert_eq!(snapshot, large);
    turn.release().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn eviction_skips_claims_and_cannot_target_oauth_keys() -> Result<()> {
    let store = shared_store(2 * charge("fit"))?;
    let oauth = format!("modx:oauth:session:test-{}", Uuid::new_v4());
    let _: usize = query(
        &store.client,
        redis::cmd("HSET")
            .arg(&oauth)
            .arg("refresh_token")
            .arg("synthetic"),
    )
    .await?;
    let id = save(&store, "fit").await;
    let (turn, _) = store.resume::<String>(&id).await.expect("first");
    let idle = save(&store, "old").await;
    let refused = save(&store, "requires more than the idle thread").await;
    assert_eq!(
        store.resume::<String>(&refused).await.err(),
        Some(Error::Missing)
    );
    let (still_idle, _) = store
        .resume::<String>(&idle)
        .await
        .expect("no needless eviction");
    still_idle.release().await;
    // Even a malformed index entry must not turn into an arbitrary DEL target.
    let index = &store.budget.as_ref().expect("budget").index;
    let _: usize = query(
        &store.client,
        redis::cmd("ZADD")
            .arg(format!("{index}:recent"))
            .arg(0)
            .arg(&oauth),
    )
    .await?;
    let third = save(&store, "new").await;
    assert_eq!(
        store.resume::<String>(&idle).await.err(),
        Some(Error::Missing)
    );
    assert_eq!(store.resume::<String>(&id).await.err(), Some(Error::Busy));
    let (next, _) = store.resume::<String>(&third).await.expect("new snapshot");
    next.release().await;
    turn.release().await;
    let token: String = query(
        &store.client,
        redis::cmd("HGET").arg(&oauth).arg("refresh_token"),
    )
    .await?;
    assert_eq!(token, "synthetic");
    let _: usize = query(&store.client, redis::cmd("DEL").arg(&oauth)).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn skips_caching_when_all_space_is_claimed_or_the_snapshot_is_too_large() -> Result<()> {
    let store = shared_store(charge("fit"))?;
    let id = save(&store, "fit").await;
    let (turn, _) = store.resume::<String>(&id).await.expect("first");
    let refused = save(&store, "new").await;
    assert_eq!(
        store.resume::<String>(&refused).await.err(),
        Some(Error::Missing)
    );
    assert_eq!(store.resume::<String>(&id).await.err(), Some(Error::Busy));
    turn.release().await;
    let huge = save(&store, "larger than the budget").await;
    assert_eq!(
        store.resume::<String>(&huge).await.err(),
        Some(Error::Missing)
    );
    let (next, _) = store
        .resume::<String>(&id)
        .await
        .expect("oversize did not evict");
    let too_big = next.id().to_owned();
    next.commit("larger than the budget").await;
    for expired in [id, too_big] {
        assert_eq!(
            store.resume::<String>(&expired).await.err(),
            Some(Error::Missing)
        );
    }
    Ok(())
}

#[test]
fn bounds_both_sides_of_zstd_history_storage() -> Result<()> {
    let snapshot = json!({"input":[{"role":"user", "content":"hello".repeat(2000)}]});
    let data = encode(&snapshot)?;
    assert!(data.len() < serde_json::to_vec(&snapshot)?.len());
    assert_eq!(decode::<Value>(&data)?, snapshot);
    assert!(decode::<Value>(&data[..data.len() - 1]).is_err());
    assert!(decode::<Value>(b"not a zstd frame").is_err());
    let oversized = "x".repeat(MAX_BYTES);
    assert!(encode(&oversized).is_err());
    let compressed = zstd::bulk::compress(&serde_json::to_vec(&oversized)?, 3)?;
    assert!(decode::<String>(&compressed).is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn oversized_completions_retire_the_previous_snapshot() -> Result<()> {
    let store = Store::new(
        &env::var("MODX_TEST_REDIS_URL")?,
        &ClientAuth::LoopbackWithoutKey,
    )?;
    let turn = store.create();
    let first = turn.id().to_owned();
    turn.commit(json!("first")).await;
    let (next, _) = store.resume::<Value>(&first).await.expect("first turn");
    let second = next.id().to_owned();
    next.commit("x".repeat(MAX_BYTES)).await;
    for id in [first, second] {
        assert_eq!(store.resume::<Value>(&id).await.err(), Some(Error::Missing));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn claims_are_scoped_atomic_and_expire_with_the_snapshot() -> Result<()> {
    let url = env::var("MODX_TEST_REDIS_URL")?;
    let auth = ClientAuth::ApiKey(ProxyKey::new(Some(PROXY_SECRET.into()))?);
    let store = Store::new(&url, &auth)?;
    let peer = Store::new(&url, &auth)?;
    let other = Store::new(
        &url,
        &ClientAuth::ApiKey(ProxyKey::new(Some(format!("{PROXY_SECRET}-other")))?),
    )?;
    let turn = store.create();
    let key = turn.key.clone();
    let first = turn.id().to_owned();
    let snapshot = json!({"input":["first"]});
    turn.commit(snapshot.clone()).await;
    assert_eq!(
        other.resume::<Value>(&first).await.err(),
        Some(Error::Missing)
    );
    let data: Vec<u8> = query(&store.client, redis::cmd("HGET").arg(&key).arg("data")).await?;
    assert_eq!(decode::<Value>(&data)?, snapshot);
    let _: bool = query(&store.client, redis::cmd("EXPIRE").arg(&key).arg(60)).await?;
    let (a, b) = tokio::join!(store.resume::<Value>(&first), peer.resume::<Value>(&first));
    let (claimed, value) = match (a, b) {
        (Ok(acquired), Err(Error::Busy)) | (Err(Error::Busy), Ok(acquired)) => acquired,
        _ => panic!("exactly one call should acquire the cursor"),
    };
    assert_eq!(value, snapshot);
    let stale = claimed.id().to_owned();
    claimed.release().await;
    let ttl: i64 = query(&store.client, redis::cmd("TTL").arg(&key)).await?;
    assert!((1..=60).contains(&ttl));
    let (next, _) = peer.resume::<Value>(&first).await.expect("released cursor");
    release(&store.client, &key, &stale).await;
    assert_eq!(store.resume::<Value>(&first).await.err(), Some(Error::Busy));
    let second = next.id().to_owned();
    next.commit(json!("second")).await;
    let ttl: i64 = query(&store.client, redis::cmd("TTL").arg(&key)).await?;
    assert!((3500..=3600).contains(&ttl));
    assert_eq!(
        store.resume::<Value>(&first).await.err(),
        Some(Error::Advanced)
    );
    let (next, value) = store.resume::<Value>(&second).await.expect("new cursor");
    assert_eq!(value, "second");
    let third = next.id().to_owned();
    let _: usize = query(&store.client, redis::cmd("DEL").arg(&key)).await?;
    next.commit(json!("cannot resurrect expired history")).await;
    assert_eq!(
        peer.resume::<Value>(&third).await.err(),
        Some(Error::Missing)
    );
    Ok(())
}
