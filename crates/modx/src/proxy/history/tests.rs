use serde_json::{Value, json};

use super::{
    super::{ProxyKey, tests::PROXY_SECRET},
    *,
};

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
