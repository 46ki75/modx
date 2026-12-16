//! Shared TCP/TLS connection policy for independent Redis stores.

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use redis::{AsyncConnectionConfig, Cmd, FromRedisValue};

pub(super) fn client(url: &str, setting: &str) -> Result<redis::Client> {
    ensure!(
        url.starts_with("redis://") || url.starts_with("rediss://"),
        "{setting} must be a redis:// or rediss:// URL"
    );
    redis::Client::open(url).with_context(|| format!("Invalid {setting}"))
}

pub(super) async fn query<T: FromRedisValue>(client: &redis::Client, cmd: &Cmd) -> Result<T> {
    let config = AsyncConnectionConfig::new()
        .set_connection_timeout(Some(Duration::from_secs(3)))
        .set_response_timeout(Some(Duration::from_secs(3)));
    let mut connection = client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .context("Cannot connect to Redis")?;
    cmd.query_async(&mut connection)
        .await
        .context("Redis operation failed")
}
