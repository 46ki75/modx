//! Redis-backed claims and credential updates for one OAuth registration.

use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use redis::{AsyncConnectionConfig, Cmd, FromRedisValue};
use uuid::Uuid;

use crate::REGISTRATION_CLIENT;

const ACTIVE_CLIENT: &str = "modx:oauth:active-client";
const SEED: &str = r"
local token = redis.call('HGET', KEYS[1], 'refresh_token')
if token == '' then return 'revoked' end
if token then return 'existing' end
redis.call('HSET', KEYS[1], 'refresh_token', ARGV[1])
return 'inserted'
";

const CLAIM: &str = r"
local version = redis.call('HGET', KEYS[1], 'last_commit') or ''
if version ~= ARGV[2] then return {'changed'} end
local claim = redis.call('HGET', KEYS[1], 'claim')
if claim and claim ~= '' and claim ~= ARGV[1] then return {'busy'} end
local token = redis.call('HGET', KEYS[1], 'refresh_token')
if not token or token == '' then return {'no_token'} end
redis.call('HSET', KEYS[1], 'claim', ARGV[1])
return {'acquired', token}
";

const FINISH: &str = r"
if redis.call('HGET', KEYS[1], 'last_commit') == ARGV[1] then return 1 end
if redis.call('HGET', KEYS[1], 'claim') ~= ARGV[1] then return 0 end
if ARGV[2] == 'replace' then
    redis.call('HSET', KEYS[1], 'refresh_token', ARGV[3], 'claim', '', 'last_commit', ARGV[1])
else
    redis.call('HSET', KEYS[1], 'claim', '', 'last_commit', ARGV[1])
end
return 1
";

pub(super) struct Store {
    client: redis::Client,
    client_id: String,
    key: String,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Seed {
    Inserted,
    Existing,
    Revoked,
}

pub(super) struct Attempt {
    pub(super) owner: Uuid,
    version: String,
}

pub(super) enum Claim {
    Acquired(String),
    Busy,
    Changed,
    NoToken,
}

pub(super) enum Update {
    Keep,
    Rotate(String),
    Revoke,
}

impl Store {
    pub(super) async fn active(redis_url: &str) -> Result<Self> {
        let client = redis_client(redis_url)?;
        let id: Option<String> = query(&client, redis::cmd("GET").arg(ACTIVE_CLIENT)).await?;
        let id = id.context("No active Redis OAuth session; run modx login | modx redis first")?;
        let store = Self::for_client(client, &id)?;
        let exists: bool = store
            .query(redis::cmd("HEXISTS").arg(&store.key).arg("refresh_token"))
            .await?;
        ensure!(
            exists,
            "The active Redis OAuth session is missing; run modx login | modx redis again"
        );
        Ok(store)
    }

    pub(super) async fn activate(
        redis_url: &str,
        client_id: &str,
        refresh_token: &str,
    ) -> Result<Seed> {
        let store = Self::for_client(redis_client(redis_url)?, client_id)?;
        let status = store.seed(refresh_token).await?;
        ensure!(
            status != Seed::Revoked,
            "This Redis session is revoked; sign in again to register a new client"
        );
        // Publish the selection only after its session exists. The two keys can
        // live in different Redis hash slots, so this is not a multi-key script.
        let _: () = store
            .query(redis::cmd("SET").arg(ACTIVE_CLIENT).arg(client_id))
            .await?;
        Ok(status)
    }

    fn for_client(client: redis::Client, client_id: &str) -> Result<Self> {
        ensure!(
            !client_id.is_empty()
                && client_id.len() <= 200
                && client_id != REGISTRATION_CLIENT
                && client_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)),
            "Expected the issued OAuth client ID"
        );
        Ok(Self {
            client,
            client_id: client_id.to_owned(),
            key: format!("modx:oauth:session:{client_id}"),
        })
    }

    pub(super) fn client_id(&self) -> &str {
        &self.client_id
    }

    async fn seed(&self, refresh_token: &str) -> Result<Seed> {
        ensure!(
            !refresh_token.trim().is_empty(),
            "Expected a nonempty refresh token"
        );
        let status: String = self
            .query(
                redis::cmd("EVAL")
                    .arg(SEED)
                    .arg(1)
                    .arg(&self.key)
                    .arg(refresh_token),
            )
            .await?;
        match status.as_str() {
            "inserted" => Ok(Seed::Inserted),
            "existing" => Ok(Seed::Existing),
            "revoked" => Ok(Seed::Revoked),
            _ => bail!("Unexpected Redis session import response"),
        }
    }

    #[cfg(test)]
    pub(super) async fn open_for_test(
        redis_url: &str,
        client_id: &str,
        initial: Option<&str>,
    ) -> Result<Self> {
        let store = Self::for_client(redis_client(redis_url)?, client_id)?;
        if let Some(initial) = initial {
            store.seed(initial).await?;
        }
        Ok(store)
    }

    pub(super) async fn prepare_claim(&self) -> Result<Attempt> {
        // A delayed claim retry must not reacquire a session that has already advanced.
        let version: Option<String> = self
            .query(redis::cmd("HGET").arg(&self.key).arg("last_commit"))
            .await?;
        Ok(Attempt {
            owner: Uuid::new_v4(),
            version: version.unwrap_or_default(),
        })
    }

    pub(super) async fn claim(&self, attempt: &Attempt) -> Result<Claim> {
        // Never expire this marker automatically. If a process disappears after
        // OpenAI rotates the token, releasing the claim could replay that token.
        let result: Vec<String> = self
            .query(
                redis::cmd("EVAL")
                    .arg(CLAIM)
                    .arg(1)
                    .arg(&self.key)
                    .arg(attempt.owner.to_string())
                    .arg(&attempt.version),
            )
            .await?;
        let mut result = result.into_iter();
        match result.next().as_deref() {
            Some("acquired") => Ok(Claim::Acquired(
                result
                    .next()
                    .context("Redis claim did not return a refresh token")?,
            )),
            Some("busy") => Ok(Claim::Busy),
            Some("changed") => Ok(Claim::Changed),
            Some("no_token") => Ok(Claim::NoToken),
            _ => bail!("Unexpected Redis refresh claim response"),
        }
    }

    pub(super) async fn finish(&self, owner: Uuid, update: &Update) -> Result<bool> {
        let (operation, token) = match update {
            Update::Keep => ("keep", ""),
            Update::Rotate(token) => ("replace", token.as_str()),
            // Leave a tombstone so an old bootstrap value cannot recreate the grant.
            Update::Revoke => ("replace", ""),
        };
        self.query(
            redis::cmd("EVAL")
                .arg(FINISH)
                .arg(1)
                .arg(&self.key)
                .arg(owner.to_string())
                .arg(operation)
                .arg(token),
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn fields(&self) -> Result<std::collections::BTreeMap<String, String>> {
        self.query(redis::cmd("HGETALL").arg(&self.key)).await
    }

    #[cfg(test)]
    pub(super) async fn delete(&self) -> Result<()> {
        let _: usize = self.query(redis::cmd("DEL").arg(&self.key)).await?;
        Ok(())
    }

    async fn query<T: FromRedisValue>(&self, cmd: &Cmd) -> Result<T> {
        query(&self.client, cmd).await
    }
}

fn redis_client(redis_url: &str) -> Result<redis::Client> {
    ensure!(
        redis_url.starts_with("redis://") || redis_url.starts_with("rediss://"),
        "REDIS_URL must be a redis:// or rediss:// URL"
    );
    redis::Client::open(redis_url).context("Invalid REDIS_URL")
}

async fn query<T: FromRedisValue>(client: &redis::Client, cmd: &Cmd) -> Result<T> {
    let config = AsyncConnectionConfig::new()
        .set_connection_timeout(Some(Duration::from_secs(3)))
        .set_response_timeout(Some(Duration::from_secs(3)));
    let mut connection = client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .context("Cannot connect to Redis for OAuth session storage")?;
    cmd.query_async(&mut connection)
        .await
        .context("Redis OAuth session operation failed")
}
