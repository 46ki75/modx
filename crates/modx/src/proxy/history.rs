//! Single-use cursors over short-lived, compressed conversation snapshots.

use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use base16ct::HexDisplay;
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ClientAuth,
    auth::REDIS_URL,
    redis_store::{self, query},
};

#[cfg(test)]
mod tests;

const URL: &str = "MODX_HISTORY_REDIS_URL";
const SHARED: &str = "MODX_HISTORY_USE_SHARED_REDIS";
const BUDGET: &str = "MODX_HISTORY_MAX_BYTES";
pub(super) const SETTINGS: [&str; 3] = [URL, SHARED, BUDGET];
const DEFAULT_BUDGET: u64 = 200 * 1024 * 1024;
// Account for the hash, cursor, claim and index even for tiny snapshots.
const ENTRY_OVERHEAD: u64 = 2048;
const TTL_SECONDS: u64 = 3600;
const MAX_BYTES: usize = 8 * 1024 * 1024;

// Keep just the latest snapshot. A claim neither consumes the cursor nor extends
// retention. Its owner is the random ID of the prospective next turn.
const CLAIM: &str = r"
local head = redis.call('HGET', KEYS[1], 'head')
if not head then return {'missing', ''} end
if head ~= ARGV[1] then
    if redis.call('HGET', KEYS[1], 'parent') == ARGV[1] then return {'advanced', ''} end
    return {'missing', ''}
end
if redis.call('HEXISTS', KEYS[1], 'owner') == 1 then return {'busy', ''} end
if redis.call('HSTRLEN', KEYS[1], 'data') > tonumber(ARGV[3]) then return {'missing', ''} end
local data = redis.call('HGET', KEYS[1], 'data')
if not data then return {'missing', ''} end
redis.call('HSET', KEYS[1], 'owner', ARGV[2])
return {'ok', data}
";

const COMMIT: &str = include_str!("history/commit.lua");

const RELEASE: &str = r"
if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
    redis.call('HDEL', KEYS[1], 'owner')
end
return 1
";

#[derive(Clone)]
struct Budget {
    limit: u64,
    index: String,
}

pub(super) struct Store {
    client: redis::Client,
    scope: Sha256,
    budget: Option<Budget>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    Missing,
    Advanced,
    Busy,
}

pub(super) struct Turn {
    client: redis::Client,
    key: String,
    id: String,
    claimed: bool,
    budget: Option<Budget>,
}

impl Store {
    pub fn from_settings(
        settings: &BTreeMap<String, String>,
        auth: &ClientAuth,
    ) -> Result<Option<Self>> {
        let setting = |key: &str| {
            settings
                .get(key)
                .map(String::as_str)
                .filter(|v| !v.is_empty())
        };
        let shared = setting(SHARED)
            .unwrap_or("false")
            .parse::<bool>()
            .with_context(|| format!("{SHARED} must be true or false"))?;
        let (name, url, default_budget) = if let Some(url) = setting(URL) {
            (URL, url, None)
        } else if shared {
            // load_process_settings already resolved REDIS_URL and its KV_URL fallback.
            let url = setting(REDIS_URL).context("Shared history requires REDIS_URL or KV_URL")?;
            (REDIS_URL, url, Some(DEFAULT_BUDGET))
        } else {
            return Ok(None);
        };
        let limit = if let Some(value) = setting(BUDGET) {
            let bytes = value
                .parse::<u64>()
                .with_context(|| format!("Invalid {BUDGET}"))?;
            // Redis Lua uses doubles for integer arithmetic.
            ensure!(
                bytes > 0 && bytes < (1 << 53),
                "{BUDGET} must be a positive byte count below 2^53"
            );
            Some(bytes)
        } else {
            default_budget
        };
        let mut scope = Sha256::new();
        match auth {
            ClientAuth::ApiKey(key) => scope.update(key.0.as_bytes()),
            ClientAuth::LoopbackWithoutKey => scope.update(Uuid::new_v4().as_bytes()),
        }
        Ok(Some(Self {
            client: redis_store::client(url, name)?,
            scope,
            budget: limit.map(|limit| Budget {
                limit,
                index: "modx:history:{budget-v1}".into(),
            }),
        }))
    }

    #[cfg(test)]
    pub fn new(url: &str, auth: &ClientAuth) -> Result<Self> {
        Self::from_settings(&BTreeMap::from([(URL.into(), url.into())]), auth)?
            .context("Missing test history URL")
    }

    fn turn(&self, thread: Uuid) -> Turn {
        let digest = self
            .scope
            .clone()
            .chain_update(thread.as_bytes())
            .finalize();
        let digest = HexDisplay(&digest);
        Turn {
            client: self.client.clone(),
            key: match &self.budget {
                Some(budget) => format!("{}:thread:{digest:x}", budget.index),
                None => format!("modx:history:v1:{digest:x}"),
            },
            budget: self.budget.clone(),
            id: format!("{}_{}", thread.simple(), Uuid::new_v4().simple()),
            claimed: false,
        }
    }

    pub fn create(&self) -> Turn {
        self.turn(Uuid::new_v4())
    }

    pub async fn resume<T: DeserializeOwned + Send + 'static>(
        &self,
        previous: &str,
    ) -> Result<(Turn, T), Error> {
        let (thread, step) = previous.split_once('_').ok_or(Error::Missing)?;
        let thread = Uuid::parse_str(thread).map_err(|_| Error::Missing)?;
        Uuid::parse_str(step).map_err(|_| Error::Missing)?;
        let mut turn = self.turn(thread);
        let (status, data): (String, Vec<u8>) = query(
            &self.client,
            redis::cmd("EVAL")
                .arg(CLAIM)
                .arg(1)
                .arg(&turn.key)
                .arg(previous)
                .arg(&turn.id)
                .arg(MAX_BYTES),
        )
        .await
        .map_err(|_| {
            tracing::warn!("History read failed; requesting full replay");
            Error::Missing
        })?;
        match status.as_str() {
            "advanced" => return Err(Error::Advanced),
            "busy" => return Err(Error::Busy),
            "ok" => turn.claimed = true,
            _ => return Err(Error::Missing),
        }
        match tokio::task::spawn_blocking(move || decode(&data)).await {
            Ok(Ok(history)) => Ok((turn, history)),
            _ => {
                turn.release().await;
                Err(Error::Missing)
            }
        }
    }
}

impl Turn {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub async fn commit<T: Serialize + Send + 'static>(mut self, history: T) {
        // A successful inference must not be retried just because caching failed.
        // A missing next cursor will make the client replay its own transcript.
        // Don't upload a snapshot that cannot fit even in an empty cache.
        let fits = |bytes: usize| {
            self.budget
                .as_ref()
                .is_none_or(|budget| bytes as u64 + ENTRY_OVERHEAD <= budget.limit)
        };
        let data = match tokio::task::spawn_blocking(move || encode(&history)).await {
            Ok(Ok(data)) if fits(data.len()) => data,
            _ => {
                tracing::warn!("History snapshot too large or could not be encoded");
                if !self.claimed {
                    return;
                }
                // Retire the old cursor without storing a partial successor.
                Vec::new()
            }
        };
        let operation = if self.claimed { "continue" } else { "create" };
        self.claimed = false;
        let mut commit = redis::cmd("EVAL");
        commit.arg(COMMIT);
        if let Some(budget) = &self.budget {
            commit
                .arg(3)
                .arg(&self.key)
                .arg(&budget.index)
                .arg(format!("{}:recent", budget.index));
        } else {
            commit.arg(1).arg(&self.key);
        }
        commit
            .arg(operation)
            .arg(&self.id)
            .arg(data)
            .arg(TTL_SECONDS);
        if let Some(budget) = &self.budget {
            commit.arg(budget.limit).arg(ENTRY_OVERHEAD);
        }
        let stored: Result<bool> = query(&self.client, &commit).await;
        if !matches!(stored, Ok(true)) {
            tracing::warn!("History snapshot not saved; next turn will require full replay");
        }
    }

    pub async fn release(mut self) {
        if self.claimed {
            release(&self.client, &self.key, &self.id).await;
            self.claimed = false;
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        // A client can disconnect at any await or SSE yield. If the host stops
        // before cleanup, the remaining claim still expires with the snapshot.
        if self.claimed
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (client, key, id) = (self.client.clone(), self.key.clone(), self.id.clone());
            runtime.spawn(async move { release(&client, &key, &id).await });
        }
    }
}

async fn release(client: &redis::Client, key: &str, id: &str) {
    let _: Result<bool> = query(
        client,
        redis::cmd("EVAL").arg(RELEASE).arg(1).arg(key).arg(id),
    )
    .await;
}

fn encode(history: &impl Serialize) -> Result<Vec<u8>> {
    let json = serde_json::to_vec(history)?;
    ensure!(json.len() <= MAX_BYTES, "History exceeds the size limit");
    let data = zstd::bulk::compress(&json, 3)?;
    ensure!(
        data.len() <= MAX_BYTES,
        "Compressed history exceeds the size limit"
    );
    Ok(data)
}

fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    let size = zstd::zstd_safe::get_frame_content_size(data)
        .ok()
        .flatten()
        .context("Missing history frame size")?;
    ensure!(size <= MAX_BYTES as u64, "History exceeds the size limit");
    let json = zstd::bulk::decompress(data, size as usize)?;
    Ok(serde_json::from_slice(&json)?)
}
