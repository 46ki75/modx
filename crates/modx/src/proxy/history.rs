//! Single-use cursors over short-lived, compressed conversation snapshots.

use std::env;

use anyhow::{Context, Result, ensure};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ClientAuth,
    redis_store::{self, query},
};

#[cfg(test)]
mod tests;

const URL: &str = "MODX_HISTORY_REDIS_URL";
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

const COMMIT: &str = r"
if ARGV[1] == 'create' then
    if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
elseif redis.call('HGET', KEYS[1], 'owner') ~= ARGV[2] then
    return 0
end
if ARGV[3] == '' then return redis.call('DEL', KEYS[1]) end
local parent = redis.call('HGET', KEYS[1], 'head') or ''
redis.call('HSET', KEYS[1], 'parent', parent, 'head', ARGV[2], 'data', ARGV[3])
redis.call('HDEL', KEYS[1], 'owner')
return redis.call('EXPIRE', KEYS[1], ARGV[4])
";

const RELEASE: &str = r"
if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
    redis.call('HDEL', KEYS[1], 'owner')
end
return 1
";

pub(super) struct Store {
    client: redis::Client,
    scope: Sha256,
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
}

impl Store {
    pub fn from_env(auth: &ClientAuth) -> Result<Option<Self>> {
        match env::var(URL) {
            Ok(url) if !url.is_empty() => Self::new(&url, auth).map(Some),
            Ok(_) | Err(env::VarError::NotPresent) => Ok(None),
            Err(error) => Err(error).with_context(|| format!("Cannot read {URL}")),
        }
    }

    pub fn new(url: &str, auth: &ClientAuth) -> Result<Self> {
        let mut scope = Sha256::new();
        match auth {
            ClientAuth::ApiKey(key) => scope.update(key.0.as_bytes()),
            ClientAuth::LoopbackWithoutKey => scope.update(Uuid::new_v4().as_bytes()),
        }
        Ok(Self {
            client: redis_store::client(url, URL)?,
            scope,
        })
    }

    fn turn(&self, thread: Uuid) -> Turn {
        let digest = self
            .scope
            .clone()
            .chain_update(thread.as_bytes())
            .finalize();
        Turn {
            client: self.client.clone(),
            key: format!("modx:history:v1:{digest:x}"),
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
        let data = match tokio::task::spawn_blocking(move || encode(&history)).await {
            Ok(Ok(data)) => data,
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
        let stored: Result<bool> = query(
            &self.client,
            redis::cmd("EVAL")
                .arg(COMMIT)
                .arg(1)
                .arg(&self.key)
                .arg(operation)
                .arg(&self.id)
                .arg(data)
                .arg(TTL_SECONDS),
        )
        .await;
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
