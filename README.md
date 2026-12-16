# modx

## Pi Coding Agent: Anthropic Messages

With `modx serve` running, add a provider to Pi's `models.json`. Use the server
root, not a URL ending in `/v1`: Pi posts to `/v1/messages`. Set
`MODX_PROXY_TOKEN` in Pi's environment to the proxy key, not the OpenAI token.
Choose a model available to your ChatGPT account.

```json
{
  "providers": {
    "modx-anthropic": {
      "api": "anthropic-messages",
      "baseUrl": "http://127.0.0.1:8080",
      "apiKey": "$MODX_PROXY_TOKEN",
      "compat": { "forceAdaptiveThinking": true },
      "models": [
        { "id": "gpt-6.3-astra", "reasoning": true, "input": ["text", "image"] }
      ]
    }
  }
}
```

This adapter supports streaming and buffered replies, text, images, and client
function tools. `forceAdaptiveThinking` lets Pi send reasoning effort directly.
The [ChatGPT plan HTTP API](https://developers.openai.com/siwc/token-sharing-open-source/preview-limitations)
does not accept an output token limit: `max_tokens` must be positive but is not
enforced. Cache markers do not enable prompt caching.

### Optional message threads

To send only new messages from Pi after the first turn, choose one storage
option on the proxy, then restart or redeploy it. Use `rediss://` outside local
development.

- **Dedicated Redis (recommended):** Set `MODX_HISTORY_REDIS_URL` to a separate
  instance to isolate OAuth credentials. This setting takes precedence.
- **Shared Redis:** First **disable Redis eviction**. [Upstash eviction](https://upstash.com/docs/redis/features/eviction)
  can remove even non-expiring OAuth keys. Leave `MODX_HISTORY_REDIS_URL` unset
  and set `MODX_HISTORY_USE_SHARED_REDIS=true`. modx reuses `REDIS_URL`, falling
  back to `KV_URL` if needed. On Vercel, keep the Marketplace-managed credentials.

Set `"supportsMessageThreads": true` alongside `forceAdaptiveThinking` in Pi's
`compat` settings. The repository's `.pi/models.json` already does this.

With the [Message Threads beta](https://platform.claude.com/docs/en/build-with-claude/message-threads),
modx restores the full input for each OpenAI request. This reduces uploads to
modx, not the model's input token count. Each response ID can be continued
once. Keep a local transcript: Pi replays it if the history expires or is lost.
Without either storage option, Pi retries without threads. Ordinary requests
remain stateless even when storage is configured.

Redis holds the latest conversation, including system instructions, images,
tool definitions and results, and assistant replies. Snapshots are compressed
with zstd, **not encrypted by modx**. Restrict database access and check your
provider's backup policy. Keys expire one hour after the last successful turn.
Snapshots over 8 MiB before or after compression are not saved. Rotating
`MODX_PROXY_TOKEN` invalidates access to previous threads.

#### History budget

`MODX_HISTORY_MAX_BYTES` limits total history per Redis database. Set it to a
positive byte count on all instances. The default is `209715200` (200 MiB) for
shared Redis and no aggregate limit for dedicated Redis. Switching the budget
on or off starts a new cache; old snapshots expire normally.

modx counts compressed bytes plus 2 KiB per thread for estimated overhead. To
make space, it evicts idle threads in order of last successful turn, never OAuth
keys. If it cannot make room, it returns the reply without caching it. The
budget is **not a Redis memory reservation**. Leave room for other data and
monitor storage, commands, and bandwidth: exhausting shared quotas can prevent
OAuth refreshes.

## License

The modx source code is licensed under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
