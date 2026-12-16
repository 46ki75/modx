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

To send only new messages from Pi after the first turn:

1. Set `MODX_HISTORY_REDIS_URL` on the proxy and restart or redeploy it. Use
   `rediss://` outside local development. Use a separate Redis instance from
   OAuth storage: eviction on a shared instance could remove refresh tokens.
2. Set `"supportsMessageThreads": true` alongside `forceAdaptiveThinking` in
   Pi's `compat` settings. The repository's `.pi/models.json` already does this.

With the [Message Threads beta](https://platform.claude.com/docs/en/build-with-claude/message-threads),
modx restores the full input for each OpenAI request. This reduces uploads to
modx, not the model's input token count. Each response ID can be continued
once. Keep a local transcript: Pi replays it if the history expires or is lost.
Without `MODX_HISTORY_REDIS_URL`, Pi retries without threads. Ordinary requests
remain stateless even when storage is configured.

Redis holds the latest conversation, including system instructions, images,
tool definitions and results, and assistant replies. Snapshots are compressed
with zstd, **not encrypted by modx**. Restrict database access and check your
provider's backup policy. Keys expire one hour after the last successful turn.
Snapshots over 8 MiB before or after compression are not saved. Rotating
`MODX_PROXY_TOKEN` invalidates access to previous threads.

## License

The modx source code is licensed under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
