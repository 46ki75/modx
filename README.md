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
enforced. Requests are stateless. Cache markers are ignored; leave
`supportsMessageThreads` off and send the full history on each turn.

## License

The modx source code is licensed under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
