# API Endpoints

| Endpoint             | Method | Description                                                           |
| -------------------- | ------ | --------------------------------------------------------------------- |
| `/health`            | GET    | Health check                                                          |
| `/account-limits`    | GET    | Account status and quota limits (add `?format=table` for ASCII table) |
| `/v1/messages`       | POST   | Anthropic Messages API (supports optional `X-Antigravity-Account` header; see below) |
| `/v1/models`         | GET    | List available models                                                 |
| `/v1/account-quotas` | GET    | Each account's 5-hour and weekly quota per model group (see below)    |
| `/refresh-token`     | POST   | Force token refresh                                                   |

## `GET /v1/account-quotas`

Reports each account's quota pools: the 5-hour and the weekly window of each model group, as Google's `retrieveUserQuotaSummary` gives them. Unlike `/account-limits`, it is under `/v1`, so the API key (`Authorization: Bearer <key>` or `x-api-key`) protects it, and it does not need the web UI password.

It lists account emails, so when no API key is set it is not left open like the rest of `/v1`: it then gets the same protection as `/account-limits`: no cross-origin browser requests, and requests from this machine only unless a WebUI password is set, in which case the password must be sent (`x-webui-password` header). Set an API key to read it from another machine with the key instead.

```bash
curl -H "x-api-key: $API_KEY" http://localhost:8080/v1/account-quotas
```

```json
{
  "fetchedAt": "2026-11-21T12:00:00.000Z",
  "accounts": [
    {
      "email": "a@gmail.com",
      "enabled": true,
      "status": "ok",
      "tier": "ultra",
      "groups": [
        {
          "id": "gemini",
          "name": "Gemini Models",
          "windows": {
            "fiveHour": {
              "remainingFraction": 0.84,
              "resetTime": "2026-11-21T14:22:04Z"
            },
            "weekly": {
              "remainingFraction": 0.96,
              "resetTime": "2026-11-28T09:22:04Z"
            }
          }
        },
        {
          "id": "3p",
          "name": "Claude and GPT models",
          "windows": { "...": "..." }
        }
      ]
    },
    {
      "email": "b@gmail.com",
      "enabled": false,
      "status": "disabled",
      "tier": null,
      "groups": []
    },
    {
      "email": "c@gmail.com",
      "enabled": true,
      "status": "error",
      "tier": "ultra",
      "error": "HTTP 503",
      "groups": []
    }
  ]
}
```

- `status`: `ok`; `disabled` (account turned off, not fetched); `invalid` (the proxy marked the account invalid, not fetched; `error` gives the reason); `error` (the fetch failed; `error` is a short message).
- `tier`: the subscription tier the proxy knows for the account, or `null`.
- `remainingFraction` is 0-1. `resetTime` is an ISO time or `null`. A window that Google does not report is left out.
- Each account's result (also a failed one) is cached for 60 seconds, so frequent polls cost one Google call per account per minute. Accounts are fetched in parallel, and one account's failure does not fail the reply.

## Pinning a request to one account (`X-Antigravity-Account`)

An external router that picks accounts itself (for example after reading `GET /v1/account-quotas`) can send `X-Antigravity-Account: <email>` on `POST /v1/messages` (streaming and non-streaming). Email matching is case-insensitive and trimmed. Without this header, the proxy's normal selection strategy runs unchanged.

- **API key required:** the header is honoured only when `API_KEY` (or `apiKey` in config) is set. If no API key is configured, the header is ignored (logged once at warn) so unauthenticated callers cannot steer account selection.
- **No failover:** the proxy uses only the named account — no switching to another account, no waiting for a rate limit to clear, and no model fallback (`FALLBACK`). Transient network errors still retry on that same account.

```bash
curl -X POST http://localhost:8080/v1/messages \
  -H "x-api-key: $API_KEY" \
  -H "X-Antigravity-Account: a@gmail.com" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-5-5","max_tokens":64,"messages":[{"role":"user","content":"Hi"}]}'
```

Error responses for pinned requests use the standard Anthropic error JSON body (`{"type":"error","error":{"type":"...","message":"..."}}`):

| Condition | HTTP status | Error type | Extra headers |
| --------- | ----------- | ---------- | ------------- |
| Email not in the account pool | `400` | `invalid_request_error` | — |
| Account is disabled | `403` | `permission_error` | — |
| Account is invalid (needs re-authentication) | `401` | `authentication_error` | — |
| Account is rate-limited or quota-exhausted | `429` | `rate_limit_error` | `retry-after` (whole seconds, min `1`; `60` if unknown) |

In streaming mode, a pinned error that happens before response headers are sent returns the real HTTP status and `retry-after` header. If headers were already sent (for example after a slow start), the error is sent as an SSE `error` event with the same error type.

