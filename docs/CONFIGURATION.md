# Configuration

All settings are optional for loopback development. Copy [.env.example](../.env.example) as a reference; the service reads process environment variables directly and does not automatically load `.env` files. Sensitive settings also accept a mutually exclusive `_FILE` form containing one UTF-8 line, which is preferred for container/orchestrator secrets.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `SAMSARIX_CHAT_DATABASE` | `data/samsarix-chat.db` | SQLite database path |
| `SAMSARIX_CHAT_STORAGE` | `sqlite` | Storage backend; `postgres` selects the guarded v0.13 preview |
| `SAMSARIX_CHAT_POSTGRES_URL_FILE` | unset | Preferred protected PostgreSQL URL file; required with the preview unless direct URL form is used |
| `SAMSARIX_CHAT_POSTGRES_INSTANCE_ID` | unset | Required unique stable replica identity in PostgreSQL mode |
| `SAMSARIX_CHAT_API_KEY` | unset | Shared secret protecting all `/v1` data; minimum 16 characters |
| `SAMSARIX_CHAT_API_KEY_FILE` | unset | File alternative to `API_KEY`; never set both |
| `SAMSARIX_CHAT_TOKEN_SIGNING_SECRET` | unset | Enables signed application-user tokens; minimum 32 bytes |
| `SAMSARIX_CHAT_TOKEN_SIGNING_SECRET_FILE` | unset | File alternative to `TOKEN_SIGNING_SECRET`; never set both |
| `SAMSARIX_CHAT_TOKEN_VERIFICATION_JWKS_FILE` | unset | Static public JWKS for verification-only EdDSA/RS256 auth; mutually exclusive with the signing secret |
| `SAMSARIX_CHAT_TOKEN_ISSUER` | `samsarix-chat-engine` | Required JWT issuer |
| `SAMSARIX_CHAT_TOKEN_AUDIENCE` | `samsarix-chat` | Required JWT audience |
| `SAMSARIX_CHAT_TOKEN_MAX_LIFETIME` | `86400` | Maximum issued/accepted token lifetime in seconds |
| `SAMSARIX_CHAT_TOKEN_CLOCK_SKEW` | `30` | JWT time-claim leeway in seconds |
| `SAMSARIX_CHAT_ALLOWED_ORIGINS` | unset | Comma-separated exact browser origins for CORS/WebSockets |
| `SAMSARIX_CHAT_MAX_MESSAGE_CHARS` | `4000` | Per-message character limit |
| `SAMSARIX_CHAT_MESSAGES_PER_MINUTE` | `60` | Per-client HTTP and per-connection WebSocket message rate |
| `SAMSARIX_CHAT_SEARCHES_PER_MINUTE` | `30` | Per-subject or client-address room-search rate |
| `SAMSARIX_CHAT_READ_STATE_QUERIES_PER_MINUTE` | `60` | Independently keyed per-caller budgets for cross-room read state, participant receipt queries, and read-state updates |
| `SAMSARIX_CHAT_MAX_CONNECTIONS` | `200` | Process-wide WebSocket cap |
| `SAMSARIX_CHAT_MAX_CONNECTIONS_PER_ROOM` | `100` | Per-room WebSocket cap |
| `SAMSARIX_CHAT_MAX_ROOMS` | `1000` | Persisted room cap |
| `SAMSARIX_CHAT_MAX_STORED_MESSAGES` | `100000` | Global retained-message cap |
| `SAMSARIX_CHAT_MAX_STORED_MESSAGES_PER_ROOM` | `10000` | Per-room retained-message cap |
| `SAMSARIX_CHAT_MAX_READ_STATES_PER_ROOM` | `10000` | Persisted signed-user read cursors per room |
| `SAMSARIX_CHAT_TYPING_EVENTS_PER_MINUTE` | `60` | Typing commands allowed per signed subject or unauthenticated/operator client address |
| `SAMSARIX_CHAT_TYPING_TIMEOUT` | `8` | Seconds before an active typing signal automatically expires |
| `SAMSARIX_CHAT_MESSAGE_RETENTION_DAYS` | unset | Optional maximum message age, 1–3650 days |
| `SAMSARIX_CHAT_MAX_AUDIT_EVENTS` | `100000` | Retained administrative audit-event cap |
| `SAMSARIX_CHAT_WS_AUTH_TIMEOUT` | `5` | Browser authentication deadline in seconds |
| `SAMSARIX_CHAT_WS_SEND_TIMEOUT` | `2` | Slow-client send timeout in seconds |
| `SAMSARIX_CHAT_WS_MAX_BYTES` | `16384` | WebSocket command frame cap used by the CLI server |
| `SAMSARIX_CHAT_WEBHOOK_URL` | unset | Opt-in host-application callback; HTTPS except literal loopback development |
| `SAMSARIX_CHAT_WEBHOOK_SIGNING_SECRET` | unset | Standard Webhooks `whsec_` current HMAC secret; required with a URL |
| `SAMSARIX_CHAT_WEBHOOK_SIGNING_SECRET_FILE` | unset | File alternative to the current webhook secret |
| `SAMSARIX_CHAT_WEBHOOK_PREVIOUS_SIGNING_SECRET` | unset | Temporary old `whsec_` secret for zero-downtime rotation |
| `SAMSARIX_CHAT_WEBHOOK_PREVIOUS_SIGNING_SECRET_FILE` | unset | File alternative to the previous webhook secret |
| `SAMSARIX_CHAT_WEBHOOK_EVENTS` | all six when URL set | Comma-separated selected committed message/moderation/reaction/pin event types |
| `SAMSARIX_CHAT_WEBHOOK_TIMEOUT` | `10` | Total network-attempt budget in seconds, 0.1–30, including the caller's DNS wait; storage operations and whole-process shutdown have separate budgets |
| `SAMSARIX_CHAT_WEBHOOK_MAX_ATTEMPTS` | `9` | Total automatic delivery attempts, 1–20 |
| `SAMSARIX_CHAT_MAX_WEBHOOK_DELIVERIES` | `100000` | Bounded pending/completed outbox rows |
| `SAMSARIX_CHAT_WEBHOOK_ALLOW_PRIVATE_TARGETS` | `false` | Explicitly allow trusted private-network destinations |

The CLI refuses `--host 0.0.0.0` or another non-loopback bind unless an API key or token verifier is configured. `--allow-insecure-public` is an explicit development escape hatch, not a production recommendation. Install `.[asymmetric-auth]` when using a JWKS outside the container image or `.[postgres]` for the PostgreSQL preview; the image includes both extras.
