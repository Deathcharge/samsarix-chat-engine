# Architecture and guarantees

What the engine promises, what it leaves to the host application, and where each boundary sits. The [API reference](API_REFERENCE.md) holds the exact HTTP and event contracts.

```text
HTTP / WebSocket clients
          |
       FastAPI  -- validation, identity/room auth, error contracts, rate limits
          |
    ConnectionManager -- bounded, in-process room broadcast
          |
       ChatStore -- SQLite transactions, lifecycle audit, bounded retention
          |
  durable outbox -- signed, bounded webhook worker (optional)
```

- SQLite writes are serialized within one process and use `BEGIN IMMEDIATE`; foreign keys, WAL mode, and a five-second busy timeout are enabled.
- A message is persisted before `message.created` is broadcast. An HTTP success therefore means the local database committed it.
- Reaction actor rows and grouped message counts commit atomically. Keys are sorted, capped at 20 distinct values per message, and removed with a tombstone.
- Shared pin metadata, audit records, optional webhooks, and realtime events commit atomically; tombstones clear the pin and retained PostgreSQL events redact its actor.
- Attachment descriptors commit with the message and follow history/export/realtime/webhook semantics; tombstones clear them and PostgreSQL scrubs retained message events. The engine never fetches or authorizes the referenced file.
- Mention targets commit with the message and follow the same read/export/realtime/webhook paths; tombstones clear them. Hosts resolve membership/preferences and own all notification delivery, deduplication, rate and provider cost controls.
- Selected webhook rows commit in the same transaction as their message/moderation change, then deliver at least once in the background. Receivers deduplicate the stable delivery ID.
- Signed users can persist a monotonic per-room read cursor and retrieve a current unread count that excludes their own and deleted messages.
- Participant receipt snapshots and changed-only live updates reuse those cursors, require a separate room capability, and never enumerate membership; reconnecting clients reload the explicit bounded subject set.
- Search is room-authorized, current-state Unicode-normalized substring matching over at most the configured retained messages for that room; it is not global, fuzzy, or externally indexed.
- Typing signals are transition-only, separately rate-limited, automatically expired, and never persisted or audited.
- WebSocket delivery and presence events are best-effort/at-most-once. Reconnecting clients recover the newest 50 messages and can page older history over HTTP.
- Embedded `ConnectionManager` callers register accepted sockets before sending or closing through the manager. Unknown/detached sockets reject sends and ignore duplicate closes; teardown drops queued sends, while a send already in progress may finish before close. Pre-admission frames use the socket directly.
- During initialization, room broadcasts are buffered after registration and flushed after `ready`/`history`, before live delivery starts. Defaults are 64 events / 256 KiB per pending socket and 8 MiB shared serialized payload budget, including in-flight flushes. Overflow or a flush exceeding one send-timeout interval closes 1013 for reconnect/history recovery. History and buffered events can overlap; the SDK timeline replaces from history, upserts complete messages by ID, and evicts oldest entries beyond its configured bound. See [the initialization contract](API_REFERENCE.md#server-events).
- Servers advertise `snapshot_sync_v1` in `ready.capabilities`. A capable client sends `{"type":"sync"}` after history and treats `sync.completed` as the local initialization-buffer boundary. This is a snapshot handoff, not a durable event cursor, exactly-once delivery, or proof that another PostgreSQL replica has no relay lag.
- PostgreSQL admission records the committed join-event sequence. A delayed relay skips earlier events for that new socket, preventing an old archive or ban from closing a later authorized reconnect. Events after admission still apply, including to older sockets; the internal sequence is not exposed as a durable per-client replay cursor.
- Authenticated connection setup and receive-loop failures share cancellation-protected cleanup. Storage failures produce `storage_unavailable`/1012 without database details; clients reconnect with backoff and reload history. PostgreSQL reservation release is best effort during outages, with lease expiry as the backstop.
- SQLite remains one-process only. The guarded PostgreSQL preview uses database-owned cursors, connection leases, rate buckets, typing state, presence, and an ordered event log across replicas; it is not a supported scale claim until the published acceptance gates pass.
- Retention always applies configured count caps and can additionally apply an operator-selected maximum age.

## Embedding

`create_app()` returns a complete FastAPI application. Mounting it under another application is supported, but the parent deployment owns proxy limits, TLS, process topology, and graceful-shutdown behavior.

## PostgreSQL preview status

The development branch also contains a guarded, unreleased PostgreSQL multi-instance mode. It is fully wired through the application, and CI rehearses both a native logical dump into a fresh database and physical base-backup/WAL recovery to a named point with application-level verification. A pinned disposable kind gate executes the structurally verified [Kubernetes evaluation manifest](../deploy/kubernetes/README.md): it proves two distinct StatefulSet identities, cross-replica HTTP/WebSocket delivery over TLS-verified PostgreSQL, and same-version Pod replacement with retained state. Five independent [measured workload profiles](POSTGRES_LOAD.md) cover steady delivery, count/age/retained-gap fencing, and a bounded all-client reconnect storm during continued writes and lifecycle changes. Provider failover, external old-primary fencing/cutover, controlled-host capacity, sustained soak, and owner-environment acceptance remain open gates. See [PostgreSQL multi-instance preview](POSTGRES_PREVIEW.md) and [PostgreSQL recovery contract](POSTGRES_BACKUP.md); SQLite remains the default and the supported v0.12 deployment.

PostgreSQL same-version startup inspects schema metadata without replaying DDL against live replicas. Actual schema upgrades still require drained/stopped old replicas and a PostgreSQL-native backup/rollback plan; mixed-version rolling upgrades are not supported.

The preview also checks each replica's unread relay backlog before each batch. Exceeding its configurable event-count or event-age limit closes that replica's sockets with 1012 before a fresh cursor is established. Clients reconnect and reload history; these checks are not a delivery-latency SLA or a hard event-log disk limit. See [live-lag recovery](POSTGRES_PREVIEW.md#live-relay-lag-and-resynchronization).

## Security, privacy, and operating cost

The default loopback bind avoids accidental network exposure. The API key is an all-room operator credential; do not ship it to browsers. Host applications authenticate users and issue short-lived room tokens whose subject becomes the server-enforced sender identity. Production deployments can give the engine only public verification keys so private signing authority remains in the host application. Configure TLS at a reverse proxy and exact allowed browser origins for any network deployment.

Messages, display names, application metadata, opaque attachment descriptors, mentioned subject identifiers, and signed-subject read cursors are stored as plaintext in the configured SQLite file. Participant activity is separately permissioned but remains behavioral data; deployment owners decide visibility and consent, and event recipients/backups may retain prior state after a cursor is cleared. The engine does not collect telemetry or put message bodies or API keys in its administrative audit trail. When explicitly configured, webhook payloads send selected message content and identifiers to the operator's endpoint and retain a payload copy in the bounded outbox. File bytes, upload validation/scanning, short-lived download authorization, object cleanup, notification preferences/delivery, and storage/provider/egress cost remain host responsibilities; do not store signed URLs, email addresses, device tokens, or notification credentials in descriptors or mention arrays. Backups, exports, webhook receivers, filesystem permissions, retention policy, user consent, and legal obligations remain the deployment owner's responsibility. Default operation has no metered API cost; its operating costs are compute, disk, backup, webhook requests, and network transfer only.
