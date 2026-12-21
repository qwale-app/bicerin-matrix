# Bicerin Matrix — Specification & API Reference

This document is the technical reference for Bicerin: architecture, data
model, configuration, and the HTTP API surface it currently exposes. For the
high-level pitch and setup instructions see [`README.md`](./README.md). For
the full design rationale (why unfederated, why Rust, why Postgres, roadmap,
etc.) see [`designplan.txt`](./designplan.txt). For a terse endpoint-by-endpoint
compatibility matrix against the official Matrix spec, see
[`BICERIN_MATRIX_API.md`](./BICERIN_MATRIX_API.md).

## Contents

- [Architecture overview](#architecture-overview)
- [Storage backends](#storage-backends)
- [Crate reference](#crate-reference)
- [Data model](#data-model)
- [Configuration reference](#configuration-reference)
- [Authentication](#authentication)
- [Error format](#error-format)
- [API reference](#api-reference)
  - [Discovery](#discovery)
  - [Account & auth](#account--auth)
  - [Profile](#profile)
  - [Devices](#devices)
  - [Rooms](#rooms)
  - [Sync](#sync)
  - [End-to-end encryption keys](#end-to-end-encryption-keys)
  - [Media](#media)
  - [Application services / bridges](#application-services--bridges)
  - [Compatibility and breaking changes](#compatibility-and-breaking-changes)
  - [Known limitations](#known-limitations)
- [Walkthrough: register, create a room, send a message](#walkthrough-register-create-a-room-send-a-message)

## Architecture overview

Bicerin is a **single-tenant, unfederated** Matrix homeserver. The key
simplifications relative to a general-purpose homeserver (Synapse, Dendrite):

- **No federation.** Every user, device, and room is local. There is no
  server-to-server API, no state resolution across untrusted servers, no
  signing/backfill/retry machinery for remote servers.
- **The configured `Store` is the single source of truth.** All events, room
  state, membership, devices, and keys are stored there — see
  [Storage backends](#storage-backends) for the PostgreSQL/MongoDB choice.
- **An append-only, globally-ordered event stream** (a Postgres sequence, or
  an atomically-incremented counter document in MongoDB) backs both the room
  timelines and `/sync` — a `/sync` request is fundamentally "give me events
  after stream position X for my joined rooms".
- **`/sync` wakeups use an in-process broadcast bus** (`bicerin-sync::subscriptions::SyncBus`)
  rather than polling the database in a loop. This is not yet cross-process,
  and stream-ID reservation uses a process-wide lock (see
  [Compatibility and breaking changes](#compatibility-and-breaking-changes) and
  [Known limitations](#known-limitations)). Run one Bicerin process per database.
- **Application services (bridges) are the intended primary traffic
  source** per `designplan.txt`, and are wired up at the HTTP layer:
  registration ingestion, identity assertion, `m.login.application_service`,
  and outbound transaction delivery are all implemented — see `TESTING.md`
  (private) for the connect walkthrough and the
  [Application services / bridges](#application-services--bridges) section
  below.

```text
Matrix client / bridge
        │  HTTP (JSON)
        ▼
 bicerin-http (Axum router, AppState)
        │
   ┌────┼────────────┬───────────┬────────────┐
   ▼    ▼            ▼           ▼            ▼
 auth  rooms       events      sync         media
   │    │            │           │            │
   └────┴─────bicerin-storage::Store──────────┴────────────┘
                     │
           ┌─────────┴─────────┐
           ▼                   ▼
      PostgreSQL            MongoDB
     (sqlx, migrations/)   (self-hosted or Atlas)
```

## Storage backends

Every function in `bicerin-storage`'s modules (`users`, `rooms`, `events`,
`sync`, `crypto`, `appservice`, `media`, `transactions`) takes a
`&bicerin_storage::Store` — an enum with a `Postgres(sqlx::PgPool)` and a
`Mongo(MongoBackend)` variant — and internally dispatches to a `pg` or `mongo`
submodule implementing the same operation. There is no feature-flag split at
compile time: a single Bicerin binary supports either backend, chosen at
runtime via `database.backend`.

| | PostgreSQL | MongoDB |
| --- | --- | --- |
| Status | Reference/default backend | Fully supported alternative |
| Schema setup | SQL migrations (`migrations/0001_init.sql` through `0009_indexes_and_constraints.sql`), applied via `sqlx::migrate!` on every startup | No schema needed; Bicerin creates required indexes and a stream-id counter document on every startup (`bicerin_storage::mongo_schema::ensure_indexes`) |
| Hosting | Local or any reachable Postgres 14+ | Local, or **externally hosted** (e.g. [MongoDB Atlas](https://www.mongodb.com/atlas)) via a `mongodb://` or `mongodb+srv://` URI — TLS and auth are expressed in the URI itself |
| Stream-id allocation | `nextval('event_stream_seq')` | Atomic `$inc` on a `counters` collection document (`_id: "event_stream"`), via `find_one_and_update` |
| Upsert semantics (`ON CONFLICT ... DO UPDATE`) | Native `ON CONFLICT` | `find_one_and_replace(..., upsert: true)` keyed on the same natural/composite key used as the Postgres primary key |
| "Do nothing on duplicate" semantics | `ON CONFLICT DO NOTHING` | Insert, then treat a duplicate-key error (code `11000`) as success |

Caveats specific to storage backends:

- **Stream-ID reservation is process-local.** `reserve_stream_id` holds a
  process-wide async mutex while the consuming write completes, and
  `get_current_stream_position` reads under the same lock. This keeps stream
  order consistent inside one process, but it is not a distributed lock. Run
  one Bicerin process per database until a shared lock and user sharding are
  implemented.
- **MongoDB stream position** reads the counter document directly (O(1)).
  PostgreSQL reads the sequence/current position under the stream lock.
- **Timestamps** (`chrono::DateTime<Utc>`) round-trip through BSON via the
  `bson` crate's `chrono-0_4` feature; no other special handling is needed.
- **Regex-based key claiming** (`claim_one_time_key`, matching one-time keys
  by `"<algorithm>:"` prefix) uses a `$regex` filter with the algorithm name
  escaped as a literal. PostgreSQL escapes `LIKE` wildcards and claims under
  `FOR UPDATE SKIP LOCKED`.
- **MongoDB multi-document updates** (redaction, relation insertion, room
  deletion) attempt a transaction and fall back to sequential writes on
  standalone deployments that do not support transactions. On such a
  deployment a mid-operation failure can leave partial document updates.
- **Stream-aware upserts** ignore stale writes (newer `stream_id` wins) in
  both backends.

## Crate reference

| Crate | Responsibility |
| --- | --- |
| `bicerin-server` | Binary entry point: CLI args, config loading, connecting the configured `Store` (Postgres or MongoDB) and preparing its schema, wiring services into `AppState`, starting the Axum server. |
| `bicerin-http` | HTTP layer: route table (`router()`), `AppState`, the `AuthUser` extractor, and all request handlers under `src/handlers/`. |
| `bicerin-auth` | `AuthService` (access-token verification with a bounded cache and revocation clocks), password policy and async argon2 hashing/verification, token/device-ID generation. |
| `bicerin-rooms` | `RoomService`: room creation (`creation.rs`), join/leave/invite/kick/ban (`membership.rs`), state reads (`state.rs`), power-level checks (`powerlevels.rs`). |
| `bicerin-events` | `EventService`: validated event/state-event persistence, redaction, `m.relates_to` relation indexing, push-rule evaluation, push URL SSRF validation, room message pagination. |
| `bicerin-sync` | `SyncService` (incremental/initial `/sync`, `full_state`, filters, limited/leave handling), `SyncToken` (opaque `sNNN` tokens), `SyncBus` (broadcast channel for room-update wakeups). |
| `bicerin-media` | `MediaService`: local-disk media storage, sharded by the first 4 hex chars of the media ID; uploads stream to disk and downloads support ranges. |
| `bicerin-storage` | The `Store` abstraction (`store.rs`) plus one module per concern — `users`, `rooms`, `events`, `sync`, `crypto`, `appservice`, `media`, `transactions` — each with a `pg` and `mongo` submodule; `mongo_schema.rs` for MongoDB index setup; `db.rs` for the shared `StorageError`. |
| `bicerin-types` | Shared/Ruma-derived types: owned Matrix ID re-exports, `StreamPosition`, `AccessTokenHash`. |
| `bicerin-config` | `BicerinConfig`: typed config loaded from defaults + optional file + `BICERIN__*` env vars. |
| `bicerin-error` | `BicerinError` (implements `IntoResponse`, produces `{"errcode", "error"}` bodies or UIA challenge bodies). |

## Data model

The canonical schema is described for Postgres in the SQL files under
[`migrations/`](./migrations/) (the base schema is `0001_init.sql`, with
indexes added by later migrations including `0009_indexes_and_constraints.sql`;
all are applied automatically on startup via `sqlx::migrate!`); the MongoDB
backend stores the same logical
records as documents in identically-named collections, with indexes created by
`bicerin_storage::mongo_schema::ensure_indexes` (see
[Storage backends](#storage-backends)). Summary:

| Table / collection | Purpose |
| --- | --- |
| `users` | Matrix user accounts (`user_id`, password hash, profile fields, guest/deactivated flags). |
| `devices` | Per-user devices. |
| `access_tokens` | SHA-256 hashes of issued access tokens, mapped to `(user_id, device_id)`. |
| `rooms` | Room metadata (creator, room version, name/topic, etc). |
| `room_members` | Current membership per `(room_id, user_id)`. |
| `room_state` | Current state per `(room_id, event_type, state_key)` — a materialized view, not derived from `events` at read time. |
| `events` | The append-only event log. `stream_id` (from the `event_stream_seq` Postgres sequence, or the `counters` counter document in MongoDB) is the global ordering used by `/sync` and pagination. |
| `event_relations` | `m.relates_to` edges (parent/child event id + `rel_type`), indexed for thread/reply/edit lookups. |
| `user_room_cursors` | Per-user, per-room last-seen `stream_id` (for future incremental-sync optimizations; not yet read on the hot path). |
| `appservices` / `appservice_transactions` | Application-service registrations (loaded from `registration.yaml` at startup) and the outbound transaction delivery queue, drained by the background delivery worker in `bicerin-server`. |
| `device_keys` / `one_time_keys` / `fallback_keys` | E2EE key material, opaque to the server. |
| `transactions` | Client transaction-ID idempotency records, keyed by `(user_id, device_id, txn_id, endpoint)` — claimed atomically before writes, finished with the result, and released on failure; stale pending claims older than 5 minutes can be reclaimed. Used by event send/redact and `sendToDevice`. |
| `push_rules` | User push rules and overrides for defaults (`m.rule.*`), evaluated by the notification dispatcher. |
| `room_keys` / `room_key_backup_versions` | Server-side room-key backups, with atomic session upserts and version checks. |
| `media` | Media metadata (mime type, size, sha256, storage key); bytes live on local disk, see `bicerin-media`. |
| `counters` | **MongoDB only.** Singleton counter documents; currently just `_id: "event_stream"` for stream-id allocation. Has no Postgres equivalent (that role is played by the `event_stream_seq` sequence). |

Indexing follows `designplan.txt #70-71`: room reads are indexed on
`(room_id, stream_id)` and paginated by stream-id cursor, never `OFFSET`.

## Configuration reference

Configuration is loaded by `bicerin_config::BicerinConfig::load(path)`:
defaults → optional config file (TOML/JSON/YAML, chosen by extension) →
environment variables prefixed `BICERIN__` with `__` as the section
separator (e.g. `BICERIN__SERVER__BIND`).

An explicit `--config <path>` must exist, or startup fails. Validation runs
after loading: unknown fields are rejected, secrets are trimmed (empty values
disable the feature), and unsupported or inconsistent settings fail closed.

| Section.field | Env var | Default | Notes |
| --- | --- | --- | --- |
| `server.bind` | `BICERIN__SERVER__BIND` | `127.0.0.1:8448` | HTTP listen address. Loopback by default; set explicitly when exposing directly. |
| `server.server_name` | `BICERIN__SERVER__SERVER_NAME` | `localhost` | Matrix server name for generated user/room/event IDs and media MXC URIs. Must equal `matrix.server_name`. |
| `server.public_url` | `BICERIN__SERVER__PUBLIC_URL` | `http://localhost:8448` | Must be an `http`/`https` URL with a host; advertised in `/.well-known/matrix/client`. |
| `server.request_id_header` | `BICERIN__SERVER__REQUEST_ID_HEADER` | *(none)* | Optional response header name used to echo or generate a request ID. Must be non-empty when set. |
| `server.signing_key_path` | `BICERIN__SERVER__SIGNING_KEY_PATH` | `./signing.key` | Ed25519 server signing key. Missing keys are generated atomically with restricted permissions; load or generation failure stops startup. |
| `database.backend` | `BICERIN__DATABASE__BACKEND` | `postgres` | `"postgres"`/`"postgresql"` or `"mongodb"`/`"mongo"`. Any other value is rejected. |
| `database.url` | `BICERIN__DATABASE__URL` | `postgres://postgres:postgres@localhost:5432/bicerin` | Postgres connection string. Required when backend is Postgres. |
| `database.max_connections` | `BICERIN__DATABASE__MAX_CONNECTIONS` | `10` | Postgres pool size; must be at least 1. |
| `database.min_connections` | `BICERIN__DATABASE__MIN_CONNECTIONS` | `1` | Postgres pool size; must not exceed `max_connections`. |
| `database.mongo_uri` | `BICERIN__DATABASE__MONGO_URI` | *(none)* | MongoDB connection string (`mongodb://` or `mongodb+srv://`). Required when backend is MongoDB. |
| `database.mongo_database` | `BICERIN__DATABASE__MONGO_DATABASE` | `bicerin` | Database name within the MongoDB cluster. |
| `redis.url` | `BICERIN__REDIS__URL` | `redis://localhost:6379/0` | **Reserved** — parsed for compatibility but not used. `/sync` wakeups are in-process only. |
| `media.storage_backend` | `BICERIN__MEDIA__STORAGE_BACKEND` | `local` | Only `local` is implemented. Any other value (including `s3`) fails validation at startup. |
| `media.local_path` | `BICERIN__MEDIA__LOCAL_PATH` | `./media` | Directory for uploaded media (created automatically). Required for the local backend. |
| `media.s3_bucket` / `media.s3_endpoint` | — | *(none)* | Unimplemented; setting either fails validation. |
| `media.max_upload_size_bytes` | `BICERIN__MEDIA__MAX_UPLOAD_SIZE_BYTES` | `52428800` (50 MiB) | Enforced while streaming uploads (`M_TOO_LARGE` if exceeded); max 1 GiB. Also reported by media config endpoints. |
| `matrix.server_name` | `BICERIN__MATRIX__SERVER_NAME` | `localhost` | Must match `server.server_name` when set (validation normalizes it to the same value). |
| `matrix.default_room_version` | `BICERIN__MATRIX__DEFAULT_ROOM_VERSION` | `10` | Used for `createRoom` when the client omits `room_version`. Supported values: `1` through `11`. |
| `matrix.registration_enabled` | `BICERIN__MATRIX__REGISTRATION_ENABLED` | `false` | Gate for normal `POST /_matrix/client/v3/register` (appservice ghost registration bypasses it). |
| `matrix.registration_shared_secret` | `BICERIN__MATRIX__REGISTRATION_SHARED_SECRET` | *(none)* | Enables shared-secret registration through `/_bicerin/admin/register/nonce` and `/_bicerin/admin/register`. Empty/whitespace values disable it. |
| `matrix.guest_access_enabled` | `BICERIN__MATRIX__GUEST_ACCESS_ENABLED` | `false` | Allows guest registration when enabled. |
| `appservices.registrations` | *(see below)* | `[]` | Paths to standard `registration.yaml` bridge registrations, loaded and registered at startup. |
| `rate_limiting.enabled` | `BICERIN__RATE_LIMITING__ENABLED` | `true` | Enables per-client rate limiting with `Retry-After` responses. |
| `rate_limiting.general_per_minute` | `BICERIN__RATE_LIMITING__GENERAL_PER_MINUTE` | `300` | General endpoint limit per minute; must be > 0 when enabled. |
| `rate_limiting.sensitive_per_minute` | `BICERIN__RATE_LIMITING__SENSITIVE_PER_MINUTE` | `10` | Stricter limit for auth/security endpoints; must be > 0 when enabled. |
| `rate_limiting.trusted_proxies` | `BICERIN__RATE_LIMITING__TRUSTED_PROXIES` | `[]` | IP addresses or CIDR ranges whose `X-Forwarded-For` header is trusted. Invalid entries fail validation. Empty trusts the peer address only. |
| `admin.api_token` | `BICERIN__ADMIN__API_TOKEN` | *(none)* | Bearer token for `/_bicerin/admin/*` and `/_bicerin/metrics`. Empty/whitespace disables access. Compare tokens in constant time. |
| `retention.max_event_age_days` | — | *(none)* | Enables retention of non-state events; `0` disables. |
| `retention.purge_interval_minutes` | — | `60` | Purge interval; must be > 0 when retention is enabled. |
| `retention.prune_empty_rooms` | — | `false` | Prune empty rooms older than the grace period. |
| `retention.empty_room_grace_hours` | — | `24` | Grace period before pruning empty rooms. |
| `retention.prune_inactive_rooms_days` | — | *(none)* | Prune rooms with no activity for this many days. |
| `push.allow_private_gateways` | `BICERIN__PUSH__ALLOW_PRIVATE_GATEWAYS` | `false` | When false, push gateway URLs that resolve to loopback, private, link-local, multicast, or unspecified addresses are rejected. |
| `push.max_attempts` | `BICERIN__PUSH__MAX_ATTEMPTS` | `10` | Maximum delivery attempts before a push notification is dropped; must be > 0. |

Since the generic `config` crate doesn't cleanly support `Vec<String>` via
the `BICERIN__` env-var convention, `appservices.registrations` is also
readable from a plain, comma-separated `BICERIN_APPSERVICE_REGISTRATIONS`
env var (note: single underscore prefix, not `BICERIN__`), merged with any
paths from the config file.

## Authentication

Every authenticated endpoint accepts an access token either as:

- `Authorization: Bearer <token>` (recommended), or
- the deprecated `?access_token=<token>` query parameter.

Tokens are opaque, URL-safe base64 strings. The server stores only a SHA-256
hash of each token (`access_tokens.token_hash`) and caches successful
lookups in memory for up to 5 minutes (`bicerin-auth::AuthService`, bounded
`moka` cache). Cache entries are invalidated on logout, device deletion,
password change, deactivation, and expiry, using local user/device revocation
clocks. Access tokens do not expire automatically in this build. Login and
registration also issue a 30-day rotating refresh token (stored hashed in
`refresh_tokens`); `POST /_matrix/client/v3/refresh` consumes a refresh token
once and returns a new access token and refresh token. Logout, device deletion,
deactivation, and password-change logout revoke the matching refresh tokens.
Deactivation is rejected on refresh as well.

Appservice requests authenticate with the registered `as_token` plus optional
`?user_id=` identity assertion. The server records an explicit
`is_appservice` flag; it never infers appservice status from a client-chosen
device ID. Client login and registration reject the reserved device ID
`APPSERVICE`.

## Error format

Standard Matrix error responses:

```json
{ "errcode": "M_FORBIDDEN", "error": "Forbidden" }
```

Matrix errcodes are mapped to their spec HTTP statuses; unexpected internal
and database errors return HTTP 500 with a generic message and log details
server-side. Rate-limited responses include `Retry-After` (seconds) and a
`retry_after_ms` field. Malformed JSON, oversized bodies, and unsupported
media types are normalized to Matrix JSON error bodies.

User-Interactive Auth challenges return HTTP 401 with:

```json
{
  "flows": [ { "stages": [ "m.login.password" ] } ],
  "params": {},
  "session": "<opaque session id>"
}
```

- Public registration uses a single-stage `m.login.dummy` challenge scoped to
  the username; re-send the request with `auth: {"type":"m.login.dummy","session":"<session>"}`.
- Password change, account deactivation, device deletion, bulk device
  deletion, and first cross-signing key upload use `m.login.password` UIA.
  The auth object must include `type`, `session`, `password`, and optionally
  `identifier`/`user`. Appservice callers are exempt where documented.
- UIA sessions expire after 5 minutes and are bounded in memory.
- Password policy: 8 to 256 characters. Passwords are hashed and verified
  with Argon2 on blocking worker threads.
- No recaptcha, email, msisdn, or terms stages are implemented.

## API reference

All endpoints below are relative to the server's base URL (default
`http://localhost:8448`). Request/response bodies are illustrative; optional
fields are omitted where not relevant.

### Discovery

#### `GET /_matrix/client/versions`

No auth. Returns supported spec versions and unstable feature flags.

```json
{
  "versions": ["r0.6.1", "v1.1", "v1.10", "v1.11"],
  "unstable_features": { "com.bicerin.unfederated": true, "com.bicerin.e2ee": true }
}
```

#### `GET /.well-known/matrix/client`

No auth.

```json
{ "m.homeserver": { "base_url": "http://localhost:8448" } }
```

### Account & auth

#### `GET /_matrix/client/v3/login`

No auth. Advertises supported login flows:

```json
{ "flows": [ { "type": "m.login.password" }, { "type": "m.login.application_service" } ] }
```

#### `POST /_matrix/client/v3/login`

No auth (the request itself carries the credential). Two login types are
supported:

**`m.login.password`** — `identifier.user` or the legacy top-level `user`
field may be a localpart or full `@user:server` ID.

Request:

```json
{
  "type": "m.login.password",
  "identifier": { "type": "m.id.user", "user": "alice" },
  "password": "correct horse battery staple",
  "device_id": "MYDEVICE",
  "initial_device_display_name": "My Client"
}
```

Response (`200`):

```json
{ "access_token": "…", "device_id": "MYDEVICE", "user_id": "@alice:localhost" }
```

Errors: `403 M_FORBIDDEN` (bad credentials), `403 M_USER_DEACTIVATED`.

**`m.login.application_service`** — authenticated via
`Authorization: Bearer <as_token>` (the appservice's registered token, not a
user password). `identifier.user`/`user` selects which user to log in as
(defaulting to the appservice's own bot user); the target must be the bot
user or match the appservice's `users` namespace regex (`403 M_EXCLUSIVE`
otherwise). The user is auto-created if it doesn't exist yet.

Request:

```json
{
  "type": "m.login.application_service",
  "identifier": { "type": "m.id.user", "user": "discord_12345" }
}
```

Response shape is identical to the password flow.

#### `POST /_matrix/client/v3/logout` / `POST /_matrix/client/v3/logout/all`

Auth required. Empty body. `/logout` deletes the current device, its access
tokens, its E2EE keys, and pending to-device messages, and closes its
WebSocket connections. `/logout/all` performs the same cleanup for every
device of the user. Response: `{}`.

#### `POST /_matrix/client/v3/register`

Two modes:

**Normal signup** (no auth): implements a single-stage `m.login.dummy`
User-Interactive Auth flow — see [Known limitations](#known-limitations) for
what's *not* supported (recaptcha/email/msisdn/terms stages). Guest signup is
available with `kind: "guest"` when `matrix.guest_access_enabled` is true.

1. First request (no `auth` field) → `401` UIA challenge (see
   [Error format](#error-format)).
2. Re-send with the account fields and an `auth` object containing the `session`
   from the 401 challenge:

```json
{
  "username": "alice",
  "password": "correct horse battery staple",
  "auth": { "type": "m.login.dummy", "session": "<session>" }
}
```

Response (`200`, unless `inhibit_login: true` in which case only `user_id`
is returned):

```json
{ "access_token": "…", "device_id": "…", "user_id": "@alice:localhost" }
```

Errors: `403 M_FORBIDDEN` (registration disabled), `400 M_USER_IN_USE`,
`400 M_INVALID_USERNAME`, `400 M_WEAK_PASSWORD` (outside 8-256 characters),
`400 M_BAD_JSON` for invalid UIA/request data. The reserved device ID
`APPSERVICE` is rejected.

**Appservice ghost provisioning** (`type: "m.login.application_service"`,
no UIA, authenticated via `Authorization: Bearer <as_token>`): this is the
standard call mautrix bridges make on startup to create each ghost user
(`Intent.ensure_registered`/`IntentAPI.ensure_registered`). Bypasses
`registration_enabled`. Idempotent — an already-registered ghost still
returns `200` instead of `M_USER_IN_USE`, since bridges call this on every
restart.

```json
{ "type": "m.login.application_service", "username": "discord_12345" }
```

`username` must be the bot user's own localpart or match the appservice's
`users` namespace regex (`403 M_EXCLUSIVE` otherwise). Response shape is the
same as the password flow.

#### `GET /_matrix/client/v3/register/available?username=alice`

No auth. `{"available": true}` or `400 M_USER_IN_USE`. Datastore failures
return `500` rather than reporting the name as available.

#### `GET /_matrix/client/v3/account/whoami`

Auth required. `{"user_id": "…", "device_id": "…", "is_guest": false}`.
Appservice identity-asserted calls report the asserted user and synthetic
device ID `APPSERVICE`; handlers use the explicit appservice flag, not the
device ID string.

#### `POST /_matrix/client/v3/account/password`

Auth required. Body includes the new password, optional `logout_devices`
(default `true`), and a password UIA `auth` object. Passwords must be 8-256
characters. Used by appservices without UIA. When `logout_devices` is true,
all sessions are revoked; when false, the current token stays valid.

#### `POST /_matrix/client/v3/account/deactivate`

Auth required. Requires password UIA (appservices exempt). Marks the account
deactivated, revokes tokens, removes devices, E2EE keys, pushers and pending
to-device messages, leaves joined rooms, and disconnects WebSockets.

### Profile

- `GET /_matrix/client/v3/profile/{userId}` → `{"displayname": …, "avatar_url": …}` (no auth).
- `GET/PUT /_matrix/client/v3/profile/{userId}/displayname` → `{"displayname": …}` (PUT requires auth as that user).
- `GET/PUT /_matrix/client/v3/profile/{userId}/avatar_url` → `{"avatar_url": …}` (PUT requires auth as that user).

### Devices

- `GET /_matrix/client/v3/devices` → `{"devices": [ { "device_id", "display_name", "last_seen_ip", "last_seen_ts" }, … ]}`.
- `GET /_matrix/client/v3/devices/{deviceId}` → a single device object.
- `PUT /_matrix/client/v3/devices/{deviceId}` with `{"display_name": "…"}` → `{}`.
- `DELETE /_matrix/client/v3/devices/{deviceId}` → requires password UIA
  (optional JSON body with `auth`), deletes the device, its tokens, keys, and
  to-device queue → `{}`; unknown device returns `404 M_NOT_FOUND`.
- `POST /_matrix/client/v3/delete_devices` with
  `{"devices": ["…"], "auth": {…}}` → requires password UIA, removes all
  listed devices and their associated state → `{}`.

#### Capabilities

`GET /_matrix/client/v3/capabilities` (auth required) advertises the
configured default room version and the supported room versions (`1`-`11`).

### Rooms

#### `POST /_matrix/client/v3/createRoom`

Auth required.

```json
{
  "name": "General",
  "topic": "…",
  "preset": "private_chat",
  "invite": ["@bob:localhost"],
  "room_version": "10",
  "initial_state": [ { "type": "m.room.encryption", "content": { "algorithm": "m.megolm.v1.aes-sha2" } } ],
  "power_level_content_override": { "users": { "@bob:localhost": 100 } }
}
```

Validation rejects unsupported `room_version` (only 1-11 are accepted),
invalid `preset`/`visibility`, malformed IDs/content in `initial_state`, and
attempts to override `m.room.create` or `m.room.member` through
`initial_state`. Presets emit the matching join rules, history visibility,
and guest access state; `trusted_private_chat` gives invitees power level 100
and a state default of 50. `power_level_content_override` is shallow-merged
into the computed default power levels. `name` and `topic` are applied after
`initial_state`. The room is created before its alias (alias failure cleans up
the room), and invite failures are returned to the caller. Response:
`{"room_id": "!…:localhost"}`. Remote invitees are rejected because Bicerin
is unfederated.

Additional room endpoints:

- `GET /_matrix/client/v3/joined_rooms` → `{"joined_rooms": [...]}`.
- `GET /_matrix/client/v3/rooms/{roomId}/event/{eventId}` → one event
  (authenticated room members).
- `POST /_matrix/client/v3/rooms/{roomId}/forget` → forgets a left/banned
  room membership.
- `POST /_matrix/client/v3/rooms/{roomId}/kick`, `/ban`, `/unban` → enforced
  with power levels; unban requires only the ban level.
- `PUT /_matrix/client/v3/rooms/{roomId}/redact/{eventId}/{txnId}` → emits a
  redaction event and applies Matrix room-version redaction rules to the
target event and state projections.
- `GET /_matrix/client/v3/rooms/{roomId}/context/{eventId}`, `/relations`
  endpoints, room directory aliases, and `GET /_matrix/client/v3/publicRooms`
  are implemented with membership/visibility checks.

#### `POST /_matrix/client/v3/rooms/{roomId}/join`, `POST /_matrix/client/v3/join/{roomId}`

Auth required. Local room **aliases** (`#alias:server`) are resolved through the
room directory, and `!roomId:server` IDs work directly. Response:
`{"room_id": "…"}`.

#### `POST /_matrix/client/v3/rooms/{roomId}/leave`

Auth required. `{}` on success.

#### `POST /_matrix/client/v3/rooms/{roomId}/invite`

Auth required (must already be joined). Body: `{"user_id": "@bob:localhost"}`. `{}` on success.

#### `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}`

Auth required, sender must be joined. Body is the raw event content:

```json
{ "msgtype": "m.text", "body": "hello" }
```

Response: `{"event_id": "$…"}`. Idempotent per
`(user, device, room_id, event_type, txn_id)` — retries with the same
`txnId` return the original result instead of creating a duplicate event.

#### `GET /_matrix/client/v3/rooms/{roomId}/state`

Auth required and room read access is checked. Returns a bare JSON array of
current state events, including original timestamps and redacted content
where available.

#### `GET/PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}[/{stateKey}]`

`GET` returns the event's bare `content` object. `PUT` (auth required, sender
must be joined) takes the content as the body and returns `{"event_id": "$…"}`.
Omitting `{stateKey}` is equivalent to an empty state key.

#### `GET /_matrix/client/v3/rooms/{roomId}/messages?from=&to=&dir=b&limit=10&filter=`

`from`, `to`, and the response `end` token are opaque `sNNN` strings (see
[`SyncToken`](#sync)). `dir` is `b` (backwards, default) or `f`. `filter`
accepts a filter ID or inline JSON event filter. Response:

```json
{ "chunk": [ { "event_id": "…", "type": "m.room.message", "content": {...}, "...": "..." } ], "start": "s10", "end": "s3" }
```

#### `GET /_matrix/client/v3/rooms/{roomId}/members`

Response: `{"chunk": [ { "type": "m.room.member", "state_key": "@alice:localhost", "content": {"membership": "join", ...} }, … ]}`.

### Sync

#### `GET /_matrix/client/v3/sync?since=&timeout=&full_state=`

Auth required.

- `since`: opaque `sNNN` token from a previous response's `next_batch` (or
  from `prev_batch`/`end` in a room). Omit for an initial sync. Invalid,
  negative, or future tokens are rejected with `400 M_INVALID_PARAM`.
- `timeout`: milliseconds to long-poll for new events (capped at 30000ms
  server-side) when there's nothing new yet. Long-polling wakes up via an
  in-process broadcast bus. Existing connections are revalidated; revoked or
  deactivated sessions stop receiving updates.
- `full_state`: when `true`, keeps `since` as the lower bound but includes
  full room state so the client can reconcile state.
- `filter`: named filter ID (`POST /user/{userId}/filter`) or inline JSON.
  Event/state filters, wildcard matching, senders/not-senders,
  `lazy_load_members`, `include_leave`, and `event_format` validation are
  applied.
- Left-room timelines are bounded at the leave/ban stream position; newly
  joined, limited, and left rooms include the relevant state snapshot (new
  joins and `full_state` include current state). Presence updates are bounded
  by the response `next_batch`, and token ranges are validated.

Response shape (join rooms are populated; invite/leave, ephemeral, account
data, presence, device lists and to-device delivery are implemented to the
 extent noted in `BICERIN_MATRIX_API.md`):

```json
{
  "next_batch": "s42",
  "rooms": {
    "join": {
      "!room:localhost": {
        "timeline": { "events": [...], "limited": false, "prev_batch": "s10" },
        "state": { "events": [...] },
        "ephemeral": { "events": [] },
        "account_data": { "events": [] },
        "summary": {},
        "unread_notifications": { "notification_count": 0, "highlight_count": 0 }
      }
    },
    "invite": {},
    "leave": {}
  },
  "device_lists": { "changed": [], "left": [] },
  "to_device": { "events": [] }
}
```

### End-to-end encryption keys

Bicerin stores key material opaquely (see `designplan.txt #26-28`) — it
never inspects or decrypts message content.

- `POST /_matrix/client/v3/keys/upload` — body may include `device_keys`
  (object), `one_time_keys` (map of `"algorithm:key_id" -> key data`), and
  `fallback_keys`. All keys are validated before any write; requests are
  capped (at most 100 one-time and 100 fallback keys per request). Response:
  `{"one_time_key_counts": {...}, "unused_fallback_key_types": ["signed_curve25519"]}`
  (the unused list is a JSON array of algorithm names).
- `POST /_matrix/client/v3/keys/query` — body
  `{"device_keys": {"@alice:localhost": []}}` (empty array = all devices).
  Batched/capped; response: `{"device_keys": {...}, "failures": {}}`.
- `POST /_matrix/client/v3/keys/claim` — body
  `{"one_time_keys": {"@alice:localhost": {"DEVICEID": "signed_curve25519"}}}`.
  Claimed keys are deleted atomically (one-shot, race-safe); request sizes
  are capped. Response: `{"one_time_keys": {...}}`.
- `GET /_matrix/client/v3/keys/changes?from=&to=` — device-list changes for
  users sharing rooms.
- `POST /_matrix/client/v3/keys/device_signing/upload` — cross-signing keys.
  The first upload requires password UIA (appservice callers exempt); key IDs,
  signatures, and master/self-signing relationships are validated before
  writes, and the operation is atomic with device-change records.
- `POST /_matrix/client/v3/keys/signatures/upload` — validates key IDs and
  canonical-JSON signatures before storing; unknown or mismatched target keys
  are rejected rather than partially written.
- `/room_keys/version`, `/room_keys/version/{version}`, `/room_keys/keys`,
  `/room_keys/keys/{roomId}`, and `/room_keys/keys/{roomId}/{sessionId}` —
  server-side key backup with full validation before writes, atomic version
  updates and session upserts, and ETag/version conflict handling.
- `PUT /_matrix/client/v3/sendToDevice/{eventType}/{txnId}` — users and
  devices are capped; non-appservice senders may only target users in a
  shared room; the batch uses one stream position and transaction-ID
  idempotency. To-device messages are returned in `/sync` and removed once
  delivered.

### Media

- `POST /_matrix/media/v3/upload?filename=photo.png` — auth required. The
  request body is streamed to a temporary file, checked against
  `media.max_upload_size_bytes` while reading, hashed, and atomically moved
  into local storage. `Content-Type` is stored as the mime type. Response:
  `{"content_uri": "mxc://localhost/<mediaId>"}`. Oversized uploads return
  `413 M_TOO_LARGE`; failed database writes remove the stored file.
- `GET /_matrix/client/v1/media/download/{serverName}/{mediaId}[/{fileName}]`
  (and legacy `GET /_matrix/media/v3/download/{serverName}/{mediaId}`) —
  authentication is required. Files are streamed from disk with the stored
  `Content-Type`/`Content-Disposition`. Single byte `Range` requests return
  `206` with `Content-Range`; invalid ranges return `416`; `HEAD` is
  supported. Storage keys are validated to prevent path traversal.
- `GET /_matrix/client/v1/media/config` and legacy `/_matrix/media/v3/config` —
  auth required; returns the configured `m.upload.size` (and authenticated
  media config).

Thumbnailing is not implemented
(`/_matrix/client/v1/media/thumbnail/{serverName}/{mediaId}` returns a Matrix
not-found/unsupported error) and the S3 storage backend is rejected at
configuration validation.

### Application services / bridges

Auth for these requests comes from the appservice's own `as_token`, either
as identity assertion (`Authorization: Bearer <as_token>` + `?user_id=` on
*any* normal Client-Server endpoint — see
[Authentication](#authentication)) or via `m.login.application_service`
(above). There is no separate Application Service *HTTP API* exposed by
Bicerin (i.e. no `/_matrix/app/*` inbound endpoints) — Bicerin is the
homeserver side; it's Bicerin that calls *out* to the bridge:

- **Startup registration**: every path in `appservices.registrations`
  (config) plus `BICERIN_APPSERVICE_REGISTRATIONS` (env, comma-separated) is
  parsed as a `registration.yaml` and upserted into `appservices`.
- **Outbound delivery**: after every event is persisted, interested
  appservices (matched by sender/room/member namespaces —
  `bicerin_events::appservice_dispatch`) get a row appended to
  `appservice_transactions` keyed by `(appservice_id, transaction_id)`. A
  background loop in `bicerin-server` PUTs pending transactions to
  `{appservice.url}/_matrix/app/v1/transactions/{txnId}` with
  `Authorization: Bearer {hs_token}`, preserving per-appservice order,
  retrying with capped exponential backoff (2s up to 5 minutes), and dropping
  transactions after a bounded attempt cap. Registrations are validated at
  startup; removed registrations are deleted from the datastore. Delivered
  transaction and push payloads are pruned periodically.

See `TESTING.md` (private) for the full connect-a-bridge walkthrough.

## Compatibility and breaking changes

Review these before upgrading an existing deployment or downstream service:

- **Configuration is validated and fails closed.** Passing `--config` with a
  missing file now fails. Unknown config fields, unknown database backends,
  duplicate `server.server_name`/`matrix.server_name` that differ, and any
  S3 media setting fail startup. Empty/whitespace secrets become unset. The
  default bind changed from `0.0.0.0:8448` to `127.0.0.1:8448`. A reverse
  proxy on another host needs an explicit `server.bind`.
- **Rate limiting changed.** Sensitive routes use separate limits; responses
  include `Retry-After` and `retry_after_ms`. `X-Forwarded-For` is trusted
  only from `rate_limiting.trusted_proxies` (empty by default); behind a proxy
  without configuring it, all clients appear as the proxy address.
- **Push delivery is restricted by default.** `[push] allow_private_gateways`
  defaults to `false`: pushers whose gateway URL resolves to loopback,
  private, link-local, multicast, or unspecified addresses are rejected.
  Existing deployments using a local push gateway must set it to `true`
  explicitly. Pushers are HTTP-only; deliveries stop after
  `push.max_attempts` (default 10).
- **Authenticated media and metrics.** Legacy `/_matrix/media/v3/download` and
  `/_matrix/media/v3/config` now require an access token (use the
  `/_matrix/client/v1/media/*` routes).
  `/_bicerin/metrics` now requires the admin token; `/_bicerin/health` stays
  public. `/_bicerin/admin/*` routes are unavailable unless `admin.api_token`
  is set.
- **Stricter account security and UIA.** Passwords must be 8-256 characters.
  Registration requires a valid stored `m.login.dummy` UIA session. Password
  change, deactivation, single/bulk device deletion, and the first
  cross-signing key upload require a password UIA session (appservices are
  exempt where documented). Client login/registration reject device ID
  `APPSERVICE`; appservice status uses an explicit server-side flag.
- **Logout cleans up devices.** `/logout` deletes the current device, its E2EE
  keys, pending to-device messages, and its WebSockets; `/logout/all` does the
  same for all devices. Clients that expect keys to survive a logout must
  re-upload them after logging in again.
- **WebSocket limits.** Connections are capped per user, receive periodic
  pings/idle timeouts, and are closed when the session is revoked,
  deactivated, or logged out.
- **Stricter event and room validation.** Core state event types are rejected
  on `/send`; event types are restricted to ASCII letters, digits, `._-`;
  event content is capped at 256 KiB; invalid room versions, presets,
  visibility, `initial_state`, remote invites, invalid relations, unknown
  aliases, and redaction/power-level violations return Matrix errors instead
  of being silently ignored or stored. First-event stream ordering is
  serialized; downstream code that relied on lenient acceptance may need to
  adjust payloads.
- **Appservice changes.** Registrations are validated at startup and stale
  registrations are removed. Transaction IDs are keyed per appservice and
  delivery is ordered per appservice; transactions are dropped after bounded
  retries. `m.login.application_service` and identity-asserted calls reject
  deactivated targets.
- **Shared-secret registration.** Enabled only when
  `matrix.registration_shared_secret` is set. The
  `/_bicerin/admin/register/nonce` and `/_bicerin/admin/register` endpoints are
  protected by that shared secret (HMAC with a bounded, single-use nonce), not
  by `admin.api_token`; other `/_bicerin/admin/*` routes require the admin
  token. Empty secrets disable the flow. `admin=true` is rejected because
  Bicerin has no admin user role.
- **Multiple instances are not supported.** Stream-ID reservation,
  revocation caches, WebSocket registries, UIA sessions, and `/sync` wakeups
  are process-local. Run one process per database until shared coordination
  and user sharding exist.

## Known limitations

This list intentionally overlaps with `BICERIN_MATRIX_API.md`; see that file
for the authoritative endpoint-by-endpoint table. Architecturally worth
calling out here:

- **Single-instance only.** Stream reservation uses a process-wide lock; `/sync`
  wakeups, token caches, UIA sessions, and WebSocket registries are in-memory.
  Redis is reserved but unused. Horizontal scaling needs a shared lock and
  user sharding.
- **MongoDB standalone is not fully atomic across documents.** Best-effort
  transactions fall back to sequential writes for redaction/relation/room
  cleanup when the deployment does not support transactions.
- **No federation**, by design — this will never change.
- **Media** has no thumbnails, no S3 backend, and no object-storage/CDN mode.
- **Sync history** for left rooms and state snapshots uses the available
  event log; full historical state reconstruction at arbitrary points is
  limited.
- **No horizontal scaling or sharding**; single tenant per process/database.
- **Bridge convenience APIs** (`/thirdparty/*`, Intent API helpers) and
  full-text search, threads, and Spaces are not implemented.
- **Push** has `/notifications` (unread events matching push rules with offset
  pagination); rules and gateway delivery exist, but some advanced Matrix
  push-rule conditions/actions remain simpler than Synapse.
- **Tracing** is structured logs plus Prometheus metrics; no OpenTelemetry
  export.

## Walkthrough: register, create a room, send a message

Assumes `BICERIN__MATRIX__REGISTRATION_ENABLED=true` and the server running
on `localhost:8448`.

```powershell
$base = "http://localhost:8448/_matrix/client/v3"

# 1. Register (dummy UIA: first call returns 401 with a session id)
$reg = @{ username = "alice"; password = "correct horse battery staple" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$base/register" -Body $reg -ContentType "application/json"
# -> 401 with { flows, params, session }
$session = "<session from the 401 response body>"

$reg2 = @{ username = "alice"; password = "correct horse battery staple"; auth = @{ type = "m.login.dummy"; session = $session } } | ConvertTo-Json
$account = Invoke-RestMethod -Method Post -Uri "$base/register" -Body $reg2 -ContentType "application/json"
$token = $account.access_token

# 2. Create a room
$headers = @{ Authorization = "Bearer $token" }
$room = Invoke-RestMethod -Method Post -Uri "$base/createRoom" -Headers $headers `
  -Body (@{ name = "Test Room"; preset = "private_chat" } | ConvertTo-Json) -ContentType "application/json"
$roomId = $room.room_id

# 3. Send a message
$txn = [guid]::NewGuid().ToString("N")
Invoke-RestMethod -Method Put -Uri "$base/rooms/$([uri]::EscapeDataString($roomId))/send/m.room.message/$txn" `
  -Headers $headers -Body (@{ msgtype = "m.text"; body = "hello, bicerin" } | ConvertTo-Json) -ContentType "application/json"

# 4. Sync
Invoke-RestMethod -Method Get -Uri "$base/sync" -Headers $headers
```
