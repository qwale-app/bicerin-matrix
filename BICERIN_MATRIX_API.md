# Bicerin Matrix API Conformance

This tracks which parts of the [Matrix Client-Server API](https://spec.matrix.org/v1.19/client-server-api/)
Bicerin implements, per the phased rollout in `designplan.txt` (`#90`-`#94`,
`#133`-`#134`). Bicerin is a single-tenant, unfederated homeserver; **no
Server-Server (federation) API is implemented or planned.**

Legend: ✅ implemented · 🟡 partially implemented (see notes) · ❌ not implemented yet.

## Discovery / versions

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET /_matrix/client/versions` | ✅ | Advertises supported spec versions and `com.bicerin.*` flags. |
| `GET /.well-known/matrix/client` | ✅ | Uses configured `server.public_url`. |
| `GET /.well-known/matrix/support` | ❌ | |

## Authentication and account

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET /_matrix/client/v3/login` | ✅ | Advertises `m.login.password` and `m.login.application_service`. |
| `POST /_matrix/client/v3/login` | 🟡 | Password and appservice login. Appservice login requires `as_token`, validates namespace ownership, rejects deactivated users, and auto-creates owned ghosts. No SSO or token-only login. |
| `POST /_matrix/client/v3/logout` | ✅ | Deletes current device, its tokens, keys, to-device messages, and WebSockets. |
| `POST /_matrix/client/v3/logout/all` | ✅ | Cleans up all devices/keys/tokens/to-device messages for the user. |
| `POST /_matrix/client/v3/refresh` | ✅ | Login and registration return a 30-day rotating refresh token; access tokens do not expire automatically. Refresh tokens are single-use, stored hashed, and revoked on logout/device deletion/deactivation/password logout. |
| `POST /_matrix/client/v3/register` | 🟡 | Public signup uses a stored `m.login.dummy` UIA session (5-minute TTL); passwords must be 8-256 characters. `m.login.application_service` ghost provisioning bypasses UIA and `registration_enabled`. Guest signup supported when `guest_access_enabled`. No recaptcha/email/msisdn/terms stages. Rejects reserved device ID `APPSERVICE`. |
| `GET /_matrix/client/v3/register/available` | ✅ | Datastore errors return `500`, not "available". |
| `GET /_matrix/client/v3/account/whoami` | ✅ | Includes user/device IDs; appservice identity assertion is explicit. |
| `POST /_matrix/client/v3/account/password` | ✅ | Password UIA (appservices exempt), 8-256 character policy, optional `logout_devices` (default true). |
| `POST /_matrix/client/v3/account/deactivate` | ✅ | Password UIA; revokes tokens, removes devices/keys/pushers/to-device state, leaves rooms, disconnects WebSockets. |
| OAuth 2.0 API | ❌ | Legacy Client-Server API only. |

UIA notes: password UIA challenges return `401` with `flows`, `session`, and
`params`. Registration uses dummy UIA; password change, deactivation, device
deletion, bulk device deletion, and first cross-signing key upload use
`m.login.password`. UIA sessions are process-local, bounded, and expire after
5 minutes.

## Profile, devices, and capabilities

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET/PUT /_matrix/client/v3/profile/{userId}[/displayname\|/avatar_url]` | ✅ | Profile updates propagate `m.room.member` events to joined rooms. |
| `GET /_matrix/client/v3/devices` | ✅ | |
| `GET/PUT/DELETE /_matrix/client/v3/devices/{deviceId}` | ✅ | Delete requires password UIA (optional JSON `auth`), returns `404` for unknown devices, and deletes keys/to-device queue. |
| `POST /_matrix/client/v3/delete_devices` | ✅ | Password UIA; bulk device deletion with associated cleanup. |
| `GET /_matrix/client/v3/capabilities` | 🟡 | Reports configured default room version and room versions 1-11; not all Matrix capability fields are populated. |

## Rooms

| Endpoint | Status | Notes |
| --- | --- | --- |
| `POST /_matrix/client/v3/createRoom` | 🟡 | Validates room version (1-11), preset, visibility, `initial_state`, and power-level override. Applies spec creation order, presets (`join_rules`, `history_visibility`, `guest_access`), trusted-private-chat power levels, name/topic precedence, and local-only invites. Creates the room before its alias and returns invite/alias errors. Remote invitees are rejected (unfederated). |
| `POST /_matrix/client/v3/join/{roomIdOrAlias}` | ✅ | Resolves local room aliases through the room directory; room IDs work directly. Remote room IDs are not supported (unfederated). |
| `POST /_matrix/client/v3/rooms/{roomId}/join` | ✅ | Stream-ordered state updates; profile copied into member event. |
| `POST /_matrix/client/v3/rooms/{roomId}/leave` | ✅ | |
| `POST /_matrix/client/v3/rooms/{roomId}/invite` | ✅ | Local users only; `is_direct` supported; validates target and power levels. |
| `POST /_matrix/client/v3/rooms/{roomId}/kick` \| `/ban` \| `/unban` | ✅ | Power-level enforced; unban requires only the ban level. |
| `POST /_matrix/client/v3/rooms/{roomId}/forget` | ✅ | Forgets a left/banned membership. |
| `GET /_matrix/client/v3/joined_rooms` | ✅ | |
| `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}` | ✅ | Membership and power-level checks; core state event types rejected; event type restricted to ASCII letters/digits/`._-`; content capped at 256 KiB; relation parent validated in-room; atomic transaction-ID claim and stream reservation. |
| `GET /_matrix/client/v3/rooms/{roomId}/event/{eventId}` | ✅ | Authenticated room read access. |
| `GET/PUT /_matrix/client/v3/rooms/{roomId}/state[...]` | ✅ | Auth and room read access required; PUT checks membership/power levels and validates state. |
| `GET /_matrix/client/v3/rooms/{roomId}/messages` | ✅ | `from`, `to`, `dir`, `limit`, and inline/named filter supported. |
| `GET /_matrix/client/v3/rooms/{roomId}/members` | ✅ | Supports membership/not-membership filters and basic `at`; joined members endpoint also available. |
| `GET /_matrix/client/v3/rooms/{roomId}/context/{eventId}` | ✅ | |
| `GET /_matrix/client/v1/rooms/{roomId}/relations/{eventId}[/{relType}[/{eventType}]]` | ✅ | Supports pagination (`from`, `to`, `limit`, `dir`), sorted by child timestamp. |
| `PUT /_matrix/client/v3/rooms/{roomId}/redact/{eventId}/{txnId}` | ✅ | Room-version redaction algorithm; updates event, state projection, member profile fields, and room name/topic/alias as applicable; idempotent via transaction claim. |
| Room aliases (`/directory/room/{alias}`) | ✅ | Format and local-server validation; membership/power checks; alias conflict handling; storage-backed lookup. |
| Room visibility (`/directory/list/room/{roomId}`) | ✅ | Membership/power checks and `404` for unknown rooms. |
| `GET /_matrix/client/v3/publicRooms` | 🟡 | Unauthenticated; paginated and computes `world_readable`/`guest_can_join` from room state and a real `total_room_count_estimate`. |
| Power-level enforcement | ✅ | Applied to send/state/invite/kick/ban/unban/redaction and several room operations. Default power levels are derived from spec rules when no `m.room.power_levels` exists. |

## Sync, presence, and ephemeral events

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET /_matrix/client/v3/sync` | 🟡 | Incremental/initial timeline and state for joined rooms, left-room bound at leave/ban stream position, state on join/limited/`full_state`, summaries, unread counts excluding edits/redactions, presence bounded by `next_batch`, device lists, to-device messages. Long-poll uses an in-process broadcast bus and validates token ranges. Invite/leave sections and historical limits are partial. |
| Named filters (`/user/{userId}/filter`) | 🟡 | Create/get implemented; sync applies event/state filters, senders/not-senders, wildcard matching, lazy-load members, `include_leave`, and validates `event_format`. Filter listing/deletion not implemented. |
| Room tags (`/user/{userId}/rooms/{roomId}/tags[/{tag}]`) | ✅ | GET list, PUT/DELETE tag stored in `m.tag` room account data; self-user and joined-room checks; validates tag names and finite order. |
| `PUT /_matrix/client/v3/rooms/{roomId}/typing/{userId}` | ✅ | Typing expiry and sync ephemeral delivery. |
| `POST /_matrix/client/v3/rooms/{roomId}/receipt/{receiptType}/{eventId}` | ✅ | `m.read`, `m.read.private`, and `m.fully_read`; optional thread ID; event/room validation. |
| `POST /_matrix/client/v3/rooms/{roomId}/read_markers` | ✅ | Validates room/event IDs; stream-ordered account data/receipt writes. |
| `GET/PUT /_matrix/client/v3/presence/{userId}/status` | ✅ | Self or shared-room visibility; offline defaults; shared-room check via storage. |

## End-to-end encryption

Bicerin stores key material opaquely and never decrypts message content.

| Endpoint | Status | Notes |
| --- | --- | --- |
| `POST /_matrix/client/v3/keys/upload` | ✅ | Device keys, one-time keys, fallback keys. Validates all input before writes; caps at 100 one-time and 100 fallback keys per request; atomically records device changes; returns `unused_fallback_key_types` as an algorithm array. |
| `POST /_matrix/client/v3/keys/query` | ✅ | Batched/capped; empty device list means all devices. |
| `POST /_matrix/client/v3/keys/claim` | ✅ | Race-safe one-shot claim using exact algorithm-prefix matching; request caps. |
| `GET /_matrix/client/v3/keys/changes` | ✅ | Device-list changes since `from`/`to`; own-user changes included; bounded result. |
| `POST /_matrix/client/v3/keys/device_signing/upload` | ✅ | Cross-signing keys with key-ID/signature validation and validate-before-write atomicity. First upload requires password UIA; appservices exempt; idempotent replay handled. |
| `POST /_matrix/client/v3/keys/signatures/upload` | ✅ | Validates canonical-JSON signatures and target key IDs; rejects mismatches; records device changes. |
| `/room_keys/version`, `/room_keys/version/{version}`, `/room_keys/keys[/{roomId}[/{sessionId}]]` | ✅ | Server-side key backup with full pre-write validation, version/etag conflict handling, atomic backup-session upserts, and deletion. |
| `PUT /_matrix/client/v3/sendToDevice/{eventType}/{txnId}` | ✅ | Non-appservice senders require a shared room with each target; caps users/devices; one stream position per batch; transaction-ID idempotency; to-device messages are removed after delivery. |

## Pushers and push rules

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET /_matrix/client/v3/pushers`, `POST /_matrix/client/v3/pushers/set` | ✅ | HTTP pushers only; URL validated at set time and delivery time against SSRF policy; `push_allow_private_gateways` defaults false. |
| `GET/PUT/DELETE /_matrix/client/v3/pushrules[...]` | ✅ | Default + custom rules/overrides, enabled/actions, and `put_push_rule`/`delete_push_rule`; default rules include master/suppress/notices/invite/member/display/mention/message/encrypted/one-to-one; supports `event_match`, `contains_display_name`, `room_member_count`, `event_property_is`, `event_property_contains`, `sender_notification_permission`, and `set_tweak` (sound/highlight). |
| `GET /_matrix/client/v3/notifications` | ✅ | Unread events matching the user's push rules across joined rooms; offset pagination (`from`/`limit`, max 100), excludes own events, edits, and redacted events. |
| Push gateway delivery worker | ✅ | Includes `m.room.encrypted`; redirects disabled; URL/DNS private-IP validation; bounded attempts (`push.max_attempts`, default 10); delivered/old payload pruning. |

## Media

| Endpoint | Status | Notes |
| --- | --- | --- |
| `POST /_matrix/media/v3/upload` | ✅ | Auth required; streamed to temporary file with size limit enforced during read; SHA-256 checked; atomic move; orphan cleanup on DB error. Local disk only. |
| `GET /_matrix/client/v1/media/download/{serverName}/{mediaId}[/{fileName}]` | ✅ | Auth required; streamed response; single-range `Range` (`206`/`416`), `HEAD`, safe storage-key validation. |
| `GET /_matrix/media/v3/download/{serverName}/{mediaId}` | ✅ | Legacy alias, now authenticated. |
| `GET /_matrix/client/v1/media/config`, `GET /_matrix/media/v3/config` | ✅ | Auth required; reports configured `m.upload.size`. |
| Thumbnails | ❌ | Returns an unsupported/not-found Matrix error. |
| S3 backend | ❌ | Rejected at config validation; local backend only. |

## Admin, health, and metrics

| Endpoint | Status | Notes |
| --- | --- | --- |
| `GET /_bicerin/health` | ✅ | Public liveness/readiness check; pings the datastore, returns 200/503 with version. |
| `GET /_bicerin/metrics` | ✅ | Requires `AdminAuth` (admin token); Prometheus format. |
| `GET /_bicerin/admin/stats` | ✅ | Admin token required. |
| `GET /_bicerin/admin/users` | ✅ | Admin token; paginated with `limit` (1-200, default 50) and `from` offset token; returns `next_token` when more exist. |
| `POST /_bicerin/admin/users/{userId}/deactivate` | ✅ | Admin token; full account cleanup (tokens, devices, keys, pushers, to-device, rooms, WebSockets). |
| `DELETE /_bicerin/admin/rooms/{roomId}` | ✅ | Admin token; deletes room data, notifies sync, disconnects room members, cleans room-scoped records. |
| `GET /_bicerin/admin/register/nonce`, `POST /_bicerin/admin/register` | ✅ | Shared-secret registration, enabled only when `matrix.registration_shared_secret` is set; protected by the shared-secret HMAC/nonce flow rather than `admin.api_token`. Bounded nonce store, nonce validated before consumption, trimmed secret, rejects `admin=true`, enforces password policy. |

## Application services / bridges

Implemented: registration ingestion (`appservices.registrations` config /
`BICERIN_APPSERVICE_REGISTRATIONS` env var, loaded at startup and reconciled
against the database), namespace validation and cached regex matching, identity
assertion with ghost auto-vivification (`Authorization: Bearer <as_token>` +
`?user_id=`), `m.login.application_service` (both `/login` and `/register`),
composite-key outbound transaction queue, per-appservice ordered delivery with
retry/backoff and bounded attempts, outbound dispatch for encrypted events, and
removal of stale registrations.

Not implemented: the Intent API convenience layer (bridges call the normal
Client-Server API instead), inbound `/_matrix/app/v1/*` endpoints, explicit
batched transaction windowing beyond ordered draining, and `/thirdparty/*`
lookup endpoints.

## Explicitly out of scope

Per designplan.txt `#86`-`#87`, `#131`: Server-Server (federation) API,
federation signing/discovery, and all federation-only error/retry machinery.
Requests to `/_matrix/federation/*` are not routed and return 404.

## Compatibility and breaking changes for downstream services

- **Default bind is loopback** (`127.0.0.1:8448`). Set `server.bind` explicitly
  when clients connect directly.
- **Configuration fails closed**: missing explicit config file, unknown
  fields/backends, mismatched duplicate server names, and S3 settings now
  fail startup. Empty secrets become unset.
- **Metrics require admin token**; admin API is disabled without
  `admin.api_token`.
- **Legacy media endpoints require auth**; use `/_matrix/client/v1/media/*`.
- **UIA/password policy**: registration needs a dummy UIA session; password
  change/deactivation/device deletion/first cross-signing upload need password
  UIA; passwords are 8-256 characters; `APPSERVICE` device ID is reserved.
- **Logout deletes device keys and to-device messages** (and closes
  WebSockets). Clients must re-upload keys after logging in again.
- **Room/event validation is stricter**: core state types on `/send`, invalid
  event type characters, oversized content (>256 KiB), invalid room
  versions/presets/visibility/initial_state, remote invites, and bad relations
  are rejected.
- **Push gateways**: private/loopback gateways are blocked unless
  `push.allow_private_gateways = true`; pushers are HTTP-only; deliveries stop
  after `push.max_attempts`.
- **Appservice queue**: transactions are keyed by `(appservice_id,
  transaction_id)`, delivered in order per appservice, and dropped after
  bounded retries; removed registrations are deleted at startup.
- **Rate limiting** uses route classes, returns `Retry-After` /
  `retry_after_ms`, and trusts `X-Forwarded-For` only from
  `rate_limiting.trusted_proxies`.
- **Single instance per database**: stream reservation, sync wakeups, token/UIA
  caches, and WebSocket registries are process-local.
- **MongoDB standalone** falls back to non-transactional multi-document writes
  for a few operations (redaction, relation insertion, room cleanup).
