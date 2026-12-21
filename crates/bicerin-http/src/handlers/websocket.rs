use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use bicerin_sync::subscriptions::RoomUpdate;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

const MAX_CONNECTIONS_PER_USER: usize = 8;
const PING_INTERVAL: Duration = Duration::from_secs(30);
const IDLE_TIMEOUT: Duration = Duration::from_secs(90);
const REVALIDATE_INTERVAL: Duration = Duration::from_secs(30);
/// Coalesce bursts of room updates (e.g. bridge backfill) into fewer `/sync` frames.
const SYNC_COALESCE_DEBOUNCE: Duration = Duration::from_millis(80);
const SYNC_COALESCE_MAX_WAIT: Duration = Duration::from_millis(400);

/// A Bicerin extension that streams normal `/sync` responses over a WebSocket.
#[derive(Debug, Deserialize, Default)]
pub struct SocketQuery {
    pub since: Option<String>,
}

#[derive(Clone, Debug)]
struct Revocation {
    user_id: String,
    device_id: Option<String>,
}

fn revocation_channel() -> &'static broadcast::Sender<Revocation> {
    static SENDER: OnceLock<broadcast::Sender<Revocation>> = OnceLock::new();
    SENDER.get_or_init(|| broadcast::channel(1024).0)
}

fn connections() -> &'static Mutex<HashMap<String, usize>> {
    static CONNECTIONS: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();
    CONNECTIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

struct ConnectionGuard {
    user_id: String,
}

impl ConnectionGuard {
    fn acquire(user_id: &str) -> Option<Self> {
        let mut map = connections().lock().expect("connection lock poisoned");
        let count = map.entry(user_id.to_string()).or_insert(0);
        if *count >= MAX_CONNECTIONS_PER_USER {
            return None;
        }
        *count += 1;
        Some(Self {
            user_id: user_id.to_string(),
        })
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = connections().lock() {
            if let Some(count) = map.get_mut(&self.user_id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    map.remove(&self.user_id);
                }
            }
        }
    }
}

/// Closes every open WebSocket for a user (deactivation, logout-all).
pub fn revoke_user(user_id: &str) {
    let _ = revocation_channel().send(Revocation {
        user_id: user_id.to_string(),
        device_id: None,
    });
}

/// Closes every open WebSocket bound to one device.
pub fn revoke_device(user_id: &str, device_id: &str) {
    let _ = revocation_channel().send(Revocation {
        user_id: user_id.to_string(),
        device_id: Some(device_id.to_string()),
    });
}

pub async fn sync_socket(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<SocketQuery>,
    websocket: WebSocketUpgrade,
) -> Response {
    let Some(guard) = ConnectionGuard::acquire(&user.user_id) else {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "errcode": "M_LIMIT_EXCEEDED",
                "error": "Too many WebSocket connections for this user",
                "retry_after_ms": 1000
            })),
        )
            .into_response();
    };
    websocket.on_upgrade(move |socket| run_socket(socket, state, user, query.since, guard))
}

async fn run_socket(
    mut socket: WebSocket,
    state: AppState,
    user: AuthUser,
    mut since: Option<String>,
    _guard: ConnectionGuard,
) {
    let mut updates = state.sync_bus.subscribe();
    let mut revocations = revocation_channel().subscribe();
    let mut room_ids = joined_room_ids(&state, &user.user_id).await;
    let mut last_activity = Instant::now();
    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut revalidate = tokio::time::interval(REVALIDATE_INTERVAL);
    revalidate.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    if !send_sync(&mut socket, &state, &user, &mut since).await {
        return;
    }

    let mut pending_since: Option<Instant> = None;
    let mut flush_deadline: Option<Instant> = None;

    loop {
        let coalesce_wait =
            flush_deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        tokio::select! {
            _ = async {
                if let Some(wait) = coalesce_wait {
                    tokio::time::sleep(wait).await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if flush_deadline.is_some() => {
                pending_since = None;
                flush_deadline = None;
                if !send_sync(&mut socket, &state, &user, &mut since).await {
                    return;
                }
                room_ids = joined_room_ids(&state, &user.user_id).await;
            },
            update = updates.recv() => {
                let should_sync = match update {
                    Ok(update) if update_is_relevant(&update, &user.user_id, &room_ids) => true,
                    // Invites, kicks and bans arrive for rooms we aren't joined to.
                    Ok(update) if update.user_id.is_none() && !update.room_id.is_empty() => {
                        bicerin_storage::rooms::get_room_member(
                            &state.pool,
                            &update.room_id,
                            &user.user_id,
                        )
                        .await
                        .is_ok_and(|member| member.stream_id == update.stream_id)
                    }
                    Ok(_) => false,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => true,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                };
                if should_sync {
                    let now = Instant::now();
                    let first = *pending_since.get_or_insert(now);
                    let max_deadline = first + SYNC_COALESCE_MAX_WAIT;
                    flush_deadline = Some((now + SYNC_COALESCE_DEBOUNCE).min(max_deadline));
                    if now >= max_deadline {
                        pending_since = None;
                        flush_deadline = None;
                        if !send_sync(&mut socket, &state, &user, &mut since).await {
                            return;
                        }
                        room_ids = joined_room_ids(&state, &user.user_id).await;
                    }
                }
            },
            revocation = revocations.recv() => {
                match revocation {
                    Ok(revocation) if revocation.user_id == user.user_id
                        && revocation.device_id.as_deref().is_none_or(|device| device == user.device_id) => {
                        let _ = socket.send(Message::Close(None)).await;
                        return;
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !revalidate_session(&state, &user).await {
                            let _ = socket.send(Message::Close(None)).await;
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            },
            _ = revalidate.tick() => {
                if !revalidate_session(&state, &user).await {
                    let payload = serde_json::json!({
                        "errcode": "M_UNKNOWN_TOKEN",
                        "error": "Session is no longer valid"
                    });
                    let _ = socket.send(Message::Text(payload.to_string())).await;
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                }
            },
            _ = ping.tick() => {
                if last_activity.elapsed() >= IDLE_TIMEOUT {
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                }
                if socket.send(Message::Ping(b"bicerin".to_vec())).await.is_err() {
                    return;
                }
            },
            message = socket.recv() => match message {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(Message::Ping(payload))) => {
                    last_activity = Instant::now();
                    if socket.send(Message::Pong(payload)).await.is_err() {
                        return;
                    }
                }
                Some(Ok(_)) => {
                    last_activity = Instant::now();
                }
            }
        }
    }
}

/// Checks the token still exists, has not expired, and the user is not
/// deactivated. Appservice identity assertions are stateless, so only the
/// appservice token itself is checked at connection time.
async fn revalidate_session(state: &AppState, user: &AuthUser) -> bool {
    if user.is_appservice {
        return true;
    }
    let hash = bicerin_types::auth::hash_access_token(&user.access_token).to_string();
    let Ok(token) = bicerin_storage::users::get_access_token(&state.pool, &hash).await else {
        return false;
    };
    if token.user_id != user.user_id || token.device_id != user.device_id {
        return false;
    }
    if token
        .expires_at
        .is_some_and(|expires_at| expires_at < chrono::Utc::now())
    {
        return false;
    }
    bicerin_storage::users::get_user(&state.pool, &user.user_id)
        .await
        .is_ok_and(|record| !record.is_deactivated)
}

async fn send_sync(
    socket: &mut WebSocket,
    state: &AppState,
    user: &AuthUser,
    since: &mut Option<String>,
) -> bool {
    let response = match state
        .sync
        .sync(&user.user_id, &user.device_id, since.clone(), 0, None)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(error = %error, user_id = %user.user_id, "WebSocket sync failed");
            let payload = serde_json::json!({
                "errcode": "M_UNKNOWN",
                "error": "Failed to sync"
            });
            let _ = socket.send(Message::Text(payload.to_string())).await;
            return false;
        }
    };

    since.replace(response.next_batch.clone());
    match serde_json::to_string(&response) {
        Ok(payload) => socket.send(Message::Text(payload)).await.is_ok(),
        Err(error) => {
            tracing::warn!(error = %error, "failed to serialize WebSocket sync response");
            false
        }
    }
}

async fn joined_room_ids(state: &AppState, user_id: &str) -> HashSet<String> {
    match bicerin_storage::rooms::get_joined_rooms(&state.pool, user_id).await {
        Ok(room_ids) => room_ids.into_iter().collect(),
        Err(error) => {
            tracing::warn!(error = %error, user_id, "failed to refresh WebSocket room subscription set");
            HashSet::new()
        }
    }
}

fn update_is_relevant(update: &RoomUpdate, user_id: &str, room_ids: &HashSet<String>) -> bool {
    update.user_id.as_deref() == Some(user_id)
        || (update.user_id.is_none()
            && (update.room_id.is_empty() || room_ids.contains(&update.room_id)))
}

#[cfg(test)]
mod tests {
    use super::{
        revoke_device, revoke_user, update_is_relevant, ConnectionGuard, MAX_CONNECTIONS_PER_USER,
    };
    use bicerin_sync::subscriptions::RoomUpdate;
    use std::collections::HashSet;

    #[test]
    fn only_user_global_or_joined_room_updates_are_streamed() {
        let rooms = HashSet::from(["!joined:example.test".to_string()]);
        assert!(update_is_relevant(
            &RoomUpdate {
                room_id: "!joined:example.test".into(),
                stream_id: 1,
                user_id: None
            },
            "@alice:example.test",
            &rooms
        ));
        assert!(update_is_relevant(
            &RoomUpdate {
                room_id: String::new(),
                stream_id: 1,
                user_id: Some("@alice:example.test".into())
            },
            "@alice:example.test",
            &rooms
        ));
        assert!(!update_is_relevant(
            &RoomUpdate {
                room_id: "!other:example.test".into(),
                stream_id: 1,
                user_id: None
            },
            "@alice:example.test",
            &rooms
        ));
    }

    #[test]
    fn connection_limit_is_per_user_and_released_on_drop() {
        let user = "@connection-limit-test:example.test";
        let guards: Vec<_> = (0..MAX_CONNECTIONS_PER_USER)
            .map(|_| ConnectionGuard::acquire(user).expect("connection slot"))
            .collect();
        assert!(ConnectionGuard::acquire(user).is_none());
        drop(guards);
        assert!(ConnectionGuard::acquire(user).is_some());
        revoke_user(user);
        revoke_device(user, "DEVICE");
    }
}
