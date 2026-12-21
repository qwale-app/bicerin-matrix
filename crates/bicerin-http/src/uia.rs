use crate::{extract::AuthUser, state::AppState};
use bicerin_error::{BicerinError, BicerinResult};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const UIA_TTL: Duration = Duration::from_secs(5 * 60);
const MAX_SESSIONS: usize = 10_000;

#[derive(Clone)]
struct Session {
    scope: String,
    created_at: Instant,
}

fn sessions() -> &'static Mutex<HashMap<String, Session>> {
    static SESSIONS: OnceLock<Mutex<HashMap<String, Session>>> = OnceLock::new();
    SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn prune_sessions(map: &mut HashMap<String, Session>, now: Instant) {
    map.retain(|_, session| now.duration_since(session.created_at) < UIA_TTL);
    // Bound memory even under a flood of fresh challenges.
    while map.len() > MAX_SESSIONS {
        if let Some(oldest) = map
            .iter()
            .min_by_key(|(_, session)| session.created_at)
            .map(|(id, _)| id.clone())
        {
            map.remove(&oldest);
        } else {
            break;
        }
    }
}

/// Issues a single-stage `m.login.password` challenge tied to a user ID.
pub fn password_challenge(user_id: &str) -> BicerinError {
    let session = uuid::Uuid::new_v4().simple().to_string();
    let now = Instant::now();
    let mut map = sessions().lock().expect("UIA session lock poisoned");
    prune_sessions(&mut map, now);
    map.insert(
        session.clone(),
        Session {
            scope: format!("password:{user_id}"),
            created_at: now,
        },
    );
    BicerinError::UiaRequired(json!({
        "flows": [{ "stages": ["m.login.password"] }],
        "params": {},
        "session": session,
    }))
}

/// Validates a Matrix password UIA stage. Appservices are exempt. Missing,
/// expired, mismatched, or invalid auth returns a fresh 401 challenge.
pub async fn require_password(
    state: &AppState,
    user_id: &str,
    auth: Option<&Value>,
    is_appservice: bool,
) -> BicerinResult<()> {
    if is_appservice {
        return Ok(());
    }
    let Some(auth) = auth else {
        return Err(password_challenge(user_id));
    };
    if auth.get("type").and_then(Value::as_str) != Some("m.login.password") {
        return Err(password_challenge(user_id));
    }
    let Some(session_id) = auth.get("session").and_then(Value::as_str) else {
        return Err(password_challenge(user_id));
    };
    let valid_session = {
        let now = Instant::now();
        let mut map = sessions().lock().expect("UIA session lock poisoned");
        prune_sessions(&mut map, now);
        map.get(session_id).is_some_and(|session| {
            session.scope == format!("password:{user_id}")
                && now.duration_since(session.created_at) < UIA_TTL
        })
    };
    if !valid_session {
        return Err(password_challenge(user_id));
    }
    let Some(password) = auth.get("password").and_then(Value::as_str) else {
        return Err(password_challenge(user_id));
    };
    let identifier = auth
        .get("identifier")
        .and_then(|identifier| identifier.get("user"))
        .and_then(Value::as_str)
        .or_else(|| auth.get("user").and_then(Value::as_str));
    if let Some(identifier) = identifier {
        let matches = identifier == user_id
            || user_id
                .strip_prefix('@')
                .and_then(|rest| rest.split(':').next())
                == Some(identifier);
        if !matches {
            return Err(password_challenge(user_id));
        }
    }
    let record = match bicerin_storage::users::get_user(&state.pool, user_id).await {
        Ok(record) => record,
        Err(bicerin_storage::db::StorageError::NotFound) => {
            return Err(password_challenge(user_id))
        }
        Err(error) => return Err(BicerinError::Internal(error.to_string())),
    };
    if record.is_deactivated {
        return Err(BicerinError::MatrixError {
            errcode: "M_USER_DEACTIVATED".into(),
            error: "This account has been deactivated".into(),
        });
    }
    let Some(hash) = record.password_hash.as_deref() else {
        return Err(password_challenge(user_id));
    };
    let ok =
        bicerin_auth::password::verify_password_async(password.to_string(), hash.to_string()).await;
    if !ok {
        return Err(password_challenge(user_id));
    }
    // Single-stage flow: consume the session after success.
    sessions()
        .lock()
        .expect("UIA session lock poisoned")
        .remove(session_id);
    Ok(())
}

/// Password UIA helper for handlers that already authenticated the user and
/// hold an `AuthUser`.
pub async fn require_password_for_user(
    state: &AppState,
    user: &AuthUser,
    auth: Option<&Value>,
) -> BicerinResult<()> {
    require_password(state, &user.user_id, auth, user.is_appservice).await
}

/// Creates a `m.login.dummy` challenge for registration. The scope separates
/// different registration attempts (for example a username).
pub fn dummy_challenge(scope: &str) -> BicerinError {
    let session = uuid::Uuid::new_v4().simple().to_string();
    let now = Instant::now();
    let mut map = sessions().lock().expect("UIA session lock poisoned");
    prune_sessions(&mut map, now);
    map.insert(
        session.clone(),
        Session {
            scope: format!("dummy:{scope}"),
            created_at: now,
        },
    );
    BicerinError::UiaRequired(json!({
        "flows": [{ "stages": ["m.login.dummy"] }],
        "params": {},
        "session": session,
    }))
}

/// Consumes a dummy UIA session when the client supplied the matching session.
pub fn check_dummy(scope: &str, session: Option<&str>) -> bool {
    let Some(session) = session else {
        return false;
    };
    let now = Instant::now();
    let mut map = sessions().lock().expect("UIA session lock poisoned");
    prune_sessions(&mut map, now);
    match map.get(session) {
        Some(entry)
            if entry.scope == format!("dummy:{scope}")
                && now.duration_since(entry.created_at) < UIA_TTL =>
        {
            map.remove(session);
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{check_dummy, dummy_challenge};

    #[test]
    fn dummy_session_is_scoped_and_single_use() {
        let challenge = dummy_challenge("alice");
        let body = match challenge {
            bicerin_error::BicerinError::UiaRequired(body) => body,
            _ => panic!("expected UIA challenge"),
        };
        let session = body["session"].as_str().expect("session").to_string();
        assert!(!check_dummy("bob", Some(&session)));
        assert!(check_dummy("alice", Some(&session)));
        assert!(!check_dummy("alice", Some(&session)));
    }
}
