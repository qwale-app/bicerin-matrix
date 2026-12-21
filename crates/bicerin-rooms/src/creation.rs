use crate::service::RoomService;
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::{db::StorageError, events::*, rooms::*};
use serde_json::{json, Value};

#[derive(Debug, serde::Deserialize)]
pub struct CreateRoomParams {
    pub creator: String,
    pub room_version: String,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub is_direct: bool,
    pub initial_state: Vec<InitialStateEvent>,
    pub invite: Vec<String>,
    pub preset: Option<String>,
    pub room_alias_name: Option<String>,
    pub power_level_content_override: Option<Value>,
    pub visibility: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
pub struct InitialStateEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub state_key: Option<String>,
    pub content: Value,
}

const SUPPORTED_ROOM_VERSIONS: &[&str] = &["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"];

struct Preset {
    join_rule: &'static str,
    history_visibility: &'static str,
    guest_access: &'static str,
    elevate_invitees: bool,
}

fn preset_for(name: Option<&str>) -> BicerinResult<Preset> {
    match name.unwrap_or("private_chat") {
        "private_chat" => Ok(Preset {
            join_rule: "invite",
            history_visibility: "shared",
            guest_access: "can_join",
            elevate_invitees: false,
        }),
        "trusted_private_chat" => Ok(Preset {
            join_rule: "invite",
            history_visibility: "shared",
            guest_access: "can_join",
            elevate_invitees: true,
        }),
        "public_chat" => Ok(Preset {
            join_rule: "public",
            history_visibility: "shared",
            guest_access: "forbidden",
            elevate_invitees: false,
        }),
        other => Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: format!("Unknown preset {other:?}"),
        }),
    }
}

fn validate_event_type(event_type: &str) -> BicerinResult<()> {
    if event_type.is_empty() || event_type.len() > 255 {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "initial_state event type has invalid length".into(),
        });
    }
    let valid = event_type
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "initial_state event type contains invalid characters".into(),
        });
    }
    Ok(())
}

fn requires_empty_state_key(event_type: &str) -> bool {
    matches!(
        event_type,
        "m.room.create"
            | "m.room.power_levels"
            | "m.room.join_rules"
            | "m.room.name"
            | "m.room.topic"
            | "m.room.avatar"
            | "m.room.canonical_alias"
            | "m.room.history_visibility"
            | "m.room.guest_access"
            | "m.room.encryption"
            | "m.room.tombstone"
            | "m.room.server_acl"
            | "m.room.pinned_events"
    )
}

fn validate_initial_state(
    state_event: &InitialStateEvent,
    creator: &str,
    default_power_levels: &Value,
) -> BicerinResult<String> {
    validate_event_type(&state_event.event_type)?;
    if matches!(
        state_event.event_type.as_str(),
        "m.room.create" | "m.room.member"
    ) {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "initial_state cannot contain m.room.create or m.room.member".into(),
        });
    }
    if !state_event.content.is_object() {
        return Err(BicerinError::MatrixError {
            errcode: "M_BAD_JSON".into(),
            error: "initial_state content must be a JSON object".into(),
        });
    }
    let state_key = state_event.state_key.clone().unwrap_or_default();
    if state_key.len() > 255 || state_key.chars().any(|c| c.is_control() || c == '\0') {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "initial_state state_key is invalid".into(),
        });
    }
    if state_key.starts_with('@') && state_key != creator {
        return Err(BicerinError::Forbidden);
    }
    if requires_empty_state_key(&state_event.event_type) && !state_key.is_empty() {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: format!("{} must use an empty state key", state_event.event_type),
        });
    }
    if state_event.event_type == "m.room.power_levels"
        && !crate::powerlevels::can_change_power_levels(
            default_power_levels,
            creator,
            &state_event.content,
        )
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "initial_state m.room.power_levels is invalid or grants excess power".into(),
        });
    }
    Ok(state_key)
}

fn validate_alias_localpart(alias: &str) -> BicerinResult<()> {
    if alias.is_empty()
        || alias.len() > 200
        || alias
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, ':' | '#' | '!' | '@'))
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_ROOM_STATE".to_string(),
            error: "Invalid room_alias_name".to_string(),
        });
    }
    Ok(())
}

fn validate_local_user_id(user_id: &str, server_name: &str) -> BicerinResult<()> {
    if !user_id.starts_with('@')
        || user_id.len() > 255
        || user_id.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "invalid user_id in invite list".into(),
        });
    }
    let Some((localpart, server)) = user_id[1..].split_once(':') else {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "invalid user_id in invite list".into(),
        });
    };
    if localpart.is_empty() || server != server_name {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "invite list accepts local user IDs only".into(),
        });
    }
    Ok(())
}

impl RoomService {
    /// Creates a room and its initial state events. Returns the room ID and the
    /// created events as `(event_id, stream_id)` in creation order.
    pub async fn create_room(
        &self,
        params: CreateRoomParams,
        server_name: &str,
    ) -> BicerinResult<(String, Vec<(String, i64)>)> {
        if !SUPPORTED_ROOM_VERSIONS.contains(&params.room_version.as_str()) {
            return Err(BicerinError::MatrixError {
                errcode: "M_UNSUPPORTED_ROOM_VERSION".to_string(),
                error: format!("Room version {} is not supported", params.room_version),
            });
        }
        let preset = preset_for(params.preset.as_deref())?;
        let visibility = match params.visibility.as_deref() {
            None => "private",
            Some("public") => "public",
            Some("private") => "private",
            Some(other) => {
                return Err(BicerinError::MatrixError {
                    errcode: "M_INVALID_PARAM".into(),
                    error: format!("Unknown visibility {other:?}"),
                });
            }
        };
        if let Some(alias) = &params.room_alias_name {
            validate_alias_localpart(alias)?;
        }
        for invitee in &params.invite {
            validate_local_user_id(invitee, server_name)?;
        }

        let room_id = format!(
            "!{}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            server_name
        );
        let now = chrono::Utc::now();
        let now_ts = now.timestamp_millis();
        let canonical_alias = params
            .room_alias_name
            .as_ref()
            .map(|local_alias| format!("#{}:{}", local_alias, server_name));

        let is_encrypted = params
            .initial_state
            .iter()
            .any(|s| s.event_type == "m.room.encryption");

        let (creator_display_name, creator_avatar_url) =
            match bicerin_storage::users::get_user(&self.store, &params.creator).await {
                Ok(user) => (user.display_name, user.avatar_url),
                Err(StorageError::NotFound) => (None, None),
                Err(error) => return Err(BicerinError::Internal(error.to_string())),
            };

        let room_record = RoomRecord {
            room_id: room_id.clone(),
            creator: params.creator.clone(),
            room_version: params.room_version.clone(),
            is_encrypted,
            is_direct: params.is_direct,
            name: params.name.clone(),
            topic: params.topic.clone(),
            canonical_alias: canonical_alias.clone(),
            visibility: visibility.to_string(),
            creation_ts: now_ts,
            created_at: now,
        };

        // Create the room row before aliases so PostgreSQL's foreign key is
        // satisfied. If a later step fails, remove the partially-created room.
        bicerin_storage::rooms::create_room(&self.store, &room_record)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let creation_result: BicerinResult<(String, Vec<(String, i64)>)> = async {
            if let Some(alias) = &canonical_alias {
                bicerin_storage::rooms::create_alias(&self.store, alias, &room_id, &params.creator)
                    .await
                    .map_err(|e| match e {
                        StorageError::Conflict(msg) => BicerinError::MatrixError {
                            errcode: "M_ROOM_IN_USE".to_string(),
                            error: msg,
                        },
                        other => BicerinError::Internal(other.to_string()),
                    })?;
            }

            let mut created: Vec<(String, i64)> = Vec::new();
            let mut depth = 1i64;

            // 1. m.room.create
            let creation_event_id = format!(
                "${}:{}",
                uuid::Uuid::new_v4().to_string().replace('-', ""),
                server_name
            );
            let creation_event = {
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let event = EventRecord {
                    event_id: creation_event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: "m.room.create".to_string(),
                    state_key: Some(String::new()),
                    room_version: params.room_version.clone(),
                    content: json!({
                        "creator": params.creator,
                        "room_version": params.room_version,
                        "m.federate": false
                    }),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![],
                    prev_events: vec![],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: "m.room.create".to_string(),
                        state_key: String::new(),
                        event_id: event.event_id.clone(),
                        content: event.content.clone(),
                        sender: event.sender.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                event
            };
            depth += 1;
            created.push((creation_event_id.clone(), creation_event.stream_id));

            // 2. Creator's join membership event
            let member_event_id = format!(
                "${}:{}",
                uuid::Uuid::new_v4().to_string().replace('-', ""),
                server_name
            );
            {
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let mut member_content = json!({"membership": "join"});
                if let Some(display_name) = &creator_display_name {
                    member_content["displayname"] = json!(display_name);
                }
                if let Some(avatar_url) = &creator_avatar_url {
                    member_content["avatar_url"] = json!(avatar_url);
                }
                let event = EventRecord {
                    event_id: member_event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: "m.room.member".to_string(),
                    state_key: Some(params.creator.clone()),
                    room_version: params.room_version.clone(),
                    content: member_content.clone(),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![creation_event_id.clone()],
                    prev_events: vec![creation_event_id.clone()],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_member(
                    &self.store,
                    &RoomMemberRecord {
                        room_id: room_id.clone(),
                        user_id: params.creator.clone(),
                        membership: "join".to_string(),
                        display_name: creator_display_name.clone(),
                        avatar_url: creator_avatar_url.clone(),
                        sender: params.creator.clone(),
                        event_id: member_event_id.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: "m.room.member".to_string(),
                        state_key: params.creator.clone(),
                        event_id: member_event_id.clone(),
                        content: member_content,
                        sender: params.creator.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                created.push((member_event_id.clone(), event.stream_id));
            }
            depth += 1;

            // 3. Default m.room.power_levels
            let mut users = serde_json::Map::new();
            users.insert(params.creator.clone(), json!(100));
            if preset.elevate_invitees {
                for invitee in &params.invite {
                    users.insert(invitee.clone(), json!(100));
                }
            }
            let power_levels_content = merge_power_level_override(
                json!({
                    "ban": 50,
                    "events": {},
                    "events_default": 0,
                    "invite": 0,
                    "kick": 50,
                    "notifications": {"room": 50},
                    "redact": 50,
                    "state_default": 50,
                    "users": Value::Object(users),
                    "users_default": 0
                }),
                params.power_level_content_override.as_ref(),
            );
            let power_levels_event_id = format!(
                "${}:{}",
                uuid::Uuid::new_v4().to_string().replace('-', ""),
                server_name
            );
            {
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let event = EventRecord {
                    event_id: power_levels_event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: "m.room.power_levels".to_string(),
                    state_key: Some(String::new()),
                    room_version: params.room_version.clone(),
                    content: power_levels_content.clone(),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![creation_event_id.clone()],
                    prev_events: vec![creation_event_id.clone()],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: "m.room.power_levels".to_string(),
                        state_key: String::new(),
                        event_id: power_levels_event_id.clone(),
                        content: power_levels_content.clone(),
                        sender: params.creator.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                created.push((power_levels_event_id.clone(), event.stream_id));
            }
            depth += 1;

            // 4. Canonical alias
            if let Some(alias) = &canonical_alias {
                let alias_event_id = format!(
                    "${}:{}",
                    uuid::Uuid::new_v4().to_string().replace('-', ""),
                    server_name
                );
                let alias_content = json!({"alias": alias});
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let event = EventRecord {
                    event_id: alias_event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: "m.room.canonical_alias".to_string(),
                    state_key: Some(String::new()),
                    room_version: params.room_version.clone(),
                    content: alias_content.clone(),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![creation_event_id.clone()],
                    prev_events: vec![creation_event_id.clone()],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: "m.room.canonical_alias".to_string(),
                        state_key: String::new(),
                        event_id: alias_event_id.clone(),
                        content: alias_content,
                        sender: params.creator.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                created.push((alias_event_id, event.stream_id));
                depth += 1;
            }

            // 5. Preset state events
            for (event_type, content) in [
                ("m.room.join_rules", json!({"join_rule": preset.join_rule})),
                (
                    "m.room.history_visibility",
                    json!({"history_visibility": preset.history_visibility}),
                ),
                (
                    "m.room.guest_access",
                    json!({"guest_access": preset.guest_access}),
                ),
            ] {
                let event_id = format!(
                    "${}:{}",
                    uuid::Uuid::new_v4().to_string().replace('-', ""),
                    server_name
                );
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let event = EventRecord {
                    event_id: event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: event_type.to_string(),
                    state_key: Some(String::new()),
                    room_version: params.room_version.clone(),
                    content: content.clone(),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![creation_event_id.clone()],
                    prev_events: vec![creation_event_id.clone()],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: event_type.to_string(),
                        state_key: String::new(),
                        event_id: event_id.clone(),
                        content,
                        sender: params.creator.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                created.push((event_id, event.stream_id));
                depth += 1;
            }

            // 6. Client `initial_state`, in request order.
            let mut initial_events: Vec<(InitialStateEvent, String)> = Vec::new();
            for state_event in params.initial_state {
                let state_key =
                    validate_initial_state(&state_event, &params.creator, &power_levels_content)?;
                initial_events.push((state_event, state_key));
            }
            // 7. Name and topic win over initial_state per the Matrix spec.
            if let Some(name) = &params.name {
                initial_events.push((
                    InitialStateEvent {
                        event_type: "m.room.name".to_string(),
                        state_key: Some(String::new()),
                        content: json!({"name": name}),
                    },
                    String::new(),
                ));
            }
            if let Some(topic) = &params.topic {
                initial_events.push((
                    InitialStateEvent {
                        event_type: "m.room.topic".to_string(),
                        state_key: Some(String::new()),
                        content: json!({"topic": topic}),
                    },
                    String::new(),
                ));
            }
            for (state_event, state_key) in initial_events {
                let event_id = format!(
                    "${}:{}",
                    uuid::Uuid::new_v4().to_string().replace('-', ""),
                    server_name
                );
                let reservation = reserve_stream_id(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                let event = EventRecord {
                    event_id: event_id.clone(),
                    room_id: room_id.clone(),
                    sender: params.creator.clone(),
                    stream_id: reservation.id(),
                    origin_server_ts: now_ts,
                    event_type: state_event.event_type.clone(),
                    state_key: Some(state_key.clone()),
                    room_version: params.room_version.clone(),
                    content: state_event.content.clone(),
                    unsigned: None,
                    redacts: None,
                    depth,
                    auth_events: vec![creation_event_id.clone()],
                    prev_events: vec![creation_event_id.clone()],
                    created_at: now,
                };
                insert_event_with_relation(&self.store, &event, None)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                upsert_room_state(
                    &self.store,
                    &RoomStateRecord {
                        room_id: room_id.clone(),
                        event_type: state_event.event_type,
                        state_key,
                        event_id: event_id.clone(),
                        content: state_event.content,
                        sender: params.creator.clone(),
                        stream_id: event.stream_id,
                        updated_at: now,
                    },
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
                created.push((event_id, event.stream_id));
                depth += 1;
            }

            Ok((room_id.clone(), created))
        }
        .await;

        match creation_result {
            Ok(result) => Ok(result),
            Err(error) => {
                // Best-effort cleanup of the half-created room and alias.
                let _ = bicerin_storage::prune::delete_rooms(
                    &self.store,
                    std::slice::from_ref(&room_id),
                )
                .await;
                Err(error)
            }
        }
    }
}

/// Shallow top-level merge of `power_level_content_override` into the
/// computed default power-levels content, per the Matrix `createRoom` spec.
fn merge_power_level_override(mut base: Value, override_content: Option<&Value>) -> Value {
    let Some(Value::Object(override_map)) = override_content else {
        return base;
    };
    if let Value::Object(base_map) = &mut base {
        for (key, value) in override_map {
            base_map.insert(key.clone(), value.clone());
        }
    }
    base
}
