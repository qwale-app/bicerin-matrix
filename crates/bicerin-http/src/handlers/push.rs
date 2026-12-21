use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Deserialize)]
pub struct SetPusherBody {
    pub pushkey: String,
    /// Matrix uses `kind: null` to delete a pusher; omitted kind keeps the
    /// historical default of an HTTP pusher.
    #[serde(default)]
    pub kind: Option<Value>,
    pub app_id: String,
    #[serde(default)]
    pub app_display_name: String,
    #[serde(default)]
    pub device_display_name: String,
    pub profile_tag: Option<String>,
    #[serde(default = "default_lang")]
    pub lang: String,
    #[serde(default)]
    pub data: Value,
}

fn default_lang() -> String {
    "en".to_string()
}

pub async fn set_pusher(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<SetPusherBody>,
) -> BicerinResult<Json<Value>> {
    if body.pushkey.is_empty()
        || body.pushkey.len() > 512
        || body.app_id.is_empty()
        || body.app_id.len() > 255
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "pushkey and app_id must be non-empty and within limits".into(),
        });
    }
    let kind = match body.kind.as_ref() {
        None => Some("http"),
        Some(Value::Null) => None,
        Some(Value::String(kind)) => Some(kind.as_str()),
        Some(_) => {
            return Err(BicerinError::MatrixError {
                errcode: "M_INVALID_PARAM".into(),
                error: "kind must be a string or null".into(),
            });
        }
    };
    if kind.is_none() {
        bicerin_storage::push::delete_pusher(
            &state.pool,
            &user.user_id,
            &body.pushkey,
            &body.app_id,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        return Ok(Json(json!({})));
    }
    let kind = kind.expect("handled deletion above");
    if kind != "http" {
        return Err(BicerinError::MatrixError {
            errcode: "M_UNSUPPORTED".into(),
            error: "only http pushers are supported".into(),
        });
    }
    let Some(url) = body.data.get("url").and_then(Value::as_str) else {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "http pusher data.url is required".into(),
        });
    };
    bicerin_events::push_url::validate_push_url(url, state.push_allow_private_gateways)
        .await
        .map_err(|error| BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error,
        })?;

    bicerin_storage::push::set_pusher(
        &state.pool,
        &bicerin_storage::push::PusherRecord {
            user_id: user.user_id,
            pushkey: body.pushkey,
            app_id: body.app_id,
            kind: Some(kind.to_string()),
            app_display_name: body.app_display_name,
            device_display_name: body.device_display_name,
            profile_tag: body.profile_tag,
            lang: body.lang,
            data: body.data,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;
    Ok(Json(json!({})))
}

pub async fn list_pushers(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let pushers = bicerin_storage::push::list_pushers(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let chunk: Vec<Value> = pushers
        .into_iter()
        .map(|p| {
            json!({
                "pushkey": p.pushkey,
                "kind": p.kind,
                "app_id": p.app_id,
                "app_display_name": p.app_display_name,
                "device_display_name": p.device_display_name,
                "profile_tag": p.profile_tag,
                "lang": p.lang,
                "data": p.data,
            })
        })
        .collect();
    Ok(Json(json!({ "pushers": chunk })))
}

pub async fn get_push_rules(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let custom = bicerin_storage::push::list_push_rules(&state.pool, &user.user_id)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    let mut groups = serde_json::Map::new();
    for kind in bicerin_events::push_rules::RULE_KINDS {
        let mut rules = Vec::new();
        for mut default in bicerin_events::push_rules::default_rules(kind) {
            let rule_id = default
                .get("rule_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if let Some(custom_rule) = custom
                .iter()
                .find(|rule| rule.kind == *kind && rule.rule_id == rule_id)
            {
                default["conditions"] = custom_rule.conditions.clone();
                default["actions"] = custom_rule.actions.clone();
                default["enabled"] = Value::Bool(custom_rule.enabled);
            }
            let override_enabled =
                bicerin_storage::push::get_push_rule_enabled(&state.pool, &user.user_id, &rule_id)
                    .await
                    .map_err(|error| BicerinError::Internal(error.to_string()))?;
            if let Some(enabled) = override_enabled {
                default["enabled"] = Value::Bool(enabled);
            }
            rules.push(default);
        }
        for rule in custom.iter().filter(|rule| rule.kind == *kind) {
            let is_default = bicerin_events::push_rules::is_default_rule(kind, &rule.rule_id);
            if is_default {
                continue;
            }
            let enabled = bicerin_storage::push::get_push_rule_enabled(
                &state.pool,
                &user.user_id,
                &rule.rule_id,
            )
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
            .unwrap_or(rule.enabled);
            rules.push(json!({
                "rule_id": rule.rule_id,
                "default": false,
                "enabled": enabled,
                "conditions": rule.conditions,
                "actions": rule.actions,
            }));
        }
        groups.insert((*kind).to_string(), Value::Array(rules));
    }
    Ok(Json(json!({"global": groups})))
}

#[derive(Debug, Deserialize)]
pub struct SetEnabledBody {
    pub enabled: bool,
}

pub async fn set_rule_enabled(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
    Json(body): Json<SetEnabledBody>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    let uses_enabled_override = bicerin_events::push_rules::is_default_rule(&kind, &rule_id)
        || (kind == "override" && rule_id.starts_with('!'));
    if let Some(mut rule) =
        bicerin_storage::push::get_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
    {
        rule.enabled = body.enabled;
        rule.updated_at = chrono::Utc::now();
        bicerin_storage::push::upsert_push_rule(&state.pool, &rule)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?;
        if uses_enabled_override {
            bicerin_storage::push::set_push_rule_enabled(
                &state.pool,
                &user.user_id,
                &rule_id,
                body.enabled,
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }
    } else if uses_enabled_override {
        bicerin_storage::push::set_push_rule_enabled(
            &state.pool,
            &user.user_id,
            &rule_id,
            body.enabled,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    } else {
        return Err(BicerinError::NotFound);
    }
    Ok(Json(json!({})))
}

pub async fn get_rule_enabled(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    if let Some(rule) =
        bicerin_storage::push::get_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
    {
        return Ok(Json(json!({ "enabled": rule.enabled })));
    }
    let default_rule = bicerin_events::push_rules::default_rules(&kind)
        .into_iter()
        .find(|rule| rule.get("rule_id").and_then(Value::as_str) == Some(rule_id.as_str()));
    if default_rule.is_none() && !(kind == "override" && rule_id.starts_with('!')) {
        return Err(BicerinError::NotFound);
    }
    let enabled =
        bicerin_storage::push::get_push_rule_enabled(&state.pool, &user.user_id, &rule_id)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?
            .unwrap_or_else(|| {
                default_rule
                    .as_ref()
                    .and_then(|rule| rule.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(true)
            });
    Ok(Json(json!({ "enabled": enabled })))
}

#[derive(Debug, Deserialize)]
pub struct PutPushRuleBody {
    #[serde(default)]
    pub conditions: Vec<Value>,
    pub actions: Vec<Value>,
}

pub async fn put_push_rule(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
    Json(body): Json<PutPushRuleBody>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    validate_actions(&body.actions)?;
    validate_conditions(&body.conditions)?;
    if kind == "room" && !rule_id.starts_with('!') {
        return Err(BicerinError::BadRequest(
            "room rules must use a room ID as the rule ID".into(),
        ));
    }
    if kind == "sender" && !rule_id.starts_with('@') {
        return Err(BicerinError::BadRequest(
            "sender rules must use a user ID as the rule ID".into(),
        ));
    }
    let enabled = if bicerin_events::push_rules::is_default_rule(&kind, &rule_id) {
        let default_enabled = bicerin_events::push_rules::default_rules(&kind)
            .into_iter()
            .find(|rule| rule.get("rule_id").and_then(Value::as_str) == Some(rule_id.as_str()))
            .and_then(|rule| rule.get("enabled").and_then(Value::as_bool))
            .unwrap_or(true);
        bicerin_storage::push::get_push_rule_enabled(&state.pool, &user.user_id, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
            .unwrap_or(default_enabled)
    } else {
        true
    };
    let rule = bicerin_storage::push::PushRuleRecord {
        user_id: user.user_id,
        kind,
        rule_id,
        enabled,
        conditions: Value::Array(body.conditions),
        actions: Value::Array(body.actions),
        updated_at: chrono::Utc::now(),
    };
    bicerin_storage::push::upsert_push_rule(&state.pool, &rule)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    Ok(Json(json!({})))
}

pub async fn delete_push_rule(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    let existing =
        bicerin_storage::push::get_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?;
    if existing.is_none() {
        return Err(BicerinError::NotFound);
    }
    bicerin_storage::push::delete_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct SetActionsBody {
    pub actions: Vec<Value>,
}

pub async fn get_rule_actions(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    if let Some(rule) =
        bicerin_storage::push::get_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
    {
        return Ok(Json(json!({"actions": rule.actions})));
    }
    bicerin_events::push_rules::default_rules(&kind)
        .into_iter()
        .find(|rule| rule.get("rule_id").and_then(Value::as_str) == Some(rule_id.as_str()))
        .map(|rule| Json(json!({"actions": rule["actions"]})))
        .ok_or(BicerinError::NotFound)
}

pub async fn set_rule_actions(
    user: AuthUser,
    State(state): State<AppState>,
    Path((kind, rule_id)): Path<(String, String)>,
    Json(body): Json<SetActionsBody>,
) -> BicerinResult<Json<Value>> {
    validate_kind(&kind)?;
    validate_rule_id(&rule_id)?;
    validate_actions(&body.actions)?;
    if let Some(mut rule) =
        bicerin_storage::push::get_push_rule(&state.pool, &user.user_id, &kind, &rule_id)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?
    {
        rule.actions = Value::Array(body.actions);
        rule.updated_at = chrono::Utc::now();
        bicerin_storage::push::upsert_push_rule(&state.pool, &rule)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?;
    } else if let Some(default) = bicerin_events::push_rules::default_rules(&kind)
        .into_iter()
        .find(|rule| rule.get("rule_id").and_then(Value::as_str) == Some(rule_id.as_str()))
    {
        let enabled =
            bicerin_storage::push::get_push_rule_enabled(&state.pool, &user.user_id, &rule_id)
                .await
                .map_err(|error| BicerinError::Internal(error.to_string()))?
                .unwrap_or_else(|| {
                    default
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(true)
                });
        let rule = bicerin_storage::push::PushRuleRecord {
            user_id: user.user_id,
            kind,
            rule_id,
            enabled,
            conditions: default
                .get("conditions")
                .cloned()
                .unwrap_or_else(|| json!([])),
            actions: Value::Array(body.actions),
            updated_at: chrono::Utc::now(),
        };
        bicerin_storage::push::upsert_push_rule(&state.pool, &rule)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?;
    } else {
        return Err(BicerinError::NotFound);
    }
    Ok(Json(json!({})))
}

fn validate_kind(kind: &str) -> BicerinResult<()> {
    if bicerin_events::push_rules::RULE_KINDS.contains(&kind) {
        Ok(())
    } else {
        Err(BicerinError::BadRequest(
            "invalid push rule kind".to_string(),
        ))
    }
}

fn validate_rule_id(rule_id: &str) -> BicerinResult<()> {
    if rule_id.is_empty()
        || rule_id.len() > 255
        || rule_id.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(BicerinError::BadRequest("invalid push rule ID".to_string()));
    }
    Ok(())
}

fn validate_actions(actions: &[Value]) -> BicerinResult<()> {
    if actions.is_empty() || actions.len() > 32 {
        return Err(BicerinError::BadRequest(
            "actions must contain between 1 and 32 entries".to_string(),
        ));
    }
    for action in actions {
        let valid = match action {
            Value::String(value) => matches!(value.as_str(), "notify" | "dont_notify" | "coalesce"),
            Value::Object(object) => {
                object
                    .get("set_tweak")
                    .and_then(Value::as_str)
                    .is_some_and(|tweak| matches!(tweak, "sound" | "highlight"))
                    && object.len() <= 2
            }
            _ => false,
        };
        if !valid {
            return Err(BicerinError::BadRequest(
                "invalid push rule action".to_string(),
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize, Default)]
pub struct NotificationsQuery {
    pub from: Option<String>,
    pub limit: Option<i64>,
    pub only: Option<String>,
}

/// `GET /notifications`: returns unread events that match the user's push
/// rules. Pagination uses an opaque offset token (the `from` query value).
pub async fn get_notifications(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<NotificationsQuery>,
) -> BicerinResult<Json<Value>> {
    let _ = query.only;
    let limit = query.limit.unwrap_or(50).clamp(1, 100) as usize;
    let offset = match query.from.as_deref() {
        Some(token) => token
            .parse::<usize>()
            .map_err(|_| BicerinError::BadRequest("invalid from token".into()))?,
        None => 0,
    };
    let current_position = bicerin_storage::sync::get_current_stream_position(&state.pool)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    let joined_rooms = bicerin_storage::rooms::get_joined_rooms(&state.pool, &user.user_id)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    let user_record = bicerin_storage::users::get_user(&state.pool, &user.user_id)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;

    let mut notifications: Vec<(i64, Value)> = Vec::new();
    for room_id in joined_rooms {
        let membership =
            bicerin_storage::rooms::get_room_member(&state.pool, &room_id, &user.user_id).await;
        let read_position = bicerin_storage::filters::get_latest_receipt(
            &state.pool,
            &room_id,
            &user.user_id,
            "m.read",
            "",
        )
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?
        .map(|receipt| receipt.event_stream_id)
        .unwrap_or(0)
        .max(membership.map(|member| member.stream_id).unwrap_or(0));
        let events = bicerin_storage::events::get_events_in_room(
            &state.pool,
            &room_id,
            current_position.saturating_add(1),
            100,
            "b",
        )
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
        if events.is_empty() {
            continue;
        }
        let member_count =
            bicerin_storage::rooms::get_room_members_by_membership(&state.pool, &room_id, "join")
                .await
                .map(|members| members.len() as u64)
                .unwrap_or(0);
        let context = bicerin_events::push_rules::RuleContext {
            member_count,
            display_name: user_record.display_name.clone(),
            localpart: user_record.localpart.clone(),
        };
        for event in events {
            if event.stream_id <= read_position
                || event.sender == user.user_id
                || !matches!(
                    event.event_type.as_str(),
                    "m.room.message" | "m.room.encrypted" | "m.sticker"
                )
            {
                continue;
            }
            if event
                .unsigned
                .as_ref()
                .is_some_and(|unsigned| unsigned.get("redacted_because").is_some())
            {
                continue;
            }
            if event
                .content
                .get("m.relates_to")
                .and_then(|relation| relation.get("rel_type"))
                .and_then(Value::as_str)
                == Some("m.replace")
            {
                continue;
            }
            let Some(decision) = bicerin_events::push_rules::evaluate_push_rules(
                &state.pool,
                &event,
                &user.user_id,
                &context,
            )
            .await
            else {
                continue;
            };
            if !decision.notify {
                continue;
            }
            let mut actions = vec![json!("notify")];
            if let Some(tweaks) = decision.tweaks.as_object() {
                for (name, value) in tweaks {
                    if matches!(name.as_str(), "sound" | "highlight") {
                        actions.push(json!({ "set_tweak": name, "value": value }));
                    }
                }
            }
            let event_json = bicerin_events::redaction::client_event_json(&event);
            notifications.push((
                event.stream_id,
                json!({
                    "actions": actions,
                    "event": event_json,
                    "profile_tag": null,
                    "read": false,
                    "room_id": room_id,
                    "ts": event.origin_server_ts,
                }),
            ));
        }
    }
    notifications.sort_by_key(|notification| std::cmp::Reverse(notification.0));
    let total = notifications.len();
    let chunk: Vec<Value> = notifications
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(_, value)| value)
        .collect();
    let next_offset = offset + chunk.len();
    let mut response = json!({ "notifications": chunk });
    if next_offset < total {
        response["next_token"] = json!(next_offset.to_string());
    }
    Ok(Json(response))
}

fn validate_conditions(conditions: &[Value]) -> BicerinResult<()> {
    if conditions.len() > 64 {
        return Err(BicerinError::BadRequest(
            "too many push rule conditions".to_string(),
        ));
    }
    for condition in conditions {
        let Some(object) = condition.as_object() else {
            return Err(BicerinError::BadRequest(
                "condition must be an object".to_string(),
            ));
        };
        let Some(kind) = object.get("kind").and_then(Value::as_str) else {
            return Err(BicerinError::BadRequest(
                "condition.kind is required".to_string(),
            ));
        };
        if !matches!(
            kind,
            "event_match"
                | "event_property_is"
                | "event_property_contains"
                | "contains_display_name"
                | "room_member_count"
                | "sender_notification_permission"
        ) {
            return Err(BicerinError::BadRequest(
                "unknown push rule condition kind".to_string(),
            ));
        }
    }
    Ok(())
}
