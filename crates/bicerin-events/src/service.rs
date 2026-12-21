use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::events::*;
use serde_json::Value;

pub struct EventService {
    pub store: bicerin_storage::Store,
    pub server_name: String,
    /// When set, non-state events older than this are not stored (see `[retention]`).
    pub max_event_age_ms: Option<i64>,
}

impl EventService {
    pub fn new(store: bicerin_storage::Store, server_name: String) -> Self {
        Self {
            store,
            server_name,
            max_event_age_ms: None,
        }
    }

    /// Enables the optional age limit: events older than `max_event_age_ms` are accepted but discarded.
    pub fn with_max_event_age_ms(mut self, max_event_age_ms: Option<i64>) -> Self {
        self.max_event_age_ms = max_event_age_ms;
        self
    }

    /// Sends a message event. `timestamp_ms` is application-service timestamp
    /// massaging: when given (and not in the future) it becomes the event's
    /// `origin_server_ts`, which lets bridges backfill history.
    pub async fn send_event(
        &self,
        room_id: &str,
        sender: &str,
        event_type: &str,
        content: Value,
        _txn_id: Option<&str>,
        timestamp_ms: Option<i64>,
    ) -> BicerinResult<(String, i64)> {
        crate::validation::validate_room_id(room_id)?;
        crate::validation::validate_event_type(event_type)?;
        crate::validation::validate_event_content(&content)?;
        if crate::validation::is_state_event_type(event_type) {
            return Err(BicerinError::MatrixError {
                errcode: "M_INVALID_PARAM".into(),
                error: format!("{event_type} is a state event and must use the state API"),
            });
        }
        let member = bicerin_storage::rooms::get_room_member(&self.store, room_id, sender)
            .await
            .map_err(|_| BicerinError::Forbidden)?;
        if member.membership != "join" {
            return Err(BicerinError::Forbidden);
        }

        let (room, power_levels) = tokio::try_join!(
            async {
                bicerin_storage::rooms::get_room(&self.store, room_id)
                    .await
                    .map_err(|_| BicerinError::NotFound)
            },
            bicerin_rooms::powerlevels::load_power_levels(&self.store, room_id),
        )?;
        if !bicerin_rooms::powerlevels::check_send_event(&power_levels, sender, event_type) {
            return Err(BicerinError::Forbidden);
        }

        let now_ms = chrono::Utc::now().timestamp_millis();
        let origin_server_ts = timestamp_ms.map_or(now_ms, |ts| ts.clamp(0, now_ms));
        let event_id = format!(
            "${}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            self.server_name
        );

        // Retention: history older than the configured age is acknowledged but not stored.
        if let Some(max_age) = self.max_event_age_ms {
            if origin_server_ts < now_ms - max_age {
                let stream_id = bicerin_storage::events::get_current_stream_position(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                tracing::debug!(room_id = %room_id, event_type = %event_type, "dropped event older than the retention window");
                return Ok((event_id, stream_id));
            }
        }

        let now = chrono::Utc::now();
        let mut event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id: 0,
            origin_server_ts,
            event_type: event_type.to_string(),
            state_key: None,
            room_version: room.room_version,
            content,
            unsigned: None,
            redacts: None,
            depth: 0,
            auth_events: vec![],
            prev_events: vec![],
            created_at: now,
        };
        let relation = crate::relations::relation_for_event(&event)?;
        if let Some(relation) = &relation {
            crate::relations::validate_relation(&self.store, relation).await?;
        }

        let stream_id;
        {
            let reservation = bicerin_storage::events::reserve_stream_id(&self.store)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
            stream_id = reservation.id();
            event.stream_id = stream_id;
            bicerin_storage::events::insert_event_with_relation(
                &self.store,
                &event,
                relation.as_ref(),
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }

        // Persist bridge and push work before acknowledging the send. The
        // dispatch functions write durable queue rows; awaiting them avoids
        // losing work on a crash immediately after the response.
        tokio::join!(
            crate::appservice_dispatch::dispatch(&self.store, &self.server_name, &event),
            crate::push_dispatch::dispatch(&self.store, &event),
        );

        tracing::debug!(event_id = %event_id, room_id = %room_id, event_type = %event_type, stream_id = stream_id, "event persisted");

        Ok((event_id, stream_id))
    }

    pub async fn redact_event(
        &self,
        room_id: &str,
        sender: &str,
        target_event_id: &str,
        reason: Option<&str>,
    ) -> BicerinResult<(String, i64)> {
        crate::validation::validate_room_id(room_id)?;
        crate::validation::validate_event_id(target_event_id)?;
        let member = bicerin_storage::rooms::get_room_member(&self.store, room_id, sender)
            .await
            .map_err(|_| BicerinError::Forbidden)?;
        if member.membership != "join" {
            return Err(BicerinError::Forbidden);
        }

        let target = bicerin_storage::events::get_event(&self.store, target_event_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        if target.room_id != room_id || target.event_type == "m.room.create" {
            return Err(BicerinError::NotFound);
        }

        // Anyone may redact their own events; others need the room's `redact` level.
        if target.sender != sender {
            let power_levels =
                bicerin_rooms::powerlevels::load_power_levels(&self.store, room_id).await?;
            let required = power_levels
                .get("redact")
                .and_then(Value::as_i64)
                .unwrap_or(50);
            if !bicerin_rooms::powerlevels::check_power_level(&power_levels, sender, required) {
                return Err(BicerinError::Forbidden);
            }
        }

        let room = bicerin_storage::rooms::get_room(&self.store, room_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        let event_id = format!(
            "${}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            self.server_name
        );
        let content = match reason {
            Some(reason) if !reason.is_empty() => serde_json::json!({ "reason": reason }),
            _ => serde_json::json!({}),
        };
        let now = chrono::Utc::now();

        let redacted_content = crate::redaction::redact_content(
            &target.event_type,
            &target.content,
            &target.room_version,
        );

        let stream_id;
        let mut redaction_event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id: 0,
            origin_server_ts: now.timestamp_millis(),
            event_type: "m.room.redaction".to_string(),
            state_key: None,
            room_version: room.room_version.clone(),
            content,
            unsigned: None,
            redacts: Some(target_event_id.to_string()),
            depth: 0,
            auth_events: vec![],
            prev_events: vec![],
            created_at: now,
        };

        {
            let reservation = bicerin_storage::events::reserve_stream_id(&self.store)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
            stream_id = reservation.id();
            redaction_event.stream_id = stream_id;
            bicerin_storage::events::insert_event_with_relation(
                &self.store,
                &redaction_event,
                None,
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

            let mut redacted_target = target.clone();
            redacted_target.content = redacted_content.clone();
            let redacted_because = crate::redaction::client_event_json(&redaction_event);
            let mut unsigned = redacted_target
                .unsigned
                .take()
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_default();
            unsigned.insert("redacted_because".to_string(), redacted_because.clone());
            redacted_target.unsigned = Some(Value::Object(unsigned));

            bicerin_storage::events::apply_redaction(
                &self.store,
                &redacted_target,
                &redaction_event,
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }

        crate::appservice_dispatch::dispatch(&self.store, &self.server_name, &redaction_event)
            .await;

        Ok((event_id, stream_id))
    }

    pub async fn send_state_event(
        &self,
        room_id: &str,
        sender: &str,
        event_type: &str,
        state_key: &str,
        content: Value,
    ) -> BicerinResult<(String, i64)> {
        crate::validation::validate_room_id(room_id)?;
        crate::validation::validate_event_type(event_type)?;
        crate::validation::validate_event_content(&content)?;
        if event_type == "m.room.member" || event_type == "m.room.create" {
            return Err(BicerinError::BadRequest(
                "membership changes must use the room membership endpoints; m.room.create is immutable".into(),
            ));
        }
        crate::validation::validate_state_key_sender(sender, state_key)?;
        if crate::validation::requires_empty_state_key(event_type) && !state_key.is_empty() {
            return Err(BicerinError::MatrixError {
                errcode: "M_INVALID_PARAM".into(),
                error: format!("{event_type} must use an empty state key"),
            });
        }
        let member = bicerin_storage::rooms::get_room_member(&self.store, room_id, sender)
            .await
            .map_err(|_| BicerinError::Forbidden)?;
        if member.membership != "join" {
            return Err(BicerinError::Forbidden);
        }

        let room = bicerin_storage::rooms::get_room(&self.store, room_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;

        let power_levels =
            bicerin_rooms::powerlevels::load_power_levels(&self.store, room_id).await?;
        if !bicerin_rooms::powerlevels::check_state_event(&power_levels, sender, event_type) {
            return Err(BicerinError::Forbidden);
        }
        if event_type == "m.room.power_levels"
            && !bicerin_rooms::powerlevels::can_change_power_levels(&power_levels, sender, &content)
        {
            return Err(BicerinError::Forbidden);
        }

        let event_id = format!(
            "${}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            self.server_name
        );
        let now = chrono::Utc::now();
        let mut event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id: 0,
            origin_server_ts: now.timestamp_millis(),
            event_type: event_type.to_string(),
            state_key: Some(state_key.to_string()),
            room_version: room.room_version,
            content: content.clone(),
            unsigned: None,
            redacts: None,
            depth: 0,
            auth_events: vec![],
            prev_events: vec![],
            created_at: now,
        };
        let relation = crate::relations::relation_for_event(&event)?;
        if let Some(relation) = &relation {
            crate::relations::validate_relation(&self.store, relation).await?;
        }

        let stream_id;
        {
            let reservation = bicerin_storage::events::reserve_stream_id(&self.store)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
            stream_id = reservation.id();
            event.stream_id = stream_id;
            bicerin_storage::events::insert_event_with_relation(
                &self.store,
                &event,
                relation.as_ref(),
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

            bicerin_storage::rooms::upsert_room_state(
                &self.store,
                &bicerin_storage::rooms::RoomStateRecord {
                    room_id: room_id.to_string(),
                    event_type: event_type.to_string(),
                    state_key: state_key.to_string(),
                    event_id: event_id.clone(),
                    content: content.clone(),
                    sender: sender.to_string(),
                    stream_id,
                    updated_at: now,
                },
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

            if event_type == "m.room.encryption" {
                bicerin_storage::rooms::mark_room_encrypted(&self.store, room_id)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
            }
        }

        crate::appservice_dispatch::dispatch(&self.store, &self.server_name, &event).await;

        Ok((event_id, stream_id))
    }

    pub async fn get_room_messages(
        &self,
        room_id: &str,
        from: Option<i64>,
        to: Option<i64>,
        dir: &str,
        limit: i64,
    ) -> BicerinResult<(Vec<EventRecord>, Option<i64>)> {
        let fetch_limit = limit.clamp(1, 100);
        let fetch_from = match (from, dir) {
            (Some(token), _) => token,
            (None, "f") => 0,
            (None, _) => i64::MAX,
        };
        let events = bicerin_storage::events::get_events_in_room(
            &self.store,
            room_id,
            fetch_from,
            fetch_limit,
            dir,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let filtered: Vec<EventRecord> = events
            .into_iter()
            .filter(|event| match (dir, to) {
                ("b", Some(to)) => event.stream_id > to,
                ("f", Some(to)) => event.stream_id < to,
                _ => true,
            })
            .collect();
        let end_token = filtered.last().map(|e| e.stream_id);
        Ok((filtered, end_token))
    }
}
