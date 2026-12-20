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

    /// Sends a message event. `timestamp_ms` is the application-service "timestamp massaging" value: when given
    /// (and not in the future) it becomes the event's `origin_server_ts`, which lets bridges backfill history with
    /// the original send times.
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

        // Retention: history older than the configured age is acknowledged but not stored, so a bridge's backfill
        // of old messages doesn't fill the database.
        if let Some(max_age) = self.max_event_age_ms {
            if origin_server_ts < now_ms - max_age {
                let stream_id = bicerin_storage::events::get_current_stream_position(&self.store)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                tracing::debug!(room_id = %room_id, event_type = %event_type, "dropped event older than the retention window");
                return Ok((event_id, stream_id));
            }
        }

        let stream_id = bicerin_storage::events::get_next_stream_id(&self.store)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id,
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
            created_at: chrono::Utc::now(),
        };

        bicerin_storage::events::insert_event(&self.store, &event)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        crate::relations::index_relations(&self.store, &event).await;
        // Bridge and push fan-out must not delay the sender's response.
        let (store, server_name, fanout_event) =
            (self.store.clone(), self.server_name.clone(), event);
        tokio::spawn(async move {
            crate::appservice_dispatch::dispatch(&store, &server_name, &fanout_event).await;
            crate::push_dispatch::dispatch(&store, &fanout_event).await;
        });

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
        let stream_id = bicerin_storage::events::get_next_stream_id(&self.store)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let event_id = format!(
            "${}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            self.server_name
        );
        let content = match reason {
            Some(reason) if !reason.is_empty() => serde_json::json!({ "reason": reason }),
            _ => serde_json::json!({}),
        };
        let event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id,
            origin_server_ts: chrono::Utc::now().timestamp_millis(),
            event_type: "m.room.redaction".to_string(),
            state_key: None,
            room_version: room.room_version,
            content,
            unsigned: None,
            redacts: Some(target_event_id.to_string()),
            depth: 0,
            auth_events: vec![],
            prev_events: vec![],
            created_at: chrono::Utc::now(),
        };

        bicerin_storage::events::insert_event(&self.store, &event)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        bicerin_storage::events::redact_event_content(&self.store, target_event_id)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let (store, server_name) = (self.store.clone(), self.server_name.clone());
        tokio::spawn(async move {
            crate::appservice_dispatch::dispatch(&store, &server_name, &event).await;
        });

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
        if event_type == "m.room.encryption" && !state_key.is_empty() {
            return Err(BicerinError::BadRequest(
                "m.room.encryption must use an empty state key".into(),
            ));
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

        let stream_id = bicerin_storage::events::get_next_stream_id(&self.store)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let event_id = format!(
            "${}:{}",
            uuid::Uuid::new_v4().to_string().replace('-', ""),
            self.server_name
        );

        let event = EventRecord {
            event_id: event_id.clone(),
            room_id: room_id.to_string(),
            sender: sender.to_string(),
            stream_id,
            origin_server_ts: chrono::Utc::now().timestamp_millis(),
            event_type: event_type.to_string(),
            state_key: Some(state_key.to_string()),
            room_version: room.room_version,
            content: content.clone(),
            unsigned: None,
            redacts: None,
            depth: 0,
            auth_events: vec![],
            prev_events: vec![],
            created_at: chrono::Utc::now(),
        };

        bicerin_storage::events::insert_event(&self.store, &event)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

        bicerin_storage::rooms::upsert_room_state(
            &self.store,
            &bicerin_storage::rooms::RoomStateRecord {
                room_id: room_id.to_string(),
                event_type: event_type.to_string(),
                state_key: state_key.to_string(),
                event_id: event_id.clone(),
                content,
                sender: sender.to_string(),
                stream_id,
                updated_at: chrono::Utc::now(),
            },
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;

        if event_type == "m.room.encryption" {
            bicerin_storage::rooms::mark_room_encrypted(&self.store, room_id)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }

        crate::appservice_dispatch::dispatch(&self.store, &self.server_name, &event).await;

        Ok((event_id, stream_id))
    }

    pub async fn get_room_messages(
        &self,
        room_id: &str,
        from: Option<i64>,
        _to: Option<i64>,
        dir: &str,
        limit: i64,
    ) -> BicerinResult<(Vec<EventRecord>, Option<i64>)> {
        let events = bicerin_storage::events::get_events_in_room(
            &self.store,
            room_id,
            from.unwrap_or(i64::MAX),
            limit,
            dir,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;

        let end_token = events.last().map(|e| e.stream_id);
        Ok((events, end_token))
    }
}
