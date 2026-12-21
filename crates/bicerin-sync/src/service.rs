use crate::{
    filter::{EventFilter, RoomFilter, StateFilter, SyncFilter},
    subscriptions::SyncBus,
    token::SyncToken,
};
use bicerin_error::{BicerinError, BicerinResult};
use serde::Serialize;
use std::sync::Arc;
use tokio::time::{timeout, Duration};

#[derive(Debug, Serialize)]
pub struct SyncResponse {
    pub next_batch: String,
    pub rooms: SyncRooms,
    pub account_data: AccountData,
    pub device_lists: DeviceLists,
    pub to_device: ToDevice,
    pub presence: Presence,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_one_time_keys_count: Option<std::collections::HashMap<String, u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_unused_fallback_key_types: Option<Vec<String>>,
}

#[derive(Debug, Serialize, Default)]
pub struct Presence {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Default)]
pub struct SyncRooms {
    pub join: std::collections::HashMap<String, JoinedRoomSync>,
    pub invite: std::collections::HashMap<String, InvitedRoomSync>,
    pub leave: std::collections::HashMap<String, LeftRoomSync>,
}

#[derive(Debug, Serialize, Default)]
pub struct JoinedRoomSync {
    pub timeline: Timeline,
    pub state: State,
    pub ephemeral: Ephemeral,
    pub account_data: AccountData,
    pub summary: RoomSummary,
    pub unread_notifications: UnreadNotificationCounts,
}

#[derive(Debug, Serialize, Default)]
pub struct InvitedRoomSync {
    pub invite_state: InviteState,
}

#[derive(Debug, Serialize, Default)]
pub struct LeftRoomSync {
    pub timeline: Timeline,
    pub state: State,
}

#[derive(Debug, Serialize, Default)]
pub struct Timeline {
    pub events: Vec<serde_json::Value>,
    pub limited: bool,
    pub prev_batch: Option<String>,
}

#[derive(Debug, Serialize, Default)]
pub struct State {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Default)]
pub struct Ephemeral {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Default)]
pub struct AccountData {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Default)]
pub struct RoomSummary {
    #[serde(
        rename = "m.joined_member_count",
        skip_serializing_if = "Option::is_none"
    )]
    pub joined_member_count: Option<u64>,
    #[serde(
        rename = "m.invited_member_count",
        skip_serializing_if = "Option::is_none"
    )]
    pub invited_member_count: Option<u64>,
    #[serde(rename = "m.heroes", skip_serializing_if = "Option::is_none")]
    pub heroes: Option<Vec<String>>,
}

#[derive(Debug, Serialize, Default)]
pub struct UnreadNotificationCounts {
    pub notification_count: u64,
    pub highlight_count: u64,
}

#[derive(Debug, Serialize, Default)]
pub struct InviteState {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Default)]
pub struct DeviceLists {
    pub changed: Vec<String>,
    pub left: Vec<String>,
}

#[derive(Debug, Serialize, Default)]
pub struct ToDevice {
    pub events: Vec<serde_json::Value>,
}

pub struct SyncService {
    store: bicerin_storage::Store,
    bus: Arc<SyncBus>,
    #[allow(dead_code)]
    server_name: String,
}

impl SyncService {
    pub fn new(store: bicerin_storage::Store, bus: Arc<SyncBus>, server_name: String) -> Self {
        Self {
            store,
            bus,
            server_name,
        }
    }

    /// Joined rooms with new events, receipts, typing changes or room account
    /// data since `since_position`; each costs one query regardless of room count.
    async fn changed_rooms(
        &self,
        user_id: &str,
        joined_rooms: &[String],
        since_position: i64,
    ) -> BicerinResult<std::collections::HashSet<String>> {
        let internal = |e: bicerin_storage::db::StorageError| BicerinError::Internal(e.to_string());
        let (with_events, with_receipts, with_account_data) = tokio::try_join!(
            async {
                bicerin_storage::sync::get_rooms_with_new_events(
                    &self.store,
                    user_id,
                    joined_rooms,
                    since_position,
                )
                .await
                .map_err(internal)
            },
            async {
                bicerin_storage::filters::get_rooms_with_receipts_since(
                    &self.store,
                    joined_rooms,
                    since_position,
                )
                .await
                .map_err(internal)
            },
            async {
                bicerin_storage::client_data::get_rooms_with_account_data_since(
                    &self.store,
                    user_id,
                    since_position,
                )
                .await
                .map_err(internal)
            },
        )?;
        let mut changed: std::collections::HashSet<String> = with_events
            .into_iter()
            .chain(with_receipts)
            .chain(with_account_data)
            .collect();
        changed.extend(
            joined_rooms
                .iter()
                .filter(|room_id| {
                    self.bus
                        .has_typing_updates(std::slice::from_ref(room_id), since_position)
                })
                .cloned(),
        );
        Ok(changed)
    }

    pub async fn sync(
        &self,
        user_id: &str,
        device_id: &str,
        since: Option<String>,
        timeout_ms: u64,
        filter: Option<SyncFilter>,
    ) -> BicerinResult<SyncResponse> {
        self.sync_with_options(user_id, device_id, since, timeout_ms, filter, false)
            .await
    }

    pub async fn sync_with_options(
        &self,
        user_id: &str,
        device_id: &str,
        since: Option<String>,
        timeout_ms: u64,
        filter: Option<SyncFilter>,
        full_state: bool,
    ) -> BicerinResult<SyncResponse> {
        let since_position = match since.as_deref() {
            Some(token) => {
                let position = SyncToken::parse(token)
                    .map(|token| token.position())
                    .ok_or_else(|| BicerinError::BadRequest("invalid since token".into()))?;
                if position < 0 {
                    return Err(BicerinError::BadRequest("invalid since token".into()));
                }
                position
            }
            None => 0,
        };
        let initial_position = bicerin_storage::sync::get_current_stream_position(&self.store)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        if since_position > initial_position {
            return Err(BicerinError::BadRequest(
                "since token is ahead of the current stream position".into(),
            ));
        }

        if let Some(acknowledged_token) = since.as_deref() {
            bicerin_storage::client_data::acknowledge_to_device_messages(
                &self.store,
                user_id,
                device_id,
                acknowledged_token,
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }

        // Subscribe before reading state so wake-ups sent during the queries below aren't lost.
        let mut early_rx = (timeout_ms > 0 && since.is_some()).then(|| self.bus.subscribe());

        let (mut joined_rooms, mut invited_memberships, mut departed_memberships) =
            load_sync_memberships(&self.store, user_id).await?;

        let mut changed_rooms = self
            .changed_rooms(user_id, &joined_rooms, since_position)
            .await?;

        let membership_update_exists = invited_memberships
            .iter()
            .chain(departed_memberships.iter())
            .any(|membership| membership.stream_id > since_position);

        let pending_to_device = bicerin_storage::client_data::get_pending_to_device_messages(
            &self.store,
            user_id,
            device_id,
            1,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        if changed_rooms.is_empty()
            && !membership_update_exists
            && pending_to_device.is_empty()
            && timeout_ms > 0
            && since.is_some()
        {
            let mut rx = early_rx.take().unwrap_or_else(|| self.bus.subscribe());
            let wait = Duration::from_millis(timeout_ms.min(30_000));
            let mut checked_irrelevant_rooms: std::collections::HashMap<String, i64> =
                std::collections::HashMap::new();

            let _ = timeout(wait, async {
                while let Ok(update) = rx.recv().await {
                    if update.stream_id <= since_position {
                        continue;
                    }
                    if update.user_id.as_deref() == Some(user_id) {
                        break;
                    }
                    if update.room_id.is_empty() {
                        if update.user_id.is_none() {
                            break;
                        }
                        continue;
                    }
                    if joined_rooms.contains(&update.room_id) {
                        break;
                    }
                    if checked_irrelevant_rooms
                        .get(&update.room_id)
                        .is_some_and(|checked| *checked >= update.stream_id)
                    {
                        continue;
                    }
                    let membership = bicerin_storage::rooms::get_room_member(
                        &self.store,
                        &update.room_id,
                        user_id,
                    )
                    .await;
                    match membership {
                        Ok(ref member)
                            if matches!(
                                member.membership.as_str(),
                                "join" | "invite" | "leave" | "ban"
                            ) && member.stream_id > since_position =>
                        {
                            break;
                        }
                        _ => {
                            checked_irrelevant_rooms
                                .insert(update.room_id.clone(), update.stream_id);
                        }
                    }
                }
            })
            .await;
        }

        // Take the watermark before reloading memberships and room changes for
        // the response. Anything that commits after this snapshot has a stream
        // id above `current_position` and will be delivered on a later sync;
        // taking the watermark last could permanently skip a concurrent
        // join/invite/leave/ban.
        let current_position = bicerin_storage::sync::get_current_stream_position(&self.store)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        if since_position > current_position {
            return Err(BicerinError::BadRequest(
                "since token is ahead of the current stream position".into(),
            ));
        }
        (joined_rooms, invited_memberships, departed_memberships) =
            load_sync_memberships(&self.store, user_id).await?;
        changed_rooms = self
            .changed_rooms(user_id, &joined_rooms, since_position)
            .await?;

        let to_device_messages = bicerin_storage::client_data::get_pending_to_device_messages(
            &self.store,
            user_id,
            device_id,
            100,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let next_batch = if to_device_messages.is_empty() {
            SyncToken::new(current_position).to_string()
        } else {
            format!(
                "{}~{}",
                SyncToken::new(current_position),
                uuid::Uuid::new_v4().simple()
            )
        };
        if !to_device_messages.is_empty() {
            let delivered_ids = to_device_messages
                .iter()
                .map(|message| message.message_id.clone())
                .collect::<Vec<_>>();
            bicerin_storage::client_data::mark_to_device_messages_delivered(
                &self.store,
                user_id,
                device_id,
                &delivered_ids,
                &next_batch,
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        }
        let to_device_events = to_device_messages
            .into_iter()
            .map(|message| {
                serde_json::json!({
                    "sender": message.sender,
                    "type": message.event_type,
                    "content": message.content,
                })
            })
            .map(|event| apply_event_fields(event, filter.as_ref()))
            .filter(|event| {
                filter
                    .as_ref()
                    .and_then(|filter| filter.to_device.as_ref())
                    .is_none_or(|event_filter| matches_event_value(event, event_filter))
            })
            .collect();

        let global_account_data = if since.is_none() {
            bicerin_storage::client_data::get_account_data(&self.store, user_id, "").await
        } else {
            bicerin_storage::client_data::get_account_data_since(
                &self.store,
                user_id,
                since_position,
                current_position,
            )
            .await
        }
        .map_err(|e| BicerinError::Internal(e.to_string()))?
        .into_iter()
        .map(|record| serde_json::json!({"type": record.event_type, "content": record.content}))
        .filter(|event| {
            filter
                .as_ref()
                .and_then(|filter| filter.account_data.as_ref())
                .is_none_or(|event_filter| matches_event_value(event, event_filter))
        })
        .map(|event| apply_event_fields(event, filter.as_ref()))
        .collect();

        let device_updates = crate::device_lists::get_device_list_updates(
            &self.store,
            user_id,
            since_position,
            current_position,
            since.is_some().then_some(&changed_rooms),
        )
        .await?;

        let timeline_limit = filter
            .as_ref()
            .and_then(|f| f.room.as_ref())
            .and_then(|r| r.timeline.as_ref())
            .and_then(|t| t.limit)
            .unwrap_or(50)
            .clamp(0, 500);

        let room_filter = filter.as_ref().and_then(|filter| filter.room.as_ref());

        let mut join_map = std::collections::HashMap::new();
        let mut invite_map = std::collections::HashMap::new();
        let mut leave_map = std::collections::HashMap::new();

        let state_filter = room_filter.and_then(|room| room.state.as_ref());

        for room_id in &joined_rooms {
            if !room_is_included(room_id, room_filter) {
                continue;
            }
            let is_initial = since.is_none();
            // An incremental sync only needs changed rooms; full_state asks
            // for full state for every joined room even when unchanged.
            if !is_initial && !full_state && !changed_rooms.contains(room_id) {
                continue;
            }
            let own_membership =
                bicerin_storage::rooms::get_room_member(&self.store, room_id, user_id)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
            let timeline_filter = room_filter.and_then(|room| room.timeline.as_ref());
            // When there is no event filter, fetch just one extra row past
            // `timeline_limit` so `limited` stays exact without loading 500 events.
            let fetch_limit = if timeline_filter.is_some() {
                500
            } else {
                (timeline_limit as i64).saturating_add(1).min(500)
            };
            let events = bicerin_storage::events::get_events_in_room(
                &self.store,
                room_id,
                if is_initial {
                    i64::MAX
                } else {
                    current_position.saturating_add(1)
                },
                fetch_limit,
                "b",
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;

            // `events` is newest-first; keep the newest `timeline_limit` new events.
            let candidates: Vec<_> = events
                .iter()
                .rev()
                .filter(|e| e.stream_id > since_position)
                .filter(|event| {
                    timeline_filter
                        .is_none_or(|event_filter| matches_event_record(event, event_filter))
                })
                .collect();
            let has_more_filtered_events = candidates.len() > timeline_limit as usize;
            let selected = &candidates[candidates.len().saturating_sub(timeline_limit as usize)..];
            let prev_batch = Some(prev_batch_token(
                selected.first().map(|e| e.stream_id),
                since.as_deref(),
                current_position,
            ));
            let timeline_senders: std::collections::HashSet<String> =
                selected.iter().map(|e| e.sender.clone()).collect();
            let timeline_events = selected
                .iter()
                .map(|e| apply_event_fields(event_record_to_client_event(e), filter.as_ref()))
                .collect();

            let limited = has_more_filtered_events
                || (events.len() >= fetch_limit as usize
                    && events.last().is_some_and(|e| e.stream_id > since_position));
            let include_state =
                is_initial || full_state || own_membership.stream_id > since_position || limited;
            let state_events: Vec<_> = if include_state {
                let mut records = bicerin_storage::rooms::get_full_room_state(&self.store, room_id)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
                if state_filter
                    .and_then(|filter| filter.lazy_load_members)
                    .unwrap_or(false)
                {
                    records.retain(|record| {
                        record.event_type != "m.room.member"
                            || record.state_key == user_id
                            || timeline_senders.contains(&record.state_key)
                    });
                }
                if let Some(state_filter) = state_filter {
                    records.retain(|record| matches_state_record(record, state_filter));
                    if let Some(limit) = state_filter.limit {
                        records.truncate(limit.clamp(0, 500) as usize);
                    }
                }
                enrich_state_records(&self.store, &records).await
            } else {
                vec![]
            };
            let state_events = state_events
                .into_iter()
                .map(|event| apply_event_fields(event, filter.as_ref()))
                .collect();

            let (room_account_data, receipt_records, public_receipt, private_receipt, joined_members, invited_members) =
                tokio::try_join!(
                    async {
                        bicerin_storage::client_data::get_account_data(
                            &self.store,
                            user_id,
                            room_id,
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                    async {
                        let receipt_since = if is_initial { 0 } else { since_position };
                        bicerin_storage::filters::get_receipts_since(
                            &self.store,
                            room_id,
                            receipt_since,
                            current_position,
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                    async {
                        bicerin_storage::filters::get_latest_receipt(
                            &self.store,
                            room_id,
                            user_id,
                            "m.read",
                            "",
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                    async {
                        bicerin_storage::filters::get_latest_receipt(
                            &self.store,
                            room_id,
                            user_id,
                            "m.read.private",
                            "",
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                    async {
                        bicerin_storage::rooms::get_room_members_by_membership(
                            &self.store,
                            room_id,
                            "join",
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                    async {
                        bicerin_storage::rooms::get_room_members_by_membership(
                            &self.store,
                            room_id,
                            "invite",
                        )
                        .await
                        .map_err(|e| BicerinError::Internal(e.to_string()))
                    },
                )?;
            let room_account_data = room_account_data
                .into_iter()
                .filter(|record| {
                    is_initial
                        || (record.stream_id > since_position && record.stream_id <= current_position)
                })
                .map(|record| serde_json::json!({"type": record.event_type, "content": record.content}))
                .filter(|event| {
                    room_filter
                        .and_then(|room| room.account_data.as_ref())
                        .is_none_or(|event_filter| matches_event_value(event, event_filter))
                })
                .map(|event| apply_event_fields(event, filter.as_ref()))
                .collect();

            let mut ephemeral_events = Vec::new();
            if let Some(content) = receipt_content(receipt_records, user_id) {
                ephemeral_events.push(serde_json::json!({"type":"m.receipt","content":content}));
            }
            if let Some(user_ids) = self
                .bus
                .typing_snapshot(room_id, since_position, is_initial)
            {
                ephemeral_events.push(serde_json::json!({
                    "type":"m.typing",
                    "content":{"user_ids":user_ids}
                }));
            }
            let ephemeral_events = ephemeral_events
                .into_iter()
                .filter(|event| {
                    room_filter
                        .and_then(|room| room.ephemeral.as_ref())
                        .is_none_or(|event_filter| matches_event_value(event, event_filter))
                })
                .map(|event| apply_event_fields(event, filter.as_ref()))
                .collect();

            let read_position = public_receipt
                .into_iter()
                .chain(private_receipt)
                .map(|receipt| receipt.event_stream_id)
                .max()
                .unwrap_or(own_membership.stream_id);
            let (notification_count, highlight_count) = tokio::try_join!(
                async {
                    bicerin_storage::events::count_unread_messages(
                        &self.store,
                        room_id,
                        user_id,
                        read_position,
                        current_position,
                    )
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))
                },
                async {
                    bicerin_storage::events::count_highlighted_messages(
                        &self.store,
                        room_id,
                        user_id,
                        user_id,
                        read_position,
                        current_position,
                    )
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))
                },
            )?;
            let mut hero_candidates: Vec<_> = joined_members
                .iter()
                .filter(|member| member.user_id != user_id)
                .collect();
            hero_candidates.sort_by_key(|member| member.stream_id);
            let heroes: Vec<String> = hero_candidates
                .into_iter()
                .take(5)
                .map(|member| member.user_id.clone())
                .collect();
            let summary = RoomSummary {
                joined_member_count: Some(joined_members.len() as u64),
                invited_member_count: Some(invited_members.len() as u64),
                heroes: (!heroes.is_empty()).then_some(heroes),
            };

            join_map.insert(
                room_id.clone(),
                JoinedRoomSync {
                    timeline: Timeline {
                        events: timeline_events,
                        limited,
                        prev_batch,
                    },
                    state: State {
                        events: state_events,
                    },
                    ephemeral: Ephemeral {
                        events: ephemeral_events,
                    },
                    account_data: AccountData {
                        events: room_account_data,
                    },
                    summary,
                    unread_notifications: UnreadNotificationCounts {
                        notification_count,
                        highlight_count,
                    },
                },
            );
        }

        for membership in invited_memberships {
            if !room_is_included(&membership.room_id, room_filter) {
                continue;
            }
            if since.is_some() && membership.stream_id <= since_position {
                continue;
            }

            let states =
                bicerin_storage::rooms::get_full_room_state(&self.store, &membership.room_id)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?;
            let invite_state = states
                .iter()
                .map(state_record_to_stripped_event)
                .map(|event| apply_event_fields(event, filter.as_ref()))
                .collect();
            invite_map.insert(
                membership.room_id,
                InvitedRoomSync {
                    invite_state: InviteState {
                        events: invite_state,
                    },
                },
            );
        }

        for membership in departed_memberships {
            // Leaves and bans are always reported incrementally; an initial
            // sync only includes left rooms when the filter asks for them.
            let include_leave = room_filter.and_then(|room| room.include_leave);
            if (since.is_none() && !include_leave.unwrap_or(false))
                || (since.is_some() && include_leave == Some(false))
                || !room_is_included(&membership.room_id, room_filter)
            {
                continue;
            }
            if since.is_some() && membership.stream_id <= since_position {
                continue;
            }

            // Bound the timeline to the leave/ban itself so events sent after
            // the user left are never exposed.
            let upper_bound = membership.stream_id.saturating_add(1);
            let events = bicerin_storage::events::get_events_in_room(
                &self.store,
                &membership.room_id,
                upper_bound,
                500,
                "b",
            )
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
            let candidates: Vec<_> = events
                .iter()
                .rev()
                .filter(|event| event.stream_id > since_position)
                .filter(|event| {
                    room_filter
                        .and_then(|room| room.timeline.as_ref())
                        .is_none_or(|event_filter| matches_event_record(event, event_filter))
                })
                .collect();
            let has_more_filtered_events = candidates.len() > timeline_limit as usize;
            let selected = &candidates[candidates.len().saturating_sub(timeline_limit as usize)..];
            let prev_batch = Some(prev_batch_token(
                selected.first().map(|e| e.stream_id),
                since.as_deref(),
                upper_bound,
            ));
            let timeline_senders: std::collections::HashSet<String> =
                selected.iter().map(|e| e.sender.clone()).collect();
            let timeline_events = selected
                .iter()
                .map(|e| apply_event_fields(event_record_to_client_event(e), filter.as_ref()))
                .collect();
            let limited = has_more_filtered_events
                || (events.len() >= 500
                    && events.last().is_some_and(|e| e.stream_id > since_position));
            let state_events = room_state_at_stream(
                &self.store,
                &membership.room_id,
                membership.stream_id,
                state_filter,
                &timeline_senders,
                user_id,
            )
            .await?
            .into_iter()
            .map(|event| apply_event_fields(event, filter.as_ref()))
            .collect();
            leave_map.insert(
                membership.room_id,
                LeftRoomSync {
                    timeline: Timeline {
                        events: timeline_events,
                        limited,
                        prev_batch,
                    },
                    state: State {
                        events: state_events,
                    },
                },
            );
        }

        let mut watched_users =
            bicerin_storage::rooms::get_joined_member_user_ids(&self.store, &joined_rooms, user_id)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
        if !watched_users.iter().any(|watched| watched == user_id) {
            watched_users.push(user_id.to_string());
        }
        let presence_since = if since.is_none() { -1 } else { since_position };
        let presence_updates = bicerin_storage::presence::get_presence_updates_for_users(
            &self.store,
            &watched_users,
            presence_since,
            current_position,
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let presence_filter = filter.as_ref().and_then(|filter| filter.presence.as_ref());
        let presence_events: Vec<_> = presence_updates
            .into_iter()
            .map(|record| {
                serde_json::json!({
                    "type": "m.presence",
                    "sender": record.user_id,
                    "content": {
                        "presence": record.presence,
                        "status_msg": record.status_msg,
                        "currently_active": record.currently_active,
                        "last_active_ago": (chrono::Utc::now().timestamp_millis() - record.last_active_ts).max(0),
                    },
                })
            })
            .filter(|event| presence_filter.is_none_or(|event_filter| matches_event_value(event, event_filter)))
            .map(|event| apply_event_fields(event, filter.as_ref()))
            .collect();

        Ok(SyncResponse {
            next_batch,
            rooms: SyncRooms {
                join: join_map,
                invite: invite_map,
                leave: leave_map,
            },
            account_data: AccountData {
                events: global_account_data,
            },
            device_lists: DeviceLists {
                changed: device_updates.changed,
                left: device_updates.left,
            },
            presence: Presence {
                events: presence_events,
            },
            to_device: ToDevice {
                events: to_device_events,
            },
            device_one_time_keys_count: Some(
                bicerin_storage::crypto::count_one_time_keys(&self.store, user_id, device_id)
                    .await
                    .map_err(|e| BicerinError::Internal(e.to_string()))?,
            ),
            device_unused_fallback_key_types: Some(
                bicerin_storage::crypto::count_unused_fallback_keys(
                    &self.store,
                    user_id,
                    device_id,
                )
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?
                .into_keys()
                .collect(),
            ),
        })
    }
}

async fn load_sync_memberships(
    store: &bicerin_storage::Store,
    user_id: &str,
) -> BicerinResult<(
    Vec<String>,
    Vec<bicerin_storage::rooms::RoomMemberRecord>,
    Vec<bicerin_storage::rooms::RoomMemberRecord>,
)> {
    let internal = |e: bicerin_storage::db::StorageError| BicerinError::Internal(e.to_string());
    let joined_rooms = bicerin_storage::rooms::get_joined_rooms(store, user_id)
        .await
        .map_err(internal)?;
    let invited =
        bicerin_storage::rooms::get_room_members_by_user_membership(store, user_id, "invite")
            .await
            .map_err(internal)?;
    let leave =
        bicerin_storage::rooms::get_room_members_by_user_membership(store, user_id, "leave")
            .await
            .map_err(internal)?;
    let banned = bicerin_storage::rooms::get_room_members_by_user_membership(store, user_id, "ban")
        .await
        .map_err(internal)?;
    let mut departed: std::collections::HashMap<String, bicerin_storage::rooms::RoomMemberRecord> =
        std::collections::HashMap::new();
    for membership in leave.into_iter().chain(banned) {
        departed
            .entry(membership.room_id.clone())
            .and_modify(|existing| {
                if membership.stream_id > existing.stream_id {
                    *existing = membership.clone();
                }
            })
            .or_insert(membership);
    }
    Ok((joined_rooms, invited, departed.into_values().collect()))
}

fn prev_batch_token(first_event: Option<i64>, since: Option<&str>, fallback: i64) -> String {
    match first_event {
        Some(stream_id) => SyncToken::new(stream_id).to_string(),
        None => since
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| SyncToken::new(fallback).to_string()),
    }
}

async fn enrich_state_records(
    store: &bicerin_storage::Store,
    records: &[bicerin_storage::rooms::RoomStateRecord],
) -> Vec<serde_json::Value> {
    if records.is_empty() {
        return vec![];
    }
    let event_ids: Vec<String> = records.iter().map(|r| r.event_id.clone()).collect();
    let fetched: std::collections::HashMap<String, bicerin_storage::events::EventRecord> =
        bicerin_storage::events::get_events_by_ids(store, &event_ids)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|event| (event.event_id.clone(), event))
            .collect();
    let mut rendered = Vec::with_capacity(records.len());
    for record in records {
        let mut value = state_record_to_client_event(record);
        match fetched.get(&record.event_id) {
            Some(event) => {
                value["origin_server_ts"] = serde_json::Value::from(event.origin_server_ts);
                if let Some(unsigned) = &event.unsigned {
                    value["unsigned"] = unsigned.clone();
                }
                if let Some(redacts) = &event.redacts {
                    value["redacts"] = serde_json::Value::String(redacts.clone());
                }
            }
            None => {
                value["origin_server_ts"] =
                    serde_json::Value::from(record.updated_at.timestamp_millis());
            }
        }
        rendered.push(value);
    }
    rendered
}

/// Reconstructs room state as it existed immediately at or before
/// `through_stream_id`, without exposing any later state events.
async fn room_state_at_stream(
    store: &bicerin_storage::Store,
    room_id: &str,
    through_stream_id: i64,
    filter: Option<&StateFilter>,
    timeline_senders: &std::collections::HashSet<String>,
    user_id: &str,
) -> BicerinResult<Vec<serde_json::Value>> {
    let internal = |e: bicerin_storage::db::StorageError| BicerinError::Internal(e.to_string());
    let mut cursor = through_stream_id.saturating_add(1);
    let mut seen: std::collections::HashSet<(String, String)> = std::collections::HashSet::new();
    let mut state_events: Vec<bicerin_storage::events::EventRecord> = Vec::new();
    for _ in 0..40 {
        let batch = bicerin_storage::events::get_events_in_room(store, room_id, cursor, 500, "b")
            .await
            .map_err(internal)?;
        if batch.is_empty() {
            break;
        }
        let earliest = batch.last().map(|event| event.stream_id).unwrap_or(cursor);
        let short_batch = batch.len() < 500;
        for event in batch {
            if let Some(state_key) = &event.state_key {
                if seen.insert((event.event_type.clone(), state_key.clone())) {
                    state_events.push(event);
                }
            }
        }
        if short_batch || earliest <= 1 {
            break;
        }
        cursor = earliest;
    }

    let lazy_load_members = filter
        .and_then(|filter| filter.lazy_load_members)
        .unwrap_or(false);
    let mut rendered: Vec<serde_json::Value> = state_events
        .into_iter()
        .filter(|event| {
            if lazy_load_members
                && event.event_type == "m.room.member"
                && event.state_key.as_deref() != Some(user_id)
                && !event
                    .state_key
                    .as_ref()
                    .is_some_and(|state_key| timeline_senders.contains(state_key))
            {
                return false;
            }
            match filter {
                Some(filter) => matches_state_parts(&event.event_type, &event.sender, filter),
                None => true,
            }
        })
        .map(|event| event_record_to_client_event(&event))
        .collect();
    if let Some(limit) = filter.and_then(|filter| filter.limit) {
        rendered.truncate(limit.clamp(0, 500) as usize);
    }
    Ok(rendered)
}

fn event_record_to_client_event(event: &bicerin_storage::events::EventRecord) -> serde_json::Value {
    let mut obj = serde_json::json!({
        "event_id": event.event_id,
        "room_id": event.room_id,
        "sender": event.sender,
        "type": event.event_type,
        "origin_server_ts": event.origin_server_ts,
        "content": event.content,
    });
    if let Some(sk) = &event.state_key {
        obj["state_key"] = serde_json::Value::String(sk.clone());
    }
    if let Some(redacts) = &event.redacts {
        obj["redacts"] = serde_json::Value::String(redacts.clone());
    }
    if let Some(u) = &event.unsigned {
        obj["unsigned"] = u.clone();
    }
    obj
}

fn state_record_to_client_event(
    state: &bicerin_storage::rooms::RoomStateRecord,
) -> serde_json::Value {
    serde_json::json!({
        "type": state.event_type,
        "state_key": state.state_key,
        "content": state.content,
        "sender": state.sender,
        "event_id": state.event_id,
        "origin_server_ts": 0,
        "room_id": state.room_id,
    })
}

fn state_record_to_stripped_event(
    state: &bicerin_storage::rooms::RoomStateRecord,
) -> serde_json::Value {
    serde_json::json!({
        "type": state.event_type,
        "state_key": state.state_key,
        "content": state.content,
        "sender": state.sender,
    })
}

fn receipt_content(
    receipts: Vec<bicerin_storage::filters::RoomReceiptRecord>,
    requesting_user: &str,
) -> Option<serde_json::Value> {
    let mut content = serde_json::Map::new();
    for receipt in receipts {
        if receipt.receipt_type == "m.read.private" && receipt.user_id != requesting_user {
            continue;
        }
        let mut data = serde_json::Map::new();
        if let Some(timestamp) = receipt.timestamp {
            data.insert("ts".into(), serde_json::Value::from(timestamp));
        }
        if !receipt.thread_id.is_empty() {
            data.insert(
                "thread_id".into(),
                serde_json::Value::String(receipt.thread_id),
            );
        }
        content
            .entry(receipt.event_id)
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()?
            .entry(receipt.receipt_type)
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()?
            .insert(receipt.user_id, serde_json::Value::Object(data));
    }
    (!content.is_empty()).then_some(serde_json::Value::Object(content))
}

fn room_is_included(room_id: &str, filter: Option<&RoomFilter>) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    if filter
        .rooms
        .as_ref()
        .is_some_and(|rooms| !rooms.iter().any(|room| room == room_id))
    {
        return false;
    }
    !filter
        .not_rooms
        .as_ref()
        .is_some_and(|rooms| rooms.iter().any(|room| room == room_id))
}

fn matches_event_record(
    event: &bicerin_storage::events::EventRecord,
    filter: &EventFilter,
) -> bool {
    matches_event_parts(&event.event_type, &event.sender, &event.content, filter)
}

fn matches_event_value(event: &serde_json::Value, filter: &EventFilter) -> bool {
    let event_type = event
        .get("type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let sender = event
        .get("sender")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let content = event.get("content").unwrap_or(&serde_json::Value::Null);
    matches_event_parts(event_type, sender, content, filter)
}

fn matches_event_parts(
    event_type: &str,
    sender: &str,
    content: &serde_json::Value,
    filter: &EventFilter,
) -> bool {
    if filter
        .types
        .as_ref()
        .is_some_and(|types| !types.iter().any(|t| wildcard_match(t, event_type)))
        || filter
            .not_types
            .as_ref()
            .is_some_and(|types| types.iter().any(|t| wildcard_match(t, event_type)))
        || filter
            .senders
            .as_ref()
            .is_some_and(|senders| !senders.iter().any(|value| value == sender))
        || filter
            .not_senders
            .as_ref()
            .is_some_and(|senders| senders.iter().any(|value| value == sender))
    {
        return false;
    }
    if let Some(contains_url) = filter.contains_url {
        let has_url = content
            .get("url")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|url| !url.is_empty());
        if contains_url != has_url {
            return false;
        }
    }
    true
}

/// Glob matching where `*` matches any sequence of characters (including an
/// empty sequence) and can appear multiple times in a pattern.
fn wildcard_match(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let (mut pattern_index, mut value_index) = (0usize, 0usize);
    let mut star_index: Option<usize> = None;
    let mut star_match_index = 0usize;
    while value_index < value.len() {
        if pattern_index < pattern.len() && pattern[pattern_index] == value[value_index] {
            pattern_index += 1;
            value_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            star_index = Some(pattern_index);
            pattern_index += 1;
            star_match_index = value_index;
        } else if let Some(star) = star_index {
            pattern_index = star + 1;
            star_match_index += 1;
            value_index = star_match_index;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

fn matches_state_parts(event_type: &str, sender: &str, filter: &StateFilter) -> bool {
    filter
        .types
        .as_ref()
        .is_none_or(|types| types.iter().any(|t| wildcard_match(t, event_type)))
        && !filter
            .not_types
            .as_ref()
            .is_some_and(|types| types.iter().any(|t| wildcard_match(t, event_type)))
        && filter
            .senders
            .as_ref()
            .is_none_or(|senders| senders.iter().any(|value| value == sender))
        && !filter
            .not_senders
            .as_ref()
            .is_some_and(|senders| senders.iter().any(|value| value == sender))
}

fn matches_state_record(
    record: &bicerin_storage::rooms::RoomStateRecord,
    filter: &StateFilter,
) -> bool {
    matches_state_parts(&record.event_type, &record.sender, filter)
}

#[cfg(test)]
fn matches_state_event(event: &serde_json::Value, filter: &StateFilter) -> bool {
    let event_type = event
        .get("type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let sender = event
        .get("sender")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    matches_state_parts(event_type, sender, filter)
}

fn apply_event_fields(
    mut event: serde_json::Value,
    filter: Option<&SyncFilter>,
) -> serde_json::Value {
    let Some(fields) = filter.and_then(|filter| filter.event_fields.as_ref()) else {
        return event;
    };
    let Some(object) = event.as_object_mut() else {
        return event;
    };
    object.retain(|field, _| fields.iter().any(|allowed| allowed == field));
    event
}

#[cfg(test)]
mod filter_tests {
    use super::{
        apply_event_fields, matches_event_parts, matches_state_event, room_is_included,
        wildcard_match,
    };
    use crate::filter::{EventFilter, RoomFilter, StateFilter, SyncFilter};
    use serde_json::json;

    #[test]
    fn room_filters_include_and_exclude_rooms() {
        let filter = RoomFilter {
            rooms: Some(vec!["!keep:example.org".into()]),
            not_rooms: Some(vec!["!drop:example.org".into()]),
            ..Default::default()
        };
        assert!(room_is_included("!keep:example.org", Some(&filter)));
        assert!(!room_is_included("!other:example.org", Some(&filter)));
        assert!(!room_is_included("!drop:example.org", Some(&filter)));
    }

    #[test]
    fn event_filters_match_types_senders_and_url_presence() {
        let filter = EventFilter {
            types: Some(vec!["m.room.*".into()]),
            senders: Some(vec!["@alice:example.org".into()]),
            contains_url: Some(true),
            ..Default::default()
        };
        assert!(matches_event_parts(
            "m.room.message",
            "@alice:example.org",
            &json!({"url":"mxc://example.org/id"}),
            &filter
        ));
        assert!(!matches_event_parts(
            "m.room.message",
            "@bob:example.org",
            &json!({"url":"mxc://example.org/id"}),
            &filter
        ));
        assert!(!matches_event_parts(
            "m.room.message",
            "@alice:example.org",
            &json!({}),
            &filter
        ));
        assert!(wildcard_match("m.*.message", "m.room.message"));
        assert!(!wildcard_match("m.*.message", "m.room.encrypted"));
    }

    #[test]
    fn state_filter_limits_types_and_event_fields_are_applied() {
        let state_filter = StateFilter {
            types: Some(vec!["m.room.name".into()]),
            ..Default::default()
        };
        assert!(matches_state_event(
            &json!({"type":"m.room.name"}),
            &state_filter
        ));
        assert!(!matches_state_event(
            &json!({"type":"m.room.member"}),
            &state_filter
        ));

        let filter = SyncFilter {
            event_fields: Some(vec!["type".into(), "content".into()]),
            ..Default::default()
        };
        assert_eq!(
            apply_event_fields(
                json!({"type":"m.room.message","sender":"@a:x","content":{}}),
                Some(&filter)
            ),
            json!({"type":"m.room.message","content":{}})
        );
    }
}

#[cfg(test)]
mod receipt_tests {
    use super::receipt_content;
    use bicerin_storage::filters::RoomReceiptRecord;
    use chrono::Utc;

    fn receipt(user_id: &str, receipt_type: &str, event_id: &str) -> RoomReceiptRecord {
        RoomReceiptRecord {
            room_id: "!room:example.org".into(),
            user_id: user_id.into(),
            receipt_type: receipt_type.into(),
            thread_id: String::new(),
            event_id: event_id.into(),
            event_stream_id: 4,
            stream_id: 5,
            timestamp: Some(123),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn receipt_sync_payload_hides_other_users_private_receipts() {
        let payload = receipt_content(
            vec![
                receipt("@alice:example.org", "m.read.private", "$a:example.org"),
                receipt("@bob:example.org", "m.read.private", "$b:example.org"),
                receipt("@bob:example.org", "m.read", "$c:example.org"),
            ],
            "@alice:example.org",
        )
        .expect("public and own private receipts");

        assert!(payload["$a:example.org"]["m.read.private"]
            .get("@alice:example.org")
            .is_some());
        assert!(payload["$b:example.org"].is_null());
        assert!(payload["$c:example.org"]["m.read"]
            .get("@bob:example.org")
            .is_some());
    }
}
