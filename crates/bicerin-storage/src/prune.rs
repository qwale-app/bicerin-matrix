//! Room pruning primitives: finding rooms that look unused and deleting rooms (with every record that belongs
//! to them). The policy for *which* rooms to remove lives in `bicerin-events::retention`.

use crate::db::StorageResult;
use crate::store::Store;

/// What the pruner needs to know about one room.
#[derive(Debug, Clone)]
pub struct RoomActivity {
    pub room_id: String,
    /// When the room was created (ms since the epoch).
    pub created_ts: i64,
    /// Users who are joined or invited.
    pub members: Vec<String>,
    /// Timestamp of the newest event, state change, or membership update.
    pub last_message_ts: Option<i64>,
}

/// Rooms created before `created_before_ts` (ms), with their members and latest activity time.
pub async fn room_activity(
    store: &Store,
    created_before_ts: i64,
) -> StorageResult<Vec<RoomActivity>> {
    match store {
        Store::Postgres(pool) => pg::room_activity(pool, created_before_ts).await,
        Store::Mongo(backend) => mongo::room_activity(&backend.database, created_before_ts).await,
    }
}

/// Deletes rooms and everything keyed by them (events, state, members, receipts, aliases,
/// room account data, backup sessions, ...). Returns how many rooms were removed.
pub async fn delete_rooms(store: &Store, room_ids: &[String]) -> StorageResult<u64> {
    let mut removed = 0;
    for chunk in room_ids.chunks(300) {
        removed += match store {
            Store::Postgres(pool) => pg::delete_rooms(pool, chunk).await?,
            Store::Mongo(backend) => mongo::delete_rooms(&backend.database, chunk).await?,
        };
    }
    Ok(removed)
}

/// Removes records that point at rooms that no longer exist. Returns how many records were removed.
pub async fn delete_orphaned_room_records(store: &Store) -> StorageResult<u64> {
    match store {
        Store::Postgres(pool) => pg::delete_orphaned_room_records(pool).await,
        Store::Mongo(backend) => mongo::delete_orphaned_room_records(&backend.database).await,
    }
}

/// Tables/collections that hold per-room data and are keyed by `room_id`. `rooms` itself goes last.
const ROOM_KEYED: [&str; 10] = [
    "event_relations",
    "events",
    "room_state",
    "room_members",
    "room_receipts",
    "room_aliases",
    "user_room_cursors",
    "account_data",
    "room_key_backup_sessions",
    "rooms",
];

mod pg {
    use super::{RoomActivity, ROOM_KEYED};
    use crate::db::StorageResult;
    use std::collections::HashMap;

    pub async fn room_activity(
        pool: &sqlx::PgPool,
        created_before_ts: i64,
    ) -> StorageResult<Vec<RoomActivity>> {
        let rooms: Vec<(String, i64)> =
            sqlx::query_as("SELECT room_id, creation_ts FROM rooms WHERE creation_ts < $1")
                .bind(created_before_ts)
                .fetch_all(pool)
                .await?;
        let mut out: HashMap<String, RoomActivity> = rooms
            .into_iter()
            .map(|(room_id, created_ts)| {
                (
                    room_id.clone(),
                    RoomActivity {
                        room_id,
                        created_ts,
                        members: vec![],
                        last_message_ts: None,
                    },
                )
            })
            .collect();
        let ids: Vec<String> = out.keys().cloned().collect();
        for chunk in ids.chunks(1000) {
            let members: Vec<(String, String, i64)> = sqlx::query_as(
                "SELECT room_id, user_id, (EXTRACT(EPOCH FROM updated_at) * 1000)::bigint \
                 FROM room_members WHERE membership IN ('join','invite') AND room_id = ANY($1)",
            )
            .bind(chunk)
            .fetch_all(pool)
            .await?;
            for (room_id, user_id, updated_ms) in members {
                if let Some(room) = out.get_mut(&room_id) {
                    room.members.push(user_id);
                    room.last_message_ts = Some(
                        room.last_message_ts
                            .map_or(updated_ms, |current| current.max(updated_ms)),
                    );
                }
            }
            let last: Vec<(String, Option<i64>)> = sqlx::query_as(
                "SELECT room_id, MAX(origin_server_ts) FROM events WHERE room_id = ANY($1) GROUP BY room_id",
            )
            .bind(chunk)
            .fetch_all(pool)
            .await?;
            for (room_id, ts) in last {
                if let (Some(room), Some(ts)) = (out.get_mut(&room_id), ts) {
                    room.last_message_ts =
                        Some(room.last_message_ts.map_or(ts, |current| current.max(ts)));
                }
            }
        }
        Ok(out.into_values().collect())
    }

    pub async fn delete_rooms(pool: &sqlx::PgPool, ids: &[String]) -> StorageResult<u64> {
        let mut tx = pool.begin().await?;
        let mut removed = 0;
        for table in ROOM_KEYED {
            let result = if table == "account_data" {
                sqlx::query("DELETE FROM account_data WHERE room_id = ANY($1) AND room_id <> ''")
                    .bind(ids)
                    .execute(&mut *tx)
                    .await?
            } else {
                sqlx::query(&format!("DELETE FROM {table} WHERE room_id = ANY($1)"))
                    .bind(ids)
                    .execute(&mut *tx)
                    .await?
            };
            if table == "rooms" {
                removed = result.rows_affected();
            }
        }
        // Queued push and appservice deliveries embed the room ID in their
        // JSON payload rather than a room_id column; drop them as well.
        sqlx::query(
            "DELETE FROM pending_pushes WHERE payload->'notification'->>'room_id' = ANY($1)",
        )
        .bind(ids)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM appservice_transactions WHERE payload->'events'->0->>'room_id' = ANY($1)",
        )
        .bind(ids)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(removed)
    }

    pub async fn delete_orphaned_room_records(pool: &sqlx::PgPool) -> StorageResult<u64> {
        let mut removed = 0;
        for table in ROOM_KEYED.iter().filter(|name| **name != "rooms") {
            let sql = if *table == "account_data" {
                "DELETE FROM account_data WHERE room_id <> '' AND room_id NOT IN (SELECT room_id FROM rooms)".to_string()
            } else {
                // Fixed table names come from the static ROOM_KEYED list.
                format!("DELETE FROM {table} WHERE room_id NOT IN (SELECT room_id FROM rooms)")
            };
            let result = sqlx::query(&sql).execute(pool).await?;
            removed += result.rows_affected();
        }
        Ok(removed)
    }
}

mod mongo {
    use super::{RoomActivity, ROOM_KEYED};
    use crate::db::StorageResult;
    use futures::stream::TryStreamExt;
    use mongodb::bson::{doc, Bson, Document};
    use mongodb::Database;
    use std::collections::{HashMap, HashSet};

    fn as_i64(value: Option<&Bson>) -> Option<i64> {
        match value? {
            Bson::Int64(v) => Some(*v),
            Bson::Int32(v) => Some(i64::from(*v)),
            Bson::Double(v) => Some(*v as i64),
            _ => None,
        }
    }

    pub async fn room_activity(
        db: &Database,
        created_before_ts: i64,
    ) -> StorageResult<Vec<RoomActivity>> {
        let rooms: Vec<Document> = db
            .collection::<Document>("rooms")
            .find(doc! { "creation_ts": { "$lt": created_before_ts } })
            .projection(doc! { "room_id": 1, "creation_ts": 1 })
            .await?
            .try_collect()
            .await?;
        let mut out: HashMap<String, RoomActivity> = HashMap::new();
        for room in rooms {
            if let Ok(room_id) = room.get_str("room_id") {
                out.insert(
                    room_id.to_string(),
                    RoomActivity {
                        room_id: room_id.to_string(),
                        created_ts: as_i64(room.get("creation_ts")).unwrap_or(0),
                        members: vec![],
                        last_message_ts: None,
                    },
                );
            }
        }
        let ids: Vec<String> = out.keys().cloned().collect();
        for chunk in ids.chunks(1000) {
            let members: Vec<Document> = db
                .collection::<Document>("room_members")
                .find(doc! { "room_id": { "$in": chunk }, "membership": { "$in": ["join", "invite"] } })
                .projection(doc! { "room_id": 1, "user_id": 1, "updated_at": 1 })
                .await?
                .try_collect()
                .await?;
            for member in members {
                if let (Ok(room_id), Ok(user_id)) =
                    (member.get_str("room_id"), member.get_str("user_id"))
                {
                    let updated = member
                        .get_datetime("updated_at")
                        .map(|date| date.timestamp_millis())
                        .ok();
                    if let Some(room) = out.get_mut(room_id) {
                        room.members.push(user_id.to_string());
                        if let Some(ts) = updated {
                            room.last_message_ts =
                                Some(room.last_message_ts.map_or(ts, |current| current.max(ts)));
                        }
                    }
                }
            }
            let last: Vec<Document> = db
                .collection::<Document>("events")
                .aggregate(vec![
                    doc! { "$match": { "room_id": { "$in": chunk } } },
                    doc! { "$group": { "_id": "$room_id", "last": { "$max": "$origin_server_ts" } } },
                ])
                .await?
                .try_collect()
                .await?;
            for row in last {
                if let (Ok(room_id), Some(ts)) = (row.get_str("_id"), as_i64(row.get("last"))) {
                    if let Some(room) = out.get_mut(room_id) {
                        room.last_message_ts =
                            Some(room.last_message_ts.map_or(ts, |current| current.max(ts)));
                    }
                }
            }
        }
        Ok(out.into_values().collect())
    }

    pub async fn delete_rooms(db: &Database, ids: &[String]) -> StorageResult<u64> {
        // MongoDB transactions require a replica set. Try a transaction first
        // and fall back to sequential deletes on standalone deployments.
        if let Ok(mut session) = db.client().start_session().await {
            if session.start_transaction().await.is_ok() {
                let mut removed = 0;
                let mut ok = true;
                for collection in ROOM_KEYED {
                    let filter = if collection == "account_data" {
                        doc! { "room_id": { "$in": ids, "$ne": "" } }
                    } else {
                        doc! { "room_id": { "$in": ids } }
                    };
                    match db
                        .collection::<Document>(collection)
                        .delete_many(filter)
                        .session(&mut session)
                        .await
                    {
                        Ok(result) => {
                            if collection == "rooms" {
                                removed = result.deleted_count;
                            }
                        }
                        Err(_) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if ok {
                    match db
                        .collection::<Document>("pending_pushes")
                        .delete_many(doc! { "payload.notification.room_id": { "$in": ids } })
                        .session(&mut session)
                        .await
                    {
                        Ok(_) => {}
                        Err(_) => ok = false,
                    }
                }
                if ok {
                    match db
                        .collection::<Document>("appservice_transactions")
                        .delete_many(doc! { "payload.events.room_id": { "$in": ids } })
                        .session(&mut session)
                        .await
                    {
                        Ok(_) => {}
                        Err(_) => ok = false,
                    }
                }
                if ok && session.commit_transaction().await.is_ok() {
                    return Ok(removed);
                }
                let _ = session.abort_transaction().await;
            }
        }
        let mut removed = 0;
        for collection in ROOM_KEYED {
            let filter = if collection == "account_data" {
                doc! { "room_id": { "$in": ids, "$ne": "" } }
            } else {
                doc! { "room_id": { "$in": ids } }
            };
            let result = db
                .collection::<Document>(collection)
                .delete_many(filter)
                .await?;
            if collection == "rooms" {
                removed = result.deleted_count;
            }
        }
        db.collection::<Document>("pending_pushes")
            .delete_many(doc! { "payload.notification.room_id": { "$in": ids } })
            .await?;
        db.collection::<Document>("appservice_transactions")
            .delete_many(doc! { "payload.events.room_id": { "$in": ids } })
            .await?;
        Ok(removed)
    }

    pub async fn delete_orphaned_room_records(db: &Database) -> StorageResult<u64> {
        let existing: HashSet<String> = db
            .collection::<Document>("rooms")
            .distinct("room_id", doc! {})
            .await?
            .into_iter()
            .filter_map(|value| value.as_str().map(str::to_string))
            .collect();
        let mut removed = 0;
        for collection in ROOM_KEYED.iter().filter(|name| **name != "rooms") {
            let orphans: Vec<String> = db
                .collection::<Document>(collection)
                .distinct("room_id", doc! {})
                .await?
                .into_iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .filter(|room_id| !room_id.is_empty() && !existing.contains(room_id))
                .collect();
            for chunk in orphans.chunks(300) {
                removed += db
                    .collection::<Document>(collection)
                    .delete_many(doc! { "room_id": { "$in": chunk } })
                    .await?
                    .deleted_count;
            }
        }
        Ok(removed)
    }
}
