use crate::{db::StorageResult, store::Store};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct UserFilterRecord {
    pub user_id: String,
    pub filter_id: String,
    pub filter_json: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

pub async fn upsert_filter(store: &Store, record: &UserFilterRecord) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            sqlx::query("INSERT INTO user_filters(user_id,filter_id,filter_json,created_at) VALUES($1,$2,$3,$4) ON CONFLICT(user_id,filter_id) DO UPDATE SET filter_json=$3,created_at=$4")
                .bind(&record.user_id)
                .bind(&record.filter_id)
                .bind(&record.filter_json)
                .bind(record.created_at)
                .execute(pool)
                .await?;
        }
        Store::Mongo(backend) => {
            backend
                .database
                .collection::<UserFilterRecord>("user_filters")
                .replace_one(
                    mongodb::bson::doc! {"user_id": &record.user_id, "filter_id": &record.filter_id},
                    record,
                )
                .upsert(true)
                .await?;
        }
    }
    Ok(())
}

pub async fn get_filter(
    store: &Store,
    user_id: &str,
    filter_id: &str,
) -> StorageResult<Option<UserFilterRecord>> {
    match store {
        Store::Postgres(pool) => Ok(sqlx::query_as::<_, UserFilterRecord>(
            "SELECT user_id,filter_id,filter_json,created_at FROM user_filters WHERE user_id=$1 AND filter_id=$2",
        )
        .bind(user_id)
        .bind(filter_id)
        .fetch_optional(pool)
        .await?),
        Store::Mongo(backend) => Ok(backend
            .database
            .collection::<UserFilterRecord>("user_filters")
            .find_one(mongodb::bson::doc! {"user_id": user_id, "filter_id": filter_id})
            .await?),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct RoomReceiptRecord {
    pub room_id: String,
    pub user_id: String,
    pub receipt_type: String,
    pub thread_id: String,
    #[serde(default)]
    pub event_id: String,
    pub event_stream_id: i64,
    pub stream_id: i64,
    pub timestamp: Option<i64>,
    #[serde(deserialize_with = "crate::flex_datetime::deserialize")]
    pub updated_at: DateTime<Utc>,
}

pub async fn upsert_receipt(store: &Store, record: &RoomReceiptRecord) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            sqlx::query("INSERT INTO room_receipts(room_id,user_id,receipt_type,thread_id,event_id,event_stream_id,stream_id,timestamp,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(room_id,user_id,receipt_type,thread_id) DO UPDATE SET event_id=$5,event_stream_id=$6,stream_id=$7,timestamp=$8,updated_at=$9 WHERE room_receipts.stream_id < $7")
                .bind(&record.room_id)
                .bind(&record.user_id)
                .bind(&record.receipt_type)
                .bind(&record.thread_id)
                .bind(&record.event_id)
                .bind(record.event_stream_id)
                .bind(record.stream_id)
                .bind(record.timestamp)
                .bind(record.updated_at)
                .execute(pool)
                .await?;
            Ok(())
        }
        Store::Mongo(backend) => {
            let collection = backend
                .database
                .collection::<RoomReceiptRecord>("room_receipts");
            let identity = mongodb::bson::doc! {
                "room_id": &record.room_id,
                "user_id": &record.user_id,
                "receipt_type": &record.receipt_type,
                "thread_id": &record.thread_id,
            };
            let cond = mongodb::bson::doc! {
                "$lt": [ { "$ifNull": ["$stream_id", -1i64] }, record.stream_id ]
            };
            let timestamp = mongodb::bson::to_bson(&record.timestamp)
                .map_err(|error| crate::db::StorageError::Internal(error.to_string()))?;
            let updated_at = mongodb::bson::to_bson(&record.updated_at)
                .map_err(|error| crate::db::StorageError::Internal(error.to_string()))?;
            collection
                .update_one(
                    identity,
                    vec![mongodb::bson::doc! { "$set": {
                        "room_id": &record.room_id,
                        "user_id": &record.user_id,
                        "receipt_type": &record.receipt_type,
                        "thread_id": &record.thread_id,
                        "event_id": { "$cond": [cond.clone(), { "$literal": &record.event_id }, "$event_id"] },
                        "event_stream_id": { "$cond": [cond.clone(), record.event_stream_id, { "$ifNull": ["$event_stream_id", 0i64] }] },
                        "stream_id": { "$cond": [cond.clone(), record.stream_id, { "$ifNull": ["$stream_id", 0i64] }] },
                        "timestamp": { "$cond": [cond.clone(), timestamp, "$timestamp"] },
                        "updated_at": { "$cond": [cond, updated_at, "$updated_at"] },
                    } }],
                )
                .upsert(true)
                .await?;
            Ok(())
        }
    }
}

pub async fn get_receipts_since(
    store: &Store,
    room_id: &str,
    since: i64,
    to: i64,
) -> StorageResult<Vec<RoomReceiptRecord>> {
    match store {
        Store::Postgres(pool) => Ok(sqlx::query_as::<_, RoomReceiptRecord>(
            "SELECT room_id,user_id,receipt_type,thread_id,event_id,event_stream_id,stream_id,timestamp,updated_at FROM room_receipts WHERE room_id=$1 AND stream_id>$2 AND stream_id<=$3 ORDER BY stream_id",
        )
        .bind(room_id)
        .bind(since)
        .bind(to)
        .fetch_all(pool)
        .await?),
        Store::Mongo(backend) => {
            use futures::stream::TryStreamExt;
            let cursor = backend
                .database
                .collection::<RoomReceiptRecord>("room_receipts")
                .find(mongodb::bson::doc! {
                    "room_id": room_id,
                    "stream_id": {"$gt": since, "$lte": to},
                })
                .sort(mongodb::bson::doc! {"stream_id": 1})
                .await?;
            Ok(cursor.try_collect().await?)
        }
    }
}

/// Rooms (among `room_ids`) with any receipt newer than `since`, in one query.
pub async fn get_rooms_with_receipts_since(
    store: &Store,
    room_ids: &[String],
    since: i64,
) -> StorageResult<Vec<String>> {
    if room_ids.is_empty() {
        return Ok(Vec::new());
    }
    match store {
        Store::Postgres(pool) => {
            let rows: Vec<(String,)> = sqlx::query_as(
                "SELECT DISTINCT room_id FROM room_receipts WHERE stream_id>$1 AND room_id = ANY($2)",
            )
            .bind(since)
            .bind(room_ids)
            .fetch_all(pool)
            .await?;
            Ok(rows.into_iter().map(|(room_id,)| room_id).collect())
        }
        Store::Mongo(backend) => {
            let values = backend
                .database
                .collection::<mongodb::bson::Document>("room_receipts")
                .distinct(
                    "room_id",
                    mongodb::bson::doc! {"stream_id": {"$gt": since}, "room_id": {"$in": room_ids}},
                )
                .await?;
            Ok(values
                .into_iter()
                .filter_map(|value| match value {
                    mongodb::bson::Bson::String(room_id) => Some(room_id),
                    _ => None,
                })
                .collect())
        }
    }
}

pub async fn get_latest_receipt(
    store: &Store,
    room_id: &str,
    user_id: &str,
    receipt_type: &str,
    thread_id: &str,
) -> StorageResult<Option<RoomReceiptRecord>> {
    match store {
        Store::Postgres(pool) => Ok(sqlx::query_as::<_, RoomReceiptRecord>(
            "SELECT room_id,user_id,receipt_type,thread_id,event_id,event_stream_id,stream_id,timestamp,updated_at FROM room_receipts WHERE room_id=$1 AND user_id=$2 AND receipt_type=$3 AND thread_id=$4",
        )
        .bind(room_id)
        .bind(user_id)
        .bind(receipt_type)
        .bind(thread_id)
        .fetch_optional(pool)
        .await?),
        Store::Mongo(backend) => Ok(backend
            .database
            .collection::<RoomReceiptRecord>("room_receipts")
            .find_one(mongodb::bson::doc! {
                "room_id": room_id,
                "user_id": user_id,
                "receipt_type": receipt_type,
                "thread_id": thread_id,
            })
            .await?),
    }
}
