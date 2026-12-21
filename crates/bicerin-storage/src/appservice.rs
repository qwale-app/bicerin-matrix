#[derive(Debug, Clone, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct AppserviceRecord {
    pub id: String,
    pub url: String,
    pub as_token: String,
    pub hs_token: String,
    pub sender_localpart: String,
    pub namespaces: serde_json::Value,
    pub rate_limited: bool,
    pub protocols: Option<serde_json::Value>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct AppserviceTransactionRecord {
    pub transaction_id: String,
    pub appservice_id: String,
    pub first_stream_id: i64,
    pub last_stream_id: i64,
    pub payload: serde_json::Value,
    pub attempts: i32,
    pub next_retry_at: Option<chrono::DateTime<chrono::Utc>>,
    pub delivered_at: Option<chrono::DateTime<chrono::Utc>>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// The appservice's own bot user, per its `sender_localpart`. This user is
/// always implicitly permitted regardless of the `users` namespace regexes.
pub fn bot_user_id(record: &AppserviceRecord, server_name: &str) -> String {
    format!("@{}:{}", record.sender_localpart, server_name)
}

/// Checks whether `value` matches any regex in the given namespace `kind`
/// (`"users"`, `"aliases"`, or `"rooms"`) of an appservice registration's
/// `namespaces` JSON blob (`{"users": [{"regex": "...", "exclusive": true}], ...}`).
fn cached_regex(pattern: &str) -> Option<regex::Regex> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<HashMap<String, Option<regex::Regex>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(hit) = cache
        .lock()
        .expect("appservice regex cache lock poisoned")
        .get(pattern)
    {
        return hit.clone();
    }
    let compiled = regex::RegexBuilder::new(pattern)
        .size_limit(1 << 20)
        .dfa_size_limit(1 << 20)
        .build()
        .ok();
    let mut guard = cache.lock().expect("appservice regex cache lock poisoned");
    if guard.len() >= 1024 {
        guard.clear();
    }
    guard.insert(pattern.to_string(), compiled.clone());
    compiled
}

pub fn namespace_matches(namespaces: &serde_json::Value, kind: &str, value: &str) -> bool {
    let Some(list) = namespaces.get(kind).and_then(|v| v.as_array()) else {
        return false;
    };
    list.iter().any(|entry| {
        entry
            .get("regex")
            .and_then(|v| v.as_str())
            .and_then(cached_regex)
            .map(|re| re.is_match(value))
            .unwrap_or(false)
    })
}

/// True if the appservice is a bridge is interested in `user_id`: either it's
/// the appservice's own bot user, or it falls within the `users` namespace.
pub fn owns_user(record: &AppserviceRecord, server_name: &str, user_id: &str) -> bool {
    user_id == bot_user_id(record, server_name)
        || namespace_matches(&record.namespaces, "users", user_id)
}

use crate::db::StorageResult;
use crate::store::Store;

pub async fn upsert_appservice(store: &Store, record: &AppserviceRecord) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => pg::upsert_appservice(pool, record).await,
        Store::Mongo(backend) => mongo::upsert_appservice(&backend.database, record).await,
    }
}

pub async fn get_appservice(store: &Store, id: &str) -> StorageResult<AppserviceRecord> {
    match store {
        Store::Postgres(pool) => pg::get_appservice(pool, id).await,
        Store::Mongo(backend) => mongo::get_appservice(&backend.database, id).await,
    }
}

pub async fn get_appservice_by_as_token(
    store: &Store,
    as_token: &str,
) -> StorageResult<AppserviceRecord> {
    match store {
        Store::Postgres(pool) => pg::get_appservice_by_as_token(pool, as_token).await,
        Store::Mongo(backend) => {
            mongo::get_appservice_by_as_token(&backend.database, as_token).await
        }
    }
}

pub async fn list_appservices(store: &Store) -> StorageResult<Vec<AppserviceRecord>> {
    match store {
        Store::Postgres(pool) => pg::list_appservices(pool).await,
        Store::Mongo(backend) => mongo::list_appservices(&backend.database).await,
    }
}

pub async fn delete_appservice(store: &Store, id: &str) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => pg::delete_appservice(pool, id).await,
        Store::Mongo(backend) => mongo::delete_appservice(&backend.database, id).await,
    }
}

pub async fn create_appservice_transaction(
    store: &Store,
    txn: &AppserviceTransactionRecord,
) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => pg::create_appservice_transaction(pool, txn).await,
        Store::Mongo(backend) => mongo::create_appservice_transaction(&backend.database, txn).await,
    }
}

pub async fn get_pending_transactions(
    store: &Store,
    appservice_id: &str,
    limit: i64,
) -> StorageResult<Vec<AppserviceTransactionRecord>> {
    match store {
        Store::Postgres(pool) => pg::get_pending_transactions(pool, appservice_id, limit).await,
        Store::Mongo(backend) => {
            mongo::get_pending_transactions(&backend.database, appservice_id, limit).await
        }
    }
}

pub async fn mark_transaction_delivered(
    store: &Store,
    appservice_id: &str,
    transaction_id: &str,
) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            pg::mark_transaction_delivered(pool, appservice_id, transaction_id).await
        }
        Store::Mongo(backend) => {
            mongo::mark_transaction_delivered(&backend.database, appservice_id, transaction_id)
                .await
        }
    }
}

pub async fn increment_transaction_attempts(
    store: &Store,
    appservice_id: &str,
    transaction_id: &str,
    next_retry_at: chrono::DateTime<chrono::Utc>,
) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            pg::increment_transaction_attempts(pool, appservice_id, transaction_id, next_retry_at)
                .await
        }
        Store::Mongo(backend) => {
            mongo::increment_transaction_attempts(
                &backend.database,
                appservice_id,
                transaction_id,
                next_retry_at,
            )
            .await
        }
    }
}

/// Removes delivered appservice transactions older than `before_ts_ms`.
pub async fn prune_delivered_transactions(store: &Store, before_ts_ms: i64) -> StorageResult<u64> {
    match store {
        Store::Postgres(pool) => {
            let result = sqlx::query(
                "DELETE FROM appservice_transactions WHERE delivered_at IS NOT NULL AND delivered_at < to_timestamp($1::double precision / 1000.0)",
            )
            .bind(before_ts_ms)
            .execute(pool)
            .await?;
            Ok(result.rows_affected())
        }
        Store::Mongo(backend) => {
            let before = mongodb::bson::DateTime::from_millis(before_ts_ms);
            let result = backend
                .database
                .collection::<mongodb::bson::Document>("appservice_transactions")
                .delete_many(mongodb::bson::doc! {
                    "delivered_at": { "$ne": null, "$lt": before }
                })
                .await?;
            Ok(result.deleted_count)
        }
    }
}

mod pg {
    use super::{AppserviceRecord, AppserviceTransactionRecord};
    use crate::db::{StorageError, StorageResult};

    pub async fn upsert_appservice(
        pool: &sqlx::PgPool,
        record: &AppserviceRecord,
    ) -> StorageResult<()> {
        sqlx::query(
            "INSERT INTO appservices (id, url, as_token, hs_token, sender_localpart, namespaces, rate_limited, protocols, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (id) DO UPDATE SET url = $2, as_token = $3, hs_token = $4, sender_localpart = $5, namespaces = $6, rate_limited = $7, protocols = $8"
        )
        .bind(&record.id)
        .bind(&record.url)
        .bind(&record.as_token)
        .bind(&record.hs_token)
        .bind(&record.sender_localpart)
        .bind(&record.namespaces)
        .bind(record.rate_limited)
        .bind(&record.protocols)
        .bind(record.created_at)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn get_appservice(pool: &sqlx::PgPool, id: &str) -> StorageResult<AppserviceRecord> {
        sqlx::query_as::<_, AppserviceRecord>(
            "SELECT id, url, as_token, hs_token, sender_localpart, namespaces, rate_limited, protocols, created_at FROM appservices WHERE id = $1"
        )
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(StorageError::NotFound)
    }

    pub async fn get_appservice_by_as_token(
        pool: &sqlx::PgPool,
        as_token: &str,
    ) -> StorageResult<AppserviceRecord> {
        sqlx::query_as::<_, AppserviceRecord>(
            "SELECT id, url, as_token, hs_token, sender_localpart, namespaces, rate_limited, protocols, created_at FROM appservices WHERE as_token = $1"
        )
        .bind(as_token)
        .fetch_optional(pool)
        .await?
        .ok_or(StorageError::NotFound)
    }

    pub async fn list_appservices(pool: &sqlx::PgPool) -> StorageResult<Vec<AppserviceRecord>> {
        let records = sqlx::query_as::<_, AppserviceRecord>(
            "SELECT id, url, as_token, hs_token, sender_localpart, namespaces, rate_limited, protocols, created_at FROM appservices ORDER BY created_at"
        )
        .fetch_all(pool)
        .await?;
        Ok(records)
    }

    pub async fn delete_appservice(pool: &sqlx::PgPool, id: &str) -> StorageResult<()> {
        sqlx::query("DELETE FROM appservice_transactions WHERE appservice_id=$1")
            .bind(id)
            .execute(pool)
            .await?;
        sqlx::query("DELETE FROM appservices WHERE id=$1")
            .bind(id)
            .execute(pool)
            .await?;
        Ok(())
    }

    pub async fn create_appservice_transaction(
        pool: &sqlx::PgPool,
        txn: &AppserviceTransactionRecord,
    ) -> StorageResult<()> {
        sqlx::query(
            "INSERT INTO appservice_transactions (transaction_id, appservice_id, first_stream_id, last_stream_id, payload, attempts, next_retry_at, delivered_at, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
        )
        .bind(&txn.transaction_id)
        .bind(&txn.appservice_id)
        .bind(txn.first_stream_id)
        .bind(txn.last_stream_id)
        .bind(&txn.payload)
        .bind(txn.attempts)
        .bind(txn.next_retry_at)
        .bind(txn.delivered_at)
        .bind(txn.created_at)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn get_pending_transactions(
        pool: &sqlx::PgPool,
        appservice_id: &str,
        limit: i64,
    ) -> StorageResult<Vec<AppserviceTransactionRecord>> {
        let records = sqlx::query_as::<_, AppserviceTransactionRecord>(
            "SELECT transaction_id, appservice_id, first_stream_id, last_stream_id, payload, attempts, next_retry_at, delivered_at, created_at FROM appservice_transactions WHERE appservice_id = $1 AND delivered_at IS NULL AND (next_retry_at IS NULL OR next_retry_at <= NOW()) AND NOT EXISTS (SELECT 1 FROM appservice_transactions earlier WHERE earlier.appservice_id = appservice_transactions.appservice_id AND earlier.delivered_at IS NULL AND earlier.first_stream_id < appservice_transactions.first_stream_id) ORDER BY first_stream_id, created_at LIMIT $2"
        )
        .bind(appservice_id)
        .bind(limit)
        .fetch_all(pool)
        .await?;
        Ok(records)
    }

    pub async fn mark_transaction_delivered(
        pool: &sqlx::PgPool,
        appservice_id: &str,
        transaction_id: &str,
    ) -> StorageResult<()> {
        sqlx::query(
            "UPDATE appservice_transactions SET delivered_at = NOW() WHERE appservice_id = $1 AND transaction_id = $2",
        )
        .bind(appservice_id)
        .bind(transaction_id)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn increment_transaction_attempts(
        pool: &sqlx::PgPool,
        appservice_id: &str,
        transaction_id: &str,
        next_retry_at: chrono::DateTime<chrono::Utc>,
    ) -> StorageResult<()> {
        sqlx::query(
            "UPDATE appservice_transactions SET attempts = attempts + 1, next_retry_at = $3 WHERE appservice_id = $1 AND transaction_id = $2"
        )
        .bind(appservice_id)
        .bind(transaction_id)
        .bind(next_retry_at)
        .execute(pool)
        .await?;
        Ok(())
    }
}

mod mongo {
    use super::{AppserviceRecord, AppserviceTransactionRecord};
    use crate::db::{StorageError, StorageResult};
    use chrono::{DateTime, Utc};
    use futures::stream::TryStreamExt;
    use mongodb::bson::{self, doc};
    use mongodb::Database;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    mod flex_datetime {
        use super::*;

        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawDateTime {
            Bson(bson::DateTime),
            Rfc3339(String),
        }

        pub fn serialize<S: Serializer>(dt: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
            bson::DateTime::from_chrono(*dt).serialize(s)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
            match RawDateTime::deserialize(d)? {
                RawDateTime::Bson(dt) => Ok(dt.to_chrono()),
                RawDateTime::Rfc3339(raw) => DateTime::parse_from_rfc3339(&raw)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(serde::de::Error::custom),
            }
        }
    }

    mod flex_datetime_opt {
        use super::*;

        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawDateTime {
            Bson(bson::DateTime),
            Rfc3339(String),
        }

        pub fn serialize<S: Serializer>(
            dt: &Option<DateTime<Utc>>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            match dt {
                Some(dt) => s.serialize_some(&bson::DateTime::from_chrono(*dt)),
                None => s.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> Result<Option<DateTime<Utc>>, D::Error> {
            match Option::<RawDateTime>::deserialize(d)? {
                Some(RawDateTime::Bson(dt)) => Ok(Some(dt.to_chrono())),
                Some(RawDateTime::Rfc3339(raw)) => DateTime::parse_from_rfc3339(&raw)
                    .map(|dt| Some(dt.with_timezone(&Utc)))
                    .map_err(serde::de::Error::custom),
                None => Ok(None),
            }
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct MongoAppserviceTransaction {
        transaction_id: String,
        appservice_id: String,
        first_stream_id: i64,
        last_stream_id: i64,
        payload: serde_json::Value,
        attempts: i32,
        #[serde(default, with = "flex_datetime_opt")]
        next_retry_at: Option<DateTime<Utc>>,
        #[serde(default, with = "flex_datetime_opt")]
        delivered_at: Option<DateTime<Utc>>,
        #[serde(with = "flex_datetime")]
        created_at: DateTime<Utc>,
    }

    impl From<&AppserviceTransactionRecord> for MongoAppserviceTransaction {
        fn from(r: &AppserviceTransactionRecord) -> Self {
            Self {
                transaction_id: r.transaction_id.clone(),
                appservice_id: r.appservice_id.clone(),
                first_stream_id: r.first_stream_id,
                last_stream_id: r.last_stream_id,
                payload: r.payload.clone(),
                attempts: r.attempts,
                next_retry_at: r.next_retry_at,
                delivered_at: r.delivered_at,
                created_at: r.created_at,
            }
        }
    }

    impl From<MongoAppserviceTransaction> for AppserviceTransactionRecord {
        fn from(r: MongoAppserviceTransaction) -> Self {
            Self {
                transaction_id: r.transaction_id,
                appservice_id: r.appservice_id,
                first_stream_id: r.first_stream_id,
                last_stream_id: r.last_stream_id,
                payload: r.payload,
                attempts: r.attempts,
                next_retry_at: r.next_retry_at,
                delivered_at: r.delivered_at,
                created_at: r.created_at,
            }
        }
    }

    fn appservices(db: &Database) -> mongodb::Collection<AppserviceRecord> {
        db.collection("appservices")
    }
    fn appservice_transactions(db: &Database) -> mongodb::Collection<MongoAppserviceTransaction> {
        db.collection("appservice_transactions")
    }

    pub async fn upsert_appservice(db: &Database, record: &AppserviceRecord) -> StorageResult<()> {
        appservices(db)
            .find_one_and_replace(doc! { "id": &record.id }, record)
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_appservice(db: &Database, id: &str) -> StorageResult<AppserviceRecord> {
        appservices(db)
            .find_one(doc! { "id": id })
            .await?
            .ok_or(StorageError::NotFound)
    }

    pub async fn get_appservice_by_as_token(
        db: &Database,
        as_token: &str,
    ) -> StorageResult<AppserviceRecord> {
        appservices(db)
            .find_one(doc! { "as_token": as_token })
            .await?
            .ok_or(StorageError::NotFound)
    }

    pub async fn list_appservices(db: &Database) -> StorageResult<Vec<AppserviceRecord>> {
        let cursor = appservices(db)
            .find(doc! {})
            .sort(doc! { "created_at": 1 })
            .await?;
        Ok(cursor.try_collect().await?)
    }

    pub async fn delete_appservice(db: &Database, id: &str) -> StorageResult<()> {
        appservice_transactions(db)
            .delete_many(doc! { "appservice_id": id })
            .await?;
        appservices(db).delete_one(doc! { "id": id }).await?;
        Ok(())
    }

    pub async fn create_appservice_transaction(
        db: &Database,
        txn: &AppserviceTransactionRecord,
    ) -> StorageResult<()> {
        let doc = MongoAppserviceTransaction::from(txn);
        appservice_transactions(db).insert_one(doc).await?;
        Ok(())
    }

    pub async fn get_pending_transactions(
        db: &Database,
        appservice_id: &str,
        limit: i64,
    ) -> StorageResult<Vec<AppserviceTransactionRecord>> {
        let now = chrono::Utc::now();
        let first = appservice_transactions(db)
            .find(doc! { "appservice_id": appservice_id, "delivered_at": null })
            .sort(doc! { "first_stream_id": 1, "created_at": 1 })
            .limit(1)
            .await?
            .try_next()
            .await?;
        let Some(first) = first else {
            return Ok(vec![]);
        };
        if first.next_retry_at.is_some_and(|retry| retry > now) {
            return Ok(vec![]);
        }
        let cursor = appservice_transactions(db)
            .find(doc! {
                "appservice_id": appservice_id,
                "delivered_at": null,
                "first_stream_id": { "$gte": first.first_stream_id },
                "$or": [
                    { "next_retry_at": null },
                    { "next_retry_at": { "$lte": now } },
                ],
            })
            .sort(doc! { "first_stream_id": 1, "created_at": 1 })
            .limit(limit)
            .await?;
        let records: Vec<MongoAppserviceTransaction> = cursor.try_collect().await?;
        Ok(records.into_iter().map(Into::into).collect())
    }

    pub async fn mark_transaction_delivered(
        db: &Database,
        appservice_id: &str,
        transaction_id: &str,
    ) -> StorageResult<()> {
        appservice_transactions(db)
            .update_one(
                doc! { "appservice_id": appservice_id, "transaction_id": transaction_id },
                doc! { "$set": { "delivered_at": chrono::Utc::now() } },
            )
            .await?;
        Ok(())
    }

    pub async fn increment_transaction_attempts(
        db: &Database,
        appservice_id: &str,
        transaction_id: &str,
        next_retry_at: chrono::DateTime<chrono::Utc>,
    ) -> StorageResult<()> {
        appservice_transactions(db)
            .update_one(
                doc! { "appservice_id": appservice_id, "transaction_id": transaction_id },
                doc! { "$inc": { "attempts": 1 }, "$set": { "next_retry_at": next_retry_at } },
            )
            .await?;
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn deserializes_both_bson_datetime_and_rfc3339_strings() {
            let now = Utc::now();
            let from_bson = doc! {
                "transaction_id": "tx1",
                "appservice_id": "whatsapp",
                "first_stream_id": 1_i64,
                "last_stream_id": 2_i64,
                "payload": {},
                "attempts": 1_i32,
                "next_retry_at": bson::DateTime::from_chrono(now),
                "delivered_at": bson::Bson::Null,
                "created_at": now.to_rfc3339(),
            };
            let decoded: MongoAppserviceTransaction =
                bson::from_document(from_bson).expect("should decode mixed BSON/RFC3339 doc");
            assert_eq!(decoded.transaction_id, "tx1");
            assert!(decoded.next_retry_at.is_some());
            assert!(decoded.delivered_at.is_none());

            let encoded = bson::to_document(&decoded).expect("should serialize");
            assert!(matches!(encoded.get("created_at"), Some(bson::Bson::DateTime(_))));
            assert!(matches!(encoded.get("next_retry_at"), Some(bson::Bson::DateTime(_))));
        }
    }
}
