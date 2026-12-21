use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Records the result of a client-supplied transaction ID so retried
/// requests to the same endpoint return the original result instead of
/// creating a duplicate event. See designplan.txt section 60.
#[derive(Debug, Clone, sqlx::FromRow, Serialize, Deserialize)]
pub struct TransactionRecord {
    pub user_id: String,
    pub device_id: String,
    pub txn_id: String,
    pub endpoint: String,
    pub result: serde_json::Value,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// Placeholder stored while the first request is still running.
pub fn pending_result() -> Value {
    json!({ "__bicerin_pending": true })
}

pub fn is_pending_result(result: &Value) -> bool {
    result
        .get("__bicerin_pending")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

#[derive(Debug, Clone)]
pub enum TransactionClaim {
    Acquired,
    Existing(TransactionRecord),
}

use crate::db::StorageResult;
use crate::store::Store;

pub async fn get_transaction(
    store: &Store,
    user_id: &str,
    device_id: &str,
    txn_id: &str,
    endpoint: &str,
) -> StorageResult<Option<TransactionRecord>> {
    match store {
        Store::Postgres(pool) => {
            pg::get_transaction(pool, user_id, device_id, txn_id, endpoint).await
        }
        Store::Mongo(backend) => {
            mongo::get_transaction(&backend.database, user_id, device_id, txn_id, endpoint).await
        }
    }
}

pub async fn record_transaction(store: &Store, record: &TransactionRecord) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => pg::record_transaction(pool, record).await,
        Store::Mongo(backend) => mongo::record_transaction(&backend.database, record).await,
    }
}

/// Atomically claims a client transaction. A stale pending claim older than
/// five minutes is replaced so a crash cannot block retries forever.
pub async fn claim_transaction(
    store: &Store,
    record: &TransactionRecord,
) -> StorageResult<TransactionClaim> {
    match store {
        Store::Postgres(pool) => pg::claim_transaction(pool, record).await,
        Store::Mongo(backend) => mongo::claim_transaction(&backend.database, record).await,
    }
}

/// Replaces the pending placeholder with the final response body.
pub async fn finish_transaction(
    store: &Store,
    user_id: &str,
    device_id: &str,
    txn_id: &str,
    endpoint: &str,
    result: &Value,
) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            pg::finish_transaction(pool, user_id, device_id, txn_id, endpoint, result).await
        }
        Store::Mongo(backend) => {
            mongo::finish_transaction(
                &backend.database,
                user_id,
                device_id,
                txn_id,
                endpoint,
                result,
            )
            .await
        }
    }
}

/// Removes a pending claim after a failed attempt so the client can retry.
pub async fn release_transaction(
    store: &Store,
    user_id: &str,
    device_id: &str,
    txn_id: &str,
    endpoint: &str,
) -> StorageResult<()> {
    match store {
        Store::Postgres(pool) => {
            pg::release_transaction(pool, user_id, device_id, txn_id, endpoint).await
        }
        Store::Mongo(backend) => {
            mongo::release_transaction(&backend.database, user_id, device_id, txn_id, endpoint)
                .await
        }
    }
}

mod pg {
    use super::{is_pending_result, TransactionClaim, TransactionRecord};
    use crate::db::StorageResult;

    pub async fn get_transaction(
        pool: &sqlx::PgPool,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
    ) -> StorageResult<Option<TransactionRecord>> {
        let record = sqlx::query_as::<_, TransactionRecord>(
            "SELECT user_id, device_id, txn_id, endpoint, result, created_at FROM transactions \
             WHERE user_id = $1 AND device_id = $2 AND txn_id = $3 AND endpoint = $4",
        )
        .bind(user_id)
        .bind(device_id)
        .bind(txn_id)
        .bind(endpoint)
        .fetch_optional(pool)
        .await?;
        Ok(record)
    }

    pub async fn record_transaction(
        pool: &sqlx::PgPool,
        record: &TransactionRecord,
    ) -> StorageResult<()> {
        sqlx::query(
            "INSERT INTO transactions (user_id, device_id, txn_id, endpoint, result, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (user_id, device_id, txn_id, endpoint) DO NOTHING",
        )
        .bind(&record.user_id)
        .bind(&record.device_id)
        .bind(&record.txn_id)
        .bind(&record.endpoint)
        .bind(&record.result)
        .bind(record.created_at)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn claim_transaction(
        pool: &sqlx::PgPool,
        record: &TransactionRecord,
    ) -> StorageResult<TransactionClaim> {
        for attempt in 0..2 {
            let inserted: Option<(i32,)> = sqlx::query_as(
                "INSERT INTO transactions (user_id, device_id, txn_id, endpoint, result, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (user_id, device_id, txn_id, endpoint) DO NOTHING \
                 RETURNING 1",
            )
            .bind(&record.user_id)
            .bind(&record.device_id)
            .bind(&record.txn_id)
            .bind(&record.endpoint)
            .bind(&record.result)
            .bind(record.created_at)
            .fetch_optional(pool)
            .await?;
            if inserted.is_some() {
                return Ok(TransactionClaim::Acquired);
            }
            let Some(existing) = get_transaction(
                pool,
                &record.user_id,
                &record.device_id,
                &record.txn_id,
                &record.endpoint,
            )
            .await?
            else {
                continue;
            };
            if is_pending_result(&existing.result)
                && existing.created_at < chrono::Utc::now() - chrono::Duration::minutes(5)
                && attempt == 0
            {
                sqlx::query(
                    "DELETE FROM transactions WHERE user_id=$1 AND device_id=$2 AND txn_id=$3 AND endpoint=$4 AND result->>'__bicerin_pending' = 'true'",
                )
                .bind(&record.user_id)
                .bind(&record.device_id)
                .bind(&record.txn_id)
                .bind(&record.endpoint)
                .execute(pool)
                .await?;
                continue;
            }
            return Ok(TransactionClaim::Existing(existing));
        }
        Ok(TransactionClaim::Existing(
            get_transaction(
                pool,
                &record.user_id,
                &record.device_id,
                &record.txn_id,
                &record.endpoint,
            )
            .await?
            .ok_or_else(|| crate::db::StorageError::Internal("transaction claim race".into()))?,
        ))
    }

    pub async fn finish_transaction(
        pool: &sqlx::PgPool,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
        result: &serde_json::Value,
    ) -> StorageResult<()> {
        sqlx::query(
            "UPDATE transactions SET result=$5 WHERE user_id=$1 AND device_id=$2 AND txn_id=$3 AND endpoint=$4",
        )
        .bind(user_id)
        .bind(device_id)
        .bind(txn_id)
        .bind(endpoint)
        .bind(result)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn release_transaction(
        pool: &sqlx::PgPool,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
    ) -> StorageResult<()> {
        sqlx::query(
            "DELETE FROM transactions WHERE user_id=$1 AND device_id=$2 AND txn_id=$3 AND endpoint=$4 AND result->>'__bicerin_pending' = 'true'",
        )
        .bind(user_id)
        .bind(device_id)
        .bind(txn_id)
        .bind(endpoint)
        .execute(pool)
        .await?;
        Ok(())
    }
}

mod mongo {
    use super::{is_pending_result, TransactionClaim, TransactionRecord};
    use crate::db::{is_duplicate_key_error, StorageResult};
    use mongodb::bson::doc;
    use mongodb::Database;

    fn transactions(db: &Database) -> mongodb::Collection<TransactionRecord> {
        db.collection("transactions")
    }

    pub async fn get_transaction(
        db: &Database,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
    ) -> StorageResult<Option<TransactionRecord>> {
        let record = transactions(db)
            .find_one(doc! {
                "user_id": user_id,
                "device_id": device_id,
                "txn_id": txn_id,
                "endpoint": endpoint,
            })
            .await?;
        Ok(record)
    }

    pub async fn record_transaction(
        db: &Database,
        record: &TransactionRecord,
    ) -> StorageResult<()> {
        match transactions(db).insert_one(record).await {
            Ok(_) => Ok(()),
            Err(e) if is_duplicate_key_error(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn claim_transaction(
        db: &Database,
        record: &TransactionRecord,
    ) -> StorageResult<TransactionClaim> {
        for attempt in 0..2 {
            match transactions(db).insert_one(record).await {
                Ok(_) => return Ok(TransactionClaim::Acquired),
                Err(e) if is_duplicate_key_error(&e) => {}
                Err(e) => return Err(e.into()),
            }
            let Some(existing) = get_transaction(
                db,
                &record.user_id,
                &record.device_id,
                &record.txn_id,
                &record.endpoint,
            )
            .await?
            else {
                continue;
            };
            if is_pending_result(&existing.result)
                && existing.created_at < chrono::Utc::now() - chrono::Duration::minutes(5)
                && attempt == 0
            {
                transactions(db)
                    .delete_one(doc! {
                        "user_id": &record.user_id,
                        "device_id": &record.device_id,
                        "txn_id": &record.txn_id,
                        "endpoint": &record.endpoint,
                        "result.__bicerin_pending": true,
                    })
                    .await?;
                continue;
            }
            return Ok(TransactionClaim::Existing(existing));
        }
        Ok(TransactionClaim::Existing(
            get_transaction(
                db,
                &record.user_id,
                &record.device_id,
                &record.txn_id,
                &record.endpoint,
            )
            .await?
            .ok_or_else(|| crate::db::StorageError::Internal("transaction claim race".into()))?,
        ))
    }

    pub async fn finish_transaction(
        db: &Database,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
        result: &serde_json::Value,
    ) -> StorageResult<()> {
        let result_bson = mongodb::bson::to_bson(result)
            .map_err(|error| crate::db::StorageError::Internal(error.to_string()))?;
        transactions(db)
            .update_one(
                doc! { "user_id": user_id, "device_id": device_id, "txn_id": txn_id, "endpoint": endpoint },
                doc! { "$set": { "result": result_bson } },
            )
            .await?;
        Ok(())
    }

    pub async fn release_transaction(
        db: &Database,
        user_id: &str,
        device_id: &str,
        txn_id: &str,
        endpoint: &str,
    ) -> StorageResult<()> {
        transactions(db)
            .delete_one(doc! {
                "user_id": user_id,
                "device_id": device_id,
                "txn_id": txn_id,
                "endpoint": endpoint,
                "result.__bicerin_pending": true,
            })
            .await?;
        Ok(())
    }
}
