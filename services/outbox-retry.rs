use crate::{OutboxError, OutboxMessage, OutboxRelay, OutboxStore};
use nest_store_kit::{SqlIsolationLevel, SqlTransactionOptions, sqlx};
use serde_json::Value;
use sqlx::types::Json;
use std::{
    future::Future,
    num::NonZeroU32,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug)]
pub struct OutboxRetry {
    pub attempts: NonZeroU32,
    pub delay: Duration,
    pub max_delay: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Delivery {
    Idle,
    Published(i64),
    Rescheduled(i64),
    DeadLettered(i64),
}

type DueRow = (i64, String, Json<Value>, i64);

impl OutboxRelay {
    /// Persist the publish outcome on the same row lock used for the claim.
    pub async fn run_once_with_retry<F, Fut>(
        &self,
        policy: OutboxRetry,
        publish: F,
    ) -> Result<Delivery, OutboxError>
    where
        F: FnOnce(OutboxMessage) -> Fut,
        Fut: Future<Output = Result<(), String>>,
    {
        let options = SqlTransactionOptions {
            isolation_level: Some(SqlIsolationLevel::ReadCommitted),
            ..Default::default()
        };
        match &self.store {
            OutboxStore::Postgres(store) => {
                let mut tx = store.db.begin(options).await?;
                let select = format!(
                    "SELECT id, topic, payload, attempts FROM {} WHERE published_at IS NULL AND dead_at IS NULL AND available_at <= $1 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
                    store.table
                );
                let row: Option<DueRow> = sqlx::query_as(&select)
                    .bind(now())
                    .fetch_optional(&mut *tx)
                    .await?;
                let Some((id, topic, Json(payload), attempts)) = row else {
                    tx.commit().await?;
                    return Ok(Delivery::Idle);
                };
                let update = Update::after(
                    policy,
                    id,
                    attempts,
                    self.publish(OutboxMessage { id, topic, payload }, publish)
                        .await,
                );
                let sql = format!(
                    "UPDATE {} SET attempts=$1, available_at=$2, dead_at=$3, last_error=$4, published_at=CASE WHEN $5 THEN now() ELSE published_at END WHERE id=$6",
                    store.table
                );
                sqlx::query(&sql)
                    .bind(update.attempts)
                    .bind(update.available_at)
                    .bind(update.dead_at)
                    .bind(update.error)
                    .bind(update.published)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(update.delivery)
            }
            OutboxStore::MySql(store) => {
                let mut tx = store.db.begin(options).await?;
                let select = format!(
                    "SELECT id, CONVERT(topic USING utf8mb4) COLLATE utf8mb4_0900_ai_ci, payload, attempts FROM {} WHERE published_at IS NULL AND dead_at IS NULL AND available_at <= ? ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
                    store.table
                );
                let row: Option<DueRow> = sqlx::query_as(&select)
                    .bind(now())
                    .fetch_optional(&mut *tx)
                    .await?;
                let Some((id, topic, Json(payload), attempts)) = row else {
                    tx.commit().await?;
                    return Ok(Delivery::Idle);
                };
                let update = Update::after(
                    policy,
                    id,
                    attempts,
                    self.publish(OutboxMessage { id, topic, payload }, publish)
                        .await,
                );
                let sql = format!(
                    "UPDATE {} SET attempts=?, available_at=?, dead_at=?, last_error=?, published_at=CASE WHEN ? THEN CURRENT_TIMESTAMP(3) ELSE published_at END WHERE id=?",
                    store.table
                );
                sqlx::query(&sql)
                    .bind(update.attempts)
                    .bind(update.available_at)
                    .bind(update.dead_at)
                    .bind(update.error)
                    .bind(update.published)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(update.delivery)
            }
        }
    }

    pub async fn redrive(&self, id: i64) -> Result<bool, OutboxError> {
        let affected = match &self.store {
            OutboxStore::Postgres(store) => {
                let sql = format!(
                    "UPDATE {} SET attempts=0, available_at=0, dead_at=NULL, last_error=NULL WHERE id=$1 AND dead_at IS NOT NULL AND published_at IS NULL",
                    store.table
                );
                sqlx::query(&sql)
                    .bind(id)
                    .execute(store.db.pool())
                    .await?
                    .rows_affected()
            }
            OutboxStore::MySql(store) => {
                let sql = format!(
                    "UPDATE {} SET attempts=0, available_at=0, dead_at=NULL, last_error=NULL WHERE id=? AND dead_at IS NOT NULL AND published_at IS NULL",
                    store.table
                );
                sqlx::query(&sql)
                    .bind(id)
                    .execute(store.db.pool())
                    .await?
                    .rows_affected()
            }
        };
        Ok(affected == 1)
    }
}

struct Update {
    delivery: Delivery,
    attempts: i64,
    available_at: i64,
    dead_at: Option<i64>,
    error: Option<String>,
    published: bool,
}

impl Update {
    fn after(policy: OutboxRetry, id: i64, previous: i64, result: Result<(), OutboxError>) -> Self {
        let attempts = previous.saturating_add(1);
        match result {
            Ok(()) => Self {
                delivery: Delivery::Published(id),
                attempts,
                available_at: 0,
                dead_at: None,
                error: None,
                published: true,
            },
            Err(error) => {
                let exhausted = attempts >= i64::from(policy.attempts.get());
                let factor = 1u32 << ((attempts.max(1) - 1).min(30) as u32);
                let delay = policy.delay.saturating_mul(factor).min(policy.max_delay);
                let available_at =
                    now().saturating_add(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX));
                Self {
                    delivery: if exhausted {
                        Delivery::DeadLettered(id)
                    } else {
                        Delivery::Rescheduled(id)
                    },
                    attempts,
                    available_at,
                    dead_at: exhausted.then(now),
                    error: Some(error.to_string().chars().take(1000).collect()),
                    published: false,
                }
            }
        }
    }
}

fn now() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}
