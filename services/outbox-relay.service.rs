use crate::{MySqlOutboxStore, OutboxMessage, PostgresOutboxStore};
use nest_store_kit::{SqlIsolationLevel, SqlTransactionOptions, sqlx};
use std::{future::Future, time::Duration};

#[derive(Clone)]
pub enum OutboxStore {
    Postgres(PostgresOutboxStore),
    MySql(MySqlOutboxStore),
}

#[derive(Debug, thiserror::Error)]
pub enum OutboxError {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error("outbox delivery {id} failed: {message}")]
    Publish { id: i64, message: String },
    #[error("outbox delivery {0} timed out")]
    PublishTimeout(i64),
}

/// Claims one row at a time. The lock is held until ack or rollback, letting
/// other workers claim other rows. Use the message id to deduplicate delivery.
pub struct OutboxRelay {
    pub(crate) store: OutboxStore,
    publish_timeout: Duration,
}

impl OutboxRelay {
    pub fn new(store: OutboxStore, publish_timeout: Duration) -> Self {
        Self {
            store,
            publish_timeout,
        }
    }

    pub async fn run_once<F, Fut>(&self, publish: F) -> Result<bool, OutboxError>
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
                let Some(message) = store.claim(&mut tx).await? else {
                    tx.commit().await?;
                    return Ok(false);
                };
                let id = message.id;
                self.publish(message, publish).await?;
                let sql = format!(
                    "UPDATE {} SET published_at = now() WHERE id = $1",
                    store.table
                );
                sqlx::query(&sql).bind(id).execute(&mut *tx).await?;
                tx.commit().await?;
            }
            OutboxStore::MySql(store) => {
                let mut tx = store.db.begin(options).await?;
                let Some(message) = store.claim(&mut tx).await? else {
                    tx.commit().await?;
                    return Ok(false);
                };
                let id = message.id;
                self.publish(message, publish).await?;
                let sql = format!(
                    "UPDATE {} SET published_at = CURRENT_TIMESTAMP(3) WHERE id = ?",
                    store.table
                );
                sqlx::query(&sql).bind(id).execute(&mut *tx).await?;
                tx.commit().await?;
            }
        }
        Ok(true)
    }

    pub(crate) async fn publish<F, Fut>(
        &self,
        message: OutboxMessage,
        publish: F,
    ) -> Result<(), OutboxError>
    where
        F: FnOnce(OutboxMessage) -> Fut,
        Fut: Future<Output = Result<(), String>>,
    {
        let id = message.id;
        tokio::time::timeout(self.publish_timeout, publish(message))
            .await
            .map_err(|_| OutboxError::PublishTimeout(id))?
            .map_err(|message| OutboxError::Publish { id, message })
    }
}
