use crate::{NewOutboxMessage, OutboxMessage};
use nest_store_kit::{MySqlExecutor, MySqlTransaction, StoreSchemaError, mysql_table, sqlx};
use serde_json::Value;
use sqlx::types::Json;

#[derive(Clone)]
pub struct MySqlOutboxStore {
    pub(crate) db: MySqlExecutor,
    pub(crate) table: String,
}

impl MySqlOutboxStore {
    pub fn new(db: MySqlExecutor, prefix: &str) -> Result<Self, StoreSchemaError> {
        let table = mysql_table(prefix, "outbox")?;
        Ok(Self { db, table })
    }

    pub async fn enqueue(
        &self,
        transaction: &mut MySqlTransaction<'_>,
        message: NewOutboxMessage<'_>,
    ) -> Result<i64, sqlx::Error> {
        let insert = format!(
            "INSERT INTO {} (message_key, topic, payload) VALUES (?, ?, ?)",
            self.table
        );
        let result = sqlx::query(&insert)
            .bind(message.key)
            .bind(message.topic)
            .bind(Json(message.payload))
            .execute(&mut **transaction)
            .await?;
        i64::try_from(result.last_insert_id()).map_err(|error| sqlx::Error::Decode(Box::new(error)))
    }

    pub(crate) async fn claim(
        &self,
        transaction: &mut MySqlTransaction<'_>,
    ) -> Result<Option<OutboxMessage>, sqlx::Error> {
        let sql = format!(
            "SELECT id, CONVERT(topic USING utf8mb4) COLLATE utf8mb4_0900_ai_ci, payload
             FROM {} WHERE published_at IS NULL AND dead_at IS NULL
             AND available_at <= CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED)
             ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
            self.table
        );
        let row: Option<(i64, String, Json<Value>)> = sqlx::query_as(&sql)
            .fetch_optional(&mut **transaction)
            .await?;
        Ok(row.map(|(id, topic, Json(payload))| OutboxMessage { id, topic, payload }))
    }
}
