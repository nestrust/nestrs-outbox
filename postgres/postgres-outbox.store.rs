use crate::{NewOutboxMessage, OutboxMessage};
use nest_store_kit::{PgExecutor, SqlTransaction, StoreSchemaError, quote_postgres_schema, sqlx};
use serde_json::Value;
use sqlx::types::Json;

#[derive(Clone)]
pub struct PostgresOutboxStore {
    pub(crate) db: PgExecutor,
    pub(crate) table: String,
}

impl PostgresOutboxStore {
    pub fn new(db: PgExecutor, schema: &str) -> Result<Self, StoreSchemaError> {
        let table = format!("{}.outbox", quote_postgres_schema(schema)?);
        Ok(Self { db, table })
    }

    pub async fn enqueue(
        &self,
        transaction: &mut SqlTransaction<'_>,
        message: NewOutboxMessage<'_>,
    ) -> Result<i64, sqlx::Error> {
        let insert = format!(
            "INSERT INTO {} (message_key, topic, payload) VALUES ($1, $2, $3) RETURNING id",
            self.table
        );
        sqlx::query_scalar(&insert)
            .bind(message.key)
            .bind(message.topic)
            .bind(Json(message.payload))
            .fetch_one(&mut **transaction)
            .await
    }

    pub(crate) async fn claim(
        &self,
        transaction: &mut SqlTransaction<'_>,
    ) -> Result<Option<OutboxMessage>, sqlx::Error> {
        let sql = format!(
            "SELECT id, topic, payload FROM {} WHERE published_at IS NULL AND dead_at IS NULL
             AND available_at <= (EXTRACT(EPOCH FROM now()) * 1000)::bigint
             ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
            self.table
        );
        let row: Option<(i64, String, Json<Value>)> = sqlx::query_as(&sql)
            .fetch_optional(&mut **transaction)
            .await?;
        Ok(row.map(|(id, topic, Json(payload))| OutboxMessage { id, topic, payload }))
    }
}
