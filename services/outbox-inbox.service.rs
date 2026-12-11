use nest_store_kit::{
    MySqlTransaction, SqlTransaction, StoreSchemaError, mysql_table, quote_postgres_schema, sqlx,
};

pub struct OutboxInboxService {
    table: String,
}

impl OutboxInboxService {
    pub fn postgres(schema: &str) -> Result<Self, StoreSchemaError> {
        Ok(Self {
            table: format!("{}.outbox_inbox", quote_postgres_schema(schema)?),
        })
    }

    pub fn mysql(prefix: &str) -> Result<Self, StoreSchemaError> {
        Ok(Self {
            table: mysql_table(prefix, "outbox_inbox")?,
        })
    }

    /// Insert the consumer's deduplication marker inside its business transaction.
    pub async fn record_postgres(
        &self,
        transaction: &mut SqlTransaction<'_>,
        consumer: &str,
        message_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let sql = format!(
            "INSERT INTO {} (consumer, message_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            self.table
        );
        Ok(sqlx::query(&sql)
            .bind(consumer)
            .bind(message_id)
            .execute(&mut **transaction)
            .await?
            .rows_affected()
            == 1)
    }

    pub async fn record_mysql(
        &self,
        transaction: &mut MySqlTransaction<'_>,
        consumer: &str,
        message_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let sql = format!(
            "INSERT INTO {} (consumer, message_id) VALUES (?, ?)",
            self.table
        );
        match sqlx::query(&sql)
            .bind(consumer)
            .bind(message_id)
            .execute(&mut **transaction)
            .await
        {
            Ok(result) => Ok(result.rows_affected() == 1),
            Err(error)
                if error
                    .as_database_error()
                    .is_some_and(|err| err.is_unique_violation()) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }
}
