use nest_store_kit::{
    StoreMigration,
    cli::{CliStoreSchema, SqlDialect},
};

pub const POSTGRES_MIGRATIONS: &[StoreMigration] = &[
    StoreMigration {
        version: 1,
        name: "outbox_initial",
        up: postgres_tables,
    },
    StoreMigration {
        version: 2,
        name: "outbox_retry_and_inbox",
        up: postgres_retry_tables,
    },
];

pub const MYSQL_MIGRATIONS: &[StoreMigration] = &[
    StoreMigration {
        version: 1,
        name: "outbox_initial",
        up: mysql_tables,
    },
    StoreMigration {
        version: 2,
        name: "outbox_retry_and_inbox",
        up: mysql_retry_tables,
    },
];

pub const SCHEMAS: &[CliStoreSchema] = &[
    CliStoreSchema {
        dialect: SqlDialect::Postgres,
        default_schema: "nest_outbox",
        migrations: POSTGRES_MIGRATIONS,
    },
    CliStoreSchema {
        dialect: SqlDialect::MySql,
        default_schema: "nest_outbox",
        migrations: MYSQL_MIGRATIONS,
    },
];

fn postgres_tables(schema: &str) -> Vec<String> {
    vec![
        format!(
            "CREATE TABLE {schema}.outbox (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            message_key text NOT NULL UNIQUE,
            topic text NOT NULL,
            payload jsonb NOT NULL,
            published_at timestamptz
        )"
        ),
        format!("CREATE INDEX outbox_pending ON {schema}.outbox(id) WHERE published_at IS NULL"),
    ]
}

pub fn mysql_tables(prefix: &str) -> Vec<String> {
    vec![format!(
        "CREATE TABLE `{prefix}_outbox` (
        id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,
        message_key varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL UNIQUE,
        topic varchar(255) NOT NULL,
        payload json NOT NULL,
        published_at datetime(3),
        INDEX outbox_pending (published_at, id)
    ) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
    )]
}

pub fn postgres_retry_tables(schema: &str) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {schema}.outbox ADD COLUMN attempts bigint NOT NULL DEFAULT 0, ADD COLUMN available_at bigint NOT NULL DEFAULT 0, ADD COLUMN dead_at bigint NULL, ADD COLUMN last_error text NULL"
        ),
        format!(
            "CREATE INDEX outbox_due ON {schema}.outbox (available_at, id) WHERE published_at IS NULL AND dead_at IS NULL"
        ),
        format!(
            "CREATE TABLE {schema}.outbox_inbox (consumer text NOT NULL, message_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (consumer, message_id))"
        ),
    ]
}

pub fn mysql_retry_tables(prefix: &str) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE `{prefix}_outbox` ADD COLUMN attempts bigint NOT NULL DEFAULT 0, ADD COLUMN available_at bigint NOT NULL DEFAULT 0, ADD COLUMN dead_at bigint NULL, ADD COLUMN last_error text NULL"
        ),
        format!(
            "CREATE INDEX outbox_due ON `{prefix}_outbox` (published_at, dead_at, available_at, id)"
        ),
        format!(
            "CREATE TABLE `{prefix}_outbox_inbox` (consumer varchar(128) NOT NULL, message_id varchar(255) NOT NULL, created_at timestamp(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), PRIMARY KEY (consumer, message_id)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"
        ),
    ]
}
