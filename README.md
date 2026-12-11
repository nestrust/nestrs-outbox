# nest-outbox

Use the SQLx transaction that writes application data to enqueue an event through
`PostgresOutboxStore` or `MySqlOutboxStore`. Use `OutboxRelay::run_once` with an
async publisher. The relay claims a pending row with `FOR UPDATE SKIP LOCKED` and
sets its publication timestamp after successful delivery. A failure, timeout or
cancellation releases the row when the transaction rolls back. Delivery is at
least once. Receivers should deduplicate using the stable message ID for that store.

`nest-outbox migrate`, `nest-outbox status`, and `nest-outbox sql --dialect mysql`
use Store Kit's CLI. Supply a connection with `--url` or `DATABASE_URL` for live
commands. The default PostgreSQL schema or MySQL table prefix is `nest_outbox`.

Orders Demo uses the same adapters with its own schema and versioned migrations.
