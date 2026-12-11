use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The caller's key identifies one publication and is unique within the store.
pub struct NewOutboxMessage<'a> {
    pub key: &'a str,
    pub topic: &'a str,
    pub payload: &'a Value,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct OutboxMessage {
    pub id: i64,
    pub topic: String,
    pub payload: Value,
}
