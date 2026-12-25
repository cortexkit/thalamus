//! `session_info` of a chat kept in a database: what a rebuild needs besides the rows. The
//! statements that create the database and its version come from here; the host adds its own
//! members beside them.
use super::Schema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The host member that holds the conversation's id.
pub const CONVERSATION: &str = "conversation";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Facts {
    /// What creates the database again: the tables, then what belongs to them, each in the
    /// order it was declared in. A rebuilt database is made in this order, so it sends the
    /// same facts again.
    pub statements: Vec<String>,
    pub user_version: i64,
    /// What the host sent for itself.
    pub host: Map<String, Value>,
}

impl Facts {
    pub(super) fn new(schema: &Schema, host: Map<String, Value>) -> Self {
        let (mut statements, others): (Vec<String>, Vec<String>) = schema
            .statements
            .iter()
            .cloned()
            .partition(|sql| super::write::creates(sql, "TABLE"));
        statements.extend(others);
        Self {
            statements,
            user_version: schema.user_version,
            host,
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a chat's facts encode")
    }

    /// The id of the conversation, which every host sends under this name.
    pub fn conversation(&self) -> Option<&str> {
        self.host.get(CONVERSATION)?.as_str()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes).map_err(|error| format!("session_info frame: {error}"))
    }
}
