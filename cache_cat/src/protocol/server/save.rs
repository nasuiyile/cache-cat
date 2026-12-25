//! Save command implementation

use crate::error::{CacheCatError, ProtocolError};
use crate::protocol::command::{Client, Command};
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::response_value::Value;
use async_trait::async_trait;

/// SAVE command handler
pub struct SaveCommand;

#[async_trait]
impl Command for SaveCommand {
    async fn execute(
        &self,
        _client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        if items.len() >= 2 {
            return Err(ProtocolError::WrongArgCount("save").into());
        }
        let snapshot_state = server
            .app
            .state_machine
            .data
            .raft_meta_data
            .lock()
            .await
            .snapshot_state();
        if snapshot_state {
            // If it is already in the snapshot
            return Err(ProtocolError::response("ERR Background save already in progress").into());
        }
        // Take a snapshot
        let mut receiver = server.app.state_machine.data.snapshot_message.subscribe();
        server.app.cluster.trigger_snapshot().await?;
        match receiver.recv().await {
            Ok(Ok(())) => Ok(Value::ok()),
            Ok(Err(_)) | Err(_) => Err(ProtocolError::response("ERR snapshot failed").into()),
        }
    }
}
