use crate::error::CacheCatError;
use crate::node::parsed_config::ParsedConfig;
use crate::raft::store::snapshot::snapshot_handler::{
    dump_cache_to_path, get_snapshot_file_name, load_cache_from_path, load_received_snapshot,
};
use crate::raft::types::core::mocha::core::{ApplyEffects, MyCache, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::mocha::snapshot::SnapshotCapture;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::file_operator::FileOperator;
use crate::raft::types::raft_types::{
    LogId, NodeId, Snapshot, SnapshotMeta, StoredMembership, TypeConfig,
};
use futures::Stream;
use futures::TryStreamExt;
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::RaftSnapshotBuilder;
use openraft::storage::EntryResponder;
use openraft::storage::RaftStateMachine;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs;
use tokio::sync::{Mutex, broadcast};

/// Only Start needs the write barrier. Tail still excludes a second build.
#[derive(Debug, Clone, Default)]
pub enum SnapshotState {
    #[default]
    End,
    Start(Arc<SnapshotCapture>),
    Tail,
}

#[derive(Debug, Clone, Default)]
pub struct RaftMetaData {
    pub snapshot_state: SnapshotState,

    pub last_applied_log_id: Option<LogId>,

    pub last_membership: StoredMembership,
}

impl RaftMetaData {
    pub fn snapshot_state(&self) -> bool {
        !matches!(self.snapshot_state, SnapshotState::End)
    }
}

#[derive(Debug, Clone)]
pub struct StateMachineStore {
    pub data: StateMachineData,

    pub path: PathBuf,

    pub node_id: NodeId,
}

#[derive(Debug, Clone)]
pub struct StateMachineData {
    /// State built from applying the raft logs
    pub kvs: Arc<MyCache>,
    /// OpenRaft spawns builders while its state-machine worker may install a
    /// newer snapshot. Serialize those two operations through publication.
    snapshot_lock: Arc<Mutex<()>>,

    // 只有俩个任务会获取这个锁，快照和raft主任务。它们都是单线程的。 启动的时候也可能被获取但这不影响性能。
    pub raft_meta_data: Arc<Mutex<RaftMetaData>>,

    pub snapshot_message: broadcast::Sender<Result<(), String>>,
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = FileOperator;

    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        let store = self.clone();
        self.snapshot_operation(async move {
            let result = store.build_and_publish_snapshot().await;
            let _ = store
                .data
                .snapshot_message
                .send(result.as_ref().map(|_| ()).map_err(ToString::to_string));
            result
        })
        .await
    }
}

impl StateMachineStore {
    /// Keep the gate and cleanup alive if the caller stops awaiting the result.
    /// Tokio file operations (in particular rename) may outlive a dropped future.
    /// Ordinary application of Raft entries never needs this lock.
    async fn snapshot_operation<T: Send + 'static>(
        &self,
        operation: impl Future<Output = io::Result<T>> + Send + 'static,
    ) -> io::Result<T> {
        let gate = self.data.snapshot_lock.clone().lock_owned().await;
        tokio::spawn(async move {
            let _gate = gate;
            operation.await
        })
        .await
        .map_err(io::Error::other)?
    }

    async fn build_and_publish_snapshot(&self) -> io::Result<Snapshot> {
        tracing::info!("Starting snapshot...");
        let meta = dump_cache_to_path(
            self.data.kvs.clone(),
            &self.path,
            self.data.raft_meta_data.clone(),
        )
        .await?;
        // The publication gate still covers this hard link, matching it to
        // exactly the generation whose metadata we captured.
        let snapshot = FileOperator::new(&self.path)
            .await?
            .ok_or_else(|| io::Error::other("snapshot is empty"))?;
        Ok(Snapshot { meta, snapshot })
    }

    pub async fn new(
        config: ParsedConfig,
        path: PathBuf,
        node_id: NodeId,
    ) -> Result<StateMachineStore, CacheCatError> {
        let (tx, _) = broadcast::channel(2);
        let cache = Arc::new(MyCache::new(config.db_number)?);
        let sm = Self {
            data: StateMachineData {
                snapshot_message: tx,
                kvs: cache.clone(),
                snapshot_lock: Default::default(),
                raft_meta_data: Default::default(),
            },
            node_id,
            path: path.clone(),
        };
        let file = path.join("snapshot").join(get_snapshot_file_name());
        if let Some((metadata, _)) = load_cache_from_path(cache, file).await? {
            sm.update_meta_data(metadata).await;
        }
        Ok(sm)
    }

    pub async fn update_meta_data(&self, metadata: SnapshotMeta) {
        let mut guard = self.data.raft_meta_data.lock().await;
        guard.last_membership = metadata.last_membership;
        guard.last_applied_log_id = metadata.last_log_id;
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = FileOperator;

    type SnapshotBuilder = Self;

    //让 Raft 核心在启动或恢复时，知道状态机已经应用到哪个日志位置，以及当前有效的 membership 是什么。
    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let meta_data = self.data.raft_meta_data.lock().await;
        Ok((
            meta_data.last_applied_log_id,
            meta_data.last_membership.clone(),
        ))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let mut raft_meta = self.data.raft_meta_data.lock().await;
        let mut write_guard = self.data.kvs.write_lock.lock().await;
        let RaftMetaData {
            snapshot_state,
            last_applied_log_id,
            last_membership,
        } = &mut *raft_meta;
        let update_type = match snapshot_state {
            SnapshotState::Start(capture) => UpdateType::Snapshot(capture),
            SnapshotState::Tail | SnapshotState::End => UpdateType::None,
        };
        // This scratch state belongs to the apply batch. Nested commands
        // share the borrow; do_request drains it at each outer boundary.
        let mut effects = ApplyEffects::default();
        let mut update = Update {
            write_clock: 0,
            db_number: 0,
            update_type: &update_type,
            effects: Some(&mut effects),
            waiters: Some(&mut write_guard),
        };
        while let Some((entry, responder)) = entries.try_next().await? {
            *last_applied_log_id = Some(entry.log_id);
            let st = &self.data.kvs;
            let response = match entry.payload {
                EntryPayload::Blank => Value::ok(),
                EntryPayload::Normal(req) => {
                    let (time, db_number) = req.split_u64();
                    let write_clock = st.set_write_clock(time);
                    update.db_number = db_number;
                    update.write_clock = write_clock;
                    //只有external为true因为是外部调用
                    do_request(&self.data.kvs, req.operation, &mut update, true)
                }
                EntryPayload::Membership(mem) => {
                    *last_membership = StoredMembership::new(Some(entry.log_id), mem.clone());
                    Value::ok()
                }
            };
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: FileOperator,
    ) -> Result<(), io::Error> {
        let store = self.clone();
        let meta = meta.clone();
        self.snapshot_operation(async move {
            let path = snapshot.get_local_hard_link_buf(&store.path);
            load_received_snapshot(store.data.kvs.clone(), &path, &meta).await?;
            // The receiver has already synced the temporary file. Only publish
            // once both the embedded metadata and the whole body were accepted.
            let current = store.path.join("snapshot").join(get_snapshot_file_name());
            fs::rename(&path, current).await?;
            store.update_meta_data(meta).await;
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        let Some(snapshot) = FileOperator::new(&self.path).await? else {
            return Ok(None);
        };
        let meta = snapshot
            .load_meta_data()
            .await?
            .ok_or_else(|| io::Error::other("meta data is empty"))?;
        Ok(Some(Snapshot { meta, snapshot }))
    }
}
