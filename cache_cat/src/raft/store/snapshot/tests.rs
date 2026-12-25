use super::snapshot_handler::{
    CacheCatSnapshotMeta, VERSION, dump_cache_to_path, get_snapshot_file_name, load_cache_from_path,
};
use crate::cfg::config::Config;
use crate::node::parsed_config::ParsedConfig;
use crate::protocol::key::persist::PersistReq;
use crate::raft::store::statemachine::{SnapshotState, StateMachineStore};
use crate::raft::types::core::mocha::core::{MyCache, MyValue};
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::endpoint::Endpoint;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{Operation, Request};
use crate::raft::types::file_operator::load_meta_from_path;
use crate::raft::types::raft_types::{
    Entry, LeaderId, LogId, Node, NodeId, SnapshotMeta, StoredMembership,
};
use bytes::Bytes;
use openraft::Membership;
use openraft::entry::RaftEntry;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use tokio::fs;

const LARGE_VALUE: &[u8] = &[b'x'; 16 * 1024];

fn log_id(index: u64) -> LogId {
    LogId::new(
        LeaderId {
            term: 3,
            node_id: 1,
        },
        index,
    )
}

fn membership(
    configs: Vec<BTreeSet<NodeId>>,
    node_count: NodeId,
    long_dns: bool,
) -> Membership<NodeId, Node> {
    let nodes = (1..=node_count)
        .map(|node_id| {
            let address = if long_dns {
                format!(
                    "cache-node-{node_id}.{}.{}.cluster.example.com",
                    "a".repeat(50),
                    "b".repeat(50)
                )
            } else {
                format!("127.0.0.{node_id}")
            };
            (
                node_id,
                Node {
                    node_id,
                    endpoint: Endpoint::new(address, 6379, 6380),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    Membership::new(configs, nodes).unwrap()
}

async fn store(path: &Path) -> StateMachineStore {
    let mut config = Config::default();
    config.redis.databases = 1;
    StateMachineStore::new(ParsedConfig::from(&config).unwrap(), path.to_path_buf(), 1)
        .await
        .unwrap()
}

fn assert_value(cache: &MyCache) {
    let entry = cache.databases[0]
        .mocha
        .get_entry(b"ttl-key".as_slice())
        .unwrap();
    assert_eq!(entry.expire_at, Some(5_000));
    match entry.value.data {
        ValueObject::String(value) => assert_eq!(value.as_ref(), b"snapshot value"),
        value => panic!("unexpected restored value: {value:?}"),
    }
    let large = cache.databases[0]
        .mocha
        .get(b"large-key".as_slice())
        .unwrap();
    match large.data {
        ValueObject::String(value) => assert_eq!(value.as_ref(), LARGE_VALUE),
        value => panic!("unexpected restored large value: {value:?}"),
    }
}

#[tokio::test]
async fn large_membership_survives_build_restart_and_install() {
    let memberships = [
        (membership(vec![(1..=9).collect()], 9, false), 296),
        (membership(vec![(1..=3).collect()], 3, true), 296),
        // Nodes 10 and 11 are learners outside either joint voter set.
        (
            membership(vec![(1..=7).collect(), (3..=9).collect()], 11, true),
            296,
        ),
        // Metadata and full data both exceed the default 8 KiB I/O buffer.
        (membership(vec![(1..=7).collect()], 100, true), 8 * 1024),
    ];
    for (membership, minimum_meta_len) in memberships {
        let source_dir = tempfile::tempdir().unwrap();
        let mut source = store(source_dir.path()).await;
        let expected = SnapshotMeta {
            last_log_id: Some(log_id(30)),
            last_membership: StoredMembership::new(Some(log_id(20)), membership),
        };
        source.update_meta_data(expected.clone()).await;
        source.data.kvs.set_write_clock(1_000);
        source.data.kvs.databases[0].mocha.insert_absolute(
            Bytes::from_static(b"ttl-key"),
            MyValue::new(ValueObject::String(Bytes::from_static(b"snapshot value"))),
            5_000,
        );
        source.data.kvs.databases[0].mocha.insert_persistent(
            Bytes::from_static(b"large-key"),
            MyValue::new(ValueObject::String(Bytes::from_static(LARGE_VALUE))),
        );
        let serialized = bincode2::serialize(&CacheCatSnapshotMeta {
            meta: expected.clone(),
            write_clock: 1_000,
        })
        .unwrap();
        assert!(
            serialized.len() > minimum_meta_len,
            "metadata fixture must exceed {minimum_meta_len} bytes"
        );

        let built = source.build_snapshot().await.unwrap();
        assert_eq!(built.meta, expected);
        assert_eq!(
            built.snapshot.load_meta_data().await.unwrap(),
            Some(expected.clone())
        );
        let current = source.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, expected);

        let file = fs::read(built.snapshot.get_hard_link_buf()).await.unwrap();
        assert_eq!(&file[..4], b"MCDC");
        assert_eq!(file[4], VERSION);
        let offset = u64::from_be_bytes(file[5..13].try_into().unwrap()) as usize;
        let len = u64::from_be_bytes(file[13..21].try_into().unwrap()) as usize;
        assert!(offset >= 21);
        assert_eq!(offset + len, file.len());
        assert_eq!(&file[offset..], serialized);

        let restored = Arc::new(MyCache::new(1).unwrap());
        let (meta, clock) =
            load_cache_from_path(restored.clone(), built.snapshot.get_hard_link_buf())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(meta, expected);
        assert_eq!(clock, 1_000);
        assert_value(&restored);

        let mut restarted = store(source_dir.path()).await;
        assert_eq!(
            restarted.applied_state().await.unwrap(),
            (expected.last_log_id, expected.last_membership.clone())
        );
        assert_eq!(restarted.data.kvs.get_write_clock(), 1_000);
        assert_value(&restarted.data.kvs);

        let receiver_dir = tempfile::tempdir().unwrap();
        let mut receiver = store(receiver_dir.path()).await;
        fs::create_dir_all(receiver_dir.path().join("snapshot"))
            .await
            .unwrap();
        fs::copy(
            built.snapshot.get_hard_link_buf(),
            built.snapshot.get_local_hard_link_buf(receiver_dir.path()),
        )
        .await
        .unwrap();
        receiver
            .install_snapshot(&built.meta, built.snapshot)
            .await
            .unwrap();
        assert_eq!(
            receiver.applied_state().await.unwrap(),
            (expected.last_log_id, expected.last_membership.clone())
        );
        assert_eq!(receiver.data.kvs.get_write_clock(), 1_000);
        assert_value(&receiver.data.kvs);
        assert_eq!(
            receiver.get_current_snapshot().await.unwrap().unwrap().meta,
            expected
        );
        let installed_restart = store(receiver_dir.path()).await;
        assert_value(&installed_restart.data.kvs);
        assert_eq!(
            installed_restart
                .data
                .raft_meta_data
                .lock()
                .await
                .last_membership,
            expected.last_membership
        );
    }
}

// Hold the only Tokio blocking worker so Start is observable before the
// scanner runs. The independent output thread can still drain pushed pages.
fn with_one_io_worker(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(test)
}

async fn block_file_io() -> std::sync::mpsc::Sender<()> {
    let (release, blocked) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = started.send(());
        let _ = blocked.recv();
    });
    ready.await.unwrap();
    release
}

async fn wait_for_capture(store: &StateMachineStore) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if matches!(
                store.data.raft_meta_data.lock().await.snapshot_state,
                SnapshotState::Start(_)
            ) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("builder must publish a capture before starting I/O");
}

fn persist(index: u64, clock: u64, key: &'static [u8]) -> Entry {
    Entry::new_normal(
        log_id(index),
        Request::new(
            clock,
            0,
            Operation::Base(BaseOperation::Persist(PersistReq {
                key: Bytes::from_static(key),
            })),
        ),
    )
}

#[test]
fn snapshot_freezes_membership_clock_and_ttl_before_concurrent_apply() {
    with_one_io_worker(async {
        let path = tempfile::tempdir().unwrap();
        let mut source = store(path.path()).await;
        let initial = SnapshotMeta {
            last_log_id: Some(log_id(30)),
            last_membership: StoredMembership::new(
                Some(log_id(20)),
                membership(vec![(1..=3).collect()], 3, false),
            ),
        };
        source.update_meta_data(initial.clone()).await;
        source.data.kvs.set_write_clock(100);
        for key in ["persist", "due"] {
            source.data.kvs.databases[0].mocha.insert_absolute(
                key.into(),
                MyValue::new(ValueObject::String(Bytes::from_static(b"value"))),
                500,
            );
        }

        let release = block_file_io().await;
        let mut builder = source.clone();
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        wait_for_capture(&source).await;

        let joint = membership(vec![(1..=7).collect(), (3..=9).collect()], 11, true);
        let change = || Entry::new_membership(log_id(31), joint.clone());
        // Leave a partial batch behind, then continue in another batch. The
        // frozen state must cover both, without rolling back either live write.
        let error = source
            .apply(futures::stream::iter([
                Ok((change(), None)),
                Ok((persist(32, 400, b"persist"), None)),
                Err(std::io::Error::other("injected stream failure")),
            ]))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        source
            .apply(futures::stream::iter([Ok((
                persist(33, 1_000, b"absent"),
                None,
            ))]))
            .await
            .unwrap();
        let live = &source.data.kvs.databases[0].mocha;
        live.active_expire_cycle_blocking();
        assert!(live.get_entry(b"due".as_slice()).is_none());
        assert_eq!(
            live.get_entry(b"persist".as_slice()).unwrap().expire_at,
            None
        );
        assert_eq!(source.data.kvs.get_write_clock(), 1_000);
        drop(release);
        let built = build.await.unwrap().unwrap();
        assert_eq!(built.meta, initial);
        {
            let state = source.data.raft_meta_data.lock().await;
            assert!(matches!(state.snapshot_state, SnapshotState::End));
            assert_eq!(state.last_applied_log_id, Some(log_id(33)));
            assert_eq!(
                state.last_membership,
                StoredMembership::new(Some(log_id(31)), joint.clone())
            );
        }

        let mut restarted = store(path.path()).await;
        assert_eq!(restarted.data.kvs.get_write_clock(), 100);
        assert_eq!(
            restarted.applied_state().await.unwrap(),
            (initial.last_log_id, initial.last_membership)
        );
        for key in ["persist", "due"] {
            let entry = restarted.data.kvs.databases[0]
                .mocha
                .get_entry(key.as_bytes())
                .unwrap();
            assert_eq!(entry.expire_at, Some(500));
        }

        // OpenRaft replays from the cut. PERSIST must run before the clock
        // passes the deadline, and only the other key should then disappear.
        restarted
            .apply(futures::stream::iter([
                Ok((change(), None)),
                Ok((persist(32, 400, b"persist"), None)),
                Ok((persist(33, 1_000, b"absent"), None)),
            ]))
            .await
            .unwrap();
        assert_eq!(
            restarted.applied_state().await.unwrap(),
            source.applied_state().await.unwrap()
        );
        assert_eq!(restarted.data.kvs.get_write_clock(), 1_000);
        let restored = &restarted.data.kvs.databases[0].mocha;
        restored.active_expire_cycle_blocking();
        assert_eq!(restored.len(), 1);
        assert_eq!(
            restored.get_entry(b"persist".as_slice()).unwrap().expire_at,
            None
        );
    });
}

#[test]
fn build_drains_all_producers_once_while_expiry_and_apply_race_the_last_page() -> anyhow::Result<()>
{
    use crate::protocol::key::del::DelReq;
    use crate::protocol::list::lpush::LPushReq;
    use crate::protocol::string::set::SetReq;
    use anyhow::{Context, anyhow};
    use bytes::Buf;
    use futures::{StreamExt, stream};
    use std::sync::Barrier;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    const DBS: u16 = 4;
    const KEYS: usize = 96;

    // Compare canonical frame bytes, including absolute TTL and container order.
    // Reading only the restored map would conceal duplicate records.
    fn frames(cache: &MyCache) -> anyhow::Result<BTreeSet<Vec<u8>>> {
        let mut result = BTreeSet::new();
        for (db, database) in cache.databases.iter().enumerate() {
            let mut keys = Vec::new();
            database
                .mocha
                .visit_entries(None, |key, _| keys.push(key.clone()));
            for key in keys {
                let entry = database
                    .mocha
                    .get_entry(&key)
                    .context("missing seeded key")?;
                let frame = bincode2::serialize(&(db as u16, key, entry.expire_at, entry.value))?;
                assert!(result.insert(frame));
            }
        }
        Ok(result)
    }

    // Hold the only blocking worker to establish the cut before scanning.
    // The file consumer must still make progress on its own thread.
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()?
        .block_on(async {
            let path = tempfile::tempdir()?;
            let mut config = Config::default();
            config.redis.databases = DBS;
            let config = ParsedConfig::from(&config)?;
            let open = || StateMachineStore::new(config.clone(), path.path().to_path_buf(), 1);
            let mut source = open().await?;
            let set = |key, value, ex_time| {
                BaseOperation::Set(SetReq {
                    key,
                    value,
                    ex_time,
                })
            };
            let push = |key, value| {
                BaseOperation::LPush(LPushReq {
                    key,
                    elements: vec![value],
                })
            };
            let due = |i: usize| Bytes::from(format!("due:{i}"));
            let hot = |i: usize| Bytes::from(format!("hot:{i}"));
            let last = Bytes::from_static(b"last-db-only-key");
            let mut index = 0;
            let mut log = |clock, db, op| {
                index += 1;
                Entry::new_normal(log_id(index), Request::new(clock, db, Operation::Base(op)))
            };
            let mut prefix = Vec::new();
            for i in 0..KEYS {
                let value = if i % 32 == 0 {
                    Bytes::from(vec![i as u8; 512 * 1024 + 73])
                } else {
                    Bytes::from_static(LARGE_VALUE)
                };
                // Over 4 MiB of expiring values alone, with identical keys in
                // different databases. Other keys live through the entire scan.
                for db in 0..3 {
                    prefix.push(log(100, db, set(due(i), value.clone(), 150)));
                }
                prefix.push(log(100, 0, set(hot(i), value.clone(), 0)));
                prefix.push(log(100, 0, set(format!("stable:{i}").into(), value, 5_000)));
            }
            prefix.push(log(100, 3, push(last.clone(), "before".into())));
            source
                .apply(stream::iter(
                    prefix.into_iter().map(|entry| Ok((entry, None))),
                ))
                .await?;
            for db in &source.data.kvs.databases {
                db.mocha.active_expire_cycle_blocking();
            }
            let initial = source.applied_state().await?;
            let mut expected = frames(&source.data.kvs)?;
            assert_eq!(expected.len(), KEYS * 5 + 1);

            // PERSIST on a missing key advances the clock without running the
            // timing wheels. Trigger them only after all producers are ready.
            let mut suffix = vec![log(
                200,
                0,
                BaseOperation::Persist(PersistReq {
                    key: "absent".into(),
                }),
            )];
            for i in 0..KEYS {
                suffix.push(log(200, 0, BaseOperation::Del(DelReq { key: hot(i) })));
                suffix.push(log(200, 0, set(hot(i), "reborn".into(), 0)));
                suffix.push(log(200, 2, set(due(i), "replacement".into(), 0)));
                suffix.push(log(200, 0, set(hot(i), "again".into(), 0)));
                for j in 0..8 {
                    suffix.push(log(
                        200,
                        0,
                        set(format!("new:{i}:{j}").into(), "new".into(), 0),
                    ));
                }
            }
            suffix.push(log(201, 3, push(last.clone(), "after".into())));
            let release = block_file_io().await;
            let mut builder = source.clone();
            let build = tokio::spawn(async move { builder.build_snapshot().await });
            wait_for_capture(&source).await;
            let epoch = match &source.data.raft_meta_data.lock().await.snapshot_state {
                SnapshotState::Start(capture) => capture.epoch(),
                _ => return Err(anyhow!("capture disappeared during blocked scan")),
            };
            // Advance the write clock without touching any of the old values.
            source
                .apply(stream::iter([Ok((suffix[0].clone(), None))]))
                .await?;
            let gate = Arc::new(Barrier::new(4));
            let mut producers = Vec::new();
            for db in 0..3 {
                let cache = source.data.kvs.clone();
                let gate = gate.clone();
                producers.push(std::thread::spawn(move || {
                    let map = &cache.databases[db].mocha;
                    gate.wait();
                    if db == 0 {
                        for i in (0..KEYS).rev() {
                            assert!(map.get_with_read_clock(&due(i), Some(200)).is_none());
                        }
                    } else {
                        // The third wheel competes with recreation of the same
                        // keys, while the second has only expired keys.
                        map.active_expire_cycle_blocking();
                    }
                }));
            }

            let cache = source.data.kvs.clone();
            // Begin one real apply batch before allowing the scanner to run.
            // Its metadata guard prevents detachment midway through the batch.
            let first = stream::once(async {
                drop(release);
                gate.wait();
                Ok((suffix[1].clone(), None))
            });
            let middle = stream::iter(
                suffix[2..suffix.len() - 1]
                    .iter()
                    .cloned()
                    .map(|e| Ok((e, None))),
            );
            let final_write = stream::once(async {
                // Write to an already scanned mutable payload at the very end
                // of the scan, with the other producers free to finish racing.
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let mut captured = false;
                        cache.databases[3].mocha.visit_key(&last, |_, e| {
                            captured = e.captured.load(Ordering::Acquire) == epoch;
                        });
                        if captured {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .map_err(std::io::Error::other)?;
                let last = suffix
                    .last()
                    .ok_or_else(|| std::io::Error::other("missing final log"))?;
                Ok((last.clone(), None))
            });
            source
                .apply(Box::pin(first.chain(middle).chain(final_write)))
                .await?;
            for producer in producers {
                producer
                    .join()
                    .map_err(|_| anyhow!("expiry worker panicked"))?;
            }
            let task = tokio::time::timeout(Duration::from_secs(15), build)
                .await
                .context("timed out draining snapshot producers")?;
            let built = task.context("snapshot task panicked")??;
            assert_eq!(
                (built.meta.last_log_id, built.meta.last_membership),
                initial
            );
            let mut restarted = open().await?;
            assert_eq!(restarted.applied_state().await?, initial);
            assert_eq!(restarted.data.kvs.get_write_clock(), 100);
            assert!(
                frames(&restarted.data.kvs)? == expected,
                "restored cut differs"
            );

            let file = fs::read(built.snapshot.get_hard_link_buf()).await?;
            let end = usize::try_from(file.get(5..).context("missing offset")?.try_get_u64()?)?;
            let mut body = file.get(21..end).context("invalid snapshot extent")?;
            assert_eq!(body.try_get_u16()?, DBS);
            loop {
                let len = usize::try_from(body.try_get_u64()?)?;
                if len == 0 {
                    break;
                }
                assert!(
                    expected.remove(body.get(..len).context("truncated frame")?),
                    "duplicate or unexpected snapshot record"
                );
                body.advance(len);
            }
            assert!(body.is_empty());
            assert!(expected.is_empty(), "missing {} records", expected.len());

            restarted
                .apply(stream::iter(
                    suffix.into_iter().map(|entry| Ok((entry, None))),
                ))
                .await?;
            assert_eq!(
                restarted.applied_state().await?,
                source.applied_state().await?
            );
            assert_eq!(restarted.data.kvs.get_write_clock(), 201);
            assert_eq!(source.data.kvs.get_write_clock(), 201);
            let live = frames(&source.data.kvs)?;
            assert_eq!(live.len(), KEYS * 11 + 1);
            assert!(
                frames(&restarted.data.kvs)? == live,
                "replayed suffix differs"
            );
            Ok(())
        })
}

#[test]
fn installing_newer_snapshot_waits_for_local_publication_even_if_builder_is_dropped() {
    with_one_io_worker(async {
        let remote_dir = tempfile::tempdir().unwrap();
        let mut remote = store(remote_dir.path()).await;
        let newer = SnapshotMeta {
            last_log_id: Some(log_id(200)),
            ..Default::default()
        };
        remote.update_meta_data(newer.clone()).await;
        remote.data.kvs.set_write_clock(200);
        remote.data.kvs.databases[0].mocha.insert_absolute(
            "remote".into(),
            MyValue::new(ValueObject::Int(2)),
            300,
        );
        let received = remote.build_snapshot().await.unwrap();
        let local_dir = tempfile::tempdir().unwrap();
        let mut local = store(local_dir.path()).await;
        local
            .update_meta_data(SnapshotMeta {
                last_log_id: Some(log_id(100)),
                ..Default::default()
            })
            .await;
        // The incoming snapshot may carry an earlier clock than this node.
        local.data.kvs.set_write_clock(1_000);
        local.data.kvs.databases[0]
            .mocha
            .insert_persistent("local".into(), MyValue::new(ValueObject::Int(1)));
        fs::create_dir_all(local_dir.path().join("snapshot"))
            .await
            .unwrap();
        fs::copy(
            received.snapshot.get_hard_link_buf(),
            received.snapshot.get_local_hard_link_buf(local_dir.path()),
        )
        .await
        .unwrap();

        let release = block_file_io().await;
        let mut builder = local.clone();
        let mut build = Box::pin(builder.build_snapshot());
        assert!(futures::poll!(build.as_mut()).is_pending());
        wait_for_capture(&local).await;
        drop(build);
        let mut install = Box::pin(local.install_snapshot(&received.meta, received.snapshot));
        assert!(futures::poll!(install.as_mut()).is_pending());
        drop(release);
        install.await.unwrap();
        assert_eq!(
            local.get_current_snapshot().await.unwrap().unwrap().meta,
            newer
        );

        let mut restarted = store(local_dir.path()).await;
        assert_eq!(
            restarted.applied_state().await.unwrap().0,
            newer.last_log_id
        );
        for cache in [&local.data.kvs, &restarted.data.kvs] {
            assert_eq!(cache.get_write_clock(), 200);
            let map = &cache.databases[0].mocha;
            assert!(map.get(b"local".as_slice()).is_none());
            assert!(map.get(b"remote".as_slice()).is_some());
            cache.set_write_clock(300);
            map.active_expire_cycle_blocking();
            assert_eq!(map.len(), 0);
        }
    });
}

#[tokio::test]
async fn failed_build_cleans_up_capture_temp_file_and_notifies_waiters() {
    let path = tempfile::tempdir().unwrap();
    let mut source = store(path.path()).await;
    let mut events = source.data.snapshot_message.subscribe();
    let dir = path.path().join("snapshot");
    let file = dir.join(get_snapshot_file_name());
    // Fail setup before the scan, then fail publication after the scan.
    fs::write(&dir, b"blocking directory creation")
        .await
        .unwrap();
    assert!(source.build_snapshot().await.is_err());
    assert!(events.try_recv().unwrap().is_err());
    {
        let state = source.data.raft_meta_data.lock().await;
        assert!(matches!(state.snapshot_state, SnapshotState::End));
    }
    fs::remove_file(&dir).await.unwrap();
    fs::create_dir_all(&file).await.unwrap();
    assert!(source.build_snapshot().await.is_err());
    assert!(events.try_recv().unwrap().is_err());
    fs::remove_dir(&file).await.unwrap();
    assert!(
        fs::read_dir(&dir)
            .await
            .unwrap()
            .next_entry()
            .await
            .unwrap()
            .is_none()
    );

    let built = source.build_snapshot().await.unwrap();
    assert!(events.try_recv().unwrap().is_ok());
    assert_eq!(built.meta.last_log_id, None);
    assert!(!source.data.raft_meta_data.lock().await.snapshot_state());
}

#[tokio::test]
async fn failed_scan_preserves_the_published_file_and_removes_the_temporary_one()
-> anyhow::Result<()> {
    let path = tempfile::tempdir()?;
    let mut source = store(path.path()).await;
    let old = source.build_snapshot().await?;
    let dir = path.path().join("snapshot");
    let file = dir.join(get_snapshot_file_name());
    let original = fs::read(&file).await?;

    let target = dir.clone();
    let build = source.data.kvs.begin_capture(move |body| {
        let metadata = CacheCatSnapshotMeta {
            meta: old.meta,
            write_clock: 999,
        };
        super::snapshot_handler::write_snapshot(&target, body, metadata)
    })?;
    let failure = build
        .finish(Err(std::io::Error::other("injected scan failure")))
        .await;
    assert!(matches!(failure, Err(e) if e.to_string() == "injected scan failure"));
    assert_eq!(fs::read(&file).await?, original);
    let mut files = fs::read_dir(&dir).await?;
    assert_eq!(files.next_entry().await?.map(|f| f.path()), Some(file));
    assert!(files.next_entry().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn installation_rejects_mismatched_raft_metadata_before_clearing() {
    let path = tempfile::tempdir().unwrap();
    let mut source = store(path.path()).await;
    let built = source.build_snapshot().await.unwrap();
    fs::copy(
        built.snapshot.get_hard_link_buf(),
        built.snapshot.get_local_hard_link_buf(path.path()),
    )
    .await
    .unwrap();
    source.data.kvs.set_write_clock(400);
    source.data.kvs.databases[0]
        .mocha
        .insert_persistent("keep".into(), MyValue::new(ValueObject::Int(1)));
    let mismatched = SnapshotMeta {
        last_log_id: Some(log_id(100)),
        ..Default::default()
    };
    let err = source
        .install_snapshot(&mismatched, built.snapshot)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(source.data.kvs.get_write_clock(), 400);
    assert!(
        source.data.kvs.databases[0]
            .mocha
            .get(b"keep".as_slice())
            .is_some()
    );
}

#[tokio::test]
async fn snapshot_readers_reject_invalid_metadata_consistently() {
    let path = tempfile::tempdir().unwrap();
    let mut source = store(path.path()).await;
    source
        .update_meta_data(SnapshotMeta {
            last_log_id: Some(log_id(2)),
            last_membership: StoredMembership::new(
                Some(log_id(1)),
                membership(vec![[1].into_iter().collect()], 1, false),
            ),
        })
        .await;
    let built = source.build_snapshot().await.unwrap();
    let original = fs::read(built.snapshot.get_hard_link_buf()).await.unwrap();
    let offset = u64::from_be_bytes(original[5..13].try_into().unwrap()) as usize;
    let len = u64::from_be_bytes(original[13..21].try_into().unwrap());
    let mut invalid = Vec::new();
    let mut bytes = original.clone();
    bytes[0] = b'?';
    invalid.push(("magic", bytes));
    // Alpha snapshots need not retain historical format numbers. Always test
    // versions different from the current format, including its two neighbors.
    for unsupported_version in [VERSION.wrapping_sub(1), VERSION.wrapping_add(1)] {
        let mut bytes = original.clone();
        bytes[4] = unsupported_version;
        invalid.push(("unsupported version", bytes));
    }
    for bad_offset in [0, 20, u64::MAX, original.len() as u64 + 1] {
        let mut bytes = original.clone();
        bytes[5..13].copy_from_slice(&bad_offset.to_be_bytes());
        invalid.push(("metadata offset", bytes));
    }
    for bad_len in [0, len - 1, len + 1, u64::MAX] {
        let mut bytes = original.clone();
        bytes[13..21].copy_from_slice(&bad_len.to_be_bytes());
        invalid.push(("metadata length", bytes));
    }
    invalid.push(("truncated header", original[..20].to_vec()));
    invalid.push((
        "truncated metadata",
        original[..original.len() - 1].to_vec(),
    ));
    let mut bytes = original.clone();
    bytes.push(0);
    invalid.push(("data after metadata", bytes.clone()));
    bytes[13..21].copy_from_slice(&(len + 1).to_be_bytes());
    invalid.push(("trailing serialized metadata", bytes));
    let mut bytes = original.clone();
    let endpoint = b"127.0.0.1";
    let address_offset = offset
        + bytes[offset..]
            .windows(endpoint.len())
            .position(|part| part == endpoint)
            .unwrap();
    bytes[address_offset - 8..address_offset].copy_from_slice(&u64::MAX.to_le_bytes());
    invalid.push(("oversized nested endpoint length", bytes));

    let bad_path = path.path().join("invalid.bin");
    for (case, bytes) in invalid {
        fs::write(&bad_path, bytes).await.unwrap();
        let metadata_error = load_meta_from_path(&bad_path).await.expect_err(case);
        let cache = Arc::new(MyCache::new(1).unwrap());
        cache.databases[0].mocha.insert_persistent(
            Bytes::from_static(b"existing"),
            MyValue::new(ValueObject::String(Bytes::from_static(b"value"))),
        );
        let load_error = load_cache_from_path(cache.clone(), &bad_path)
            .await
            .expect_err(case);
        assert_eq!(load_error.kind(), metadata_error.kind(), "{case}");
        assert!(
            cache.databases[0]
                .mocha
                .get(b"existing".as_slice())
                .is_some(),
            "{case}: invalid metadata must be rejected before clearing the cache"
        );
    }
}

#[tokio::test]
async fn snapshot_body_cannot_consume_metadata_or_ignore_trailing_body_bytes() {
    let path = tempfile::tempdir().unwrap();
    dump_cache_to_path(
        Arc::new(MyCache::new(1).unwrap()),
        path.path(),
        Default::default(),
    )
    .await
    .unwrap();
    let snapshot_path = path.path().join("snapshot").join(get_snapshot_file_name());
    let original = fs::read(&snapshot_path).await.unwrap();
    let offset = u64::from_be_bytes(original[5..13].try_into().unwrap()) as usize;
    // The final eight bytes are the end-of-body marker even for an empty DB.
    assert!(offset >= 21 + 8);
    let mut missing_terminator = original.clone();
    missing_terminator.drain(offset - 8..offset);
    missing_terminator[5..13].copy_from_slice(&((offset - 8) as u64).to_be_bytes());
    let mut trailing_body = original.clone();
    trailing_body.insert(offset, 0);
    trailing_body[5..13].copy_from_slice(&((offset + 1) as u64).to_be_bytes());
    let mut record_overruns_body = original;
    record_overruns_body[offset - 8..offset].copy_from_slice(&8u64.to_be_bytes());
    for bytes in [missing_terminator, trailing_body, record_overruns_body] {
        fs::write(&snapshot_path, bytes).await.unwrap();
        assert!(load_meta_from_path(&snapshot_path).await.unwrap().is_some());
        assert!(
            load_cache_from_path(Arc::new(MyCache::new(1).unwrap()), &snapshot_path)
                .await
                .is_err()
        );
    }
}
