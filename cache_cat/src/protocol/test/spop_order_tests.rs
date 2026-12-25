//! SPOP relies on replicated dense member order, not local hash-table layout.

use super::snapshot_support;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{MyCache, MyValue, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::scan_set::ScanSet;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use ahash::RandomState;
use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;

fn request(args: &[&str]) -> Operation {
    let values = args
        .iter()
        .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
        .collect::<Vec<_>>();
    RaftCommandFactory::init_lua()
        .parse_request(&values)
        .unwrap()
}

fn replica(seed: u64, capacity: usize) -> MyCache {
    let cache = MyCache::new(1).unwrap();
    cache.pause_expire_workers();
    cache.set_write_clock(100);
    for (offset, key) in ["bag", "late", "other"].into_iter().enumerate() {
        let seed = seed + offset as u64 * 4;
        let mut set = ScanSet::with_capacity_and_hasher(
            capacity,
            RandomState::with_seeds(seed, seed + 1, seed + 2, seed + 3),
        );
        // Keep the same insertion history on all replicas, deliberately
        // different from byte order and independent of seed/capacity.
        for index in 0..96 {
            if key != "other" || index % 2 == 0 {
                set.insert(format!("member:{}", index * 37 % 96).into());
            }
        }
        cache.databases[0].mocha.insert_absolute(
            Bytes::copy_from_slice(key.as_bytes()),
            MyValue::new(ValueObject::Set(Arc::new(Mutex::new(set)))),
            10_000,
        );
    }
    cache
}

fn set(cache: &MyCache, key: &str) -> Arc<Mutex<ScanSet<Bytes>>> {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
    let ValueObject::Set(set) = entry.value.data else {
        panic!("expected Set at {key}");
    };
    set
}

fn order(cache: &MyCache, key: &str) -> Option<Vec<Bytes>> {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes())?;
    let ValueObject::Set(set) = entry.value.data else {
        panic!("expected Set at {key}");
    };
    Some(set.lock().iter().cloned().collect())
}

fn assert_same_sets(left: &MyCache, right: &MyCache, keys: &[&str]) {
    for key in keys {
        assert_eq!(order(left, key), order(right, key), "member order at {key}");
    }
}

fn apply<'a>(
    cache: &MyCache,
    operation: Operation,
    clock: u64,
    update_type: &'a mut UpdateType<'a>,
) -> Value {
    let mut update = Update {
        db_number: 0,
        write_clock: cache.set_write_clock(clock),
        update_type,
        effects: None,
        waiters: None,
    };
    let reply = do_request(cache, operation, &mut update, true);
    assert!(!matches!(reply, Value::Error(_)), "{reply:?}");
    reply
}

#[tokio::test]
async fn spop_history_preserves_order_during_snapshot_across_local_layouts() {
    let snapshotter = replica(1, 4096);
    let follower = replica(101, 128);
    let frozen = set(&snapshotter, "bag");
    let original_order = frozen.lock().iter().cloned().collect::<Vec<_>>();
    assert_ne!(
        frozen.lock().hasher().hash_one(b"probe"),
        set(&follower, "bag").lock().hasher().hash_one(b"probe")
    );

    let mut operations = [
        vec!["SADD", "bag", "member:0", "member:0", "new", "new"],
        vec!["SREM", "bag", "member:7", "member:7", "missing"],
        vec!["SUNIONSTORE", "union", "bag", "other"],
        vec!["SINTERSTORE", "intersection", "union", "other"],
        vec!["SDIFFSTORE", "difference", "union", "other"],
        vec!["RENAME", "difference", "renamed"],
        vec!["SPOP", "bag"],
        vec!["SPOP", "bag", "7"],
        vec!["SPOP", "union", "3"],
        vec!["SPOP", "intersection", "1"],
        vec!["SPOP", "renamed", "2"],
    ]
    .iter()
    .map(|args| request(args))
    .collect::<Vec<_>>();
    operations.push(Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "local members = redis.call('SPOP', KEYS[1], 3); redis.call('SADD', KEYS[2], unpack(members)); return {members, redis.call('SPOP', KEYS[1])}".into(),
        2,
        vec!["bag".into(), "saved".into()],
        Vec::new(),
    ))));
    operations.push(Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: [
            vec!["SADD", "bag", "transaction", "transaction"],
            vec!["SPOP", "bag", "2"],
            vec!["SPOP", "bag"],
            vec!["SUNIONSTORE", "union", "bag", "saved"],
            vec!["SPOP", "union", "5"],
        ]
        .iter()
        .map(|args| QueuedOperation::new(0, request(args)))
        .collect(),
    })));
    operations.extend([
        request(&["SPOP", "renamed", "10000"]),
        request(&["SPOP", "renamed"]),
        request(&["SPOP", "bag", "0"]),
    ]);

    let mut snapshot = snapshot_support::SnapshotRun::begin(&snapshotter);
    for (index, operation) in operations.into_iter().enumerate() {
        let clock = 200 + index as u64;
        let left = snapshot_support::apply(
            &snapshotter,
            operation.clone(),
            0,
            clock,
            Some(&mut snapshot),
        );
        let right = apply(&follower, operation, clock, &mut UpdateType::None);
        for proto in [2, 3] {
            assert_eq!(left.encode_proto(proto), right.encode_proto(proto));
        }
        if index == 11 {
            assert_eq!(order(&snapshotter, "saved").unwrap().len(), 3);
        }
        if index == 12 {
            let Value::Array(Some(replies)) = &left else {
                panic!("expected EXEC replies: {left:?}");
            };
            assert_eq!(replies.len(), 5);
            assert!(
                replies
                    .iter()
                    .all(|reply| !matches!(reply, Value::Error(_)))
            );
        }
        assert_same_sets(
            &snapshotter,
            &follower,
            &[
                "bag",
                "late",
                "other",
                "union",
                "intersection",
                "renamed",
                "saved",
            ],
        );
    }
    let restored = snapshot.restore_start().await;
    assert_eq!(order(&restored, "bag").unwrap(), original_order);
}

#[tokio::test]
async fn spop_order_survives_snapshot_and_raft_replay() {
    let source = replica(3, 4096);
    let mut snapshot = snapshot_support::SnapshotRun::begin(&source);
    for (index, args) in [
        vec!["SPOP", "bag", "5"],
        vec!["SADD", "bag", "during", "during"],
        vec!["SPOP", "late", "3"],
        vec!["SREM", "bag", "member:23"],
        vec!["SUNIONSTORE", "stored", "bag", "other"],
        vec!["SPOP", "stored", "4"],
        vec!["SPOP", "bag", "2"],
        vec!["SADD", "late", "after-full-scan"],
    ]
    .iter()
    .enumerate()
    {
        let reply = snapshot_support::apply(
            &source,
            request(args),
            0,
            200 + index as u64,
            Some(&mut snapshot),
        );
        assert!(!matches!(reply, Value::Error(_)), "{reply:?}");
    }
    let saved_clock = source.get_write_clock();
    let restored = snapshot.recover_at(0).await;
    assert_same_sets(&source, &restored, &["bag", "late", "other", "stored"]);

    for (index, args) in [
        vec!["SPOP", "bag"],
        vec!["SPOP", "late", "9"],
        vec!["SPOP", "stored", "7"],
        vec!["SADD", "bag", "after-restore"],
        vec!["SPOP", "bag", "10000"],
        vec!["SPOP", "stored"],
    ]
    .iter()
    .enumerate()
    {
        let operation = request(args);
        let clock = saved_clock + index as u64 + 1;
        let left = apply(&source, operation.clone(), clock, &mut UpdateType::None);
        let right = apply(&restored, operation, clock, &mut UpdateType::None);
        assert_eq!(left.encode(), right.encode());
        assert_same_sets(&source, &restored, &["bag", "late", "other", "stored"]);
    }
}
