use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::QueuedOperation;
use crate::protocol::transaction::exec::ExecParams;
use crate::raft::types::core::mocha::core::MyCache;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use crate::utils::OptionalU64;
use bytes::Bytes;

fn command(args: &[&str]) -> Operation {
    let values = args
        .iter()
        .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
        .collect::<Vec<_>>();
    RaftCommandFactory::init_lua()
        .parse_request(&values)
        .unwrap()
}

use super::snapshot_support::{SnapshotRun, apply};

#[derive(Debug, PartialEq, Eq)]
enum LogicalValue {
    String(Bytes),
    List(Vec<Bytes>),
    Set(Vec<Bytes>),
    Hash(Vec<(Bytes, Bytes)>),
}

fn entry(cache: &MyCache, db: usize, key: &str) -> Option<(Option<u64>, LogicalValue)> {
    let entry = cache.databases[db].mocha.get_entry(key.as_bytes())?;
    let value = match entry.value.data {
        ValueObject::String(value) => LogicalValue::String(value),
        ValueObject::Int(value) => LogicalValue::String(value.to_string().into()),
        ValueObject::List(value) => LogicalValue::List(value.lock().iter().cloned().collect()),
        ValueObject::Set(value) => {
            let mut members = value.lock().iter().cloned().collect::<Vec<_>>();
            members.sort();
            LogicalValue::Set(members)
        }
        ValueObject::Hash(value) => {
            let mut fields = value
                .lock()
                .iter()
                .map(|(key, value)| (key.clone(), value.to_bytes()))
                .collect::<Vec<_>>();
            fields.sort();
            LogicalValue::Hash(fields)
        }
        other => panic!("unexpected test value {other:?}"),
    };
    Some((entry.expire_at, value))
}

async fn assert_all_scan_cuts(
    cache: &MyCache,
    operations: &[(u16, u64, Operation)],
    keys: &[&str],
) {
    let mut run_snapshot = SnapshotRun::begin(cache);
    for (db, clock, operation) in operations {
        let response = apply(
            cache,
            operation.clone(),
            *db,
            *clock,
            Some(&mut run_snapshot),
        );
        assert!(!matches!(response, Value::Error(_)), "{response:?}");
    }
    for cut in 0..=run_snapshot.len() {
        let restored = run_snapshot.recover_at(cut).await;
        for db in 0..2 {
            for key in keys {
                assert_eq!(
                    entry(&restored, db, key),
                    entry(cache, db, key),
                    "scan after operation {cut}, db {db}, key {key}"
                );
            }
        }
    }
}

#[tokio::test]
async fn smismember_respects_read_and_replay_clocks_across_snapshot_cuts() {
    use crate::raft::types::core::mocha::request_handler::read_request;

    let cache = MyCache::new(2).unwrap();
    apply(&cache, command(&["SADD", "s", "z", "a"]), 1, 10, None);
    apply(&cache, command(&["PEXPIRE", "s", "100"]), 1, 10, None);
    let mut run = SnapshotRun::begin(&cache);
    let before = run.state();
    let query = command(&["SMISMEMBER", "s", "z", "b", "z"]);
    let Operation::Read(read) = query.clone() else {
        panic!("expected a read");
    };
    let live = b"*3\r\n:1\r\n:0\r\n:1\r\n";
    let absent = b"*3\r\n:0\r\n:0\r\n:0\r\n";
    assert_eq!(read_request(&cache, read.clone(), 1, 109).encode(), live);
    assert_eq!(read_request(&cache, read, 1, 110).encode(), absent);

    // A later lease read cannot physically expire a key that is live at apply.
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: vec![
            QueuedOperation::new(0, query.clone()),
            QueuedOperation::new(1, query),
        ],
    }));
    assert_eq!(
        apply(&cache, exec, 0, 109, Some(&mut run)).encode(),
        [b"*2\r\n".as_slice(), absent, live].concat()
    );
    assert_eq!(
        run.state(),
        before,
        "reads must preserve member order and TTL"
    );

    // Persist the answers so an incorrect reply on a restored replica changes state.
    for (clock, dest, expected) in [(109, "before", live), (110, "at", absent)] {
        let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
            "redis.setresp(3); local r = redis.call('SMISMEMBER', KEYS[1], 'z', 'b', 'z'); redis.call('SET', KEYS[2], table.concat(r, ',')); return r".into(),
            2,
            vec!["s".into(), dest.into()],
            vec![],
        )));
        assert_eq!(
            apply(&cache, eval, 1, clock, Some(&mut run)).encode(),
            expected
        );
    }
    for cut in 0..=run.len() {
        let restored = run.recover_at(cut).await;
        assert_eq!(entry(&restored, 1, "s"), None);
        for (key, value) in [("before", "1,0,1"), ("at", "0,0,0")] {
            assert_eq!(
                entry(&restored, 1, key),
                Some((None, LogicalValue::String(value.into())))
            );
        }
    }
}

#[tokio::test]
async fn getdel_uses_the_replicated_clock_and_preserves_the_snapshot_cut() {
    let cache = MyCache::new(2).unwrap();
    apply(&cache, command(&["SET", "k", "other-db"]), 0, 10, None);
    for args in [
        &["SET", "k", "old", "PX", "100"][..],
        &["SET", "expires", "value", "PX", "100"],
        &["HSET", "hash", "f", "v"],
        &["PEXPIRE", "hash", "500"],
    ] {
        apply(&cache, command(args), 1, 10, None);
    }
    let hash = entry(&cache, 1, "hash");
    assert_eq!(hash.as_ref().unwrap().0, Some(510));
    let mut run = SnapshotRun::begin(&cache);
    let reply = apply(&cache, command(&["GETDEL", "k"]), 1, 109, Some(&mut run));
    for proto in [2, 3] {
        assert_eq!(reply.encode_proto(proto), b"$3\r\nold\r\n");
    }
    assert_eq!(entry(&cache, 1, "k"), None);
    assert_eq!(
        apply(&cache, command(&["GETDEL", "hash"]), 1, 109, Some(&mut run)).encode(),
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
    );
    assert_eq!(entry(&cache, 1, "hash"), hash);

    // Reuse the key before its old deadline. The new value must outlive it.
    let set = command(&["SET", "k", "new", "NX"]);
    assert_eq!(
        apply(&cache, set, 1, 109, Some(&mut run)).encode(),
        b"+OK\r\n"
    );
    let expired = command(&["GETDEL", "expires"]);
    let reply = apply(&cache, expired, 1, 110, Some(&mut run));
    assert_eq!(reply.encode_proto(2), b"$-1\r\n");
    assert_eq!(reply.encode_proto(3), b"_\r\n");

    let start = run.restore_start().await;
    assert_eq!(
        entry(&start, 1, "k"),
        Some((Some(110), LogicalValue::String("old".into())))
    );
    assert_eq!(
        entry(&start, 1, "expires"),
        Some((Some(110), LogicalValue::String("value".into())))
    );
    for cut in 0..=run.len() {
        let restored = run.recover_at(cut).await;
        assert_eq!(
            entry(&restored, 0, "k"),
            Some((None, LogicalValue::String("other-db".into())))
        );
        assert_eq!(
            entry(&restored, 1, "k"),
            Some((None, LogicalValue::String("new".into())))
        );
        assert_eq!(entry(&restored, 1, "expires"), None);
        assert_eq!(entry(&restored, 1, "hash"), hash);
    }
}

#[tokio::test]
async fn getrange_is_read_only_and_lua_replays_after_the_snapshot() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(
        apply(
            &cache,
            command(&["SET", "source", "abcdef", "PX", "100000"]),
            1,
            1000,
            None,
        )
        .encode(),
        b"+OK\r\n"
    );
    let original = entry(&cache, 1, "source");
    let mut run_snapshot = SnapshotRun::begin(&cache);
    assert_eq!(
        apply(
            &cache,
            command(&["GETRANGE", "source", "1", "-2"]),
            1,
            2000,
            Some(&mut run_snapshot),
        )
        .encode(),
        b"$4\r\nbcde\r\n"
    );
    assert_eq!(entry(&cache, 1, "source"), original);

    let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "local value = redis.call('GETRANGE', KEYS[1], 1, -2); redis.call('SET', KEYS[2], value); return value".into(),
        2,
        vec!["source".into(), "saved".into()],
        vec![],
    )));
    assert_eq!(
        apply(&cache, eval, 1, 3000, Some(&mut run_snapshot),).encode(),
        b"$4\r\nbcde\r\n"
    );
    assert_eq!(entry(&cache, 1, "source"), original);

    let start = run_snapshot.restore_start().await;
    assert_eq!(entry(&start, 1, "saved"), None);
    for cut in 0..=run_snapshot.len() {
        let restored = run_snapshot.recover_at(cut).await;
        assert_eq!(entry(&restored, 1, "source"), original);
        assert_eq!(
            entry(&restored, 1, "saved"),
            Some((None, LogicalValue::String("bcde".into())))
        );
        for key in ["source", "saved"] {
            assert_eq!(entry(&restored, 0, key), None);
        }
    }
}

#[tokio::test]
async fn zrevrange_preserves_ttl_and_replays_lua_with_the_replicated_clock() {
    check_reverse_range_replay("ZREVRANGE", "0", "1").await;
}

#[tokio::test]
async fn zrevrangebyscore_preserves_ttl_and_replays_lua_with_the_replicated_clock() {
    check_reverse_range_replay("ZREVRANGEBYSCORE", "2.5", "(1").await;
}

async fn check_reverse_range_replay(verb: &'static str, first: &'static str, second: &'static str) {
    use crate::raft::types::core::mocha::request_handler::read_request;

    let cache = MyCache::new(2).unwrap();
    let add = command(&["ZADD", "z", "1", "a", "2.5", "b", "2.5", "c"]);
    apply(&cache, add, 1, 10, None);
    apply(&cache, command(&["PEXPIRE", "z", "100"]), 1, 10, None);
    let mut run = SnapshotRun::begin(&cache);
    let before = run.state();
    let query = command(&[verb, "z", first, second]);
    let Operation::Read(read) = query.clone() else {
        panic!("expected a read")
    };
    let live = b"*2\r\n$1\r\nc\r\n$1\r\nb\r\n";
    assert_eq!(read_request(&cache, read.clone(), 1, 109).encode(), live);
    assert_eq!(read_request(&cache, read, 1, 110).encode(), b"*0\r\n");

    // A later local read must leave the earlier committed transaction's input intact.
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: vec![
            QueuedOperation::new(0, query.clone()),
            QueuedOperation::new(1, query),
        ],
    }));
    assert_eq!(
        apply(&cache, exec, 0, 109, Some(&mut run)).encode(),
        [b"*2\r\n*0\r\n".as_slice(), live].concat()
    );
    assert_eq!(run.state(), before);

    let script = r#"local flat = redis.call(ARGV[1], KEYS[1], ARGV[2], ARGV[3], 'WITHSCORES')
        redis.setresp(3)
        local pairs = redis.call(ARGV[1], KEYS[1], ARGV[2], ARGV[3], 'WITHSCORES')
        local value = 'empty'
        if #flat ~= 0 then
            value = flat[1] .. ':' .. flat[2] .. ':' .. pairs[2][1] .. ':' .. pairs[2][2].double
        end
        redis.call('SET', KEYS[2], value)
        return value"#;
    for (clock, key, expected) in [(109, "before", "c:2.5:b:2.5"), (110, "at", "empty")] {
        let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
            script.into(),
            2,
            vec!["z".into(), key.into()],
            vec![verb.into(), first.into(), second.into()],
        )));
        let result = apply(&cache, eval, 1, clock, Some(&mut run));
        assert_eq!(result.as_str_lossy().as_deref(), Some(expected));
    }
    for cut in 0..=run.len() {
        let restored = run.recover_at(cut).await;
        for (key, expected) in [("before", "c:2.5:b:2.5"), ("at", "empty")] {
            assert_eq!(
                entry(&restored, 1, key),
                Some((None, LogicalValue::String(expected.into())))
            );
        }
    }
}

#[tokio::test]
async fn zmscore_uses_the_replicated_clock_and_preserves_the_snapshot() {
    use crate::raft::types::core::mocha::request_handler::read_request;

    let cache = MyCache::new(2).unwrap();
    apply(
        &cache,
        command(&["ZADD", "z", "1.5", "a", "-2", "b"]),
        1,
        10,
        None,
    );
    apply(&cache, command(&["PEXPIRE", "z", "100"]), 1, 10, None);
    let mut run = SnapshotRun::begin(&cache);
    let original = run.state();
    let Operation::Read(read) = command(&["ZMSCORE", "z", "b", "missing", "a"]) else {
        panic!("expected ZMSCORE read");
    };
    // Expiration at the local read clock must not remove the still-live input
    // of a committed transaction whose write clock is before the deadline.
    let local_time = cache.get_and_update_read_clock();
    assert!(local_time > 110);
    assert_eq!(
        read_request(&cache, read.clone(), 1, local_time).encode(),
        b"*3\r\n$-1\r\n$-1\r\n$-1\r\n"
    );
    assert_eq!(run.state(), original);

    let eval = EvalParams::new(
        r#"local s = redis.call('zmscore', KEYS[1], 'b', 'missing', 'a')
           redis.call('SET', s[1] and KEYS[2] or KEYS[3], s[3] or 'expired')
           redis.setresp(3)
           local t = redis.call('ZMSCORE', KEYS[1], 'b', 'missing', 'a')
           return {type(s[1]), type(s[2]), type(t[2]), t[3] or 'expired'}"#
            .into(),
        3,
        vec!["z".into(), "saved".into(), "after".into()],
        vec![],
    );
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: vec![
            QueuedOperation::new(1, Operation::Read(read)),
            QueuedOperation::new(1, Operation::Redis(RedisOperation::RedisEval(eval))),
        ],
    }));
    let live = apply(&cache, exec.clone(), 0, 109, Some(&mut run));
    assert_eq!(
        live.encode_proto(3),
        b"*2\r\n*3\r\n,-2\r\n_\r\n,1.5\r\n*4\r\n$6\r\nstring\r\n$7\r\nboolean\r\n$3\r\nnil\r\n,1.5\r\n"
    );
    assert_eq!(
        entry(&cache, 1, "saved"),
        Some((None, LogicalValue::String("1.5".into())))
    );
    assert_eq!(
        cache.databases[1]
            .mocha
            .get_entry(b"z".as_slice())
            .unwrap()
            .expire_at,
        Some(110)
    );
    let expired = apply(&cache, exec, 0, 110, Some(&mut run));
    assert_eq!(
        expired.encode_proto(3),
        b"*2\r\n*3\r\n_\r\n_\r\n_\r\n*4\r\n$7\r\nboolean\r\n$7\r\nboolean\r\n$3\r\nnil\r\n$7\r\nexpired\r\n"
    );
    for cut in 0..=run.len() {
        let restored = run.recover_at(cut).await;
        assert_eq!(
            entry(&restored, 1, "saved"),
            Some((None, LogicalValue::String("1.5".into())))
        );
        assert_eq!(
            entry(&restored, 1, "after"),
            Some((None, LogicalValue::String("expired".into())))
        );
        assert_eq!(entry(&restored, 0, "saved"), None);
    }
}

#[tokio::test]
async fn delete_and_recreate_does_not_replay_old_increment_on_new_value() {
    let cache = MyCache::new(2).unwrap();
    apply(
        &cache,
        command(&["SET", "k", "0", "PX", "100000"]),
        0,
        1000,
        None,
    );
    let operations = [
        (0, 1000, command(&["INCR", "k"])),
        (0, 1000, command(&["PERSIST", "k"])),
        (0, 1000, command(&["DEL", "k"])),
        (0, 1000, command(&["SET", "k", "10"])),
    ];
    assert_all_scan_cuts(&cache, &operations, &["k"]).await;
    assert_eq!(
        entry(&cache, 0, "k"),
        Some((None, LogicalValue::String("10".into())))
    );
}

#[tokio::test]
async fn expired_full_scan_entry_is_not_recreated_by_an_old_rmw() {
    let cache = MyCache::new(2).unwrap();
    apply(
        &cache,
        command(&["SET", "k", "10", "PX", "100"]),
        0,
        10,
        None,
    );
    let operations = [
        (0, 50, command(&["INCR", "k"])),
        (1, 200, command(&["SET", "clock", "advanced"])),
    ];
    assert_all_scan_cuts(&cache, &operations, &["k", "clock"]).await;
    assert_eq!(entry(&cache, 0, "k"), None);
}

#[tokio::test]
async fn persist_and_expiration_recreation_keep_the_original_ttl_semantics() {
    let cache = MyCache::new(2).unwrap();
    apply(
        &cache,
        command(&["SET", "persisted", "10", "PX", "100"]),
        0,
        10,
        None,
    );
    apply(
        &cache,
        command(&["SET", "recreated", "10", "PX", "100"]),
        0,
        10,
        None,
    );
    let operations = [
        (0, 50, command(&["INCR", "persisted"])),
        (0, 60, command(&["PERSIST", "persisted"])),
        (0, 200, command(&["INCR", "recreated"])),
        (0, 210, command(&["PEXPIRE", "recreated", "500"])),
    ];
    assert_all_scan_cuts(&cache, &operations, &["persisted", "recreated"]).await;
    assert_eq!(
        entry(&cache, 0, "persisted"),
        Some((None, LogicalValue::String("11".into())))
    );
    assert_eq!(
        entry(&cache, 0, "recreated"),
        Some((Some(710), LogicalValue::String("1".into())))
    );
}

#[tokio::test]
async fn hincrbyfloat_snapshot_replay_preserves_ttl_and_recreation_at_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    for key in ["retained", "deleted", "expired", "recreated"] {
        apply(&cache, command(&["HSET", key, "field", "10"]), 0, 10, None);
    }
    for (key, ttl) in [
        ("retained", "500"),
        ("expired", "100"),
        ("recreated", "100"),
    ] {
        apply(&cache, command(&["PEXPIRE", key, ttl]), 0, 10, None);
    }
    let operations = [
        (
            0,
            20,
            command(&["HINCRBYFLOAT", "retained", "field", "0.25"]),
        ),
        (0, 30, command(&["HINCRBYFLOAT", "retained", "new", "-2.5"])),
        (
            0,
            40,
            command(&["HINCRBYFLOAT", "deleted", "field", "1.25"]),
        ),
        (0, 50, command(&["DEL", "deleted"])),
        (
            0,
            60,
            command(&["HINCRBYFLOAT", "deleted", "field", "-0.5"]),
        ),
        (
            0,
            70,
            command(&["HINCRBYFLOAT", "expired", "field", "0.25"]),
        ),
        (
            0,
            200,
            command(&["HINCRBYFLOAT", "recreated", "field", "0.5"]),
        ),
    ];
    assert_all_scan_cuts(
        &cache,
        &operations,
        &["retained", "deleted", "expired", "recreated"],
    )
    .await;
    assert_eq!(
        entry(&cache, 0, "retained"),
        Some((
            Some(510),
            LogicalValue::Hash(vec![
                ("field".into(), "10.25".into()),
                ("new".into(), "-2.5".into()),
            ]),
        ))
    );
    for (key, expected) in [("deleted", "-0.5"), ("recreated", "0.5")] {
        assert_eq!(
            entry(&cache, 0, key),
            Some((
                None,
                LogicalValue::Hash(vec![("field".into(), expected.into())]),
            ))
        );
    }
    assert_eq!(entry(&cache, 0, "expired"), None);
}

#[test]
fn hincrbyfloat_errors_preserve_values_and_ttl_during_snapshot() {
    let cache = MyCache::new(2).unwrap();
    for args in [
        vec![
            "HSET", "hash", "bad", "text", "overflow", "1e4932", "valid", "1.25",
        ],
        vec!["PEXPIRE", "hash", "500"],
        vec!["SET", "string", "text"],
    ] {
        apply(&cache, command(&args), 0, 10, None);
    }
    let hash_before = entry(&cache, 0, "hash");
    let string_before = entry(&cache, 0, "string");
    let mut run_snapshot = SnapshotRun::begin(&cache);
    for (args, expected) in [
        (
            ["HINCRBYFLOAT", "hash", "bad", "1"],
            "-ERR hash value is not a float\r\n",
        ),
        (
            ["HINCRBYFLOAT", "hash", "overflow", "1e4932"],
            "-ERR increment would produce NaN or Infinity\r\n",
        ),
        (
            ["HINCRBYFLOAT", "hash", "valid", "invalid"],
            "-ERR value is not a valid float\r\n",
        ),
        (
            ["HINCRBYFLOAT", "missing", "field", "invalid"],
            "-ERR value is not a valid float\r\n",
        ),
        (
            ["HINCRBYFLOAT", "string", "field", "1"],
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        ),
    ] {
        assert_eq!(
            apply(&cache, command(&args), 0, 20, Some(&mut run_snapshot),).encode(),
            expected.as_bytes(),
            "{args:?}"
        );
        assert_eq!(entry(&cache, 0, "hash"), hash_before);
        assert_eq!(entry(&cache, 0, "string"), string_before);
        assert_eq!(entry(&cache, 0, "missing"), None);
    }
}

#[tokio::test]
async fn hincrbyfloat_exec_and_lua_replay_each_increment_once() {
    let cache = MyCache::new(2).unwrap();
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: ["0.1", "0.2"]
            .iter()
            .map(|increment| {
                QueuedOperation::new(0, command(&["HINCRBYFLOAT", "hash", "field", increment]))
            })
            .collect(),
    }));
    let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "redis.call('HINCRBYFLOAT', 'hash', 'field', '0.3'); return redis.call('HINCRBYFLOAT', 'hash', 'field', '0.4')".into(),
        0,
        vec![],
        vec![],
    )));
    assert_all_scan_cuts(&cache, &[(0, 10, exec), (0, 20, eval)], &["hash"]).await;
    assert_eq!(
        entry(&cache, 0, "hash"),
        Some((None, LogicalValue::Hash(vec![("field".into(), "1".into())])))
    );
}

#[tokio::test]
async fn repeated_removals_and_cross_type_recreations_match_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    apply(&cache, command(&["SET", "k", "old"]), 0, 1, None);
    let commands = [
        vec!["DEL", "k"],
        vec!["SADD", "k", "a", "b"],
        vec!["SREM", "k", "a", "b"],
        vec!["LPUSH", "k", "left"],
        vec!["RPOP", "k"],
        vec!["HSET", "k", "field", "value"],
        vec!["HDEL", "k", "field"],
        vec!["INCR", "k"],
        vec!["UNLINK", "k"],
        vec!["SET", "k", "10", "PX", "1000"],
        vec!["INCR", "k"],
        vec!["DEL", "k"],
        vec!["SADD", "k", "final", "members"],
    ];
    let operations = commands
        .iter()
        .enumerate()
        .map(|(index, args)| (0, index as u64 + 2, command(args)))
        .collect::<Vec<_>>();
    assert_all_scan_cuts(&cache, &operations, &["k"]).await;
}

#[tokio::test]
async fn incrbyfloat_replays_ttl_recreation_exec_and_lua_at_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    for (key, ttl) in [
        ("retained", "500"),
        ("deleted", "500"),
        ("expired", "100"),
        ("recreated", "100"),
    ] {
        apply(&cache, command(&["SET", key, "10", "PX", ttl]), 0, 10, None);
    }
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: ["0.1", "0.2"]
            .iter()
            .map(|increment| {
                QueuedOperation::new(1, command(&["INCRBYFLOAT", "nested", increment]))
            })
            .collect(),
    }));
    let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "redis.call('INCRBYFLOAT', 'nested', '0.3'); return redis.call('INCRBYFLOAT', 'nested', '0.4')".into(),
        0,
        vec![],
        vec![],
    )));
    let operations = [
        (0, 20, command(&["INCRBYFLOAT", "retained", "0.25"])),
        (0, 30, command(&["INCRBYFLOAT", "deleted", "1.25"])),
        (0, 40, command(&["DEL", "deleted"])),
        (0, 50, command(&["INCRBYFLOAT", "deleted", "-0.5"])),
        (0, 60, command(&["INCRBYFLOAT", "expired", "0.25"])),
        (0, 200, command(&["INCRBYFLOAT", "recreated", "0.5"])),
        (0, 210, exec),
        (1, 220, eval),
    ];
    assert_all_scan_cuts(
        &cache,
        &operations,
        &["retained", "deleted", "expired", "recreated", "nested"],
    )
    .await;
    for (db, key, ttl, expected) in [
        (0, "retained", Some(510), "10.25"),
        (0, "deleted", None, "-0.5"),
        (0, "recreated", None, "0.5"),
        (1, "nested", None, "1"),
    ] {
        assert_eq!(
            entry(&cache, db, key),
            Some((ttl, LogicalValue::String(expected.into())))
        );
    }
    assert_eq!(entry(&cache, 0, "expired"), None);
    assert_eq!(entry(&cache, 0, "nested"), None);
}

#[test]
fn incrbyfloat_errors_preserve_values_and_ttl_during_snapshot() {
    let cache = MyCache::new(2).unwrap();
    for (key, value) in [("valid", "1.25"), ("bad", "text"), ("overflow", "1e4932")] {
        apply(
            &cache,
            command(&["SET", key, value, "PX", "500"]),
            0,
            10,
            None,
        );
    }
    apply(
        &cache,
        command(&["HSET", "hash", "field", "1"]),
        0,
        10,
        None,
    );
    let keys = ["valid", "bad", "overflow", "hash", "missing"];
    let before = keys
        .iter()
        .map(|key| entry(&cache, 0, key))
        .collect::<Vec<_>>();
    let mut run_snapshot = SnapshotRun::begin(&cache);
    for (key, increment, expected) in [
        ("valid", "invalid", "-ERR value is not a valid float\r\n"),
        ("bad", "inf", "-ERR value is not a valid float\r\n"),
        ("missing", "invalid", "-ERR value is not a valid float\r\n"),
        (
            "missing",
            "inf",
            "-ERR increment would produce NaN or Infinity\r\n",
        ),
        (
            "overflow",
            "1e4932",
            "-ERR increment would produce NaN or Infinity\r\n",
        ),
        (
            "hash",
            "invalid",
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        ),
    ] {
        assert_eq!(
            apply(
                &cache,
                command(&["INCRBYFLOAT", key, increment]),
                0,
                20,
                Some(&mut run_snapshot),
            )
            .encode(),
            expected.as_bytes(),
            "{key} + {increment}"
        );
        for (key, expected) in keys.iter().zip(&before) {
            assert_eq!(&entry(&cache, 0, key), expected);
        }
    }
}

#[tokio::test]
async fn flush_replay_preserves_later_writes_and_database_scope() {
    for flush in ["FLUSHDB", "FLUSHALL"] {
        let cache = MyCache::new(2).unwrap();
        for db in 0..2 {
            apply(&cache, command(&["SET", "old", "10"]), db, 1, None);
        }
        let operations = [
            (0, 2, command(&["INCR", "old"])),
            (0, 3, command(&[flush])),
            (0, 4, command(&["SET", "old", "20"])),
            (0, 5, command(&["INCR", "old"])),
            (1, 6, command(&["SET", "after", "other-db"])),
            (0, 7, command(&["SADD", "after", "member"])),
        ];
        assert_all_scan_cuts(&cache, &operations, &["old", "after"]).await;
    }
}

#[tokio::test]
async fn lua_flushall_replays_as_its_recorded_writes() {
    let cache = MyCache::new(2).unwrap();
    for db in 0..2 {
        apply(&cache, command(&["SET", "old", "10"]), db, 1, None);
    }
    let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "redis.call('INCR', 'old'); redis.call('FLUSHALL'); redis.call('SET', 'after', 'kept'); return redis.call('INCR', 'old')".into(),
        0, vec![], vec![],
    )));
    let operations = [(0, 2, eval), (1, 3, command(&["SET", "after", "other-db"]))];
    assert_all_scan_cuts(&cache, &operations, &["old", "after"]).await;
    // The script's flush reached the database it was not running in.
    for (db, key, expected) in [
        (0, "old", Some("1")),
        (0, "after", Some("kept")),
        (1, "old", None),
        (1, "after", Some("other-db")),
    ] {
        assert_eq!(
            entry(&cache, db, key),
            expected.map(|value| (None, LogicalValue::String(value.into()))),
            "db {db} key {key}"
        );
    }
}

#[tokio::test]
async fn exec_and_lua_writes_to_the_same_key_replay_as_one_entry() {
    let commands = [
        vec!["INCR", "k"],
        vec!["PERSIST", "k"],
        vec!["DEL", "k"],
        vec!["SET", "k", "10"],
    ];
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: commands
            .iter()
            .map(|args| QueuedOperation::new(0, command(args)))
            .collect(),
    }));
    let eval = Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        "redis.call('INCR', 'k'); redis.call('PERSIST', 'k'); redis.call('DEL', 'k'); return redis.call('SET', 'k', '10')".into(),
        0, vec![], vec![],
    )));
    for operation in [exec, eval] {
        let cache = MyCache::new(2).unwrap();
        apply(
            &cache,
            command(&["SET", "k", "0", "PX", "100000"]),
            0,
            1000,
            None,
        );
        assert_all_scan_cuts(&cache, &[(0, 1000, operation)], &["k"]).await;
        assert_eq!(
            entry(&cache, 0, "k"),
            Some((None, LogicalValue::String("10".into())))
        );
    }
}

#[tokio::test]
async fn restored_values_survive_the_next_snapshot() {
    let cache = MyCache::new(2).unwrap();
    let mut run_snapshot = SnapshotRun::begin(&cache);
    for args in [
        vec!["SET", "k", "5"],
        vec!["SET", "removed", "x"],
        vec!["DEL", "removed"],
    ] {
        apply(&cache, command(&args), 0, 1, Some(&mut run_snapshot));
    }
    let restored = run_snapshot.recover_at(0).await;
    apply(&restored, command(&["SET", "normal", "7"]), 1, 2, None);
    let operations = [
        (0, 3, command(&["INCR", "k"])),
        (1, 4, command(&["INCR", "normal"])),
        (0, 5, command(&["DEL", "k"])),
        (0, 6, command(&["INCR", "k"])),
    ];
    assert_all_scan_cuts(&restored, &operations, &["k", "normal", "removed"]).await;
    assert_eq!(
        entry(&restored, 0, "k"),
        Some((None, LogicalValue::String("1".into())))
    );
}

#[test]
fn local_snapshots_do_not_change_replicated_command_results() {
    let ordinary = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let mut run_snapshot = SnapshotRun::begin(&snapshotting);
    let mut operations = [
        vec!["SET", "k", "10", "PX", "500"],
        vec!["INCR", "k"],
        vec!["PERSIST", "k"],
        vec!["SADD", "left", "a", "b"],
        vec!["SADD", "right", "b", "c"],
        vec!["SUNIONSTORE", "dest", "left", "right"],
        vec!["RENAME", "dest", "renamed"],
        vec!["DEL", "k"],
        vec!["SET", "k", "20"],
    ]
    .iter()
    .map(|args| command(args))
    .collect::<Vec<_>>();
    operations.push(Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: vec![
            QueuedOperation::new(0, command(&["INCR", "k"])),
            QueuedOperation::new(1, command(&["SET", "k", "other-db", "PX", "50"])),
            QueuedOperation::new(0, command(&["HSET", "hash", "field", "value"])),
        ],
    })));
    operations.push(Operation::Redis(RedisOperation::RedisEval(
        EvalParams::new(
            "redis.call('INCR', 'k'); return redis.call('GET', 'k')".into(),
            0,
            vec![],
            vec![],
        ),
    )));
    operations.push(command(&["SET", "clock", "advanced"]));
    for (index, operation) in operations.into_iter().enumerate() {
        // Both replicas consume the same persisted Raft operation during the local snapshot.
        let encoded = bincode2::serialize(&operation).unwrap();
        let replica_operation: Operation = bincode2::deserialize(&encoded).unwrap();
        let clock = (index as u64 + 1) * 100;
        let ordinary_reply = apply(&ordinary, operation, 0, clock, None);
        let snapshot_reply = apply(
            &snapshotting,
            replica_operation,
            0,
            clock,
            Some(&mut run_snapshot),
        );
        assert_eq!(
            ordinary_reply.encode(),
            snapshot_reply.encode(),
            "operation {index}"
        );
        for db in 0..2 {
            for key in ["k", "left", "right", "dest", "renamed", "hash", "clock"] {
                assert_eq!(
                    entry(&ordinary, db, key),
                    entry(&snapshotting, db, key),
                    "operation {index}, db {db}, key {key}"
                );
            }
        }
    }
}

#[tokio::test]
async fn snapshot_noops_preserve_the_original_key() {
    let cache = MyCache::new(2).unwrap();
    for _ in 0..32 {
        apply(&cache, command(&["SET", "k", "value"]), 0, 1, None);
    }
    let mut run_snapshot = SnapshotRun::begin(&cache);
    for args in [
        vec!["SET", "k", "other", "NX"],
        vec!["PERSIST", "k"],
        vec!["INCR", "k"],
    ] {
        apply(&cache, command(&args), 0, 1, Some(&mut run_snapshot));
    }
    let restored = run_snapshot.recover_at(0).await;
    assert_eq!(
        entry(&restored, 0, "k"),
        Some((None, LogicalValue::String("value".into())))
    );
}

#[test]
fn optional_deadline_has_an_eight_byte_persisted_representation() {
    assert_eq!(std::mem::size_of::<OptionalU64>(), 8);
    for deadline in [
        OptionalU64::NONE,
        OptionalU64::some(0),
        OptionalU64::some(u64::MAX - 1),
    ] {
        let encoded = bincode2::serialize(&deadline).unwrap();
        assert_eq!(encoded.len(), 8);
        assert_eq!(
            bincode2::deserialize::<OptionalU64>(&encoded).unwrap(),
            deadline
        );
    }
}
