//! T-digest commands. The whole digest is replicated state, so these tests
//! compare digests between replicas and across snapshot replay, not just
//! replies.

use crate::error::ProtocolError;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{MyCache, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::{base_request, do_request, read_request};
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{AtomicRequest, Operation, RedisOperation, Request};
use bytes::Bytes;
use std::io::Cursor;

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const KEY_EXISTS: &str = "-ERR T-Digest: key already exists\r\n";
const CREATE_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.create' command\r\n";
const WRONG_KEYWORD: &str = "-ERR T-Digest: wrong keyword\r\n";
const BAD_COMPRESSION: &str = "-ERR T-Digest: error parsing compression parameter\r\n";
const NOT_POSITIVE: &str =
    "-ERR T-Digest: compression parameter needs to be a positive integer\r\n";
const ALLOCATION_FAILED: &str = "-ERR T-Digest: allocation failed\r\n";

fn parse(args: &[&str]) -> Result<Operation, ProtocolError> {
    let items = args
        .iter()
        .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
        .collect::<Vec<_>>();
    RaftCommandFactory::init_lua().parse_request(&items)
}

fn command(args: &[&str]) -> Operation {
    parse(args).unwrap_or_else(|error| panic!("{args:?}: {error}"))
}

fn apply(
    cache: &MyCache,
    operation: Operation,
    clock: u64,
    snapshot: Option<(&mut Vec<AtomicRequest>, &mut u64)>,
) -> Value {
    // The request must survive the encoding the Raft log uses.
    let request = Request::new(clock, 0, operation);
    let request: Request = bincode2::deserialize(&bincode2::serialize(&request).unwrap()).unwrap();
    let (clock, db_number) = request.split_u64();
    let mut update_type = match snapshot {
        Some((queue, revision)) => UpdateType::Snapshot { queue, revision },
        None => UpdateType::None,
    };
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number,
        write_clock: cache.set_write_clock(clock),
        update_type: &mut update_type,
    };
    do_request(cache, request.operation, &mut update, true)
}

/// Run one client command: reads take the lease-read path, writes the log.
fn run(cache: &MyCache, args: &[&str]) -> Value {
    match parse(args) {
        Ok(Operation::Read(read)) => read_request(cache, read, 0, 1_000),
        Ok(operation) => apply(cache, operation, 1_000, None),
        Err(error) => error.into(),
    }
}

fn text(reply: Value) -> String {
    String::from_utf8(reply.encode()).unwrap()
}

fn exec(commands: &[&[&str]]) -> Operation {
    Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: commands
            .iter()
            .map(|args| QueuedOperation::new(0, command(args)))
            .collect(),
    }))
}

fn eval(script: &str, keys: &[&str], args: &[&str]) -> Operation {
    let bytes = |values: &[&str]| {
        values
            .iter()
            .map(|value| Bytes::copy_from_slice(value.as_bytes()))
            .collect::<Vec<_>>()
    };
    Operation::Redis(RedisOperation::RedisEval(EvalParams::new(
        Bytes::copy_from_slice(script.as_bytes()),
        keys.len(),
        bytes(keys),
        bytes(args),
    )))
}

/// TTL and a copy of the digest stored at `key`.
fn digest(cache: &MyCache, key: &str) -> Option<(Option<u64>, TDigest)> {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes())?;
    let ValueObject::TDigest(digest) = entry.value.data else {
        panic!("{key} is not a t-digest");
    };
    Some((entry.expire_at, digest.read().clone()))
}

/// The digest TDIGEST.CREATE leaves for a compression.
fn empty(compression: u32) -> TDigest {
    TDigest::new(compression).unwrap()
}

async fn dump(cache: &MyCache) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    cache.dump_cache_to_writer(&mut bytes).await.unwrap();
    bytes.into_inner()
}

async fn restore(full: &[u8], queue: &[AtomicRequest], clock: u64) -> MyCache {
    let cache = MyCache::new(2).unwrap();
    cache.pause_expire_workers();
    cache
        .load_cache_from_reader(&mut Cursor::new(full))
        .await
        .unwrap();
    let queue: Vec<AtomicRequest> =
        bincode2::deserialize(&bincode2::serialize(queue).unwrap()).unwrap();
    for delta in queue {
        let mut update_type = UpdateType::CAS {
            expected_revision: delta.expected_revision,
            revision: delta.version,
        };
        let mut update = Update {
            effects: None,
            waiters: None,
            db_number: delta.db_number,
            write_clock: cache.set_write_clock(delta.write_clock),
            update_type: &mut update_type,
        };
        base_request(&cache, delta.request, &mut update);
    }
    cache.set_write_clock(clock);
    cache.resume_expire_workers();
    cache
}

#[test]
fn tdigest_create_creates_an_empty_digest_with_the_requested_compression() {
    let cache = MyCache::new(2).unwrap();
    let created = run(&cache, &["TDIGEST.CREATE", "t"]);
    assert_eq!(created.encode_proto(2), b"+OK\r\n");
    assert_eq!(created.encode_proto(3), b"+OK\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "t"])), "+TDIS-TYPE\r\n");
    assert_eq!(text(run(&cache, &["EXISTS", "t"])), ":1\r\n");

    // No TTL, compression 100 and room for 610 nodes, none of them in use.
    let (ttl, stored) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, empty(100));
    assert_eq!((stored.compression(), stored.capacity()), (100, 610));
    assert_eq!((stored.node_count(), stored.observations()), (0, 0));

    // The keyword in any case.
    let args = ["tdigest.create", "fine", "Compression", "500"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let (_, fine) = digest(&cache, "fine").unwrap();
    assert_eq!(fine, empty(500));
    assert_eq!(fine.capacity(), 3010);
    assert_ne!(fine, stored);

    // The smallest and the largest compression t-digest-c accepts.
    let args = ["TDIGEST.CREATE", "coarse", "COMPRESSION", "1"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(digest(&cache, "coarse").unwrap().1, empty(1));
    let args = ["TDIGEST.CREATE", "huge", "COMPRESSION", "357913939"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let (_, huge) = digest(&cache, "huge").unwrap();
    assert_eq!(huge.capacity(), 2_147_483_644);

    // Creation reserves no nodes, whatever the capacity: MEMORY USAGE counts
    // the same few fixed bytes for every empty digest.
    let usage = |key: &str| {
        let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    assert!((64..256).contains(&usage("t")), "{}", usage("t"));
    assert_eq!(usage("huge"), usage("t"));

    // A digest is a key like any other.
    assert_eq!(text(run(&cache, &["DEL", "t"])), ":1\r\n");
    assert_eq!(digest(&cache, "t"), None);
    assert_eq!(text(run(&cache, &["TYPE", "t"])), "+none\r\n");
}

#[test]
fn tdigest_create_refuses_a_key_that_holds_a_value() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "200"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let before = digest(&cache, "t");
    let expiry = before.as_ref().unwrap().0.unwrap();

    // A digest is never replaced, with the same compression or another.
    for args in [
        &["TDIGEST.CREATE", "t"][..],
        &["TDIGEST.CREATE", "t", "COMPRESSION", "200"],
        &["TDIGEST.CREATE", "t", "COMPRESSION", "50"],
    ] {
        assert_eq!(text(run(&cache, args)), KEY_EXISTS, "{args:?}");
    }
    for key in ["text", "cuckoo"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.CREATE", key])),
            WRONG_TYPE,
            "{key}"
        );
    }
    // The other modules do not take a digest for one of theirs either.
    assert_eq!(text(run(&cache, &["CF.ADD", "t", "a"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["GET", "t"])), WRONG_TYPE);

    // The key is looked at before the arguments after it: what is wrong with
    // them shows only when the key is free.
    let bad_arguments = [
        (&["SIZE", "100"], WRONG_KEYWORD),
        (&["100", "COMPRESSION"], BAD_COMPRESSION),
        (&["COMPRESSION", "many"], BAD_COMPRESSION),
        (&["COMPRESSION", "0"], NOT_POSITIVE),
        (&["COMPRESSION", "-5"], NOT_POSITIVE),
        (&["COMPRESSION", "357913940"], ALLOCATION_FAILED),
        (&["COMPRESSION", "9223372036854775807"], ALLOCATION_FAILED),
    ];
    for (arguments, reply) in bad_arguments {
        for (key, expected) in [("t", KEY_EXISTS), ("text", WRONG_TYPE), ("none", reply)] {
            let args = ["TDIGEST.CREATE", key, arguments[0], arguments[1]];
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in ["t", "text", "none"] {
        for args in [
            &["TDIGEST.CREATE", key, "COMPRESSION"][..],
            &["TDIGEST.CREATE", key, "COMPRESSION", "100", "more"],
        ] {
            assert_eq!(text(run(&cache, args)), CREATE_ARITY, "{args:?}");
        }
    }
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(digest(&cache, "t"), before);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cuckoo", "a"])), ":1\r\n");

    // Once the key is deleted or has expired, it can be created again, with
    // another compression and without the old TTL.
    assert_eq!(text(run(&cache, &["DEL", "cuckoo"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "cuckoo"])), "+OK\r\n");
    assert_eq!(digest(&cache, "cuckoo"), Some((None, empty(100))));

    let create = || command(&["TDIGEST.CREATE", "t", "COMPRESSION", "50"]);
    assert_eq!(text(apply(&cache, create(), expiry - 1, None)), KEY_EXISTS);
    assert_eq!(text(apply(&cache, create(), expiry, None)), "+OK\r\n");
    assert_eq!(digest(&cache, "t"), Some((None, empty(50))));
}

const CREATE_ONCE: &str = "if redis.call('EXISTS', KEYS[1]) == 0 then \
                             redis.call('TDIGEST.CREATE', KEYS[1], 'COMPRESSION', ARGV[1]) \
                           end \
                           return redis.call('EXISTS', KEYS[1])";

#[test]
fn tdigest_create_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["TDIGEST.CREATE", "t", "COMPRESSION", "200"],
        &["TDIGEST.CREATE", "t"],
        &["TYPE", "t"],
        &["TDIGEST.CREATE", "text"],
        &["TDIGEST.CREATE", "other", "COMPRESSION", "0"],
        &["TDIGEST.CREATE", "t", "COMPRESSION", "0"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected =
        format!("*6\r\n+OK\r\n{KEY_EXISTS}+TDIS-TYPE\r\n{WRONG_TYPE}{NOT_POSITIVE}{KEY_EXISTS}");
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    assert_eq!(digest(&cache, "t"), Some((None, empty(200))));
    assert_eq!(digest(&cache, "other"), None);

    // A script passes numbers as they are and gets the status reply back.
    let script = eval(
        "return redis.call('TDIGEST.CREATE', KEYS[1], 'COMPRESSION', 300)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    assert_eq!(digest(&cache, "lua"), Some((None, empty(300))));
    let again = eval(
        "return redis.pcall('TDIGEST.CREATE', KEYS[1])",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, again, 30, None)), KEY_EXISTS);
    let invalid = eval(
        "return redis.pcall('TDIGEST.CREATE', KEYS[1], 'COMPRESSION', -1)",
        &["other"],
        &[],
    );
    assert_eq!(text(apply(&cache, invalid, 40, None)), NOT_POSITIVE);
    assert_eq!(digest(&cache, "other"), None);

    // Only the first call creates; the compression it chose stays.
    for (clock, compression) in [(50, "40"), (60, "400")] {
        let script = eval(CREATE_ONCE, &["once"], &[compression]);
        assert_eq!(text(apply(&cache, script, clock, None)), ":1\r\n");
    }
    assert_eq!(digest(&cache, "once"), Some((None, empty(40))));
}

#[test]
fn tdigest_create_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where a write is recorded only if it changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    // Each operation with its reply and whether it changes anything.
    let operations: Vec<(Operation, &str, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n", true),
        (command(&["TDIGEST.CREATE", "text"]), WRONG_TYPE, false),
        (command(&["TDIGEST.CREATE", "default"]), "+OK\r\n", true),
        (command(&["TDIGEST.CREATE", "default"]), KEY_EXISTS, false),
        (
            command(&["TDIGEST.CREATE", "fine", "COMPRESSION", "1000"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["TDIGEST.CREATE", "fine", "COMPRESSION", "10"]),
            KEY_EXISTS,
            false,
        ),
        // Bad arguments reach the log, since the key decides the reply, but
        // they create nothing on either replica.
        (
            command(&["TDIGEST.CREATE", "fine", "COMPRESSION", "x"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["TDIGEST.CREATE", "bad", "COMPRESSION", "x"]),
            BAD_COMPRESSION,
            false,
        ),
        (
            command(&["TDIGEST.CREATE", "bad", "SIZE", "10"]),
            WRONG_KEYWORD,
            false,
        ),
        (
            command(&["TDIGEST.CREATE", "bad", "COMPRESSION", "357913940"]),
            ALLOCATION_FAILED,
            false,
        ),
        // The script creates the key on its first run only.
        (eval(CREATE_ONCE, &["once"], &["25"]), ":1\r\n", true),
        (eval(CREATE_ONCE, &["once"], &["75"]), ":1\r\n", false),
        (command(&["DEL", "default"]), ":1\r\n", true),
        (
            command(&["TDIGEST.CREATE", "default", "COMPRESSION", "64"]),
            "+OK\r\n",
            true,
        ),
    ];

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 0;
    for (operation, expected, changes) in operations {
        clock += 1;
        assert_eq!(
            text(apply(&plain, operation.clone(), clock, None)),
            expected
        );
        let before = (queue.len(), revision);
        let reply = text(apply(
            &snapshotting,
            operation,
            clock,
            Some((&mut queue, &mut revision)),
        ));
        assert_eq!(reply, expected);
        // A refused creation leaves no record and takes no revision.
        assert_eq!(
            (queue.len(), revision) != before,
            changes,
            "operation {clock}: {reply}"
        );
    }
    // Each creation is recorded as itself: the three sent directly and the
    // one the script made on its first run.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::TDigestCreate(_)))
        .count();
    assert_eq!(recorded, 4);

    let keys = ["default", "fine", "once", "bad", "text"];
    for key in keys {
        assert_eq!(
            text(run(&snapshotting, &["TYPE", key])),
            text(run(&plain, &["TYPE", key])),
            "{key}"
        );
    }
    assert_eq!(digest(&plain, "default"), Some((None, empty(64))));
    assert_eq!(digest(&plain, "fine"), Some((None, empty(1000))));
    assert_eq!(digest(&plain, "once"), Some((None, empty(25))));
    assert_eq!(digest(&plain, "bad"), None);
    for key in ["default", "fine", "once", "bad"] {
        assert_eq!(digest(&snapshotting, key), digest(&plain, key), "{key}");
    }
}

#[tokio::test]
async fn tdigest_create_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a digest that stays, one that is deleted during the
    // scan, and one that expires during it.
    for (key, compression) in [("old", "100"), ("gone", "200"), ("brief", "300")] {
        let create = command(&["TDIGEST.CREATE", key, "COMPRESSION", compression]);
        assert_eq!(text(apply(&cache, create, tick(), None)), "+OK\r\n");
    }
    let expire = command(&["PEXPIRE", "brief", "20"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let script = |compression: &str| eval(CREATE_ONCE, &["once"], &[compression]);
    let operations = [
        (
            command(&["TDIGEST.CREATE", "fresh", "COMPRESSION", "50"]),
            true,
        ),
        (command(&["TDIGEST.CREATE", "fresh"]), false),
        (command(&["TDIGEST.CREATE", "old"]), false),
        (
            command(&["TDIGEST.CREATE", "absent", "COMPRESSION", "0"]),
            false,
        ),
        (command(&["DEL", "fresh"]), true),
        (
            command(&["TDIGEST.CREATE", "fresh", "COMPRESSION", "70"]),
            true,
        ),
        (command(&["DEL", "gone"]), true),
        (
            command(&["TDIGEST.CREATE", "gone", "COMPRESSION", "30"]),
            true,
        ),
        (
            exec(&[
                &["TDIGEST.CREATE", "batch", "COMPRESSION", "20"],
                &["TDIGEST.CREATE", "batch"],
                &["TDIGEST.CREATE", "old", "COMPRESSION", "20"],
            ]),
            true,
        ),
        (script("15"), true),
    ];

    let mut cuts = vec![dump(&cache).await];
    let mut queue = Vec::new();
    let mut revision = 7;
    for (operation, changes) in operations {
        let before = (queue.len(), revision);
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert_eq!(!matches!(reply, Value::Error(_)), changes, "{reply:?}");
        assert_eq!((queue.len(), revision) != before, changes, "{reply:?}");
        cuts.push(dump(&cache).await);
    }
    // `brief` has expired by now; creating it again is a creation.
    while tick() < 400 {}
    let create = command(&["TDIGEST.CREATE", "brief", "COMPRESSION", "5"]);
    let reply = apply(&cache, create, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    cuts.push(dump(&cache).await);

    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::TDigestCreate(_)))
        .count();
    assert_eq!(recorded, 6);

    let keys = ["old", "gone", "brief", "fresh", "batch", "once", "absent"];
    let expected = keys.map(|key| digest(&cache, key));
    assert_eq!(expected[0], Some((None, empty(100))));
    assert_eq!(expected[1], Some((None, empty(30))));
    assert_eq!(expected[2], Some((None, empty(5))));
    assert_eq!(expected[3], Some((None, empty(70))));
    assert_eq!(expected[4], Some((None, empty(20))));
    assert_eq!(expected[5], Some((None, empty(15))));
    assert_eq!(expected[6], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| digest(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}
