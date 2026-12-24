//! Count-min sketch commands. The whole sketch is replicated state, so these
//! tests compare sketches between replicas and across snapshot replay, not
//! just replies.

use crate::error::ProtocolError;
use crate::protocol::cms::SketchLayout;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{MyCache, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::{base_request, do_request, read_request};
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::count_min_sketch::CountMinSketch;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{AtomicRequest, Operation, RedisOperation, Request};
use bytes::Bytes;
use parking_lot::RwLock;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const KEY_EXISTS: &str = "-CMS: key already exists\r\n";
const INITBYDIM_ARITY: &str = "-ERR wrong number of arguments for 'cms.initbydim' command\r\n";
const INVALID_WIDTH: &str = "-CMS: invalid width\r\n";
const INVALID_DEPTH: &str = "-CMS: invalid depth\r\n";
const INVALID_DIMENSIONS: &str = "-CMS: invalid init arguments\r\n";
const UNKNOWN_ARGUMENT: &str = "-CMS: unknown argument\r\n";
const INVALID_CELL_SIZE: &str = "-CMS: CELL_SIZE must be 1, 2, 4 or 8\r\n";
const INSUFFICIENT_MEMORY: &str = "-CMS: Insufficient memory to create the key\r\n";
const INITBYPROB_ARITY: &str = "-ERR wrong number of arguments for 'cms.initbyprob' command\r\n";
const INVALID_ERROR: &str = "-CMS: invalid overestimation value\r\n";
const INVALID_PROBABILITY: &str = "-CMS: invalid prob value\r\n";
const KEY_NOT_FOUND: &str = "-CMS: key does not exist\r\n";
const INCRBY_ARITY: &str = "-ERR wrong number of arguments for 'cms.incrby' command\r\n";
const CANNOT_PARSE: &str = "-CMS: Cannot parse number\r\n";
const INVALID_INCREMENT: &str = "-CMS: invalid increment\r\n";
const OVERFLOW: &str = "-CMS: INCRBY overflow\r\n";
const UNDERFLOW: &str = "-CMS: INCRBY underflow\r\n";
const QUERY_ARITY: &str = "-ERR wrong number of arguments for 'cms.query' command\r\n";
const MERGE_ARITY: &str = "-ERR wrong number of arguments for 'cms.merge' command\r\n";
const INVALID_NUMKEYS: &str = "-CMS: invalid numkeys\r\n";
const NUMKEYS_NOT_POSITIVE: &str = "-CMS: Number of keys must be positive\r\n";
const WRONG_KEY_COUNT: &str = "-CMS: wrong number of keys\r\n";
const WRONG_KEY_OR_WEIGHT_COUNT: &str = "-CMS: wrong number of keys/weights\r\n";
const INVALID_WEIGHT: &str = "-CMS: invalid weight value\r\n";
const DIMENSIONS_DIFFER: &str = "-CMS: width/depth is not equal\r\n";
const CELL_SIZE_DIFFERS: &str = "-CMS: cell size is not equal\r\n";
const MERGE_OVERFLOW: &str = "-CMS: MERGE overflow\r\n";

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

/// The reply to a read on the lease-read path at `clock`.
fn read_at(cache: &MyCache, args: &[&str], clock: u64) -> String {
    let Operation::Read(read) = command(args) else {
        panic!("{args:?} is not a read");
    };
    text(read_request(cache, read, 0, clock))
}

/// CMS.QUERY of `items` in `key` on the lease-read path, as numbers.
fn estimates(cache: &MyCache, key: &str, items: &[&str]) -> Vec<i64> {
    let reply = run(cache, &[&["CMS.QUERY", key][..], items].concat());
    let Value::Array(Some(replies)) = reply else {
        panic!("not a CMS.QUERY reply: {reply:?}");
    };
    replies
        .into_iter()
        .map(|estimate| match estimate {
            Value::Integer(estimate) => estimate,
            other => panic!("not an estimate: {other:?}"),
        })
        .collect()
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

/// TTL and a copy of the sketch stored at `key`.
fn sketch(cache: &MyCache, key: &str) -> Option<(Option<u64>, CountMinSketch)> {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes())?;
    let ValueObject::CountMin(sketch) = entry.value.data else {
        panic!("{key} is not a count-min sketch");
    };
    Some((entry.expire_at, sketch.read().clone()))
}

/// The sketch a creating command leaves for these dimensions.
fn empty(width: u64, depth: u64, cell_size: u8) -> CountMinSketch {
    CountMinSketch::new(width, depth, cell_size).unwrap()
}

/// The sketch that counting these pairs in an empty one leaves. A pair the
/// sketch refuses leaves it as it was.
fn counted(width: u64, depth: u64, cell_size: u8, pairs: &[(&str, i64)]) -> CountMinSketch {
    let mut sketch = empty(width, depth, cell_size);
    for (item, value) in pairs {
        let _ = sketch.incr_by(item.as_bytes(), *value);
    }
    sketch
}

/// The sketch at `key` as the cache holds it, and its snapshot version.
fn held(cache: &MyCache, key: &str) -> (Arc<RwLock<CountMinSketch>>, u64) {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
    let version = entry.value.version;
    let ValueObject::CountMin(sketch) = entry.value.data else {
        panic!("{key} is not a count-min sketch");
    };
    (sketch, version)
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
fn cms_initbydim_creates_an_empty_sketch_with_the_requested_dimensions() {
    let cache = MyCache::new(2).unwrap();
    let created = run(&cache, &["CMS.INITBYDIM", "s", "2000", "7"]);
    assert_eq!(created.encode_proto(2), b"+OK\r\n");
    assert_eq!(created.encode_proto(3), b"+OK\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "s"])), "+CMSk-TYPE\r\n");
    assert_eq!(text(run(&cache, &["EXISTS", "s"])), ":1\r\n");

    // No TTL, 4-byte counters, nothing counted yet.
    let (ttl, stored) = sketch(&cache, "s").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, empty(2000, 7, 4));
    assert_eq!(
        (stored.width(), stored.depth(), stored.cell_size()),
        (2000, 7, 4)
    );
    assert_eq!(stored.count(), 0);

    // Every counter width, the command and the option in any case.
    for (key, size, cell_size) in [
        ("c1", "1", 1),
        ("c2", "2", 2),
        ("c4", "4", 4),
        ("c8", "8", 8),
    ] {
        let args = ["cms.initbydim", key, "300", "5", "Cell_Size", size];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n", "{args:?}");
        assert_eq!(sketch(&cache, key), Some((None, empty(300, 5, cell_size))));
    }
    assert_ne!(sketch(&cache, "c4"), sketch(&cache, "c8"));
    assert_ne!(sketch(&cache, "c4"), sketch(&cache, "s"));

    // The smallest sketch there is, and one that is all rows.
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "one", "1", "1"])),
        "+OK\r\n"
    );
    assert_eq!(sketch(&cache, "one"), Some((None, empty(1, 1, 4))));
    let args = ["CMS.INITBYDIM", "rows", "1", "5000", "CELL_SIZE", "8"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(sketch(&cache, "rows"), Some((None, empty(1, 5000, 8))));

    // MEMORY USAGE counts the counter array, which is all a sketch owns:
    // width * depth * cell size bytes, as in RedisBloom.
    let usage = |key: &str| {
        let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    let fixed = usage("one") - 4;
    assert!((64..256).contains(&fixed), "{fixed}");
    assert_eq!(usage("s"), fixed + 2000 * 7 * 4);
    assert_eq!(usage("c1"), fixed + 300 * 5);
    assert_eq!(usage("c8"), fixed + 300 * 5 * 8);
    assert_eq!(usage("rows"), fixed + 5000 * 8);

    // A sketch is a key like any other.
    assert_eq!(text(run(&cache, &["DEL", "s"])), ":1\r\n");
    assert_eq!(sketch(&cache, "s"), None);
    assert_eq!(text(run(&cache, &["TYPE", "s"])), "+none\r\n");
}

#[test]
fn cms_initbydim_refuses_a_key_that_holds_a_value() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "digest"])), "+OK\r\n");
    let args = ["CMS.INITBYDIM", "s", "100", "5", "CELL_SIZE", "2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "s", "100000"])), ":1\r\n");
    let before = sketch(&cache, "s");
    let expiry = before.as_ref().unwrap().0.unwrap();
    let held = ["s", "text", "cuckoo", "digest"];

    // A sketch is never replaced, with the same dimensions or others. A key
    // of another type gets the same reply: RedisBloom only asks whether the
    // key is empty, so this is not WRONGTYPE.
    for key in held {
        for args in [
            &["CMS.INITBYDIM", key, "100", "5"][..],
            &["CMS.INITBYDIM", key, "100", "5", "CELL_SIZE", "2"],
            &["CMS.INITBYDIM", key, "7", "3", "CELL_SIZE", "8"],
        ] {
            assert_eq!(text(run(&cache, args)), KEY_EXISTS, "{args:?}");
        }
    }
    // The other types do not take a sketch for one of theirs.
    assert_eq!(text(run(&cache, &["GET", "s"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["CF.ADD", "s", "a"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "s", "1"])), WRONG_TYPE);

    // The key is looked at before the arguments after it: what is wrong with
    // them shows only when the key is free.
    let bad_arguments: [(&[&str], &str); 13] = [
        (&["wide", "5"], INVALID_WIDTH),
        (&["0", "5"], INVALID_WIDTH),
        (&["-100", "5"], INVALID_WIDTH),
        (&["100", "deep"], INVALID_DEPTH),
        (&["100", "0"], INVALID_DEPTH),
        (&["wide", "deep"], INVALID_WIDTH),
        (&["9223372036854775807", "2"], INVALID_DIMENSIONS),
        (&["100", "5", "SIZE", "2"], UNKNOWN_ARGUMENT),
        (&["100", "5", "2", "CELL_SIZE"], UNKNOWN_ARGUMENT),
        (&["100", "5", "CELL_SIZE", "3"], INVALID_CELL_SIZE),
        (&["100", "5", "CELL_SIZE", "big"], INVALID_CELL_SIZE),
        (&["1073741825", "1"], INSUFFICIENT_MEMORY),
        (
            &["9223372036854775807", "1", "CELL_SIZE", "8"],
            INSUFFICIENT_MEMORY,
        ),
    ];
    for (arguments, reply) in bad_arguments {
        for key in held.into_iter().chain(["none"]) {
            let args = [&["CMS.INITBYDIM", key][..], arguments].concat();
            let expected = if key == "none" { reply } else { KEY_EXISTS };
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in held.into_iter().chain(["none"]) {
        for args in [
            &["CMS.INITBYDIM", key][..],
            &["CMS.INITBYDIM", key, "100"],
            &["CMS.INITBYDIM", key, "100", "5", "CELL_SIZE"],
            &["CMS.INITBYDIM", key, "100", "5", "CELL_SIZE", "2", "more"],
        ] {
            assert_eq!(text(run(&cache, args)), INITBYDIM_ARITY, "{args:?}");
        }
    }
    assert_eq!(sketch(&cache, "none"), None);
    assert_eq!(sketch(&cache, "s"), before);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "digest"])), "+TDIS-TYPE\r\n");

    // Once the key is deleted or has expired, it can be created again, with
    // other dimensions and without the old TTL.
    assert_eq!(text(run(&cache, &["DEL", "cuckoo"])), ":1\r\n");
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "cuckoo", "9", "9"])),
        "+OK\r\n"
    );
    assert_eq!(sketch(&cache, "cuckoo"), Some((None, empty(9, 9, 4))));

    let create = || command(&["CMS.INITBYDIM", "s", "50", "3", "CELL_SIZE", "1"]);
    assert_eq!(text(apply(&cache, create(), expiry - 1, None)), KEY_EXISTS);
    assert_eq!(sketch(&cache, "s"), before);
    assert_eq!(text(apply(&cache, create(), expiry, None)), "+OK\r\n");
    assert_eq!(sketch(&cache, "s"), Some((None, empty(50, 3, 1))));
}

const CREATE_ONCE: &str = "if redis.call('EXISTS', KEYS[1]) == 0 then \
                             redis.call('CMS.INITBYDIM', KEYS[1], ARGV[1], 4) \
                           end \
                           return redis.call('EXISTS', KEYS[1])";

#[test]
fn cms_initbydim_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CMS.INITBYDIM", "s", "100", "5", "CELL_SIZE", "2"],
        &["CMS.INITBYDIM", "s", "10", "10"],
        &["TYPE", "s"],
        &["CMS.INITBYDIM", "text", "10", "10"],
        &["CMS.INITBYDIM", "other", "0", "10"],
        &["CMS.INITBYDIM", "s", "0", "10"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected =
        format!("*6\r\n+OK\r\n{KEY_EXISTS}+CMSk-TYPE\r\n{KEY_EXISTS}{INVALID_WIDTH}{KEY_EXISTS}");
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    assert_eq!(sketch(&cache, "s"), Some((None, empty(100, 5, 2))));
    assert_eq!(sketch(&cache, "other"), None);

    // A script passes numbers as they are and gets the status reply back.
    let script = eval(
        "return redis.call('CMS.INITBYDIM', KEYS[1], 300, 4, 'CELL_SIZE', 8)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    assert_eq!(sketch(&cache, "lua"), Some((None, empty(300, 4, 8))));
    let again = eval(
        "return redis.pcall('CMS.INITBYDIM', KEYS[1], 300, 4)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, again, 30, None)), KEY_EXISTS);
    for (clock, script, reply) in [
        (
            40,
            "return redis.pcall('CMS.INITBYDIM', KEYS[1], -1, 4)",
            INVALID_WIDTH,
        ),
        (
            41,
            "return redis.pcall('CMS.INITBYDIM', KEYS[1], 300, 2.5)",
            INVALID_DEPTH,
        ),
        (
            42,
            "return redis.pcall('CMS.INITBYDIM', KEYS[1], 300, 4, 8, 'CELL_SIZE')",
            UNKNOWN_ARGUMENT,
        ),
        (
            43,
            "return redis.pcall('CMS.INITBYDIM', KEYS[1], 300, 4, 'CELL_SIZE', 16)",
            INVALID_CELL_SIZE,
        ),
        (
            44,
            "return redis.pcall('CMS.INITBYDIM', KEYS[1], 300, 4, 'CELL_SIZE')",
            INITBYDIM_ARITY,
        ),
    ] {
        let invalid = eval(script, &["other"], &[]);
        assert_eq!(text(apply(&cache, invalid, clock, None)), reply, "{script}");
    }
    assert_eq!(sketch(&cache, "other"), None);

    // Only the first call creates; the dimensions it chose stay.
    for (clock, width) in [(50, "40"), (60, "400")] {
        let script = eval(CREATE_ONCE, &["once"], &[width]);
        assert_eq!(text(apply(&cache, script, clock, None)), ":1\r\n");
    }
    assert_eq!(sketch(&cache, "once"), Some((None, empty(40, 4, 4))));
}

#[test]
fn cms_initbydim_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where a write is recorded only if it changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    // Each operation with its reply and whether it changes anything.
    let operations: Vec<(Operation, &str, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n", true),
        (
            command(&["CMS.INITBYDIM", "text", "10", "10"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "default", "2000", "7"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["CMS.INITBYDIM", "default", "2000", "7"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "wide", "1000", "2", "CELL_SIZE", "8"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["CMS.INITBYDIM", "wide", "10", "2"]),
            KEY_EXISTS,
            false,
        ),
        // Bad arguments reach the log, since the key decides the reply, but
        // they create nothing on either replica.
        (
            command(&["CMS.INITBYDIM", "wide", "x", "2"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "bad", "x", "2"]),
            INVALID_WIDTH,
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "bad", "10", "2", "SIZE", "4"]),
            UNKNOWN_ARGUMENT,
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "bad", "10", "2", "CELL_SIZE", "3"]),
            INVALID_CELL_SIZE,
            false,
        ),
        // Neither replica allocates anything to refuse a sketch that is too
        // large: the limit is the same on both.
        (
            command(&["CMS.INITBYDIM", "bad", "1073741825", "1"]),
            INSUFFICIENT_MEMORY,
            false,
        ),
        // The script creates the key on its first run only.
        (eval(CREATE_ONCE, &["once"], &["25"]), ":1\r\n", true),
        (eval(CREATE_ONCE, &["once"], &["75"]), ":1\r\n", false),
        (command(&["DEL", "default"]), ":1\r\n", true),
        (
            command(&["CMS.INITBYDIM", "default", "64", "4", "CELL_SIZE", "2"]),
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
        .filter(|delta| matches!(delta.request, BaseOperation::CmsInitByDim(_)))
        .count();
    assert_eq!(recorded, 4);

    let keys = ["default", "wide", "once", "bad", "text"];
    for key in keys {
        assert_eq!(
            text(run(&snapshotting, &["TYPE", key])),
            text(run(&plain, &["TYPE", key])),
            "{key}"
        );
    }
    assert_eq!(sketch(&plain, "default"), Some((None, empty(64, 4, 2))));
    assert_eq!(sketch(&plain, "wide"), Some((None, empty(1000, 2, 8))));
    assert_eq!(sketch(&plain, "once"), Some((None, empty(25, 4, 4))));
    assert_eq!(sketch(&plain, "bad"), None);
    for key in ["default", "wide", "once", "bad"] {
        assert_eq!(sketch(&snapshotting, key), sketch(&plain, key), "{key}");
    }
}

#[tokio::test]
async fn cms_initbydim_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a sketch that stays, one that is deleted during the
    // scan, and one that expires during it.
    for (key, width, size) in [
        ("old", "100", "4"),
        ("gone", "200", "2"),
        ("brief", "300", "8"),
    ] {
        let create = command(&["CMS.INITBYDIM", key, width, "5", "CELL_SIZE", size]);
        assert_eq!(text(apply(&cache, create, tick(), None)), "+OK\r\n");
    }
    let expire = command(&["PEXPIRE", "brief", "20"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let script = |width: &str| eval(CREATE_ONCE, &["once"], &[width]);
    let operations = [
        (
            command(&["CMS.INITBYDIM", "fresh", "50", "3", "CELL_SIZE", "1"]),
            true,
        ),
        (command(&["CMS.INITBYDIM", "fresh", "10", "10"]), false),
        (command(&["CMS.INITBYDIM", "old", "10", "10"]), false),
        (command(&["CMS.INITBYDIM", "absent", "0", "10"]), false),
        (command(&["DEL", "fresh"]), true),
        (
            command(&["CMS.INITBYDIM", "fresh", "70", "2", "CELL_SIZE", "8"]),
            true,
        ),
        (command(&["DEL", "gone"]), true),
        (command(&["CMS.INITBYDIM", "gone", "30", "3"]), true),
        (
            exec(&[
                &["CMS.INITBYDIM", "batch", "20", "2", "CELL_SIZE", "2"],
                &["CMS.INITBYDIM", "batch", "1", "1"],
                &["CMS.INITBYDIM", "old", "20", "2"],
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
    let create = command(&["CMS.INITBYDIM", "brief", "5", "5"]);
    let reply = apply(&cache, create, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    cuts.push(dump(&cache).await);

    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CmsInitByDim(_)))
        .count();
    assert_eq!(recorded, 6);

    let keys = ["old", "gone", "brief", "fresh", "batch", "once", "absent"];
    let expected = keys.map(|key| sketch(&cache, key));
    assert_eq!(expected[0], Some((None, empty(100, 5, 4))));
    assert_eq!(expected[1], Some((None, empty(30, 3, 4))));
    assert_eq!(expected[2], Some((None, empty(5, 5, 4))));
    assert_eq!(expected[3], Some((None, empty(70, 2, 8))));
    assert_eq!(expected[4], Some((None, empty(20, 2, 2))));
    assert_eq!(expected[5], Some((None, empty(15, 4, 4))));
    assert_eq!(expected[6], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| sketch(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

#[tokio::test]
async fn cms_sketch_with_a_ttl_survives_a_snapshot_as_it_is() {
    let cache = MyCache::new(2).unwrap();
    let create = command(&["CMS.INITBYDIM", "s", "2000", "7", "CELL_SIZE", "2"]);
    assert_eq!(text(apply(&cache, create, 1, None)), "+OK\r\n");
    let expire = command(&["PEXPIRE", "s", "5000"]);
    assert_eq!(text(apply(&cache, expire, 2, None)), ":1\r\n");
    let stored = sketch(&cache, "s");
    assert_eq!(stored, Some((Some(5002), empty(2000, 7, 2))));

    let restored = restore(&dump(&cache).await, &[], cache.get_write_clock()).await;
    assert_eq!(sketch(&restored, "s"), stored);
    assert_eq!(text(run(&restored, &["TYPE", "s"])), "+CMSk-TYPE\r\n");
    // The restored sketch is still a sketch to the command that creates one.
    let again = command(&["CMS.INITBYDIM", "s", "10", "10"]);
    assert_eq!(text(apply(&restored, again, 3, None)), KEY_EXISTS);
}

#[test]
fn cms_initbyprob_creates_the_sketch_its_error_and_probability_ask_for() {
    let cache = MyCache::new(2).unwrap();
    let created = run(&cache, &["CMS.INITBYPROB", "s", "0.001", "0.01"]);
    assert_eq!(created.encode_proto(2), b"+OK\r\n");
    assert_eq!(created.encode_proto(3), b"+OK\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "s"])), "+CMSk-TYPE\r\n");
    assert_eq!(text(run(&cache, &["EXISTS", "s"])), ":1\r\n");

    // No TTL, and the dimensions of the RedisBloom documentation: 2000
    // counters in each of 7 rows, 4 bytes wide, nothing counted yet.
    let (ttl, stored) = sketch(&cache, "s").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, empty(2000, 7, 4));
    assert_eq!(stored.count(), 0);

    // It is the sketch CMS.INITBYDIM creates for those dimensions.
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "dim", "2000", "7"])),
        "+OK\r\n"
    );
    assert_eq!(sketch(&cache, "dim"), sketch(&cache, "s"));

    // Every counter width, and every spelling of a number Redis reads.
    for (key, error, probability, size, expected) in [
        ("a", "1e-2", ".1", "1", empty(200, 4, 1)),
        ("b", "+0.01", "1E-1", "2", empty(200, 4, 2)),
        ("c", "0.0100", "0.10", "4", empty(200, 4, 4)),
        ("d", "0x1p-1", "0.5", "8", empty(4, 1, 8)),
    ] {
        let args = ["cms.initbyprob", key, error, probability, "Cell_Size", size];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n", "{args:?}");
        assert_eq!(sketch(&cache, key), Some((None, expected)), "{args:?}");
    }

    // A tighter error widens the rows, a smaller probability adds rows.
    let args = ["CMS.INITBYPROB", "tight", "0.0001", "0.01"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(sketch(&cache, "tight"), Some((None, empty(20000, 7, 4))));
    let args = ["CMS.INITBYPROB", "sure", "0.001", "0.0001"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(sketch(&cache, "sure"), Some((None, empty(2000, 14, 4))));

    // MEMORY USAGE counts the counter array the dimensions come to.
    let usage = |key: &str| {
        let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    assert_eq!(usage("s"), usage("dim"));
    assert_eq!(usage("s") - usage("d"), 2000 * 7 * 4 - 4 * 8);

    // A sketch is a key like any other.
    assert_eq!(text(run(&cache, &["DEL", "s"])), ":1\r\n");
    assert_eq!(sketch(&cache, "s"), None);
    assert_eq!(text(run(&cache, &["TYPE", "s"])), "+none\r\n");
}

#[test]
fn cms_initbyprob_refuses_a_key_that_holds_a_value() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "dim", "10", "10"])),
        "+OK\r\n"
    );
    let args = ["CMS.INITBYPROB", "s", "0.01", "0.1", "CELL_SIZE", "2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "s", "100000"])), ":1\r\n");
    let before = sketch(&cache, "s");
    assert_eq!(before.as_ref().unwrap().1, empty(200, 4, 2));
    let expiry = before.as_ref().unwrap().0.unwrap();
    let held = ["s", "dim", "text", "cuckoo"];

    // A sketch is never replaced, however it was created, and a key of
    // another type gets the same reply, not WRONGTYPE.
    for key in held {
        for args in [
            &["CMS.INITBYPROB", key, "0.01", "0.1"][..],
            &["CMS.INITBYPROB", key, "0.01", "0.1", "CELL_SIZE", "2"],
            &["CMS.INITBYPROB", key, "0.5", "0.5", "CELL_SIZE", "8"],
        ] {
            assert_eq!(text(run(&cache, args)), KEY_EXISTS, "{args:?}");
        }
    }

    // The key is looked at before the arguments after it: what is wrong with
    // them shows only when the key is free.
    let bad_arguments: [(&[&str], &str); 14] = [
        (&["often", "0.5"], INVALID_ERROR),
        (&["0", "0.5"], INVALID_ERROR),
        (&["1", "0.5"], INVALID_ERROR),
        (&["-0.5", "0.5"], INVALID_ERROR),
        (&["0.5", "rarely"], INVALID_PROBABILITY),
        (&["0.5", "0"], INVALID_PROBABILITY),
        (&["0.5", "1"], INVALID_PROBABILITY),
        (&["often", "rarely"], INVALID_ERROR),
        (&["1e-19", "0.5"], INVALID_DIMENSIONS),
        (&["0.5", "0.99999999"], INVALID_DIMENSIONS),
        (&["0.5", "0.5", "SIZE", "2"], UNKNOWN_ARGUMENT),
        (&["0.5", "0.5", "CELL_SIZE", "3"], INVALID_CELL_SIZE),
        (&["1e-9", "0.01"], INSUFFICIENT_MEMORY),
        (&["1e-12", "0.5", "CELL_SIZE", "1"], INSUFFICIENT_MEMORY),
    ];
    for (arguments, reply) in bad_arguments {
        for key in held.into_iter().chain(["none"]) {
            let args = [&["CMS.INITBYPROB", key][..], arguments].concat();
            let expected = if key == "none" { reply } else { KEY_EXISTS };
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in held.into_iter().chain(["none"]) {
        for args in [
            &["CMS.INITBYPROB", key][..],
            &["CMS.INITBYPROB", key, "0.5"],
            &["CMS.INITBYPROB", key, "0.5", "0.5", "CELL_SIZE"],
            &[
                "CMS.INITBYPROB",
                key,
                "0.5",
                "0.5",
                "CELL_SIZE",
                "2",
                "more",
            ],
        ] {
            assert_eq!(text(run(&cache, args)), INITBYPROB_ARITY, "{args:?}");
        }
    }
    assert_eq!(sketch(&cache, "none"), None);
    assert_eq!(sketch(&cache, "s"), before);
    assert_eq!(sketch(&cache, "dim"), Some((None, empty(10, 10, 4))));
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cuckoo", "a"])), ":1\r\n");

    // Once the key has expired, it can be created again, with another shape
    // and without the old TTL.
    let create = || command(&["CMS.INITBYPROB", "s", "0.05", "0.05", "CELL_SIZE", "1"]);
    assert_eq!(text(apply(&cache, create(), expiry - 1, None)), KEY_EXISTS);
    assert_eq!(sketch(&cache, "s"), before);
    assert_eq!(text(apply(&cache, create(), expiry, None)), "+OK\r\n");
    assert_eq!(sketch(&cache, "s"), Some((None, empty(40, 5, 1))));
}

/// Creates the key by accuracy on its first run only. The error comes from
/// the caller as text; the probability is a number of the script.
const CREATE_ONCE_BY_ACCURACY: &str = "if redis.call('EXISTS', KEYS[1]) == 0 then \
                                         redis.call('CMS.INITBYPROB', KEYS[1], ARGV[1], 0.01) \
                                       end \
                                       return redis.call('EXISTS', KEYS[1])";

#[test]
fn cms_initbyprob_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CMS.INITBYPROB", "s", "0.01", "0.1", "CELL_SIZE", "2"],
        &["CMS.INITBYPROB", "s", "0.5", "0.5"],
        &["TYPE", "s"],
        &["CMS.INITBYPROB", "text", "0.5", "0.5"],
        &["CMS.INITBYPROB", "other", "1", "0.5"],
        &["CMS.INITBYPROB", "other", "0.5", "1"],
        &["CMS.INITBYDIM", "s", "10", "10"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = format!(
        "*7\r\n+OK\r\n{KEY_EXISTS}+CMSk-TYPE\r\n{KEY_EXISTS}{INVALID_ERROR}{INVALID_PROBABILITY}{KEY_EXISTS}"
    );
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    assert_eq!(sketch(&cache, "s"), Some((None, empty(200, 4, 2))));
    assert_eq!(sketch(&cache, "other"), None);

    // A script passes numbers as they are and gets the status reply back. It
    // works the dimensions out on every replica that runs it.
    let script = eval(
        "return redis.call('CMS.INITBYPROB', KEYS[1], 0.001, 0.01, 'CELL_SIZE', 8)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    assert_eq!(sketch(&cache, "lua"), Some((None, empty(2000, 7, 8))));
    let again = eval(
        "return redis.pcall('CMS.INITBYPROB', KEYS[1], 0.5, 0.5)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, again, 30, None)), KEY_EXISTS);
    for (clock, script, reply) in [
        (
            40,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 1, 0.5)",
            INVALID_ERROR,
        ),
        (
            41,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 0.5, 0)",
            INVALID_PROBABILITY,
        ),
        (
            42,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 0.5, 2)",
            INVALID_PROBABILITY,
        ),
        (
            43,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 1e-19, 0.5)",
            INVALID_DIMENSIONS,
        ),
        (
            44,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 0.5, 0.5, 'CELL_SIZE', 16)",
            INVALID_CELL_SIZE,
        ),
        (
            45,
            "return redis.pcall('CMS.INITBYPROB', KEYS[1], 0.5)",
            INITBYPROB_ARITY,
        ),
    ] {
        let invalid = eval(script, &["other"], &[]);
        assert_eq!(text(apply(&cache, invalid, clock, None)), reply, "{script}");
    }
    assert_eq!(sketch(&cache, "other"), None);

    // Only the first call creates; the shape it chose stays.
    for (clock, error) in [(50, "0.02"), (60, "0.002")] {
        let script = eval(CREATE_ONCE_BY_ACCURACY, &["once"], &[error]);
        assert_eq!(text(apply(&cache, script, clock, None)), ":1\r\n");
    }
    assert_eq!(sketch(&cache, "once"), Some((None, empty(100, 7, 4))));
}

#[test]
fn cms_initbyprob_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where a write is recorded only if it changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    // Each operation with its reply and whether it changes anything.
    let operations: Vec<(Operation, &str, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n", true),
        (
            command(&["CMS.INITBYPROB", "text", "0.5", "0.5"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "usual", "0.001", "0.01"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["CMS.INITBYPROB", "usual", "0.001", "0.01"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&[
                "CMS.INITBYPROB",
                "fine",
                "0.0001",
                "0.001",
                "CELL_SIZE",
                "8",
            ]),
            "+OK\r\n",
            true,
        ),
        // Bad arguments reach the log, since the key decides the reply, but
        // they create nothing on either replica.
        (
            command(&["CMS.INITBYPROB", "fine", "x", "0.5"]),
            KEY_EXISTS,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "bad", "x", "0.5"]),
            INVALID_ERROR,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "bad", "0.5", "1"]),
            INVALID_PROBABILITY,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "bad", "1e-19", "0.5"]),
            INVALID_DIMENSIONS,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "bad", "0.5", "0.5", "SIZE", "4"]),
            UNKNOWN_ARGUMENT,
            false,
        ),
        (
            command(&["CMS.INITBYPROB", "bad", "1e-9", "0.01"]),
            INSUFFICIENT_MEMORY,
            false,
        ),
        // The script creates the key on its first run only.
        (
            eval(CREATE_ONCE_BY_ACCURACY, &["once"], &["0.02"]),
            ":1\r\n",
            true,
        ),
        (
            eval(CREATE_ONCE_BY_ACCURACY, &["once"], &["0.002"]),
            ":1\r\n",
            false,
        ),
        // The two creating commands take each other's sketches for sketches.
        (command(&["DEL", "usual"]), ":1\r\n", true),
        (
            command(&["CMS.INITBYDIM", "usual", "64", "4"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["CMS.INITBYPROB", "usual", "0.5", "0.5"]),
            KEY_EXISTS,
            false,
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
    // Each creation is recorded as itself, the one the script made included,
    // and what is recorded are the dimensions: replaying the record takes no
    // floating-point arithmetic.
    let recorded = queue
        .iter()
        .filter_map(|delta| match &delta.request {
            BaseOperation::CmsInitByProb(request) => Some(request.layout),
            _ => None,
        })
        .collect::<Vec<_>>();
    let layout = |width, depth, cell_size| {
        Ok(SketchLayout {
            width,
            depth,
            cell_size,
        })
    };
    assert_eq!(
        recorded,
        [layout(2000, 7, 4), layout(20000, 10, 8), layout(100, 7, 4)]
    );

    let keys = ["usual", "fine", "once", "bad", "text"];
    for key in keys {
        assert_eq!(
            text(run(&snapshotting, &["TYPE", key])),
            text(run(&plain, &["TYPE", key])),
            "{key}"
        );
    }
    assert_eq!(sketch(&plain, "usual"), Some((None, empty(64, 4, 4))));
    assert_eq!(sketch(&plain, "fine"), Some((None, empty(20000, 10, 8))));
    assert_eq!(sketch(&plain, "once"), Some((None, empty(100, 7, 4))));
    assert_eq!(sketch(&plain, "bad"), None);
    for key in ["usual", "fine", "once", "bad"] {
        assert_eq!(sketch(&snapshotting, key), sketch(&plain, key), "{key}");
    }
}

#[tokio::test]
async fn cms_initbyprob_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a sketch that stays, one that is deleted during the
    // scan, and one that expires during it.
    for (key, accuracy, size) in [
        ("old", "0.01", "4"),
        ("gone", "0.1", "2"),
        ("brief", "0.5", "8"),
    ] {
        let create = command(&["CMS.INITBYPROB", key, accuracy, accuracy, "CELL_SIZE", size]);
        assert_eq!(text(apply(&cache, create, tick(), None)), "+OK\r\n");
    }
    let expire = command(&["PEXPIRE", "brief", "20"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let operations = [
        (
            command(&["CMS.INITBYPROB", "fresh", "0.05", "0.05", "CELL_SIZE", "1"]),
            true,
        ),
        (command(&["CMS.INITBYPROB", "fresh", "0.5", "0.5"]), false),
        (command(&["CMS.INITBYPROB", "old", "0.5", "0.5"]), false),
        (command(&["CMS.INITBYPROB", "absent", "0", "0.5"]), false),
        (command(&["DEL", "fresh"]), true),
        (
            command(&["CMS.INITBYPROB", "fresh", "0.3", "0.3", "CELL_SIZE", "8"]),
            true,
        ),
        (command(&["DEL", "gone"]), true),
        (command(&["CMS.INITBYDIM", "gone", "30", "3"]), true),
        (
            exec(&[
                &["CMS.INITBYPROB", "batch", "0.002", "0.25", "CELL_SIZE", "2"],
                &["CMS.INITBYPROB", "batch", "0.5", "0.5"],
                &["CMS.INITBYPROB", "old", "0.5", "0.5"],
            ]),
            true,
        ),
        (eval(CREATE_ONCE_BY_ACCURACY, &["once"], &["0.02"]), true),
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
    let create = command(&["CMS.INITBYPROB", "brief", "0.999", "0.999"]);
    let reply = apply(&cache, create, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    cuts.push(dump(&cache).await);

    let recorded = |by_probability: bool| {
        queue
            .iter()
            .filter(|delta| match delta.request {
                BaseOperation::CmsInitByProb(_) => by_probability,
                BaseOperation::CmsInitByDim(_) => !by_probability,
                _ => false,
            })
            .count()
    };
    assert_eq!((recorded(true), recorded(false)), (5, 1));

    let keys = ["old", "gone", "brief", "fresh", "batch", "once", "absent"];
    let expected = keys.map(|key| sketch(&cache, key));
    assert_eq!(expected[0], Some((None, empty(200, 7, 4))));
    assert_eq!(expected[1], Some((None, empty(30, 3, 4))));
    assert_eq!(expected[2], Some((None, empty(3, 1, 4))));
    assert_eq!(expected[3], Some((None, empty(7, 2, 8))));
    assert_eq!(expected[4], Some((None, empty(1000, 2, 2))));
    assert_eq!(expected[5], Some((None, empty(100, 7, 4))));
    assert_eq!(expected[6], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| sketch(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

#[test]
fn cms_incrby_counts_each_pair_and_replies_the_new_estimates() {
    let cache = MyCache::new(2).unwrap();
    let create = ["CMS.INITBYDIM", "s", "1000", "5"];
    assert_eq!(text(run(&cache, &create)), "+OK\r\n");
    let reply = run(&cache, &["CMS.INCRBY", "s", "bar", "5", "baz", "42"]);
    assert_eq!(reply.encode_proto(2), b"*2\r\n:5\r\n:42\r\n");
    assert_eq!(reply.encode_proto(3), b"*2\r\n:5\r\n:42\r\n");
    let mut pairs = vec![("bar", 5), ("baz", 42)];
    assert_eq!(
        sketch(&cache, "s"),
        Some((None, counted(1000, 5, 4, &pairs)))
    );

    // One pair is an array of one. An item named again counts on from where
    // the command left it.
    assert_eq!(
        text(run(&cache, &["CMS.INCRBY", "s", "foo", "1"])),
        "*1\r\n:1\r\n"
    );
    let again = ["CMS.INCRBY", "s", "foo", "1", "bar", "1", "foo", "10"];
    assert_eq!(text(run(&cache, &again)), "*3\r\n:2\r\n:6\r\n:12\r\n");
    // A negative increment takes a count down, and zero only reads it.
    let down = ["CMS.INCRBY", "s", "baz", "-40", "baz", "0", "foo", "-12"];
    assert_eq!(text(run(&cache, &down)), "*3\r\n:2\r\n:2\r\n:0\r\n");
    pairs.extend([("foo", 1), ("foo", 1), ("bar", 1), ("foo", 10)]);
    pairs.extend([("baz", -40), ("foo", -12)]);
    let (ttl, stored) = sketch(&cache, "s").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, counted(1000, 5, 4, &pairs));
    assert_eq!(stored.count(), 8);
    assert_eq!(text(run(&cache, &["TYPE", "s"])), "+CMSk-TYPE\r\n");

    // `test_overflow` of RedisBloom's own tests, reply for reply: `b` and `c`
    // share both of their counters in this narrow sketch.
    let cache = MyCache::new(2).unwrap();
    let create = ["CMS.INITBYDIM", "narrow", "5", "2"];
    assert_eq!(text(run(&cache, &create)), "+OK\r\n");
    let round = [
        "CMS.INCRBY",
        "narrow",
        "a",
        "2147483647",
        "b",
        "10",
        "c",
        "7",
        "d",
        "5",
    ];
    let replies = [
        "*4\r\n:2147483647\r\n:10\r\n:17\r\n:5\r\n".to_string(),
        "*4\r\n:4294967294\r\n:27\r\n:34\r\n:10\r\n".to_string(),
        // `a` has no room for a third round; the other three go through.
        format!("*4\r\n{OVERFLOW}:44\r\n:51\r\n:15\r\n"),
    ];
    for reply in replies {
        assert_eq!(text(run(&cache, &round)), reply);
    }
    let read = [
        "CMS.INCRBY",
        "narrow",
        "a",
        "0",
        "b",
        "0",
        "c",
        "0",
        "d",
        "0",
    ];
    assert_eq!(
        text(run(&cache, &read)),
        "*4\r\n:4294967294\r\n:51\r\n:51\r\n:15\r\n"
    );
    let (_, stored) = sketch(&cache, "narrow").unwrap();
    assert_eq!(stored.count(), 2 * (2147483647 + 22) + 22);

    // The largest count there is, in a sketch of one 8-byte counter.
    let create = ["CMS.INITBYDIM", "wide", "1", "1", "CELL_SIZE", "8"];
    assert_eq!(text(run(&cache, &create)), "+OK\r\n");
    let most = "9223372036854775807";
    for (pair, reply) in [
        (["a", most], format!("*1\r\n:{most}\r\n")),
        (["a", "1"], format!("*1\r\n{OVERFLOW}")),
        (["b", most], format!("*1\r\n{OVERFLOW}")),
        (["b", "-1"], "*1\r\n:9223372036854775806\r\n".to_string()),
        (["a", "-9223372036854775807"], format!("*1\r\n{UNDERFLOW}")),
        (["a", "-9223372036854775806"], "*1\r\n:0\r\n".to_string()),
    ] {
        let increment = ["CMS.INCRBY", "wide", pair[0], pair[1]];
        assert_eq!(text(run(&cache, &increment)), reply, "{pair:?}");
    }
    assert_eq!(sketch(&cache, "wide"), Some((None, empty(1, 1, 8))));
}

#[test]
fn cms_incrby_keeps_the_ttl_and_does_not_revive_an_expired_sketch() {
    let cache = MyCache::new(2).unwrap();
    let create = command(&["CMS.INITBYDIM", "s", "64", "3", "CELL_SIZE", "2"]);
    assert_eq!(text(apply(&cache, create, 1, None)), "+OK\r\n");
    let expire = command(&["PEXPIRE", "s", "5000"]);
    assert_eq!(text(apply(&cache, expire, 2, None)), ":1\r\n");
    let count = || command(&["CMS.INCRBY", "s", "a", "3", "b", "4"]);
    assert_eq!(text(apply(&cache, count(), 3, None)), "*2\r\n:3\r\n:4\r\n");
    assert_eq!(
        text(apply(&cache, count(), 5001, None)),
        "*2\r\n:6\r\n:8\r\n"
    );
    let pairs = [("a", 6), ("b", 8)];
    let stored = Some((Some(5002), counted(64, 3, 2, &pairs)));
    assert_eq!(sketch(&cache, "s"), stored);

    // Past the expiry the key is missing, to this command as to any other.
    assert_eq!(text(apply(&cache, count(), 5002, None)), KEY_NOT_FOUND);
    assert_eq!(sketch(&cache, "s"), None);
    assert_eq!(text(run(&cache, &["EXISTS", "s"])), ":0\r\n");
}

#[test]
fn cms_incrby_looks_at_the_key_before_it_reads_the_increments() {
    let cache = MyCache::new(2).unwrap();
    for (create, reply) in [
        (&["SET", "text", "value"][..], "+OK\r\n"),
        (&["RPUSH", "list", "a", "1"], ":2\r\n"),
        (&["CF.RESERVE", "cuckoo", "100"], "+OK\r\n"),
        (&["TDIGEST.CREATE", "digest"], "+OK\r\n"),
        (&["CMS.INITBYDIM", "s", "100", "3"], "+OK\r\n"),
    ] {
        assert_eq!(text(run(&cache, create)), reply, "{create:?}");
    }
    let smallest = "-9223372036854775808";

    // The number of arguments comes first, whatever the key holds.
    for key in ["missing", "text", "s"] {
        for pairs in [&[][..], &["a"], &["a", "1", "b"], &["a", "x", "b"]] {
            let args = [&["CMS.INCRBY", key][..], pairs].concat();
            assert_eq!(text(run(&cache, &args)), INCRBY_ARITY, "{args:?}");
        }
    }
    assert_eq!(text(run(&cache, &["CMS.INCRBY"])), INCRBY_ARITY);

    // Then the key: without a sketch no increment is looked at.
    for pairs in [
        &["a", "1"][..],
        &["a", "x"],
        &["a", smallest],
        &["a", "1", "b", "x"],
    ] {
        let on = |key| [&["CMS.INCRBY", key][..], pairs].concat();
        assert_eq!(
            text(run(&cache, &on("missing"))),
            KEY_NOT_FOUND,
            "{pairs:?}"
        );
        for key in ["text", "list", "cuckoo", "digest"] {
            assert_eq!(text(run(&cache, &on(key))), WRONG_TYPE, "{key} {pairs:?}");
        }
    }
    assert_eq!(text(run(&cache, &["EXISTS", "missing"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["LLEN", "list"])), ":2\r\n");

    // On a sketch, the first increment that cannot be used is the reply, and
    // nothing is counted, the pairs in front of it included.
    for (pairs, reply) in [
        (&["a", "x"][..], CANNOT_PARSE),
        (&["a", ""], CANNOT_PARSE),
        (&["a", "1.5"], CANNOT_PARSE),
        (&["a", "+1"], CANNOT_PARSE),
        (&["a", " 1"], CANNOT_PARSE),
        (&["a", "9223372036854775808"], CANNOT_PARSE),
        (&["a", smallest], INVALID_INCREMENT),
        (&["a", "1", "b", "x"], CANNOT_PARSE),
        (&["a", "1", "b", smallest], INVALID_INCREMENT),
        (&["a", "x", "b", smallest], CANNOT_PARSE),
        (&["a", smallest, "b", "x"], INVALID_INCREMENT),
        (&["a", "1", "b", "2", "c", "three", "d", "4"], CANNOT_PARSE),
    ] {
        let args = [&["CMS.INCRBY", "s"][..], pairs].concat();
        assert_eq!(text(run(&cache, &args)), reply, "{pairs:?}");
    }
    assert_eq!(sketch(&cache, "s"), Some((None, empty(100, 3, 4))));

    // An increment the sketch refuses is not an error of the command: it is
    // reported in the place of its pair.
    let refused = ["CMS.INCRBY", "s", "a", "-1", "b", "4294967296", "c", "2"];
    assert_eq!(
        text(run(&cache, &refused)),
        format!("*3\r\n{UNDERFLOW}{OVERFLOW}:2\r\n")
    );
    assert_eq!(
        sketch(&cache, "s"),
        Some((None, counted(100, 3, 4, &[("c", 2)])))
    );
}

/// Counts the item and, once it has been seen three times, a marker too: what
/// the script writes depends on an estimate it read.
const COUNT_AND_MARK: &str = "local seen = redis.call('CMS.INCRBY', KEYS[1], ARGV[1], 1)[1] \
                              if seen >= 3 then \
                                redis.call('CMS.INCRBY', KEYS[1], 'frequent', seen) \
                              end \
                              return seen";

#[test]
fn cms_incrby_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["CMS.INCRBY", "s", "a", "1"],
        &["CMS.INITBYDIM", "s", "50", "4", "CELL_SIZE", "1"],
        &["CMS.INCRBY", "s", "a", "200", "b", "7"],
        &["CMS.INCRBY", "s", "a", "100", "b", "-8", "b", "-7"],
        &["CMS.INCRBY", "s", "a", "x"],
        &["CMS.INCRBY", "s", "a", "0"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = format!(
        "*6\r\n{KEY_NOT_FOUND}+OK\r\n*2\r\n:200\r\n:7\r\n*3\r\n{OVERFLOW}{UNDERFLOW}:0\r\n{CANNOT_PARSE}*1\r\n:200\r\n"
    );
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    let mut pairs = vec![("a", 200), ("b", 7), ("b", -7)];
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));

    // A script passes numbers as they are and gets the estimates as a table.
    let script = eval(
        "return redis.call('CMS.INCRBY', KEYS[1], 'c', 5, 'd', 6, 'c', -2)",
        &["s"],
        &[],
    );
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        "*3\r\n:5\r\n:6\r\n:3\r\n"
    );
    // A pair the sketch refuses is an error table in its place. The call
    // itself succeeds, so the script goes on.
    let script = eval(
        "local estimates = redis.call('CMS.INCRBY', KEYS[1], 'a', 100, 'e', 9) \
         return {estimates[1].err, estimates[2]}",
        &["s"],
        &[],
    );
    assert_eq!(
        text(apply(&cache, script, 30, None)),
        "*2\r\n$20\r\nCMS: INCRBY overflow\r\n:9\r\n"
    );
    // Handed back as it is, the table is the reply a client gets directly.
    let script = eval(
        "return redis.call('CMS.INCRBY', KEYS[1], 'a', 100, 'e', 1)",
        &["s"],
        &[],
    );
    assert_eq!(
        text(apply(&cache, script, 40, None)),
        format!("*2\r\n{OVERFLOW}:10\r\n")
    );
    pairs.extend([("c", 5), ("d", 6), ("c", -2), ("e", 9), ("e", 1)]);
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));

    // An error of the whole command is one the script can catch.
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    for (clock, script, key, reply) in [
        (
            50,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a', 1.5)",
            "s",
            CANNOT_PARSE,
        ),
        (
            51,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a', -9223372036854775808)",
            "s",
            CANNOT_PARSE,
        ),
        (
            52,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a', '-9223372036854775808')",
            "s",
            INVALID_INCREMENT,
        ),
        (
            53,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a')",
            "s",
            INCRBY_ARITY,
        ),
        (
            54,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a', 1)",
            "none",
            KEY_NOT_FOUND,
        ),
        (
            55,
            "return redis.pcall('CMS.INCRBY', KEYS[1], 'a', 1)",
            "text",
            WRONG_TYPE,
        ),
    ] {
        let failing = eval(script, &[key], &[]);
        assert_eq!(text(apply(&cache, failing, clock, None)), reply, "{script}");
    }
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));

    // What a script writes can depend on an estimate it has just read.
    for (clock, seen) in [
        (60, ":1\r\n"),
        (61, ":2\r\n"),
        (62, ":3\r\n"),
        (63, ":4\r\n"),
    ] {
        let script = eval(COUNT_AND_MARK, &["s"], &["x"]);
        assert_eq!(text(apply(&cache, script, clock, None)), seen);
    }
    pairs.extend([("x", 4), ("frequent", 3), ("frequent", 4)]);
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));
}

#[test]
fn cms_incrby_writes_in_place_except_while_a_snapshot_scans() {
    let cache = MyCache::new(2).unwrap();
    let create = command(&["CMS.INITBYDIM", "s", "32", "3", "CELL_SIZE", "1"]);
    assert_eq!(text(apply(&cache, create, 1, None)), "+OK\r\n");
    let count = |pairs: &[&str]| command(&[&["CMS.INCRBY", "s"][..], pairs].concat());

    // Normally the counters are changed where they are: an increment copies
    // nothing, whatever the size of the sketch.
    let (before, _) = held(&cache, "s");
    let reply = apply(&cache, count(&["a", "200"]), 2, None);
    assert_eq!(text(reply), "*1\r\n:200\r\n");
    let (after, version) = held(&cache, "s");
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(version, 0);
    assert_eq!(*after.read(), counted(32, 3, 1, &[("a", 200)]));

    // In the `Start` phase the scan may be writing out the sketch it found.
    // An increment leaves that one alone and counts in a copy, which becomes
    // the value of the key under a version of its own.
    let mut queue = Vec::new();
    let mut revision = 0;
    let scanned = after;
    let reply = apply(
        &cache,
        count(&["a", "5", "b", "1"]),
        3,
        Some((&mut queue, &mut revision)),
    );
    assert_eq!(text(reply), "*2\r\n:205\r\n:1\r\n");
    let (current, version) = held(&cache, "s");
    assert!(!Arc::ptr_eq(&scanned, &current));
    assert_eq!(*scanned.read(), counted(32, 3, 1, &[("a", 200)]));
    let pairs = [("a", 205), ("b", 1)];
    assert_eq!(*current.read(), counted(32, 3, 1, &pairs));
    assert_eq!((version, queue.len()), (1, 1));

    // A command that changed no counter keeps the value the key has: its
    // copy is dropped, and neither a version nor a record is spent on it.
    for pairs in [&["a", "100"][..], &["c", "-1"], &["a", "0", "b", "0"]] {
        let reply = apply(&cache, count(pairs), 4, Some((&mut queue, &mut revision)));
        assert!(matches!(reply, Value::Array(_)), "{reply:?}");
        let (unchanged, version) = held(&cache, "s");
        assert!(Arc::ptr_eq(&unchanged, &current));
        assert_eq!((version, queue.len(), revision), (1, 1, 1));
    }
    assert_eq!(*current.read(), counted(32, 3, 1, &pairs));
}

#[test]
fn cms_incrby_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where a write is recorded only if it changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let smallest = "-9223372036854775808";

    // Each operation with its reply and whether it changes anything.
    let operations: Vec<(Operation, String, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n".into(), true),
        (
            command(&["CMS.INCRBY", "s", "a", "1"]),
            KEY_NOT_FOUND.into(),
            false,
        ),
        (
            command(&["CMS.INITBYDIM", "s", "16", "3", "CELL_SIZE", "1"]),
            "+OK\r\n".into(),
            true,
        ),
        (
            command(&["CMS.INCRBY", "s", "a", "200", "b", "30", "a", "20"]),
            "*3\r\n:200\r\n:30\r\n:220\r\n".into(),
            true,
        ),
        // One pair is refused and the other counted: the command changed the
        // sketch although its reply holds an error.
        (
            command(&["CMS.INCRBY", "s", "a", "36", "b", "-5"]),
            format!("*2\r\n{OVERFLOW}:25\r\n"),
            true,
        ),
        // Every pair refused, or zero: nothing changed.
        (
            command(&["CMS.INCRBY", "s", "a", "36", "never", "-1"]),
            format!("*2\r\n{OVERFLOW}{UNDERFLOW}"),
            false,
        ),
        (
            command(&["CMS.INCRBY", "s", "a", "0", "b", "0"]),
            "*2\r\n:220\r\n:25\r\n".into(),
            false,
        ),
        // Up and down again by the same amount is still a write.
        (
            command(&["CMS.INCRBY", "s", "c", "9", "c", "-9"]),
            "*2\r\n:9\r\n:0\r\n".into(),
            true,
        ),
        // Bad increments reach the log, since the key decides the reply, but
        // they count nothing on either replica.
        (
            command(&["CMS.INCRBY", "s", "a", "1", "b", "x"]),
            CANNOT_PARSE.into(),
            false,
        ),
        (
            command(&["CMS.INCRBY", "s", "a", smallest]),
            INVALID_INCREMENT.into(),
            false,
        ),
        (
            command(&["CMS.INCRBY", "text", "a", "x"]),
            WRONG_TYPE.into(),
            false,
        ),
        (
            command(&["CMS.INCRBY", "none", "a", smallest]),
            KEY_NOT_FOUND.into(),
            false,
        ),
        (
            exec(&[
                &["CMS.INCRBY", "s", "d", "4"],
                &["CMS.INCRBY", "s", "a", "100"],
                &["CMS.INCRBY", "none", "a", "1"],
                &["CMS.INCRBY", "s", "d", "-1", "a", "-20"],
            ]),
            format!("*4\r\n*1\r\n:4\r\n*1\r\n{OVERFLOW}{KEY_NOT_FOUND}*2\r\n:3\r\n:200\r\n"),
            true,
        ),
        // The script writes a second time once its item has been seen often.
        (eval(COUNT_AND_MARK, &["s"], &["d"]), ":4\r\n".into(), true),
        (
            eval(
                "return redis.pcall('CMS.INCRBY', KEYS[1], 'd', 1)",
                &["none"],
                &[],
            ),
            KEY_NOT_FOUND.into(),
            false,
        ),
        // A sketch made by accuracy counts like any other.
        (
            command(&["CMS.INITBYPROB", "fine", "0.01", "0.01"]),
            "+OK\r\n".into(),
            true,
        ),
        (
            command(&["CMS.INCRBY", "fine", "a", "4294967295", "a", "1", "b", "7"]),
            format!("*3\r\n:4294967295\r\n{OVERFLOW}:7\r\n"),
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
        // A command that counted nothing leaves no record and takes no
        // revision.
        assert_eq!(
            (queue.len(), revision) != before,
            changes,
            "operation {clock}: {reply}"
        );
    }
    // A script that fails half way keeps what it had counted until then, on
    // both replicas alike.
    let failing = eval(
        "redis.call('CMS.INCRBY', KEYS[1], 'p', 2) \
         return redis.call('CMS.INCRBY', KEYS[2], 'p', 2)",
        &["s", "none"],
        &[],
    );
    clock += 1;
    let reply = text(apply(&plain, failing.clone(), clock, None));
    assert!(reply.starts_with("-ERR"), "{reply}");
    assert!(reply.contains("CMS: key does not exist"), "{reply}");
    let recorded = queue.len();
    let snapshot = Some((&mut queue, &mut revision));
    assert_eq!(text(apply(&snapshotting, failing, clock, snapshot)), reply);
    assert_eq!(queue.len(), recorded + 1);

    // Each counting command is recorded as itself with the pairs it was
    // given, the refused ones included: replaying it refuses them again.
    let recorded = queue
        .iter()
        .filter_map(|delta| match &delta.request {
            BaseOperation::CmsIncrBy(request) => {
                Some(request.increments.as_ref().map(Vec::len).unwrap())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(recorded, [3, 2, 2, 1, 2, 1, 1, 3, 1]);

    let pairs = [
        ("a", 200),
        ("b", 30),
        ("a", 20),
        ("b", -5),
        ("d", 4),
        ("d", -1),
        ("a", -20),
        ("d", 1),
        ("frequent", 4),
        ("p", 2),
    ];
    assert_eq!(sketch(&plain, "s"), Some((None, counted(16, 3, 1, &pairs))));
    let pairs = [("a", 4294967295), ("b", 7)];
    assert_eq!(
        sketch(&plain, "fine"),
        Some((None, counted(200, 7, 4, &pairs)))
    );
    for key in ["s", "fine", "none"] {
        assert_eq!(sketch(&snapshotting, key), sketch(&plain, key), "{key}");
    }
    for key in ["s", "fine", "none", "text"] {
        assert_eq!(
            text(run(&snapshotting, &["TYPE", key])),
            text(run(&plain, &["TYPE", key])),
            "{key}"
        );
    }
}

#[tokio::test]
async fn cms_incrby_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a counted sketch that stays, one that is deleted
    // during the scan, and one that expires during it.
    for (setup, reply) in [
        (
            &["CMS.INITBYDIM", "old", "40", "3", "CELL_SIZE", "2"][..],
            "+OK\r\n",
        ),
        (
            &["CMS.INCRBY", "old", "a", "7", "b", "9"],
            "*2\r\n:7\r\n:9\r\n",
        ),
        (
            &["CMS.INITBYDIM", "gone", "8", "2", "CELL_SIZE", "1"],
            "+OK\r\n",
        ),
        (&["CMS.INCRBY", "gone", "a", "3"], "*1\r\n:3\r\n"),
        (&["CMS.INITBYDIM", "brief", "16", "2"], "+OK\r\n"),
        (&["CMS.INCRBY", "brief", "a", "5"], "*1\r\n:5\r\n"),
        (&["PEXPIRE", "brief", "100"], ":1\r\n"),
    ] {
        assert_eq!(text(apply(&cache, command(setup), tick(), None)), reply);
    }

    // Each operation and whether it changes anything.
    let operations = [
        (command(&["CMS.INCRBY", "old", "a", "1", "c", "300"]), true),
        (command(&["CMS.INCRBY", "old", "a", "0"]), false),
        (command(&["CMS.INCRBY", "old", "never", "-1"]), false),
        // `a` has no room for this in two bytes; `b` is counted.
        (
            command(&["CMS.INCRBY", "old", "a", "65530", "b", "-2"]),
            true,
        ),
        (command(&["CMS.INCRBY", "old", "a", "x"]), false),
        (command(&["CMS.INCRBY", "absent", "a", "1"]), false),
        (command(&["CMS.INCRBY", "brief", "a", "1", "b", "2"]), true),
        (command(&["DEL", "gone"]), true),
        (command(&["CMS.INCRBY", "gone", "a", "1"]), false),
        (
            command(&["CMS.INITBYDIM", "gone", "4", "4", "CELL_SIZE", "8"]),
            true,
        ),
        (
            command(&["CMS.INCRBY", "gone", "a", "5", "b", "6", "a", "-2"]),
            true,
        ),
        (command(&["CMS.INITBYPROB", "fresh", "0.1", "0.1"]), true),
        (
            command(&["CMS.INCRBY", "fresh", "x", "1", "y", "2", "z", "3"]),
            true,
        ),
        (
            exec(&[
                &["CMS.INCRBY", "old", "d", "11"],
                &["CMS.INCRBY", "fresh", "x", "1"],
                &["CMS.INCRBY", "old", "d", "0"],
                &["CMS.INCRBY", "fresh", "y", "-3"],
            ]),
            true,
        ),
        (eval(COUNT_AND_MARK, &["fresh"], &["x"]), true),
        (eval(COUNT_AND_MARK, &["fresh"], &["x"]), true),
    ];

    let mut cuts = vec![dump(&cache).await];
    let mut queue = Vec::new();
    let mut revision = 7;
    for (operation, changes) in operations {
        let before = (queue.len(), revision);
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert_eq!((queue.len(), revision) != before, changes, "{reply:?}");
        cuts.push(dump(&cache).await);
    }
    // `brief` has expired by now. Counting in it finds no key, and replaying
    // what was counted before must not bring it back either.
    while tick() < 400 {}
    let late = command(&["CMS.INCRBY", "brief", "a", "1"]);
    let before = (queue.len(), revision);
    let reply = apply(&cache, late, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), KEY_NOT_FOUND);
    assert_eq!((queue.len(), revision), before);
    cuts.push(dump(&cache).await);

    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CmsIncrBy(_)))
        .count();
    assert_eq!(recorded, 11);

    let keys = ["old", "gone", "brief", "fresh", "absent"];
    let expected = keys.map(|key| sketch(&cache, key));
    let old = [
        ("a", 7),
        ("b", 9),
        ("a", 1),
        ("c", 300),
        ("b", -2),
        ("d", 11),
    ];
    assert_eq!(expected[0], Some((None, counted(40, 3, 2, &old))));
    let gone = [("a", 5), ("b", 6), ("a", -2)];
    assert_eq!(expected[1], Some((None, counted(4, 4, 8, &gone))));
    assert_eq!(expected[2], None);
    let fresh = [
        ("x", 1),
        ("y", 2),
        ("z", 3),
        ("x", 1),
        ("x", 1),
        ("frequent", 3),
        ("x", 1),
        ("frequent", 4),
    ];
    assert_eq!(expected[3], Some((None, counted(20, 4, 4, &fresh))));
    assert_eq!(expected[4], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| sketch(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

#[test]
fn cms_query_replies_the_estimate_of_each_item_in_argument_order() {
    let cache = MyCache::new(2).unwrap();
    // `test_incrby_query` of RedisBloom's own tests.
    let create = ["CMS.INITBYDIM", "cms", "1000", "5"];
    assert_eq!(text(run(&cache, &create)), "+OK\r\n");
    let count = ["CMS.INCRBY", "cms", "bar", "5", "baz", "42"];
    assert_eq!(text(run(&cache, &count)), "*2\r\n:5\r\n:42\r\n");
    // One item is an array of one.
    assert_eq!(
        text(run(&cache, &["CMS.QUERY", "cms", "foo"])),
        "*1\r\n:0\r\n"
    );
    let reply = run(&cache, &["CMS.QUERY", "cms", "foo", "bar", "baz"]);
    assert_eq!(reply.encode_proto(2), b"*3\r\n:0\r\n:5\r\n:42\r\n");
    assert_eq!(reply.encode_proto(3), b"*3\r\n:0\r\n:5\r\n:42\r\n");
    // An item asked for again is answered again, and any bytes are an item.
    let again = ["cms.query", "cms", "baz", "bar", "baz", "", "cms", "baz"];
    assert_eq!(estimates(&cache, "cms", &again[2..]), [42, 5, 42, 0, 0, 42]);
    assert_eq!(
        text(run(&cache, &again)),
        "*6\r\n:42\r\n:5\r\n:42\r\n:0\r\n:0\r\n:42\r\n"
    );

    // `test_overflow`: `b` and `c` share their counter in both rows of this
    // narrow sketch. Counting `b` replied 10 while `c` was still to come;
    // asked afterwards, both read the 17 the two have together.
    let large = "2147483647";
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "narrow", "5", "2"])),
        "+OK\r\n"
    );
    let round = [
        "CMS.INCRBY",
        "narrow",
        "a",
        large,
        "b",
        "10",
        "c",
        "7",
        "d",
        "5",
    ];
    let asked = ["a", "b", "c", "d"];
    assert_eq!(
        text(run(&cache, &round)),
        "*4\r\n:2147483647\r\n:10\r\n:17\r\n:5\r\n"
    );
    assert_eq!(estimates(&cache, "narrow", &asked), [2147483647, 17, 17, 5]);
    assert_eq!(
        text(run(&cache, &round)),
        "*4\r\n:4294967294\r\n:27\r\n:34\r\n:10\r\n"
    );
    assert_eq!(
        estimates(&cache, "narrow", &asked),
        [4294967294, 34, 34, 10]
    );
    // The third round has no room for `a`, which stays as it was.
    assert_eq!(
        text(run(&cache, &round)),
        format!("*4\r\n{OVERFLOW}:44\r\n:51\r\n:15\r\n")
    );
    assert_eq!(
        estimates(&cache, "narrow", &asked),
        [4294967294, 51, 51, 15]
    );

    // `test_smallset`.
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "small", "2", "2"])),
        "+OK\r\n"
    );
    let count = ["CMS.INCRBY", "small", "foo", "10", "bar", "42"];
    assert_eq!(text(run(&cache, &count)), "*2\r\n:10\r\n:42\r\n");
    assert_eq!(estimates(&cache, "small", &["foo", "bar"]), [10, 42]);

    // A decrement is read back like an increment.
    let down = ["CMS.INCRBY", "cms", "baz", "-40", "bar", "-5"];
    assert_eq!(text(run(&cache, &down)), "*2\r\n:2\r\n:0\r\n");
    assert_eq!(estimates(&cache, "cms", &["foo", "bar", "baz"]), [0, 0, 2]);
}

#[test]
fn cms_query_reads_the_largest_count_of_every_counter_width() {
    let cache = MyCache::new(2).unwrap();
    for (cell_size, maximum) in [
        ("1", "255"),
        ("2", "65535"),
        ("4", "4294967295"),
        ("8", "9223372036854775807"),
    ] {
        // One counter, which every item has.
        let create = ["CMS.INITBYDIM", cell_size, "1", "1", "CELL_SIZE", cell_size];
        assert_eq!(text(run(&cache, &create)), "+OK\r\n");
        let one = format!("*1\r\n:{maximum}\r\n");
        assert_eq!(
            text(run(&cache, &["CMS.INCRBY", cell_size, "a", maximum])),
            one
        );
        assert_eq!(text(run(&cache, &["CMS.QUERY", cell_size, "a"])), one);
        // A refused increment leaves what is read as it was.
        let more = ["CMS.INCRBY", cell_size, "a", "1"];
        assert_eq!(text(run(&cache, &more)), format!("*1\r\n{OVERFLOW}"));
        assert_eq!(
            text(run(&cache, &["CMS.QUERY", cell_size, "a", "b"])),
            format!("*2\r\n:{maximum}\r\n:{maximum}\r\n")
        );
    }
}

#[test]
fn cms_query_needs_a_sketch_and_at_least_one_item() {
    let cache = MyCache::new(2).unwrap();
    for (create, reply) in [
        (&["SET", "text", "value"][..], "+OK\r\n"),
        (&["RPUSH", "list", "a", "1"], ":2\r\n"),
        (&["CF.RESERVE", "cuckoo", "100"], "+OK\r\n"),
        (&["TDIGEST.CREATE", "digest"], "+OK\r\n"),
        (&["CMS.INITBYDIM", "s", "100", "3"], "+OK\r\n"),
    ] {
        assert_eq!(text(run(&cache, create)), reply, "{create:?}");
    }

    // The number of arguments comes first, whatever the key holds.
    assert_eq!(text(run(&cache, &["CMS.QUERY"])), QUERY_ARITY);
    for key in ["missing", "text", "s"] {
        assert_eq!(text(run(&cache, &["CMS.QUERY", key])), QUERY_ARITY, "{key}");
    }
    // A missing key is an error, not a sketch that has counted nothing.
    for items in [&["a"][..], &["a", "b", "a"]] {
        let args = [&["CMS.QUERY", "missing"][..], items].concat();
        assert_eq!(text(run(&cache, &args)), KEY_NOT_FOUND);
        for key in ["text", "list", "cuckoo", "digest"] {
            let args = [&["CMS.QUERY", key][..], items].concat();
            assert_eq!(text(run(&cache, &args)), WRONG_TYPE, "{key}");
        }
    }
    // Asking created nothing and changed no other value.
    assert_eq!(sketch(&cache, "missing"), None);
    assert_eq!(text(run(&cache, &["EXISTS", "missing"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(
        text(run(&cache, &["LRANGE", "list", "0", "-1"])),
        "*2\r\n$1\r\na\r\n$1\r\n1\r\n"
    );

    // A sketch that has counted nothing reads zero for everything.
    assert_eq!(estimates(&cache, "s", &["a", "", "s"]), [0, 0, 0]);

    // A sketch that has expired is a missing key, by the clock of the read.
    assert_eq!(
        text(run(&cache, &["CMS.INCRBY", "s", "a", "3"])),
        "*1\r\n:3\r\n"
    );
    assert_eq!(text(run(&cache, &["PEXPIRE", "s", "100000"])), ":1\r\n");
    let expiry = sketch(&cache, "s").unwrap().0.unwrap();
    let args = ["CMS.QUERY", "s", "a", "b"];
    assert_eq!(read_at(&cache, &args, expiry - 1), "*2\r\n:3\r\n:0\r\n");
    assert_eq!(read_at(&cache, &args, expiry), KEY_NOT_FOUND);
}

#[test]
fn cms_query_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    let create = command(&["CMS.INITBYDIM", "s", "8", "3", "CELL_SIZE", "2"]);
    assert_eq!(text(apply(&cache, create, 1, None)), "+OK\r\n");
    let count = command(&["CMS.INCRBY", "s", "a", "3", "b", "4", "c", "5"]);
    assert_eq!(
        text(apply(&cache, count, 2, None)),
        "*3\r\n:3\r\n:4\r\n:5\r\n"
    );
    let expire = command(&["PEXPIRE", "s", "5000"]);
    assert_eq!(text(apply(&cache, expire, 3, None)), ":1\r\n");
    let stored = sketch(&cache, "s");
    let (before, version) = held(&cache, "s");

    // On the lease-read path, for items that were counted and items that
    // were not.
    let asked = ["a", "b", "c", "never", "", "a"];
    let seen = estimates(&cache, "s", &asked);
    assert_eq!(seen[..3], [3, 4, 5]);
    assert_eq!(seen[5], 3);
    // In the log, and there in the snapshot `Start` phase as well, where a
    // write would get a copy, a version and a record.
    let args = [&["CMS.QUERY", "s"][..], &asked].concat();
    let expected: String = seen
        .iter()
        .map(|estimate| format!(":{estimate}\r\n"))
        .collect();
    let expected = format!("*6\r\n{expected}");
    let mut queue = Vec::new();
    let mut revision = 9;
    let reply = apply(&cache, command(&args), 4, Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), expected);
    let transaction = exec(&[&args, &["CMS.QUERY", "none", "a"], &args]);
    let reply = apply(&cache, transaction, 5, Some((&mut queue, &mut revision)));
    assert_eq!(
        text(reply),
        format!("*3\r\n{expected}{KEY_NOT_FOUND}{expected}")
    );
    assert_eq!((queue.len(), revision), (0, 9));

    // The same sketch object with the same counters, version and TTL.
    let (after, kept) = held(&cache, "s");
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(kept, version);
    assert_eq!(sketch(&cache, "s"), stored);
    assert_eq!(stored.unwrap().0, Some(5003));
}

/// Counts an item until the sketch reads three for it, and tells what the
/// sketch read before and after.
const COUNT_UP_TO_THREE: &str = "local seen = redis.call('CMS.QUERY', KEYS[1], ARGV[1])[1] \
                                 if seen < 3 then \
                                   redis.call('CMS.INCRBY', KEYS[1], ARGV[1], 1) \
                                 end \
                                 return {seen, redis.call('CMS.QUERY', KEYS[1], ARGV[1])[1]}";

#[test]
fn cms_query_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CMS.QUERY", "s", "a"],
        &["CMS.INITBYDIM", "s", "50", "4", "CELL_SIZE", "1"],
        &["CMS.QUERY", "s", "a", "b"],
        &["CMS.INCRBY", "s", "a", "3", "b", "4"],
        &["CMS.QUERY", "s", "a", "b", "c"],
        &["CMS.INCRBY", "s", "a", "-1", "b", "252"],
        &["CMS.QUERY", "s", "b", "a"],
        &["CMS.QUERY", "text", "a"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = format!(
        "*8\r\n{KEY_NOT_FOUND}+OK\r\n*2\r\n:0\r\n:0\r\n*2\r\n:3\r\n:4\r\n*3\r\n:3\r\n:4\r\n:0\r\n\
         *2\r\n:2\r\n{OVERFLOW}*2\r\n:4\r\n:2\r\n{WRONG_TYPE}"
    );
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    let mut pairs = vec![("a", 3), ("b", 4), ("a", -1)];
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));

    // A script gets the estimates as a table of numbers, in the order asked.
    let script = eval(
        "return redis.call('CMS.QUERY', KEYS[1], 'b', 'never', 'a', 'b')",
        &["s"],
        &[],
    );
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        "*4\r\n:4\r\n:0\r\n:2\r\n:4\r\n"
    );
    // It can compute with them: an item is any argument, a number included.
    let script = eval(
        "redis.call('CMS.INCRBY', KEYS[1], 7, 5) \
         local seen = redis.call('CMS.QUERY', KEYS[1], 'a', 'b', 7) \
         return seen[1] + seen[2] * 10 + seen[3] * 100",
        &["s"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 21, None)), ":542\r\n");
    pairs.push(("7", 5));

    // What a script writes can depend on what it has just read.
    for (clock, reply) in [
        (30, "*2\r\n:0\r\n:1\r\n"),
        (31, "*2\r\n:1\r\n:2\r\n"),
        (32, "*2\r\n:2\r\n:3\r\n"),
        (33, "*2\r\n:3\r\n:3\r\n"),
        (34, "*2\r\n:3\r\n:3\r\n"),
    ] {
        let script = eval(COUNT_UP_TO_THREE, &["s"], &["x"]);
        assert_eq!(text(apply(&cache, script, clock, None)), reply);
    }
    pairs.push(("x", 3));
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));

    // An error of the command is one the script can catch.
    for (clock, script, key, reply) in [
        (
            40,
            "return redis.pcall('CMS.QUERY', KEYS[1], 'a')",
            "none",
            KEY_NOT_FOUND,
        ),
        (
            41,
            "return redis.pcall('CMS.QUERY', KEYS[1], 'a')",
            "text",
            WRONG_TYPE,
        ),
        (
            42,
            "return redis.pcall('CMS.QUERY', KEYS[1])",
            "s",
            QUERY_ARITY,
        ),
    ] {
        let failing = eval(script, &[key], &[]);
        assert_eq!(text(apply(&cache, failing, clock, None)), reply, "{script}");
    }
    assert_eq!(sketch(&cache, "none"), None);
    assert_eq!(sketch(&cache, "s"), Some((None, counted(50, 4, 1, &pairs))));
}

/// Counts two items by amounts computed from what the sketch reads for them
/// and for an item that is never counted, and keeps what it read in a
/// string: writes that depend on every estimate.
const COUNT_FROM_ESTIMATES: &str = "local seen = redis.call('CMS.QUERY', KEYS[1], ARGV[1], ARGV[2], 'never') \
     redis.call('CMS.INCRBY', KEYS[1], ARGV[1], seen[2] % 5 + 1, ARGV[2], seen[3] % 3) \
     redis.call('SET', KEYS[2], ARGV[3] .. ':' .. seen[1] .. ':' .. seen[2] .. ':' .. seen[3]) \
     return seen";

#[tokio::test]
async fn cms_query_in_the_log_agrees_on_replicas_whether_or_not_they_are_snapshotting() {
    // The sketch is narrow, so an estimate is rarely the count of its item
    // alone, and what the script adds follows from the estimates: a replica
    // that read any of them differently would hold different counters from
    // then on. `plain` counts in place and serves lease reads, `snapshotting`
    // is in the snapshot `Start` phase and publishes a copy for every write,
    // and a third is restored from that snapshot.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let create = command(&["CMS.INITBYDIM", "s", "6", "2", "CELL_SIZE", "2"]);
    let count = command(&["CMS.INCRBY", "s", "item0", "2", "item3", "1"]);
    for cache in [&plain, &snapshotting] {
        assert_eq!(text(apply(cache, create.clone(), 1, None)), "+OK\r\n");
        assert_eq!(
            text(apply(cache, count.clone(), 2, None)),
            "*2\r\n:2\r\n:1\r\n"
        );
    }
    let scan = dump(&snapshotting).await;

    let items: Vec<String> = (0..11).map(|item| format!("item{item}")).collect();
    let asked: Vec<&str> = items.iter().map(String::as_str).chain(["never"]).collect();
    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 2;
    let mut answers = std::collections::HashSet::new();
    for round in 0..300_usize {
        let (first, second) = (&items[round % 7], &items[round * 3 % 11]);
        let operations = [
            command(&["CMS.INCRBY", "s", first, "1"]),
            eval(
                COUNT_FROM_ESTIMATES,
                &["s", "seen"],
                &[first, second, &round.to_string()],
            ),
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            assert!(!expected.starts_with('-'), "{expected}");
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
            answers.insert(expected);
        }
        assert_eq!(
            estimates(&plain, "s", &asked),
            estimates(&snapshotting, "s", &asked),
            "round {round}"
        );
    }
    // The estimates kept changing. The queries are not recorded for the
    // snapshot; the writes are: the increment of each round, and the
    // increments and the string of each script.
    assert!(answers.len() > 400, "{}", answers.len());
    assert_eq!(queue.len(), 900);

    let restored = restore(&scan, &queue, clock).await;
    let expected = sketch(&plain, "s").unwrap();
    let read = estimates(&plain, "s", &asked);
    // The item that was never counted reads what the others left.
    assert!(read[11] > 100, "{read:?}");
    let seen = text(run(&plain, &["GET", "seen"]));
    assert!(seen.contains("\r\n299:"), "{seen}");
    for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
        assert_eq!(sketch(cache, "s").unwrap(), expected, "{replica}");
        assert_eq!(estimates(cache, "s", &asked), read, "{replica}");
        assert_eq!(text(run(cache, &["GET", "seen"])), seen, "{replica}");
    }
}

#[test]
fn cms_query_never_observes_a_command_half_counted() {
    // Every counting command changes the three items by the same amount, so
    // whenever no command is halfway they have the same count. A lease read
    // runs beside the apply thread and must see the sketch before a command
    // or after it: three equal estimates.
    let cache = MyCache::new(2).unwrap();
    assert_eq!(
        text(run(&cache, &["CMS.INITBYDIM", "s", "1000", "5"])),
        "+OK\r\n"
    );
    let count = |value: &str| command(&["CMS.INCRBY", "s", "a", value, "b", value, "c", value]);
    // No two of the items share all their counters.
    assert_eq!(
        text(apply(&cache, count("2"), 1, None)),
        "*3\r\n:2\r\n:2\r\n:2\r\n"
    );

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let seen = estimates(&cache, "s", &["a", "b", "c", "a"]);
                    assert!(seen.iter().all(|estimate| *estimate == seen[0]), "{seen:?}");
                    assert!((1..=3_001).contains(&seen[0]), "{seen:?}");
                    if finished {
                        break;
                    }
                }
            });
        }

        // Two up and one down, so a count also moves back. The second half
        // runs in the snapshot `Start` phase, where a write changes a copy
        // and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 2..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let (value, estimate) = match step % 2 {
                0 => ("-1", step / 2),
                _ => ("2", step / 2 + 2),
            };
            let reply = apply(&cache, count(value), u64::from(step), snapshot);
            let expected = format!("*3\r\n:{estimate}\r\n:{estimate}\r\n:{estimate}\r\n");
            assert_eq!(text(reply), expected, "{step}");
        }
        done.store(true, Ordering::Release);
    });

    assert_eq!(estimates(&cache, "s", &["a", "b", "c"]), [3_000; 3]);
    let pairs = [("a", 3_000), ("b", 3_000), ("c", 3_000)];
    assert_eq!(
        sketch(&cache, "s"),
        Some((None, counted(1000, 5, 4, &pairs)))
    );
}

/// Runs a command that must reply OK.
fn ok(cache: &MyCache, args: &[&str]) {
    assert_eq!(text(run(cache, args)), "+OK\r\n", "{args:?}");
}

/// The total count of the sketch at `key`.
fn total(cache: &MyCache, key: &str) -> u64 {
    sketch(cache, key).unwrap().1.count()
}

/// `count` items named `prefix0`, `prefix1` and so on.
fn names(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|item| format!("{prefix}{item}")).collect()
}

/// CMS.QUERY of all of `items` in one command.
fn estimates_of(cache: &MyCache, key: &str, items: &[String]) -> Vec<i64> {
    let items: Vec<&str> = items.iter().map(String::as_str).collect();
    estimates(cache, key, &items)
}

/// Counts every one of `items` once, in one command.
fn count_once(cache: &MyCache, key: &str, items: &[String]) {
    let mut args = vec!["CMS.INCRBY", key];
    for item in items {
        args.extend([item.as_str(), "1"]);
    }
    let reply = estimates_from(run(cache, &args));
    assert_eq!(reply, vec![1; items.len()]);
}

fn estimates_from(reply: Value) -> Vec<i64> {
    let Value::Array(Some(replies)) = reply else {
        panic!("not an array of estimates: {reply:?}");
    };
    replies
        .into_iter()
        .map(|estimate| match estimate {
            Value::Integer(estimate) => estimate,
            other => panic!("not an estimate: {other:?}"),
        })
        .collect()
}

#[test]
fn cms_merge_stores_the_sum_of_its_sources_in_the_destination() {
    let cache = MyCache::new(2).unwrap();
    // `test_merge` of RedisBloom's own tests.
    for key in ["small_1", "small_2", "small_3"] {
        ok(&cache, &["CMS.INITBYDIM", key, "20", "5"]);
    }
    for key in ["large_4", "large_5", "large_6"] {
        ok(&cache, &["CMS.INITBYDIM", key, "2000", "10"]);
    }
    // Empty sketches merge into an empty one.
    let reply = run(&cache, &["CMS.MERGE", "small_3", "2", "small_1", "small_2"]);
    assert_eq!(reply.encode_proto(2), b"+OK\r\n");
    assert_eq!(reply.encode_proto(3), b"+OK\r\n");
    assert_eq!(sketch(&cache, "small_3"), Some((None, empty(20, 5, 4))));
    ok(&cache, &["CMS.MERGE", "large_6", "2", "large_4", "large_5"]);
    assert_eq!(sketch(&cache, "large_6"), Some((None, empty(2000, 10, 4))));

    for key in ["small_1", "small_2", "large_4", "large_5"] {
        let count = ["CMS.INCRBY", key, "a", "21"];
        assert_eq!(text(run(&cache, &count)), "*1\r\n:21\r\n");
    }
    ok(&cache, &["cms.merge", "small_3", "2", "small_1", "small_2"]);
    assert_eq!(estimates(&cache, "small_3", &["a"]), [42]);
    let both = Some((None, counted(20, 5, 4, &[("a", 42)])));
    assert_eq!(sketch(&cache, "small_3"), both);
    ok(&cache, &["CMS.MERGE", "large_6", "2", "large_4", "large_5"]);
    assert_eq!(estimates(&cache, "large_6", &["a"]), [42]);
    assert_eq!(total(&cache, "large_6"), 42);

    // Sketches of other dimensions are not merged, and nothing changes.
    let mixed = ["CMS.MERGE", "small_3", "2", "small_2", "large_5"];
    assert_eq!(text(run(&cache, &mixed)), DIMENSIONS_DIFFER);
    assert_eq!(sketch(&cache, "small_3"), both);

    // The destination is not added to: what it held is gone after a merge
    // that does not name it as a source.
    let count = ["CMS.INCRBY", "small_3", "old", "5"];
    assert_eq!(text(run(&cache, &count)), "*1\r\n:5\r\n");
    ok(&cache, &["CMS.MERGE", "small_3", "1", "small_1"]);
    let one = Some((None, counted(20, 5, 4, &[("a", 21)])));
    assert_eq!(sketch(&cache, "small_3"), one);
    // The sources are only read, and a source may be named again.
    assert_eq!(sketch(&cache, "small_1"), one);
    ok(
        &cache,
        &["CMS.MERGE", "small_3", "3", "small_1", "small_2", "small_1"],
    );
    let three = Some((None, counted(20, 5, 4, &[("a", 63)])));
    assert_eq!(sketch(&cache, "small_3"), three);
}

#[test]
fn cms_merge_weighs_its_sources_and_takes_one_out_with_a_negative_weight() {
    let cache = MyCache::new(2).unwrap();
    // `test_merge_success` of RedisBloom's own tests.
    let (foo, bar, baz) = (names("foo", 100), names("bar", 100), names("baz", 100));
    for key in ["cms1", "cms2", "cms3", "cms4", "cms5", "cms6"] {
        ok(&cache, &["CMS.INITBYDIM", key, "1000", "5"]);
    }
    count_once(&cache, "cms1", &foo);
    count_once(&cache, "cms2", &bar);
    count_once(&cache, "cms3", &baz);
    let (ones, zeros) = (vec![1; 100], vec![0; 100]);

    let merge = [
        "CMS.MERGE",
        "cms4",
        "2",
        "cms1",
        "cms2",
        "weights",
        "1",
        "1",
    ];
    ok(&cache, &merge);
    assert_eq!(estimates_of(&cache, "cms4", &foo), ones);
    assert_eq!(estimates_of(&cache, "cms4", &bar), ones);

    let merge = [
        "CMS.MERGE",
        "cms5",
        "3",
        "cms1",
        "cms2",
        "cms3",
        "weights",
        "1",
        "1",
        "1",
    ];
    ok(&cache, &merge);
    for items in [&foo, &bar, &baz] {
        assert_eq!(estimates_of(&cache, "cms5", items), ones);
    }
    assert_eq!(total(&cache, "cms5"), 300);

    // The third sketch out of the three, with the negative weight in either
    // place.
    for merge in [
        [
            "CMS.MERGE",
            "cms6",
            "2",
            "cms5",
            "cms3",
            "weights",
            "1",
            "-1",
        ],
        [
            "CMS.MERGE",
            "cms6",
            "2",
            "cms3",
            "cms5",
            "weights",
            "-1",
            "1",
        ],
    ] {
        ok(&cache, &merge);
        assert_eq!(total(&cache, "cms6"), 200);
        assert_eq!(estimates_of(&cache, "cms6", &foo), ones);
        assert_eq!(estimates_of(&cache, "cms6", &bar), ones);
        assert_eq!(estimates_of(&cache, "cms6", &baz), zeros);
    }
    let (_, without) = sketch(&cache, "cms6").unwrap();
    assert_eq!(Some((None, without.clone())), sketch(&cache, "cms4"));

    // It cannot be taken out a second time: no counter goes below zero.
    for merge in [
        [
            "CMS.MERGE",
            "cms6",
            "2",
            "cms6",
            "cms3",
            "weights",
            "1",
            "-1",
        ],
        [
            "CMS.MERGE",
            "cms6",
            "2",
            "cms3",
            "cms6",
            "weights",
            "-1",
            "1",
        ],
    ] {
        assert_eq!(text(run(&cache, &merge)), MERGE_OVERFLOW);
        assert_eq!(sketch(&cache, "cms6"), Some((None, without.clone())));
    }
}

#[test]
fn cms_merge_into_one_of_its_sources_reads_it_as_it_was() {
    let cache = MyCache::new(2).unwrap();
    // `test_merge_success_large` of RedisBloom's own tests.
    let (foo, bar) = (names("foo", 1000), names("bar", 1000));
    for key in ["cms1", "cms2", "cms3"] {
        ok(&cache, &["CMS.INITBYDIM", key, "3000", "30"]);
    }
    count_once(&cache, "cms1", &foo);
    count_once(&cache, "cms2", &foo);
    count_once(&cache, "cms3", &bar);
    let all = |estimate: i64| vec![estimate; 1000];
    let merge = |second: &str, weights: [&str; 2]| {
        let args = ["CMS.MERGE", "cms1", "2", "cms1", second, "weights"];
        run(&cache, &[&args[..], &weights].concat())
    };

    assert_eq!(text(merge("cms2", ["1", "-1"])), "+OK\r\n");
    assert_eq!(sketch(&cache, "cms1"), Some((None, empty(3000, 30, 4))));
    assert_eq!(text(merge("cms2", ["1", "2"])), "+OK\r\n");
    assert_eq!(total(&cache, "cms1"), 2000);
    assert_eq!(estimates_of(&cache, "cms1", &foo), all(2));
    assert_eq!(text(merge("cms2", ["1", "-1"])), "+OK\r\n");
    assert_eq!(total(&cache, "cms1"), 1000);
    assert_eq!(estimates_of(&cache, "cms1", &foo), all(1));

    // Add the third sketch ten times, then take it out two at a time.
    for round in 1..=10 {
        assert_eq!(text(merge("cms3", ["1", "1"])), "+OK\r\n");
        assert_eq!(estimates_of(&cache, "cms1", &bar), all(round));
        assert_eq!(estimates_of(&cache, "cms1", &foo), all(1));
    }
    assert_eq!(total(&cache, "cms1"), 11_000);
    for left in [8, 6, 4, 2, 0] {
        assert_eq!(text(merge("cms3", ["1", "-2"])), "+OK\r\n");
        assert_eq!(estimates_of(&cache, "cms1", &bar), all(left));
        assert_eq!(estimates_of(&cache, "cms1", &foo), all(1));
    }
    assert_eq!(text(merge("cms3", ["1", "-1"])), MERGE_OVERFLOW);
    assert_eq!(sketch(&cache, "cms1"), sketch(&cache, "cms2"));

    // The destination need not come first and may be named more than once:
    // each time it is read as it was before the command.
    let merge = [
        "CMS.MERGE",
        "cms1",
        "4",
        "cms3",
        "cms1",
        "cms2",
        "cms1",
        "WEIGHTS",
        "2",
        "3",
        "0",
        "4",
    ];
    ok(&cache, &merge);
    assert_eq!(estimates_of(&cache, "cms1", &foo), all(7));
    assert_eq!(estimates_of(&cache, "cms1", &bar), all(2));
    assert_eq!(total(&cache, "cms1"), 9_000);
    ok(&cache, &["CMS.MERGE", "cms1", "1", "cms1"]);
    assert_eq!(total(&cache, "cms1"), 9_000);
    // The other sketches were only read.
    assert_eq!(estimates_of(&cache, "cms2", &foo), all(1));
    assert_eq!(estimates_of(&cache, "cms3", &bar), all(1));
    assert_eq!((total(&cache, "cms2"), total(&cache, "cms3")), (1000, 1000));
}

#[test]
fn cms_merge_whose_sums_do_not_fit_is_refused_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    let merge = |weights: [&str; 2]| {
        let args = ["CMS.MERGE", "cms1", "2", "cms1", "cms2", "weights"];
        text(run(&cache, &[&args[..], &weights].concat()))
    };
    // `test_merge_overflow_large_cell`: four billion fits four bytes.
    for key in ["cms1", "cms2"] {
        ok(&cache, &["CMS.INITBYDIM", key, "2", "2"]);
        let count = ["CMS.INCRBY", key, "foo", "4000000000"];
        assert_eq!(text(run(&cache, &count)), "*1\r\n:4000000000\r\n");
    }
    let before = sketch(&cache, "cms1");
    for weights in [
        ["1", "-2"],
        ["-2", "-2"],
        ["-2", "1"],
        ["2", "0"],
        ["0", "2"],
        ["-1", "-1"],
    ] {
        assert_eq!(merge(weights), MERGE_OVERFLOW, "{weights:?}");
    }
    for key in ["cms1", "cms2"] {
        assert_eq!(sketch(&cache, key), before, "{key}");
        assert_eq!(total(&cache, key), 4_000_000_000);
        assert_eq!(estimates(&cache, key, &["foo"]), [4_000_000_000]);
    }

    // `test_merge_overflow_large_weight`.
    assert_eq!(text(run(&cache, &["DEL", "cms1", "cms2"])), ":2\r\n");
    for key in ["cms1", "cms2"] {
        ok(&cache, &["CMS.INITBYDIM", key, "2", "2"]);
        let count = ["CMS.INCRBY", key, "foo", "4"];
        assert_eq!(text(run(&cache, &count)), "*1\r\n:4\r\n");
    }
    let before = sketch(&cache, "cms1");
    for weights in [
        ["9223372036854775807", "-4000000000"],
        ["8000000000", "-4000000000"],
        ["-8000000000", "4000000000"],
        ["-800000000000", "8000000000"],
        ["-1", "-1"],
        ["-5", "-4"],
    ] {
        assert_eq!(merge(weights), MERGE_OVERFLOW, "{weights:?}");
    }
    for key in ["cms1", "cms2"] {
        assert_eq!(sketch(&cache, key), before, "{key}");
        assert_eq!(estimates(&cache, key, &["foo"]), [4]);
    }
    // Weights this large are fine as long as every step of the sum fits.
    let weights = ["-922337203685477500", "922337203685477502"];
    assert_eq!(merge(weights), "+OK\r\n");
    assert_eq!(total(&cache, "cms1"), 8);
    assert_eq!(estimates(&cache, "cms1", &["foo"]), [8]);
}

#[test]
fn cms_merge_needs_sketches_with_counters_of_one_width() {
    let cache = MyCache::new(2).unwrap();
    // `test_merge_cell_size` of RedisBloom's own tests.
    for key in ["a", "b", "dest"] {
        ok(&cache, &["CMS.INITBYDIM", key, "20", "5", "CELL_SIZE", "2"]);
    }
    let count = ["CMS.INCRBY", "a", "x", "10"];
    assert_eq!(text(run(&cache, &count)), "*1\r\n:10\r\n");
    let count = ["CMS.INCRBY", "b", "x", "7"];
    assert_eq!(text(run(&cache, &count)), "*1\r\n:7\r\n");
    ok(&cache, &["CMS.MERGE", "dest", "2", "a", "b"]);
    assert_eq!(estimates(&cache, "dest", &["x"]), [17]);
    let summed = Some((None, counted(20, 5, 2, &[("x", 17)])));
    assert_eq!(sketch(&cache, "dest"), summed);
    // Merging past what two bytes hold is refused.
    let merge = ["CMS.MERGE", "dest", "2", "a", "b", "WEIGHTS", "1000", "1"];
    ok(&cache, &merge);
    let weighted = Some((None, counted(20, 5, 2, &[("x", 10_007)])));
    assert_eq!(sketch(&cache, "dest"), weighted);
    let merge = ["CMS.MERGE", "dest", "2", "a", "b", "WEIGHTS", "10000", "1"];
    assert_eq!(text(run(&cache, &merge)), MERGE_OVERFLOW);
    assert_eq!(sketch(&cache, "dest"), weighted);

    // `test_merge_cell_size_mismatch`.
    ok(
        &cache,
        &["CMS.INITBYDIM", "small", "20", "5", "CELL_SIZE", "1"],
    );
    ok(
        &cache,
        &["CMS.INITBYDIM", "large", "20", "5", "CELL_SIZE", "4"],
    );
    for merge in [
        ["CMS.MERGE", "large", "1", "small"],
        ["CMS.MERGE", "small", "1", "large"],
        ["CMS.MERGE", "dest", "1", "small"],
    ] {
        assert_eq!(text(run(&cache, &merge)), CELL_SIZE_DIFFERS, "{merge:?}");
    }
    assert_eq!(sketch(&cache, "dest"), weighted);
    assert_eq!(sketch(&cache, "small"), Some((None, empty(20, 5, 1))));
    assert_eq!(sketch(&cache, "large"), Some((None, empty(20, 5, 4))));
}

#[test]
fn cms_merge_looks_at_the_destination_then_the_arguments_then_each_source() {
    let cache = MyCache::new(2).unwrap();
    for (create, reply) in [
        (&["SET", "text", "value"][..], "+OK\r\n"),
        (&["CF.RESERVE", "cuckoo", "100"], "+OK\r\n"),
        (&["CMS.INITBYDIM", "s", "100", "3"], "+OK\r\n"),
        (&["CMS.INITBYDIM", "t", "100", "3"], "+OK\r\n"),
        (&["CMS.INCRBY", "t", "a", "5"], "*1\r\n:5\r\n"),
        (&["CMS.INCRBY", "s", "kept", "2"], "*1\r\n:2\r\n"),
        // The dimensions of `s` with other counters, and its counters in
        // other dimensions, with as many of them.
        (
            &["CMS.INITBYDIM", "narrow", "100", "3", "CELL_SIZE", "1"],
            "+OK\r\n",
        ),
        (&["CMS.INITBYDIM", "turned", "3", "100"], "+OK\r\n"),
        (
            &["CMS.INITBYDIM", "other", "50", "6", "CELL_SIZE", "8"],
            "+OK\r\n",
        ),
    ] {
        assert_eq!(text(run(&cache, create)), reply, "{create:?}");
    }
    let before = sketch(&cache, "s");
    let merge = |rest: &[&str]| text(run(&cache, &[&["CMS.MERGE"][..], rest].concat()));

    // The number of arguments comes first, whatever the destination holds.
    for rest in [&[][..], &["s"], &["s", "1"], &["none", "x"], &["text", "0"]] {
        assert_eq!(merge(rest), MERGE_ARITY, "{rest:?}");
    }
    // Then the destination, before any argument after it is read. This
    // command creates no sketch.
    for rest in [
        &["1", "t"][..],
        &["x", "t"],
        &["0", "t"],
        &["5", "t"],
        &["1", "t", "WEIGHTS", "x"],
        &["1", "none"],
        &["1", "text"],
    ] {
        let missing = [&["none"][..], rest].concat();
        assert_eq!(merge(&missing), KEY_NOT_FOUND, "{rest:?}");
        for key in ["text", "cuckoo"] {
            let other = [&[key][..], rest].concat();
            assert_eq!(merge(&other), WRONG_TYPE, "{key} {rest:?}");
        }
    }
    assert_eq!(text(run(&cache, &["EXISTS", "none"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // Then the count and the number of arguments it asks for, before any
    // source is looked at.
    for (rest, reply) in [
        (&["x", "none"][..], INVALID_NUMKEYS),
        (&["1.0", "t"], INVALID_NUMKEYS),
        (&["0", "none"], NUMKEYS_NOT_POSITIVE),
        (&["-1", "t", "t"], NUMKEYS_NOT_POSITIVE),
        (&["2", "none"], WRONG_KEY_COUNT),
        (&["1", "text", "none"], WRONG_KEY_COUNT),
        (&["1", "none", "WEIGHTS"], WRONG_KEY_OR_WEIGHT_COUNT),
        (&["2", "none", "weights", "1"], WRONG_KEY_OR_WEIGHT_COUNT),
        (
            &["1", "none", "text", "WEIGHTS", "1", "1"],
            WRONG_KEY_OR_WEIGHT_COUNT,
        ),
        (&["1", "weights"], WRONG_KEY_OR_WEIGHT_COUNT),
    ] {
        let args = [&["s"][..], rest].concat();
        assert_eq!(merge(&args), reply, "{rest:?}");
    }

    // Then the sources one after the other: the weight of a source, the key,
    // its dimensions and the width of its counters. The first thing wrong
    // decides the reply.
    for (rest, reply) in [
        (&["1", "none"][..], KEY_NOT_FOUND),
        (&["1", "text"], WRONG_TYPE),
        (&["1", "cuckoo"], WRONG_TYPE),
        (&["1", "turned"], DIMENSIONS_DIFFER),
        (&["1", "narrow"], CELL_SIZE_DIFFERS),
        // Other dimensions and other counters: the dimensions are named.
        (&["1", "other"], DIMENSIONS_DIFFER),
        (&["1", "t", "WEIGHTS", "x"], INVALID_WEIGHT),
        (&["1", "t", "WEIGHTS", "1.5"], INVALID_WEIGHT),
        // A weight is read before its own key is looked at,
        (&["1", "none", "WEIGHTS", "x"], INVALID_WEIGHT),
        (&["1", "text", "WEIGHTS", "x"], INVALID_WEIGHT),
        (&["2", "t", "none", "WEIGHTS", "1", "x"], INVALID_WEIGHT),
        (&["2", "t", "turned", "WEIGHTS", "1", "x"], INVALID_WEIGHT),
        // but after everything about the sources before it.
        (&["2", "none", "t", "WEIGHTS", "1", "x"], KEY_NOT_FOUND),
        (&["2", "text", "t", "WEIGHTS", "1", "x"], WRONG_TYPE),
        (
            &["2", "turned", "t", "WEIGHTS", "1", "x"],
            DIMENSIONS_DIFFER,
        ),
        (
            &["2", "narrow", "t", "WEIGHTS", "1", "x"],
            CELL_SIZE_DIFFERS,
        ),
        (
            &["3", "t", "narrow", "none", "WEIGHTS", "1", "1", "x"],
            CELL_SIZE_DIFFERS,
        ),
        // The first source that cannot be used hides the ones after it.
        (&["2", "none", "text"], KEY_NOT_FOUND),
        (&["2", "text", "none"], WRONG_TYPE),
        (&["2", "turned", "none"], DIMENSIONS_DIFFER),
        (&["2", "narrow", "turned"], CELL_SIZE_DIFFERS),
        (&["3", "t", "s", "narrow"], CELL_SIZE_DIFFERS),
        // Sums that do not fit are found last.
        (
            &["2", "t", "none", "WEIGHTS", "9223372036854775807", "1"],
            KEY_NOT_FOUND,
        ),
        (
            &["2", "t", "turned", "WEIGHTS", "-1", "1"],
            DIMENSIONS_DIFFER,
        ),
        (
            &["2", "t", "t", "WEIGHTS", "9223372036854775807", "x"],
            INVALID_WEIGHT,
        ),
        (
            &["1", "t", "WEIGHTS", "9223372036854775807"],
            MERGE_OVERFLOW,
        ),
        (&["1", "t", "WEIGHTS", "-1"], MERGE_OVERFLOW),
    ] {
        let args = [&["s"][..], rest].concat();
        assert_eq!(merge(&args), reply, "{rest:?}");
        assert_eq!(sketch(&cache, "s"), before, "{rest:?}");
    }
    assert_eq!(merge(&["s", "2", "t", "s", "WEIGHTS", "3", "1"]), "+OK\r\n");
    let pairs = [("kept", 2), ("a", 15)];
    assert_eq!(
        sketch(&cache, "s"),
        Some((None, counted(100, 3, 4, &pairs)))
    );
}

#[test]
fn cms_merge_keeps_the_ttl_of_the_destination_and_reads_no_expired_sketch() {
    let cache = MyCache::new(2).unwrap();
    let at = |clock: u64, args: &[&str]| text(apply(&cache, command(args), clock, None));
    for key in ["d", "s", "brief"] {
        let create = ["CMS.INITBYDIM", key, "16", "2", "CELL_SIZE", "1"];
        assert_eq!(at(1, &create), "+OK\r\n");
    }
    assert_eq!(at(2, &["CMS.INCRBY", "s", "a", "3"]), "*1\r\n:3\r\n");
    assert_eq!(at(2, &["CMS.INCRBY", "brief", "a", "4"]), "*1\r\n:4\r\n");
    assert_eq!(at(3, &["PEXPIRE", "d", "5000"]), ":1\r\n");
    assert_eq!(at(3, &["PEXPIRE", "brief", "1000"]), ":1\r\n");

    // The destination is changed, not replaced: it keeps its TTL, and that
    // of a source means nothing to it.
    let merge = ["CMS.MERGE", "d", "2", "s", "brief"];
    assert_eq!(at(4, &merge), "+OK\r\n");
    let stored = Some((Some(5003), counted(16, 2, 1, &[("a", 7)])));
    assert_eq!(sketch(&cache, "d"), stored);
    assert_eq!(at(1002, &merge), "+OK\r\n");
    assert_eq!(sketch(&cache, "d"), stored);

    // A source past its expiry is a missing key, by the clock of the write.
    assert_eq!(at(1003, &merge), KEY_NOT_FOUND);
    assert_eq!(sketch(&cache, "d"), stored);
    assert_eq!(at(5002, &["CMS.MERGE", "d", "2", "s", "d"]), "+OK\r\n");
    let stored = Some((Some(5003), counted(16, 2, 1, &[("a", 10)])));
    assert_eq!(sketch(&cache, "d"), stored);
    // So is the destination, and merging does not bring it back.
    assert_eq!(at(5003, &["CMS.MERGE", "d", "1", "s"]), KEY_NOT_FOUND);
    assert_eq!(at(5003, &["CMS.MERGE", "s", "2", "s", "d"]), KEY_NOT_FOUND);
    assert_eq!(sketch(&cache, "d"), None);
    assert_eq!(text(run(&cache, &["EXISTS", "d"])), ":0\r\n");
    assert_eq!(
        sketch(&cache, "s"),
        Some((None, counted(16, 2, 1, &[("a", 3)])))
    );
}

/// Merges the second key into the first until the first reads a hundred for
/// `x`, and tells how often that took.
const MERGE_UP_TO_A_HUNDRED: &str = "local rounds = 0 \
     while redis.call('CMS.QUERY', KEYS[1], 'x')[1] < 100 do \
       redis.call('CMS.MERGE', KEYS[1], 2, KEYS[1], KEYS[2]) \
       rounds = rounds + 1 \
     end \
     return rounds";

#[test]
fn cms_merge_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CMS.MERGE", "d", "1", "a"],
        &["CMS.INITBYDIM", "d", "50", "4", "CELL_SIZE", "1"],
        &["CMS.INITBYDIM", "a", "50", "4", "CELL_SIZE", "1"],
        &["CMS.INITBYDIM", "b", "50", "4", "CELL_SIZE", "1"],
        &["CMS.INCRBY", "a", "x", "3", "y", "1"],
        &["CMS.INCRBY", "b", "x", "10"],
        &["CMS.MERGE", "d", "2", "a", "b", "WEIGHTS", "2", "5"],
        &["CMS.QUERY", "d", "x", "y"],
        // 56 and twenty times 10 do not fit one byte.
        &["CMS.MERGE", "d", "2", "d", "b", "WEIGHTS", "1", "20"],
        &["CMS.MERGE", "d", "2", "d", "a", "WEIGHTS", "1", "x"],
        &["CMS.MERGE", "d", "1", "text"],
        &["CMS.QUERY", "d", "x", "y"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = format!(
        "*12\r\n{KEY_NOT_FOUND}+OK\r\n+OK\r\n+OK\r\n*2\r\n:3\r\n:1\r\n*1\r\n:10\r\n+OK\r\n\
         *2\r\n:56\r\n:2\r\n{MERGE_OVERFLOW}{INVALID_WEIGHT}{WRONG_TYPE}*2\r\n:56\r\n:2\r\n"
    );
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    let pairs = [("x", 56), ("y", 2)];
    assert_eq!(sketch(&cache, "d"), Some((None, counted(50, 4, 1, &pairs))));

    // A script passes the count and the weights as numbers.
    let script = eval(
        "return redis.call('CMS.MERGE', KEYS[1], 2, KEYS[2], KEYS[3], 'WEIGHTS', 1, 2)",
        &["d", "a", "b"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    let pairs = [("x", 23), ("y", 1)];
    assert_eq!(sketch(&cache, "d"), Some((None, counted(50, 4, 1, &pairs))));

    // What it merges can depend on what it has just read: 23 and eight
    // times 10 is the first sum of at least a hundred.
    let script = eval(MERGE_UP_TO_A_HUNDRED, &["d", "b"], &[]);
    assert_eq!(text(apply(&cache, script, 30, None)), ":8\r\n");
    let pairs = [("x", 103), ("y", 1)];
    assert_eq!(sketch(&cache, "d"), Some((None, counted(50, 4, 1, &pairs))));
    let script = eval(MERGE_UP_TO_A_HUNDRED, &["d", "b"], &[]);
    assert_eq!(text(apply(&cache, script, 31, None)), ":0\r\n");

    // An error of the command is one the script can catch.
    for (clock, script, reply) in [
        (
            40,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1, 'none')",
            KEY_NOT_FOUND,
        ),
        (
            41,
            "return redis.pcall('CMS.MERGE', 'none', 1, KEYS[1])",
            KEY_NOT_FOUND,
        ),
        (
            42,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1, 'text')",
            WRONG_TYPE,
        ),
        (
            43,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1.5, KEYS[1])",
            INVALID_NUMKEYS,
        ),
        (
            44,
            "return redis.pcall('CMS.MERGE', KEYS[1], 0, KEYS[1])",
            NUMKEYS_NOT_POSITIVE,
        ),
        (
            45,
            "return redis.pcall('CMS.MERGE', KEYS[1], 2, KEYS[1])",
            WRONG_KEY_COUNT,
        ),
        (
            46,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1, KEYS[1], 'weights')",
            WRONG_KEY_OR_WEIGHT_COUNT,
        ),
        (
            47,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1, KEYS[1], 'WEIGHTS', 1.5)",
            INVALID_WEIGHT,
        ),
        (
            48,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1, KEYS[1], 'WEIGHTS', 3)",
            MERGE_OVERFLOW,
        ),
        (
            49,
            "return redis.pcall('CMS.MERGE', KEYS[1], 1)",
            MERGE_ARITY,
        ),
    ] {
        let failing = eval(script, &["d"], &[]);
        assert_eq!(text(apply(&cache, failing, clock, None)), reply, "{script}");
    }
    assert_eq!(sketch(&cache, "d"), Some((None, counted(50, 4, 1, &pairs))));
    assert_eq!(sketch(&cache, "none"), None);
}

#[test]
fn cms_merge_writes_in_place_except_while_a_snapshot_scans() {
    let cache = MyCache::new(2).unwrap();
    for (clock, setup, reply) in [
        (
            1,
            &["CMS.INITBYDIM", "d", "32", "3", "CELL_SIZE", "1"][..],
            "+OK\r\n",
        ),
        (
            1,
            &["CMS.INITBYDIM", "s", "32", "3", "CELL_SIZE", "1"],
            "+OK\r\n",
        ),
        (2, &["CMS.INCRBY", "s", "a", "5"], "*1\r\n:5\r\n"),
        (
            2,
            &["CMS.INCRBY", "d", "a", "1", "b", "2"],
            "*2\r\n:1\r\n:2\r\n",
        ),
    ] {
        assert_eq!(text(apply(&cache, command(setup), clock, None)), reply);
    }
    let merge = |rest: &[&str]| command(&[&["CMS.MERGE", "d"][..], rest].concat());
    let of = |pairs: &[(&str, i64)]| counted(32, 3, 1, pairs);

    // Normally the destination is merged into where it is: no second array
    // is allocated, and the sources are read where they are.
    let (before, _) = held(&cache, "d");
    let (source, _) = held(&cache, "s");
    let add_three = merge(&["2", "d", "s", "WEIGHTS", "1", "3"]);
    assert_eq!(text(apply(&cache, add_three, 3, None)), "+OK\r\n");
    let (after, version) = held(&cache, "d");
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(version, 0);
    assert_eq!(*after.read(), of(&[("a", 16), ("b", 2)]));

    // In the `Start` phase the scan may be writing out the sketch it found.
    // A merge leaves that one alone and builds its sums in a copy, which
    // becomes the value of the key under a version of its own.
    let mut queue = Vec::new();
    let mut revision = 0;
    let scanned = after;
    let add = merge(&["2", "d", "s"]);
    let reply = apply(&cache, add, 4, Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    let (current, version) = held(&cache, "d");
    assert!(!Arc::ptr_eq(&scanned, &current));
    assert_eq!(*scanned.read(), of(&[("a", 16), ("b", 2)]));
    assert_eq!(*current.read(), of(&[("a", 21), ("b", 2)]));
    assert_eq!((version, queue.len(), revision), (1, 1, 1));
    // The record for the snapshot is the sketch the merge left, not the
    // command: a replay does not read the sources again. It holds a copy of
    // its own, which later writes to the key cannot reach.
    let BaseOperation::Insert(recorded) = &queue[0].request else {
        panic!("{:?}", queue[0].request);
    };
    let ValueObject::CountMin(copy) = &recorded.value else {
        panic!("{:?}", recorded.value);
    };
    let copy = copy.clone();
    assert_eq!((&recorded.key[..], recorded.expires_at), (&b"d"[..], 0));
    assert!(!Arc::ptr_eq(&copy, &current));
    assert_eq!(*copy.read(), of(&[("a", 21), ("b", 2)]));

    // A merge that is refused keeps the value the key has: its copy is
    // dropped, and neither a version nor a record is spent on it.
    for rest in [
        &["2", "d", "s", "WEIGHTS", "1", "100"][..],
        &["2", "s", "none"],
        &["x", "s"],
        &["1", "s", "WEIGHTS", "x"],
    ] {
        let reply = apply(&cache, merge(rest), 5, Some((&mut queue, &mut revision)));
        assert!(text(reply).starts_with("-CMS: "), "{rest:?}");
        let (unchanged, version) = held(&cache, "d");
        assert!(Arc::ptr_eq(&unchanged, &current));
        assert_eq!((version, queue.len(), revision), (1, 1, 1));
    }
    assert_eq!(*current.read(), of(&[("a", 21), ("b", 2)]));

    // Once the scan is over the key is written in place again, and the
    // record keeps what it held.
    assert_eq!(text(apply(&cache, merge(&["1", "s"]), 6, None)), "+OK\r\n");
    let (later, _) = held(&cache, "d");
    assert!(Arc::ptr_eq(&later, &current));
    assert_eq!(*later.read(), of(&[("a", 5)]));
    assert_eq!(*copy.read(), of(&[("a", 21), ("b", 2)]));
    // No merge copied or changed its source.
    let (same, _) = held(&cache, "s");
    assert!(Arc::ptr_eq(&source, &same));
    assert_eq!(*same.read(), of(&[("a", 5)]));
}

#[tokio::test]
async fn cms_merge_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // `plain` merges in place. `snapshotting` is in the snapshot `Start`
    // phase, where a merge works on a copy and its result is recorded, and a
    // third replica is restored from that snapshot. The sketches are narrow,
    // so counters are shared, and two bytes wide, so some sums do not fit.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let mut clock = 0;
    for setup in [
        &["CMS.INITBYDIM", "d", "12", "2", "CELL_SIZE", "2"][..],
        &["CMS.INITBYDIM", "a", "12", "2", "CELL_SIZE", "2"],
        &["CMS.INITBYDIM", "b", "12", "2", "CELL_SIZE", "2"],
        &["SET", "text", "value"],
    ] {
        clock += 1;
        for cache in [&plain, &snapshotting] {
            assert_eq!(text(apply(cache, command(setup), clock, None)), "+OK\r\n");
        }
    }
    let scan = dump(&snapshotting).await;
    let (in_place, _) = held(&plain, "d");

    let mut queue = Vec::new();
    let mut revision = 0;
    let (mut merged, mut refused) = (0, 0);
    for round in 0..300_usize {
        let first = format!("item{}", round % 5);
        let second = format!("item{}", round * 3 % 7);
        let amount = (1 + round % 3).to_string();
        let merge = match round % 7 {
            0 => command(&["CMS.MERGE", "d", "2", "a", "b"]),
            1 => command(&["CMS.MERGE", "d", "2", "d", "a"]),
            // Refused once `a` has counted more than `d` holds somewhere.
            2 => command(&["CMS.MERGE", "d", "2", "a", "d", "WEIGHTS", "-1", "1"]),
            3 => command(&[
                "CMS.MERGE",
                "b",
                "3",
                "b",
                "a",
                "d",
                "WEIGHTS",
                "1",
                "1",
                "0",
            ]),
            // Refused once the counters of `a` are too large for the weight.
            4 => command(&["CMS.MERGE", "d", "2", "a", "b", "WEIGHTS", "1000", "1"]),
            5 => exec(&[
                &["CMS.MERGE", "b", "1", "a"],
                &["CMS.INCRBY", "b", &second, "1"],
                &["CMS.MERGE", "d", "2", "b", "text"],
                &[
                    "CMS.MERGE",
                    "d",
                    "3",
                    "b",
                    "a",
                    "b",
                    "WEIGHTS",
                    "2",
                    "-1",
                    "-1",
                ],
                &["CMS.QUERY", "d", &first, &second],
            ]),
            _ => eval(MERGE_UP_TO_A_HUNDRED, &["d", "a"], &[]),
        };
        let operations = [
            command(&["CMS.INCRBY", "a", &first, &amount]),
            command(&["CMS.INCRBY", "b", &second, "2", "x", "1"]),
            merge,
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
            merged += usize::from(expected == "+OK\r\n");
            refused += usize::from(expected == MERGE_OVERFLOW);
        }
        for key in ["d", "a", "b"] {
            assert_eq!(sketch(&plain, key), sketch(&snapshotting, key), "{round}");
        }
    }
    // Both happened often, and the sketches have counted a good deal.
    assert!(merged > 100 && refused > 20, "{merged} {refused}");
    let counted = (total(&plain, "a"), total(&plain, "b"));
    assert!(counted.0 > 500 && counted.1 > 500, "{counted:?}");
    // The plain replica never replaced the destination.
    assert!(Arc::ptr_eq(&in_place, &held(&plain, "d").0));

    let restored = restore(&scan, &queue, clock).await;
    for key in ["d", "a", "b"] {
        let expected = sketch(&plain, key);
        assert!(expected.is_some());
        assert_eq!(sketch(&restored, key), expected, "{key}");
        let asked = ["item0", "item1", "item2", "item3", "item4", "x", "never"];
        let read = estimates(&plain, key, &asked);
        for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
            assert_eq!(estimates(cache, key, &asked), read, "{replica} {key}");
        }
    }
}

#[tokio::test]
async fn cms_merge_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a destination that stays, one that is deleted during
    // the scan, one that expires during it, and a sketch to merge from.
    for (setup, reply) in [
        (
            &["CMS.INITBYDIM", "old", "40", "3", "CELL_SIZE", "2"][..],
            "+OK\r\n",
        ),
        (
            &["CMS.INCRBY", "old", "a", "7", "b", "9"],
            "*2\r\n:7\r\n:9\r\n",
        ),
        (
            &["CMS.INITBYDIM", "from", "40", "3", "CELL_SIZE", "2"],
            "+OK\r\n",
        ),
        (
            &["CMS.INCRBY", "from", "a", "2", "c", "3"],
            "*2\r\n:2\r\n:3\r\n",
        ),
        (
            &["CMS.INITBYDIM", "gone", "40", "3", "CELL_SIZE", "2"],
            "+OK\r\n",
        ),
        (&["CMS.INCRBY", "gone", "a", "3"], "*1\r\n:3\r\n"),
        (
            &["CMS.INITBYDIM", "brief", "40", "3", "CELL_SIZE", "2"],
            "+OK\r\n",
        ),
        (&["CMS.INCRBY", "brief", "a", "5"], "*1\r\n:5\r\n"),
        (&["PEXPIRE", "brief", "100"], ":1\r\n"),
    ] {
        assert_eq!(text(apply(&cache, command(setup), tick(), None)), reply);
    }

    // Each operation and whether it changes anything.
    let operations = [
        (command(&["CMS.MERGE", "old", "2", "old", "from"]), true),
        (command(&["CMS.MERGE", "old", "2", "from", "none"]), false),
        // The counters of `from` times this weight do not fit two bytes.
        (
            command(&["CMS.MERGE", "old", "1", "from", "WEIGHTS", "30000"]),
            false,
        ),
        (
            command(&["CMS.MERGE", "old", "1", "from", "WEIGHTS", "x"]),
            false,
        ),
        (command(&["CMS.MERGE", "old", "5", "from"]), false),
        (command(&["CMS.MERGE", "absent", "1", "from"]), false),
        // The source changes after it was merged from, and is merged again.
        (command(&["CMS.INCRBY", "from", "a", "1", "d", "4"]), true),
        (
            command(&["CMS.MERGE", "old", "2", "old", "from", "WEIGHTS", "2", "1"]),
            true,
        ),
        // A destination with a TTL keeps it.
        (command(&["CMS.MERGE", "brief", "2", "brief", "from"]), true),
        (command(&["DEL", "gone"]), true),
        (command(&["CMS.MERGE", "gone", "1", "from"]), false),
        (
            command(&["CMS.INITBYDIM", "gone", "40", "3", "CELL_SIZE", "2"]),
            true,
        ),
        (command(&["CMS.MERGE", "gone", "2", "from", "from"]), true),
        // A sketch that was merged from becomes a destination itself.
        (
            command(&[
                "CMS.MERGE",
                "from",
                "2",
                "from",
                "gone",
                "WEIGHTS",
                "1",
                "1",
            ]),
            true,
        ),
        // Merging a sketch into itself with weight one writes what it holds.
        (command(&["CMS.MERGE", "old", "1", "old"]), true),
        (
            exec(&[
                &["CMS.MERGE", "old", "1", "from"],
                &["CMS.INCRBY", "old", "x", "1"],
                &["CMS.MERGE", "old", "2", "old", "none"],
                &["CMS.MERGE", "gone", "2", "old", "gone", "WEIGHTS", "1", "2"],
            ]),
            true,
        ),
        (eval(MERGE_UP_TO_A_HUNDRED, &["gone", "old"], &[]), true),
    ];

    let mut cuts = vec![dump(&cache).await];
    let mut queue = Vec::new();
    let mut revision = 7;
    for (operation, changes) in operations {
        let before = (queue.len(), revision);
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert_eq!((queue.len(), revision) != before, changes, "{reply:?}");
        cuts.push(dump(&cache).await);
    }
    // `brief` has expired by now. Merging into it finds no key, and
    // replaying what was merged into it before must not bring it back.
    while tick() < 400 {}
    let late = command(&["CMS.MERGE", "brief", "1", "from"]);
    let before = (queue.len(), revision);
    let reply = apply(&cache, late, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), KEY_NOT_FOUND);
    assert_eq!((queue.len(), revision), before);
    cuts.push(dump(&cache).await);

    // Every merge that went through is recorded as the sketch it left.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::Insert(_)))
        .count();
    assert!(recorded >= 10, "{recorded}");

    let keys = ["old", "from", "gone", "brief", "absent"];
    let expected = keys.map(|key| sketch(&cache, key));
    assert!(expected[0].is_some() && expected[1].is_some() && expected[2].is_some());
    assert_eq!((&expected[3], &expected[4]), (&None, &None));
    assert!(estimates(&cache, "gone", &["x"])[0] >= 100);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| sketch(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

#[test]
fn cms_merge_is_never_observed_halfway() {
    // The three items have the same count in the source, so they have the
    // same count in the destination whenever no merge is halfway through its
    // counters. A lease read runs beside the apply thread and must see the
    // destination before a merge or after it: three equal estimates.
    let cache = MyCache::new(2).unwrap();
    ok(&cache, &["CMS.INITBYDIM", "d", "200", "5"]);
    ok(&cache, &["CMS.INITBYDIM", "s", "200", "5"]);
    let count = ["CMS.INCRBY", "s", "a", "1", "b", "1", "c", "1"];
    assert_eq!(text(run(&cache, &count)), "*3\r\n:1\r\n:1\r\n:1\r\n");
    ok(&cache, &["CMS.MERGE", "d", "1", "s"]);

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let seen = estimates(&cache, "d", &["a", "b", "c", "a"]);
                    assert!(seen.iter().all(|estimate| *estimate == seen[0]), "{seen:?}");
                    assert!((1..=3_002).contains(&seen[0]), "{seen:?}");
                    if finished {
                        break;
                    }
                }
            });
        }

        // Two up and one down, so every counter also moves back. The second
        // half runs in the snapshot `Start` phase, where a merge changes a
        // copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 1..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let weight = if step % 2 == 1 { "2" } else { "-1" };
            let merge = command(&["CMS.MERGE", "d", "2", "d", "s", "WEIGHTS", "1", weight]);
            let reply = apply(&cache, merge, u64::from(step), snapshot);
            assert_eq!(text(reply), "+OK\r\n", "{step}");
        }
        assert_eq!(queue.len(), 3_000);
        done.store(true, Ordering::Release);
    });

    let pairs = [("a", 3_001), ("b", 3_001), ("c", 3_001)];
    assert_eq!(
        sketch(&cache, "d"),
        Some((None, counted(200, 5, 4, &pairs)))
    );
}
