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
use std::io::Cursor;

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
