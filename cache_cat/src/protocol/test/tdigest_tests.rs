//! T-digest commands. The whole digest is replicated state, so these tests
//! compare digests between replicas and across snapshot replay, not just
//! replies.

use crate::error::ProtocolError;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{MyCache, MyValue, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::{base_request, do_request, read_request};
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{AtomicRequest, Operation, RedisOperation, Request};
use bytes::Bytes;
use parking_lot::RwLock;
use serde::Serialize;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const KEY_EXISTS: &str = "-ERR T-Digest: key already exists\r\n";
const CREATE_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.create' command\r\n";
const WRONG_KEYWORD: &str = "-ERR T-Digest: wrong keyword\r\n";
const BAD_COMPRESSION: &str = "-ERR T-Digest: error parsing compression parameter\r\n";
const NOT_POSITIVE: &str =
    "-ERR T-Digest: compression parameter needs to be a positive integer\r\n";
const ALLOCATION_FAILED: &str = "-ERR T-Digest: allocation failed\r\n";
const KEY_NOT_FOUND: &str = "-ERR T-Digest: key does not exist\r\n";
const ADD_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.add' command\r\n";
const BAD_SAMPLE: &str = "-ERR T-Digest: error parsing val parameter\r\n";
const NOT_FINITE: &str = "-ERR T-Digest: val parameter needs to be a finite number\r\n";
const OVERFLOW: &str = "-ERR T-Digest: overflow detected\r\n";
const QUANTILE_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.quantile' command\r\n";
const BAD_QUANTILE: &str = "-ERR T-Digest: error parsing quantile\r\n";
const QUANTILE_RANGE: &str = "-ERR T-Digest: quantile should be in [0,1]\r\n";
const MERGE_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.merge' command\r\n";
const BAD_NUMKEYS: &str = "-ERR T-Digest: error parsing numkeys\r\n";
const NUMKEYS_NOT_POSITIVE: &str = "-ERR T-Digest: numkeys needs to be a positive integer\r\n";
const DESTINATION_ALLOCATION_FAILED: &str =
    "-ERR T-Digest: allocation of destination digest failed\r\n";
const MIN_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.min' command\r\n";
const MAX_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.max' command\r\n";
const CDF_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.cdf' command\r\n";
const BAD_CDF: &str = "-ERR T-Digest: error parsing cdf\r\n";
const INFO_ARITY: &str = "-ERR wrong number of arguments for 'tdigest.info' command\r\n";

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

/// The reply of a read command on the lease-read path at read clock `clock`.
fn read_at(cache: &MyCache, args: &[&str], clock: u64) -> String {
    let Operation::Read(read) = command(args) else {
        panic!("{args:?} is not a read");
    };
    text(read_request(cache, read, 0, clock))
}

/// An array of doubles as RESP2 sends it: one bulk string a value.
fn doubles(values: &[&str]) -> String {
    let mut reply = format!("*{}\r\n", values.len());
    for value in values {
        reply += &format!("${}\r\n{value}\r\n", value.len());
    }
    reply
}

/// The same array as RESP3 sends it.
fn doubles3(values: &[&str]) -> String {
    let mut reply = format!("*{}\r\n", values.len());
    for value in values {
        reply += &format!(",{value}\r\n");
    }
    reply
}

/// What the query `name` answers for `key` and its numeric arguments on the
/// lease-read path: an array of doubles, as numbers.
fn query(cache: &MyCache, name: &str, key: &str, numbers: &[f64]) -> Vec<f64> {
    let numbers: Vec<String> = numbers.iter().map(f64::to_string).collect();
    let mut args = vec![name, key];
    args.extend(numbers.iter().map(String::as_str));
    let Operation::Read(read) = command(&args) else {
        panic!("{name} is a read");
    };
    let Value::Array(Some(values)) = read_request(cache, read, 0, u64::MAX / 2) else {
        panic!("{args:?} did not reply with an array");
    };
    values
        .into_iter()
        .map(|value| match value {
            Value::Double(value) => value,
            other => panic!("{other:?} is not a double"),
        })
        .collect()
}

/// TDIGEST.QUANTILE of `key` on the lease-read path, as numbers.
fn quantiles(cache: &MyCache, key: &str, fractions: &[f64]) -> Vec<f64> {
    query(cache, "TDIGEST.QUANTILE", key, fractions)
}

/// TDIGEST.CDF of `key` on the lease-read path, as numbers.
fn cdf(cache: &MyCache, key: &str, values: &[f64]) -> Vec<f64> {
    query(cache, "TDIGEST.CDF", key, values)
}

/// The numbers of a TDIGEST.INFO reply in its order: compression, capacity,
/// merged and unmerged nodes, merged and unmerged weight, observations,
/// compressions and memory.
fn info_numbers(reply: Value) -> [i64; 9] {
    let Value::Map(fields) = reply else {
        panic!("not a TDIGEST.INFO reply: {reply:?}");
    };
    let numbers = fields
        .into_iter()
        .map(|(_, number)| match number {
            Value::Integer(number) => number,
            other => panic!("{other:?} is not an integer"),
        })
        .collect::<Vec<_>>();
    numbers.try_into().unwrap()
}

/// TDIGEST.INFO of `key` on the lease-read path, as numbers.
fn info(cache: &MyCache, key: &str) -> [i64; 9] {
    info_numbers(run(cache, &["TDIGEST.INFO", key]))
}

/// What TDIGEST.INFO answers for a digest.
fn info_of(digest: &TDigest) -> [i64; 9] {
    let info = digest.info();
    [
        i64::from(info.compression),
        i64::from(info.capacity),
        i64::from(info.merged_nodes),
        i64::from(info.unmerged_nodes),
        info.merged_weight,
        info.unmerged_weight,
        info.observations,
        info.total_compressions as i64,
        info.memory_usage as i64,
    ]
}

/// TDIGEST.MIN and TDIGEST.MAX of `key` on the lease-read path, as numbers.
fn extremes(cache: &MyCache, key: &str) -> [f64; 2] {
    ["TDIGEST.MIN", "TDIGEST.MAX"].map(|name| {
        let Operation::Read(read) = command(&[name, key]) else {
            panic!("{name} is a read");
        };
        match read_request(cache, read, 0, u64::MAX / 2) {
            Value::Double(value) => value,
            other => panic!("{other:?} is not a double"),
        }
    })
}

/// One double as RESP2 sends it, a bulk string, and as RESP3 does.
fn double(value: &str) -> [String; 2] {
    [
        format!("${}\r\n{value}\r\n", value.len()),
        format!(",{value}\r\n"),
    ]
}

/// A reply as a RESP2 and as a RESP3 client receives it.
fn both(reply: &Value) -> [String; 2] {
    [2, 3].map(|protocol| String::from_utf8(reply.encode_proto(protocol)).unwrap())
}

/// The replies to TDIGEST.MIN and TDIGEST.MAX of `key`, each in both
/// protocols.
fn min_and_max(cache: &MyCache, key: &str) -> [[String; 2]; 2] {
    ["TDIGEST.MIN", "TDIGEST.MAX"].map(|name| both(&run(cache, &[name, key])))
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

/// The digest the engine builds from the same samples in the same order.
fn built(compression: u32, samples: &[f64]) -> TDigest {
    let mut digest = empty(compression);
    for sample in samples {
        digest.add(*sample).unwrap();
    }
    digest
}

/// What TDIGEST.MERGE builds once its keys and options are settled: a new
/// digest that takes the existing destination first, unless OVERRIDE drops
/// it, and then every source in order. Without a compression, a destination
/// that is kept passes its own on, and otherwise the largest among the
/// sources is used.
fn merged(
    existing: Option<&TDigest>,
    sources: &[&TDigest],
    compression: Option<u32>,
    replace: bool,
) -> TDigest {
    let existing = existing.filter(|_| !replace);
    let compression = compression.unwrap_or_else(|| match existing {
        Some(existing) => existing.compression(),
        None => sources
            .iter()
            .map(|source| source.compression())
            .max()
            .unwrap(),
    });
    let mut digest = empty(compression);
    if let Some(existing) = existing {
        let _ = digest.merge(existing);
    }
    for source in sources {
        digest.merge(source).unwrap();
    }
    digest
}

/// A copy of the digest stored at `key`, which must exist.
fn stored(cache: &MyCache, key: &str) -> TDigest {
    digest(cache, key)
        .unwrap_or_else(|| panic!("{key} is missing"))
        .1
}

/// What `MEMORY USAGE` counts for the value stored at `key` on this node. For
/// a digest that includes the centroids queries have built beside it.
fn memory_usage(cache: &MyCache, key: &str) -> usize {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
    entry.value.data.estimated_memory_usage(0)
}

/// The snapshot encoding of a digest. Unlike `==` it tells 0 from -0.
fn bytes(digest: &TDigest) -> Vec<u8> {
    bincode2::serialize(digest).unwrap()
}

/// TDIGEST.ADD of `samples` to `key` in one command.
fn add(key: &str, samples: &[f64]) -> Operation {
    let samples: Vec<String> = samples.iter().map(|sample| sample.to_string()).collect();
    let mut args = vec!["TDIGEST.ADD", key];
    args.extend(samples.iter().map(String::as_str));
    command(&args)
}

/// The fields of a digest in snapshot order, to store one that commands
/// cannot build yet: a digest that already counts nearly `i64::MAX` samples.
#[derive(Serialize)]
struct RawDigest {
    compression: u32,
    min: f64,
    max: f64,
    merged_nodes: u32,
    total_compressions: u64,
    merged_weight: i64,
    unmerged_weight: i64,
    means: Vec<f64>,
    weights: Vec<i64>,
}

fn store(cache: &MyCache, key: &str, raw: &RawDigest) {
    let digest: TDigest = bincode2::deserialize(&bincode2::serialize(raw).unwrap()).unwrap();
    let value = ValueObject::TDigest(Arc::new(RwLock::new(digest)));
    cache.databases[0]
        .mocha
        .insert_persistent(Bytes::copy_from_slice(key.as_bytes()), MyValue::new(value));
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

#[test]
fn tdigest_add_adds_samples_in_argument_order() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    let added = run(&cache, &["TDIGEST.ADD", "t", "3", "-1.5", "3"]);
    assert_eq!(added.encode_proto(2), b"+OK\r\n");
    assert_eq!(added.encode_proto(3), b"+OK\r\n");

    // Three nodes wait in the tail; nothing is merged yet.
    let (ttl, stored) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, built(100, &[3.0, -1.5, 3.0]));
    assert_eq!((stored.node_count(), stored.observations()), (3, 3));
    assert_eq!(stored.total_compressions(), 0);

    // The next command continues the same tail. Samples are doubles as Redis
    // reads them, and negative zero keeps its sign.
    let args = ["TDIGEST.ADD", "t", "1e3", "0x10", "-0", "+.5"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let (_, stored) = digest(&cache, "t").unwrap();
    let expected = built(100, &[3.0, -1.5, 3.0, 1000.0, 16.0, -0.0, 0.5]);
    assert_eq!(bytes(&stored), bytes(&expected));
    assert_ne!(
        bytes(&stored),
        bytes(&built(100, &[3.0, -1.5, 3.0, 1000.0, 16.0, 0.0, 0.5]))
    );

    // Adding keeps the TTL.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let (ttl, _) = digest(&cache, "t").unwrap();
    assert!(ttl.is_some());
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "t", "7"])), "+OK\r\n");
    let (kept, stored) = digest(&cache, "t").unwrap();
    assert_eq!(kept, ttl);
    assert_eq!(stored.observations(), 8);
    assert_eq!(text(run(&cache, &["TYPE", "t"])), "+TDIS-TYPE\r\n");
}

#[test]
fn tdigest_add_needs_a_digest_and_looks_at_the_key_before_the_samples() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "t", "1", "2"])),
        "+OK\r\n"
    );
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let before = digest(&cache, "t");
    let expiry = before.as_ref().unwrap().0.unwrap();

    // TDIGEST.ADD does not create a digest.
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "none", "1"])),
        KEY_NOT_FOUND
    );
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["EXISTS", "none"])), ":0\r\n");
    for key in ["text", "cuckoo"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.ADD", key, "1"])),
            WRONG_TYPE,
            "{key}"
        );
    }

    // What is wrong with a sample shows only when the key holds a digest,
    // and then no sample of the command is added, not even those before it.
    let bad_samples = [
        (&["abc"][..], BAD_SAMPLE),
        (&["1", "2", ""], BAD_SAMPLE),
        (&["1", "nan", "2"], BAD_SAMPLE),
        (&["1e400"], BAD_SAMPLE),
        (&["1", "inf"], NOT_FINITE),
        (&["-inf", "abc"], NOT_FINITE),
        (&["abc", "-inf"], BAD_SAMPLE),
    ];
    for (samples, reply) in bad_samples {
        for (key, expected) in [("t", reply), ("text", WRONG_TYPE), ("none", KEY_NOT_FOUND)] {
            let args = [&["TDIGEST.ADD", key][..], samples].concat();
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in ["t", "text", "none"] {
        assert_eq!(text(run(&cache, &["TDIGEST.ADD", key])), ADD_ARITY, "{key}");
    }
    assert_eq!(digest(&cache, "t"), before);
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cuckoo", "a"])), ":1\r\n");

    // A digest that has expired is a missing key.
    assert_eq!(
        text(apply(&cache, add("t", &[3.0]), expiry - 1, None)),
        "+OK\r\n"
    );
    assert_eq!(
        text(apply(&cache, add("t", &[4.0]), expiry, None)),
        KEY_NOT_FOUND
    );
    assert_eq!(digest(&cache, "t"), None);
}

#[test]
fn tdigest_add_compresses_when_the_tail_is_full() {
    let cache = MyCache::new(2).unwrap();
    // Compression 1 has room for 16 nodes.
    let args = ["TDIGEST.CREATE", "small", "COMPRESSION", "1"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let first: Vec<f64> = (1..=15).map(f64::from).collect();
    assert_eq!(
        text(apply(&cache, add("small", &first), 1, None)),
        "+OK\r\n"
    );
    let (_, stored) = digest(&cache, "small").unwrap();
    assert_eq!((stored.node_count(), stored.total_compressions()), (15, 0));

    // The 16th sample merges the 15 before it into three centroids and then
    // waits in the tail itself.
    assert_eq!(
        text(apply(&cache, add("small", &[16.0]), 2, None)),
        "+OK\r\n"
    );
    let (_, stored) = digest(&cache, "small").unwrap();
    assert_eq!((stored.node_count(), stored.total_compressions()), (4, 1));
    assert_eq!(stored.observations(), 16);
    let all: Vec<f64> = (1..=16).map(f64::from).collect();
    assert_eq!(stored, built(1, &all));

    // One command with many samples, one command a sample and anything in
    // between build the same digest: only the order of the samples counts.
    let samples: Vec<f64> = (0..3_000)
        .map(|at| f64::from(at * 7919 % 1009) / 8.0)
        .collect();
    for (key, batch) in [("whole", 3_000), ("single", 1), ("batches", 97)] {
        assert_eq!(text(run(&cache, &["TDIGEST.CREATE", key])), "+OK\r\n");
        for (clock, batch) in samples.chunks(batch).enumerate() {
            let reply = apply(&cache, add(key, batch), clock as u64 + 10, None);
            assert_eq!(text(reply), "+OK\r\n", "{key}");
        }
    }
    let expected = built(100, &samples);
    assert!(expected.total_compressions() >= 4);
    assert!(expected.node_count() < 610);
    for key in ["whole", "single", "batches"] {
        let (_, stored) = digest(&cache, key).unwrap();
        assert_eq!(bytes(&stored), bytes(&expected), "{key}");
        assert_eq!(stored.observations(), 3_000);
    }

    // A full digest takes the memory Redis gives it from the start, 16 bytes
    // for each of its 610 nodes, and compressing does not add to that.
    let usage = |key: &str| {
        let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "empty"])), "+OK\r\n");
    assert_eq!(usage("whole"), usage("empty") + 9_760);
    assert_eq!(usage("single"), usage("whole"));
}

const ADD_ONCE_CREATED: &str = "if redis.call('EXISTS', KEYS[1]) == 0 then \
                                  redis.call('TDIGEST.CREATE', KEYS[1], 'COMPRESSION', 5) \
                                end \
                                return redis.call('TDIGEST.ADD', KEYS[1], ARGV[1], ARGV[2])";

#[test]
fn tdigest_add_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["TDIGEST.ADD", "t", "0"],
        &["TDIGEST.CREATE", "t"],
        &["TDIGEST.ADD", "t", "1", "2"],
        &["TDIGEST.ADD", "t", "3", "x"],
        &["TDIGEST.ADD", "t", "inf"],
        &["TDIGEST.ADD", "t", "4"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = format!("*6\r\n{KEY_NOT_FOUND}+OK\r\n+OK\r\n{BAD_SAMPLE}{NOT_FINITE}+OK\r\n");
    assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
    assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[1.0, 2.0, 4.0])))
    );

    // A script passes numbers as they are and gets the status reply back.
    let script = eval(
        "return redis.call('TDIGEST.ADD', KEYS[1], 1.5, 2, '3e2')",
        &["t"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[1.0, 2.0, 4.0, 1.5, 2.0, 300.0])))
    );
    let infinite = eval(
        "return redis.pcall('TDIGEST.ADD', KEYS[1], 5, '-inf')",
        &["t"],
        &[],
    );
    assert_eq!(text(apply(&cache, infinite, 30, None)), NOT_FINITE);
    let missing = eval(
        "return redis.pcall('TDIGEST.ADD', KEYS[1], 5)",
        &["none"],
        &[],
    );
    assert_eq!(text(apply(&cache, missing, 40, None)), KEY_NOT_FOUND);
    assert_eq!(digest(&cache, "t").unwrap().1.observations(), 6);
    assert_eq!(digest(&cache, "none"), None);

    // The script creates the digest on its first run and adds on every run.
    for (clock, samples) in [(50, ["1", "2"]), (60, ["3", "4"])] {
        let script = eval(ADD_ONCE_CREATED, &["once"], &samples);
        assert_eq!(text(apply(&cache, script, clock, None)), "+OK\r\n");
    }
    assert_eq!(
        digest(&cache, "once"),
        Some((None, built(5, &[1.0, 2.0, 3.0, 4.0])))
    );
}

#[test]
fn tdigest_add_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally and changes its digests in place.
    // The other is in the snapshot `Start` phase: every write works on a copy
    // of the digest, which has no spare room, and is recorded only if it
    // changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    // Each operation with its reply and whether it changes anything.
    let mut operations: Vec<(Operation, &str, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n", true),
        (
            command(&["TDIGEST.CREATE", "small", "COMPRESSION", "1"]),
            "+OK\r\n",
            true,
        ),
        (command(&["TDIGEST.CREATE", "default"]), "+OK\r\n", true),
        (add("text", &[1.0]), WRONG_TYPE, false),
        (add("none", &[1.0]), KEY_NOT_FOUND, false),
        (
            command(&["TDIGEST.ADD", "small", "1", "x"]),
            BAD_SAMPLE,
            false,
        ),
        (command(&["TDIGEST.ADD", "small", "inf"]), NOT_FINITE, false),
    ];
    // Enough samples for hundreds of compressions of the small digest and a
    // few of the default one, with many equal values among them.
    for round in 0..400_u32 {
        let samples: Vec<f64> = (0..7)
            .map(|at| f64::from((round * 7 + at) * 7919 % 257) / 4.0)
            .collect();
        operations.push((
            add("small", &samples[..1 + round as usize % 7]),
            "+OK\r\n",
            true,
        ));
        operations.push((add("default", &samples), "+OK\r\n", true));
        operations.push((
            eval(ADD_ONCE_CREATED, &["once"], &["2.5", &round.to_string()]),
            "+OK\r\n",
            true,
        ));
        if round % 50 == 0 {
            operations.push((
                command(&["TDIGEST.ADD", "default", "nan"]),
                BAD_SAMPLE,
                false,
            ));
        }
    }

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
        // A refused command leaves no record and takes no revision.
        assert_eq!(
            (queue.len(), revision) != before,
            changes,
            "operation {clock}: {reply}"
        );
    }
    // Every command that added samples is recorded as itself, those the
    // script sent included.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::TDigestAdd(_)))
        .count();
    assert_eq!(recorded, 3 * 400);

    for key in ["small", "default", "once"] {
        let (ttl, expected) = digest(&plain, key).unwrap();
        let (_, stored) = digest(&snapshotting, key).unwrap();
        assert_eq!(ttl, None, "{key}");
        assert_eq!(bytes(&stored), bytes(&expected), "{key}");
        assert!(expected.total_compressions() > 0, "{key}");
    }
    assert!(digest(&plain, "small").unwrap().1.total_compressions() > 100);
    assert_eq!(digest(&plain, "default").unwrap().1.observations(), 2_800);
    assert_eq!(digest(&plain, "once").unwrap().1.observations(), 800);
    assert_eq!(digest(&snapshotting, "none"), None);
}

#[tokio::test]
async fn tdigest_add_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    let samples =
        |from: u32, count: u32| -> Vec<f64> { (from..from + count).map(f64::from).collect() };
    // Before the scan: a digest that stays, one that is deleted during the
    // scan, and one that expires during it. Each has merged centroids and a
    // tail.
    for key in ["old", "gone", "brief"] {
        let create = command(&["TDIGEST.CREATE", key, "COMPRESSION", "1"]);
        assert_eq!(text(apply(&cache, create, tick(), None)), "+OK\r\n");
        let reply = apply(&cache, add(key, &samples(0, 20)), tick(), None);
        assert_eq!(text(reply), "+OK\r\n");
    }
    let expire = command(&["PEXPIRE", "brief", "30"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let script = |first: &str, second: &str| eval(ADD_ONCE_CREATED, &["once"], &[first, second]);
    let operations = [
        (add("old", &samples(20, 5)), true),
        (command(&["TDIGEST.CREATE", "fresh"]), true),
        (add("fresh", &[1.5, -2.5]), true),
        (command(&["TDIGEST.ADD", "fresh", "3", "oops"]), false),
        (add("absent", &[1.0]), false),
        // Enough to compress `old` several times.
        (add("old", &samples(25, 40)), true),
        (command(&["DEL", "fresh"]), true),
        (add("fresh", &[9.0]), false),
        (
            command(&["TDIGEST.CREATE", "fresh", "COMPRESSION", "2"]),
            true,
        ),
        (add("fresh", &samples(100, 30)), true),
        (command(&["DEL", "gone"]), true),
        (
            command(&["TDIGEST.CREATE", "gone", "COMPRESSION", "3"]),
            true,
        ),
        (add("gone", &[7.0, 7.0, 7.0]), true),
        (add("brief", &samples(20, 20)), true),
        (
            exec(&[
                &["TDIGEST.CREATE", "batch", "COMPRESSION", "1"],
                &["TDIGEST.ADD", "batch", "1", "2", "3"],
                &["TDIGEST.ADD", "batch", "4", "bad"],
                &["TDIGEST.ADD", "old", "-1"],
            ]),
            true,
        ),
        (script("10", "20"), true),
        (script("30", "40"), true),
        (add("old", &[1e6]), true),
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
    // `brief` has expired by now: there is no digest to add to until it is
    // created again.
    while tick() < 400 {}
    let before = (queue.len(), revision);
    let reply = apply(
        &cache,
        add("brief", &[1.0]),
        tick(),
        Some((&mut queue, &mut revision)),
    );
    assert_eq!(text(reply), KEY_NOT_FOUND);
    assert_eq!((queue.len(), revision), before);
    for operation in [command(&["TDIGEST.CREATE", "brief"]), add("brief", &[8.0])] {
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert_eq!(text(reply), "+OK\r\n");
        cuts.push(dump(&cache).await);
    }

    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::TDigestAdd(_)))
        .count();
    assert_eq!(recorded, 12);

    let keys = ["old", "gone", "brief", "fresh", "batch", "once", "absent"];
    let expected = keys.map(|key| digest(&cache, key));
    let old = [samples(0, 65), vec![-1.0, 1e6]].concat();
    assert_eq!(expected[0], Some((None, built(1, &old))));
    assert_eq!(expected[1], Some((None, built(3, &[7.0, 7.0, 7.0]))));
    assert_eq!(expected[2], Some((None, built(100, &[8.0]))));
    assert_eq!(expected[3], Some((None, built(2, &samples(100, 30)))));
    assert_eq!(expected[4], Some((None, built(1, &[1.0, 2.0, 3.0]))));
    assert_eq!(
        expected[5],
        Some((None, built(5, &[10.0, 20.0, 30.0, 40.0])))
    );
    assert_eq!(expected[6], None);
    assert!(expected[0].as_ref().unwrap().1.total_compressions() > 3);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        for (key, expected) in keys.iter().zip(&expected) {
            let actual = digest(&restored, key);
            assert_eq!(
                actual.as_ref().map(|(ttl, digest)| (*ttl, bytes(digest))),
                expected.as_ref().map(|(ttl, digest)| (*ttl, bytes(digest))),
                "{key}, scan after operation {cut}"
            );
        }
    }
}

#[tokio::test]
async fn tdigest_add_records_a_refused_sample_that_still_changed_the_digest() {
    // Two digests that already count `i64::MAX - 2` and `i64::MAX` samples.
    // `nearly` has one centroid. `full` has 15 of its 16 nodes in the tail,
    // so the next sample compresses it before it is refused.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let mut tail_weights = vec![1; 15];
    tail_weights[7] = i64::MAX - 14;
    for cache in [&plain, &snapshotting] {
        let nearly = RawDigest {
            compression: 100,
            min: 5.0,
            max: 5.0,
            merged_nodes: 1,
            total_compressions: 1,
            merged_weight: i64::MAX - 2,
            unmerged_weight: 0,
            means: vec![5.0],
            weights: vec![i64::MAX - 2],
        };
        store(cache, "nearly", &nearly);
        let full = RawDigest {
            compression: 1,
            min: 1.0,
            max: 15.0,
            merged_nodes: 0,
            total_compressions: 0,
            merged_weight: 0,
            unmerged_weight: i64::MAX,
            means: (1..=15).map(f64::from).collect(),
            weights: tail_weights.clone(),
        };
        store(cache, "full", &full);
    }
    let scan = dump(&snapshotting).await;
    let untouched = ["nearly", "full"].map(|key| digest(&plain, key).unwrap().1);

    // Each operation with whether it changes anything. All but the first are
    // refused with the same reply.
    let operations = [
        // Room for these two.
        (add("nearly", &[1.0, 2.0]), "+OK\r\n", true),
        // Nothing fits any more, and nothing is compressed on the way.
        (add("nearly", &[3.0]), OVERFLOW, false),
        // The sample is refused after the digest was compressed for it.
        (add("full", &[16.0]), OVERFLOW, true),
        // Now there is nothing left to compress either.
        (add("full", &[16.0]), OVERFLOW, false),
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
        assert_eq!(
            (queue.len(), revision) != before,
            changes,
            "operation {clock}: {reply}"
        );
    }
    assert_eq!(queue.len(), 2);

    let (_, nearly) = digest(&plain, "nearly").unwrap();
    assert_eq!((nearly.node_count(), nearly.observations()), (3, i64::MAX));
    let (_, full) = digest(&plain, "full").unwrap();
    assert_eq!(full.total_compressions(), 1);
    assert!(full.node_count() < 15);
    assert_eq!(full.observations(), i64::MAX);
    assert_ne!(bytes(&nearly), bytes(&untouched[0]));
    assert_ne!(bytes(&full), bytes(&untouched[1]));

    // The replica that was snapshotting and the one restored from its
    // snapshot hold what the plain replica holds.
    let restored = restore(&scan, &queue, clock).await;
    for key in ["nearly", "full"] {
        let expected = bytes(&digest(&plain, key).unwrap().1);
        for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
            assert_eq!(
                bytes(&digest(cache, key).unwrap().1),
                expected,
                "{key} on the {replica} replica"
            );
        }
    }
}

#[test]
fn tdigest_quantile_answers_from_the_stored_digest_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    // The example in the Redis documentation, with its replies.
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "1000"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let args = [
        "TDIGEST.ADD",
        "t",
        "1",
        "2",
        "2",
        "3",
        "3",
        "3",
        "4",
        "4",
        "4",
        "4",
        "5",
        "5",
        "5",
        "5",
        "5",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let (_, before) = digest(&cache, "t").unwrap();

    let args = [
        "TDIGEST.QUANTILE",
        "t",
        "0",
        "0.1",
        "0.2",
        "0.3",
        "0.4",
        "0.5",
        "0.6",
        "0.7",
        "0.8",
        "0.9",
        "1",
    ];
    let expected = ["1", "2", "3", "3", "4", "4", "4", "5", "5", "5", "5"];
    let reply = run(&cache, &args);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        doubles(&expected)
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        doubles3(&expected)
    );

    // Redis has compressed its digest by now. This one is as the log left
    // it: all 15 samples still wait in the tail.
    let (ttl, after) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(bytes(&after), bytes(&before));
    assert_eq!((after.node_count(), after.total_compressions()), (15, 0));

    // The values come in the order the fractions were asked, repeats too.
    let args = ["TDIGEST.QUANTILE", "t", "1", "0", "0.5", "0.5", "0.1"];
    assert_eq!(
        text(run(&cache, &args)),
        doubles(&["5", "1", "4", "4", "2"])
    );

    // Values that are not whole numbers.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "f"])), "+OK\r\n");
    let args = ["TDIGEST.ADD", "f", "2.25", "-1.5", "1e21"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let args = ["TDIGEST.QUANTILE", "f", "0", "0.5", "1"];
    assert_eq!(
        text(run(&cache, &args)),
        doubles(&["-1.5", "2.25", "1e+21"])
    );

    // An empty digest has no value to give; a single sample is every
    // quantile.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "e"])), "+OK\r\n");
    let reply = run(&cache, &["TDIGEST.QUANTILE", "e", "0", "0.5", "1"]);
    let nan = ["nan", "nan", "nan"];
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        doubles(&nan)
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        doubles3(&nan)
    );
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "e", "123"])), "+OK\r\n");
    let args = ["TDIGEST.QUANTILE", "e", "0", "0.5", "0.9", "1"];
    assert_eq!(text(run(&cache, &args)), doubles(&["123"; 4]));

    // A query does not touch the TTL either.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let (ttl, _) = digest(&cache, "t").unwrap();
    assert_eq!(
        text(run(&cache, &["TDIGEST.QUANTILE", "t", "0.5"])),
        doubles(&["4"])
    );
    let (kept, stored) = digest(&cache, "t").unwrap();
    assert!(ttl.is_some() && kept == ttl);
    assert_eq!(bytes(&stored), bytes(&before));
}

#[test]
fn tdigest_quantile_needs_a_digest_and_looks_at_the_key_before_the_fractions() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "t", "1", "2", "3"])),
        "+OK\r\n"
    );

    assert_eq!(
        text(run(&cache, &["TDIGEST.QUANTILE", "none", "0.5"])),
        KEY_NOT_FOUND
    );
    for key in ["text", "cuckoo"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.QUANTILE", key, "0.5"])),
            WRONG_TYPE,
            "{key}"
        );
    }

    // What is wrong with a fraction shows only when the key holds a digest,
    // and then nothing is answered, not even for the fractions before it.
    let bad_fractions = [
        (&["half"][..], BAD_QUANTILE),
        (&["0.1", "", "0.2"], BAD_QUANTILE),
        (&["0.1", "nan"], BAD_QUANTILE),
        (&["1.5"], QUANTILE_RANGE),
        (&["0.5", "-0.5"], QUANTILE_RANGE),
        (&["inf", "half"], QUANTILE_RANGE),
        (&["half", "inf"], BAD_QUANTILE),
    ];
    for (fractions, reply) in bad_fractions {
        for (key, expected) in [("t", reply), ("text", WRONG_TYPE), ("none", KEY_NOT_FOUND)] {
            let args = [&["TDIGEST.QUANTILE", key][..], fractions].concat();
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in ["t", "text", "none"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.QUANTILE", key])),
            QUANTILE_ARITY,
            "{key}"
        );
    }
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // A digest that has expired is a missing key, by the clock of the read.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let expiry = digest(&cache, "t").unwrap().0.unwrap();
    let args = ["TDIGEST.QUANTILE", "t", "0", "1"];
    assert_eq!(read_at(&cache, &args, expiry - 1), doubles(&["1", "3"]));
    assert_eq!(read_at(&cache, &args, expiry), KEY_NOT_FOUND);
}

#[test]
fn tdigest_quantile_leaves_replicas_identical_however_often_it_is_asked() {
    // Three replicas apply the same log. `quiet` serves no query. `busy` is
    // asked between all writes, as a leader is. `copying` is asked too and is
    // in the snapshot `Start` phase, where every write works on a copy.
    let quiet = MyCache::new(2).unwrap();
    let busy = MyCache::new(2).unwrap();
    let copying = MyCache::new(2).unwrap();
    let asked = [0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0];

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 0;
    let mut apply_everywhere = |operation: Operation| {
        clock += 1;
        for (cache, snapshotting) in [(&quiet, false), (&busy, false), (&copying, true)] {
            let snapshot = snapshotting.then_some((&mut queue, &mut revision));
            let reply = apply(cache, operation.clone(), clock, snapshot);
            assert_eq!(text(reply), "+OK\r\n");
        }
    };
    apply_everywhere(command(&["TDIGEST.CREATE", "t", "COMPRESSION", "20"]));

    let mut samples = Vec::new();
    for round in 0..900_u32 {
        // Batches of one to four samples with many equal values.
        let batch: Vec<f64> = (0..1 + round % 4)
            .map(|at| f64::from((round * 4 + at) * 7919 % 211) / 2.0)
            .collect();
        samples.extend_from_slice(&batch);
        apply_everywhere(add("t", &batch));

        // The answer is the one a digest that was never asked gives, and
        // asking again between the same two writes gives it again.
        if round % 3 != 0 {
            let expected = built(20, &samples).quantiles(&asked);
            for cache in [&busy, &copying] {
                assert_eq!(quantiles(cache, "t", &asked), expected, "round {round}");
                assert_eq!(quantiles(cache, "t", &asked), expected, "round {round}");
            }
        }
    }

    // All that asking left no trace in what the replicas hold.
    let expected = built(20, &samples);
    assert!(expected.total_compressions() > 15);
    for (replica, cache) in [("quiet", &quiet), ("busy", &busy), ("copying", &copying)] {
        let (_, stored) = digest(cache, "t").unwrap();
        assert_eq!(bytes(&stored), bytes(&expected), "{replica}");
    }

    // A digest that was asked since its last write keeps the centroids it
    // answered from, and MEMORY USAGE counts them until the next write.
    let usage = |cache: &MyCache| {
        let entry = cache.databases[0].mocha.get_entry("t".as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    let (asked_usage, plain_usage) = (usage(&busy), usage(&quiet));
    assert!(asked_usage > plain_usage, "{asked_usage} {plain_usage}");
    assert!(
        asked_usage < plain_usage + 130 * 16,
        "{asked_usage} {plain_usage}"
    );
    apply_everywhere(add("t", &[1.0]));
    assert_eq!(usage(&busy), usage(&quiet));
    // Only the writes were recorded for the snapshot: the creation and every
    // command that added samples.
    assert_eq!(queue.len(), 902);
}

/// Adds the median and the maximum of the digest to it and keeps both in a
/// string: writes that depend on what a query answered.
const ADD_MEDIAN_PLUS_MAX: &str = "local q = redis.call('TDIGEST.QUANTILE', KEYS[1], 0.5, 1) \
                                   redis.call('TDIGEST.ADD', KEYS[1], q[1] + q[2]) \
                                   redis.call('SET', KEYS[2], q[1] .. ':' .. q[2]) \
                                   return q";

#[test]
fn tdigest_quantile_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["TDIGEST.CREATE", "t"],
        &["TDIGEST.QUANTILE", "t", "0.5"],
        &["TDIGEST.ADD", "t", "30", "10", "20"],
        &["TDIGEST.QUANTILE", "t", "0", "0.5", "1"],
        &["TDIGEST.ADD", "t", "40"],
        &["TDIGEST.QUANTILE", "t", "1"],
        &["TDIGEST.QUANTILE", "none", "0.5"],
        &["TDIGEST.QUANTILE", "t", "1.5"],
        &["TDIGEST.QUANTILE", "t", "x"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        format!(
            "*9\r\n+OK\r\n{}+OK\r\n{}+OK\r\n{}{KEY_NOT_FOUND}{QUANTILE_RANGE}{BAD_QUANTILE}",
            doubles(&["nan"]),
            doubles(&["10", "20", "30"]),
            doubles(&["40"]),
        )
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        format!(
            "*9\r\n+OK\r\n{}+OK\r\n{}+OK\r\n{}{KEY_NOT_FOUND}{QUANTILE_RANGE}{BAD_QUANTILE}",
            doubles3(&["nan"]),
            doubles3(&["10", "20", "30"]),
            doubles3(&["40"]),
        )
    );
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, 40.0])))
    );

    // A script gets the values as it gets them from Redis, bulk strings, and
    // can go on to write what it read.
    let script = eval(ADD_MEDIAN_PLUS_MAX, &["t", "seen"], &[]);
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        doubles(&["30", "40"])
    );
    assert_eq!(text(run(&cache, &["GET", "seen"])), "$5\r\n30:40\r\n");
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, 40.0, 70.0])))
    );

    let out_of_range = eval(
        "return redis.pcall('TDIGEST.QUANTILE', KEYS[1], 2)",
        &["t"],
        &[],
    );
    assert_eq!(text(apply(&cache, out_of_range, 30, None)), QUANTILE_RANGE);
    let missing = eval(
        "return redis.pcall('TDIGEST.QUANTILE', KEYS[1], 0.5)",
        &["none"],
        &[],
    );
    assert_eq!(text(apply(&cache, missing, 40, None)), KEY_NOT_FOUND);
}

#[tokio::test]
async fn tdigest_quantile_answers_the_same_on_every_replica_when_a_script_writes_it_back() {
    // The script reads quantiles and adds a sample computed from them, so a
    // replica that read differently would hold a different digest from then
    // on. One replica is in the snapshot `Start` phase, and a third is
    // restored from that snapshot.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let create = command(&["TDIGEST.CREATE", "t", "COMPRESSION", "5"]);
    for cache in [&plain, &snapshotting] {
        assert_eq!(text(apply(cache, create.clone(), 1, None)), "+OK\r\n");
        assert_eq!(
            text(apply(cache, add("t", &[1.0, 2.0, 3.0]), 2, None)),
            "+OK\r\n"
        );
    }
    let scan = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 2;
    for round in 0..300_u32 {
        let operations = [
            add("t", &[f64::from(round * 31 % 53), f64::from(round % 7)]),
            eval(ADD_MEDIAN_PLUS_MAX, &["t", "seen"], &[]),
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            assert!(!expected.starts_with('-'), "{expected}");
            // The plain replica also serves lease reads now and then.
            if round % 5 == 0 {
                quantiles(&plain, "t", &[0.5]);
            }
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
        }
    }

    let restored = restore(&scan, &queue, clock).await;
    let (_, expected) = digest(&plain, "t").unwrap();
    assert_eq!(expected.observations(), 3 + 300 * 3);
    assert!(expected.total_compressions() > 20);
    let seen = text(run(&plain, &["GET", "seen"]));
    for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
        let (_, stored) = digest(cache, "t").unwrap();
        assert_eq!(bytes(&stored), bytes(&expected), "{replica}");
        assert_eq!(text(run(cache, &["GET", "seen"])), seen, "{replica}");
    }
}

#[test]
fn tdigest_quantile_never_observes_a_write_in_progress() {
    // A compression sorts and rewrites the node arrays, and the first query
    // after a write builds the centroids it reads while other queries wait
    // for them. A lease read runs beside the apply thread and must see the
    // digest only before or after a write, as it would in Redis.
    let cache = MyCache::new(2).unwrap();
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "10"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "t", "0"])), "+OK\r\n");

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut largest = 0.0;
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let values = quantiles(&cache, "t", &[0.0, 0.25, 0.5, 0.75, 1.0]);
                    // The samples are 0, 1, 2, ... in this order: the minimum
                    // never moves, the maximum only grows, and the values in
                    // between are in order.
                    assert_eq!(values[0], 0.0);
                    assert!(
                        values.windows(2).all(|pair| pair[0] <= pair[1]),
                        "{values:?}"
                    );
                    assert!(values[4] >= largest, "{values:?} after {largest}");
                    assert_eq!(values[4].fract(), 0.0);
                    largest = values[4];
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where a write
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 1..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let reply = apply(
                &cache,
                add("t", &[f64::from(step)]),
                u64::from(step),
                snapshot,
            );
            assert_eq!(text(reply), "+OK\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });

    let samples: Vec<f64> = (0..=6_000).map(f64::from).collect();
    let expected = built(10, &samples);
    assert_eq!(bytes(&digest(&cache, "t").unwrap().1), bytes(&expected));
    assert_eq!(
        quantiles(&cache, "t", &[0.0, 0.5, 1.0]),
        expected.quantiles(&[0.0, 0.5, 1.0])
    );
}

#[test]
fn tdigest_merge_builds_the_destination_and_leaves_the_sources_as_they_are() {
    let cache = MyCache::new(2).unwrap();
    // The example in the Redis documentation.
    for (key, samples) in [("m1", ["10", "20"]), ("m2", ["30", "40"])] {
        assert_eq!(text(run(&cache, &["TDIGEST.CREATE", key])), "+OK\r\n");
        let args = ["TDIGEST.ADD", key, samples[0], samples[1]];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    }
    let sources = [stored(&cache, "m1"), stored(&cache, "m2")];
    let reply = run(&cache, &["TDIGEST.MERGE", "m", "2", "m1", "m2"]);
    assert_eq!(reply.encode_proto(2), b"+OK\r\n");
    assert_eq!(reply.encode_proto(3), b"+OK\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "m"])), "+TDIS-TYPE\r\n");
    let args = ["TDIGEST.QUANTILE", "m", "0", "0.25", "0.5", "0.75", "1"];
    assert_eq!(
        text(run(&cache, &args)),
        doubles(&["10", "20", "30", "40", "40"])
    );
    let (ttl, destination) = digest(&cache, "m").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(
        bytes(&destination),
        bytes(&merged(None, &[&sources[0], &sources[1]], None, false))
    );
    assert_eq!(
        (destination.compression(), destination.observations()),
        (100, 4)
    );

    // Redis has compressed both sources by now. Here they are as the log
    // left them, two samples each still waiting in the tail.
    for (key, before) in ["m1", "m2"].into_iter().zip(&sources) {
        let after = stored(&cache, key);
        assert_eq!(bytes(&after), bytes(before), "{key}");
        assert_eq!((after.node_count(), after.total_compressions()), (2, 0));
    }

    // `test_tdigest_merge` of RedisBloom: the samples add up.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "to"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "from"])), "+OK\r\n");
    assert_eq!(
        text(apply(&cache, add("from", &[1.0; 100]), 1, None)),
        "+OK\r\n"
    );
    assert_eq!(
        text(apply(&cache, add("to", &[1.0; 1000]), 2, None)),
        "+OK\r\n"
    );
    let before = [stored(&cache, "to"), stored(&cache, "from")];
    assert_eq!(
        text(run(&cache, &["TDIGEST.MERGE", "to", "1", "from"])),
        "+OK\r\n"
    );
    let to = stored(&cache, "to");
    assert_eq!(to.observations(), 1100);
    assert_eq!(
        bytes(&to),
        bytes(&merged(Some(&before[0]), &[&before[1]], None, false))
    );
    assert_eq!(bytes(&stored(&cache, "from")), bytes(&before[1]));

    // And the compression it settles on, from the same test.
    for (key, compression) in [("to-1", "55"), ("from-1", "100"), ("from-2", "200")] {
        let args = ["TDIGEST.CREATE", key, "COMPRESSION", compression];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    }
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "from-1", "1"])),
        "+OK\r\n"
    );
    assert_eq!(
        text(apply(&cache, add("from-2", &[1.0; 10]), 3, None)),
        "+OK\r\n"
    );
    let shape = |key: &str| {
        let digest = stored(&cache, key);
        (digest.compression(), digest.observations())
    };
    // A new destination takes the largest compression among the sources.
    let args = ["TDIGEST.MERGE", "new", "2", "from-1", "from-2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("new"), (200, 11));
    // An existing one keeps its own.
    let args = ["TDIGEST.MERGE", "to-1", "2", "from-1", "from-2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("to-1"), (55, 11));
    // COMPRESSION decides for a new destination and for an existing one,
    // which keeps its samples.
    let args = [
        "TDIGEST.MERGE",
        "to-50",
        "2",
        "from-1",
        "from-2",
        "COMPRESSION",
        "50",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("to-50"), (50, 11));
    let args = [
        "TDIGEST.MERGE",
        "to-50",
        "2",
        "from-1",
        "from-2",
        "compression",
        "500",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("to-50"), (500, 22));
    // OVERRIDE drops what the destination held, its compression included.
    let args = [
        "TDIGEST.MERGE",
        "to-50",
        "2",
        "from-1",
        "from-2",
        "OVERRIDE",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("to-50"), (200, 11));
    let args = [
        "TDIGEST.MERGE",
        "to-50",
        "1",
        "from-1",
        "override",
        "COMPRESSION",
        "7",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(shape("to-50"), (7, 1));
}

#[test]
fn tdigest_merge_looks_at_the_destination_then_the_arguments_then_the_sources() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    for key in ["t", "a", "b"] {
        assert_eq!(text(run(&cache, &["TDIGEST.CREATE", key])), "+OK\r\n");
        assert_eq!(
            text(run(&cache, &["TDIGEST.ADD", key, "1", "2"])),
            "+OK\r\n"
        );
    }
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let before = digest(&cache, "t");

    // Only the argument count comes before the destination.
    for key in ["t", "text", "none"] {
        for args in [&["TDIGEST.MERGE", key][..], &["TDIGEST.MERGE", key, "1"]] {
            assert_eq!(text(run(&cache, args)), MERGE_ARITY, "{args:?}");
        }
    }
    // A destination of another type is refused whatever follows it. What is
    // wrong with the arguments shows for a destination that is free or holds
    // a digest.
    let bad_arguments = [
        (&["x", "a"][..], BAD_NUMKEYS),
        (&["0", "a"], NUMKEYS_NOT_POSITIVE),
        (&["-1", "a"], NUMKEYS_NOT_POSITIVE),
        (&["2", "a"], MERGE_ARITY),
        (&["1", "a", "extra-arg"], WRONG_KEYWORD),
        (&["1", "a", "bad_keyword", "500"], WRONG_KEYWORD),
        (&["1", "a", "COMPRESSION"], MERGE_ARITY),
        (&["1", "a", "COMPRESSION", "a"], BAD_COMPRESSION),
        (
            &["1", "a", "COMPRESSION", "10000000000000000000"],
            BAD_COMPRESSION,
        ),
        (&["1", "a", "COMPRESSION", "0"], NOT_POSITIVE),
        // The arguments are judged before the sources are looked at.
        (&["1", "none", "COMPRESSION", "0"], NOT_POSITIVE),
        (&["x", "text"], BAD_NUMKEYS),
    ];
    for (arguments, reply) in bad_arguments {
        for (key, expected) in [("t", reply), ("free", reply), ("text", WRONG_TYPE)] {
            let args = [&["TDIGEST.MERGE", key][..], arguments].concat();
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }

    // Every source must hold a digest, and the first that does not decides.
    let bad_sources = [
        (&["1", "none"][..], KEY_NOT_FOUND),
        (&["1", "text"], WRONG_TYPE),
        (&["2", "a", "cuckoo"], WRONG_TYPE),
        (&["3", "a", "none", "text"], KEY_NOT_FOUND),
        (&["3", "a", "text", "none"], WRONG_TYPE),
        (&["2", "none", "b", "OVERRIDE"], KEY_NOT_FOUND),
        // A compression no digest can have is noticed after the sources.
        (&["1", "none", "COMPRESSION", "357913940"], KEY_NOT_FOUND),
        (
            &["1", "a", "COMPRESSION", "357913940"],
            DESTINATION_ALLOCATION_FAILED,
        ),
        (
            &["2", "a", "b", "COMPRESSION", "9223372036854775807"],
            DESTINATION_ALLOCATION_FAILED,
        ),
    ];
    for (arguments, reply) in bad_sources {
        for (key, expected) in [("t", reply), ("free", reply), ("text", WRONG_TYPE)] {
            let args = [&["TDIGEST.MERGE", key][..], arguments].concat();
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // A destination that does not exist cannot be its own source
    // (`test_negative_tdigest_merge_crashes`).
    let args = [
        "TDIGEST.MERGE",
        "z",
        "5",
        "z",
        "z",
        "z",
        "z",
        "z",
        "COMPRESSION",
        "3",
    ];
    assert_eq!(text(run(&cache, &args)), KEY_NOT_FOUND);

    // Nothing was written by any of this.
    assert_eq!(digest(&cache, "t"), before);
    for key in ["free", "none", "z"] {
        assert_eq!(digest(&cache, key), None, "{key}");
    }
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // The largest compression a digest can have is accepted.
    let args = [
        "TDIGEST.MERGE",
        "free",
        "1",
        "a",
        "COMPRESSION",
        "357913939",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(stored(&cache, "free").compression(), 357_913_939);

    // A source that has expired is a missing key.
    assert_eq!(text(run(&cache, &["PEXPIRE", "b", "100000"])), ":1\r\n");
    let expiry = digest(&cache, "b").unwrap().0.unwrap();
    let merge = || command(&["TDIGEST.MERGE", "late", "2", "a", "b"]);
    assert_eq!(text(apply(&cache, merge(), expiry - 1, None)), "+OK\r\n");
    assert_eq!(stored(&cache, "late").observations(), 4);
    assert_eq!(text(apply(&cache, merge(), expiry, None)), KEY_NOT_FOUND);
    assert_eq!(stored(&cache, "late").observations(), 4);
}

#[test]
fn tdigest_merge_replaces_the_destination_and_drops_its_ttl() {
    let cache = MyCache::new(2).unwrap();
    let samples = |from: u32, count: u32| -> Vec<f64> {
        (from..from + count)
            .map(|at| f64::from(at * 37 % 101))
            .collect()
    };
    for (key, compression) in [("t", "5"), ("s", "20")] {
        let args = ["TDIGEST.CREATE", key, "COMPRESSION", compression];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    }
    assert_eq!(
        text(apply(&cache, add("t", &samples(0, 60)), 1, None)),
        "+OK\r\n"
    );
    assert_eq!(
        text(apply(&cache, add("s", &samples(60, 150)), 2, None)),
        "+OK\r\n"
    );
    for key in ["t", "s"] {
        assert_eq!(text(run(&cache, &["PEXPIRE", key, "100000"])), ":1\r\n");
    }
    let (t, s) = (stored(&cache, "t"), stored(&cache, "s"));
    let source_ttl = digest(&cache, "s").unwrap().0;
    assert!(source_ttl.is_some());

    // The destination is merged in first and keeps its compression, but the
    // key is stored anew, without the TTL it had. The source keeps its own.
    assert_eq!(
        text(run(&cache, &["TDIGEST.MERGE", "t", "1", "s"])),
        "+OK\r\n"
    );
    let (ttl, first) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(bytes(&first), bytes(&merged(Some(&t), &[&s], None, false)));
    assert_eq!((first.compression(), first.observations()), (5, 210));
    assert_eq!(digest(&cache, "s"), Some((source_ttl, s.clone())));

    // The destination among its own sources: taken in first, like every
    // destination that is kept, and then once for each time it is named.
    assert_eq!(
        text(run(&cache, &["TDIGEST.MERGE", "t", "3", "t", "s", "t"])),
        "+OK\r\n"
    );
    let second = stored(&cache, "t");
    assert_eq!(
        bytes(&second),
        bytes(&merged(Some(&first), &[&first, &s, &first], None, false))
    );
    assert_eq!(second.observations(), 3 * 210 + 150);

    // With OVERRIDE it is one of the sources and nothing more.
    assert_eq!(
        text(run(
            &cache,
            &["TDIGEST.MERGE", "t", "2", "s", "t", "OVERRIDE"]
        )),
        "+OK\r\n"
    );
    let third = stored(&cache, "t");
    assert_eq!(
        bytes(&third),
        bytes(&merged(None, &[&s, &second], None, false))
    );
    assert_eq!((third.compression(), third.observations()), (20, 150 + 780));

    // A destination that has expired is a new one: nothing of it is merged
    // in, and its compression does not count.
    assert_eq!(
        text(run(
            &cache,
            &["TDIGEST.CREATE", "brief", "COMPRESSION", "9"]
        )),
        "+OK\r\n"
    );
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "brief", "5"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "brief", "50"])), ":1\r\n");
    let expiry = digest(&cache, "brief").unwrap().0.unwrap();
    let merge = command(&["TDIGEST.MERGE", "brief", "1", "s"]);
    assert_eq!(text(apply(&cache, merge, expiry, None)), "+OK\r\n");
    assert_eq!(
        digest(&cache, "brief"),
        Some((None, merged(None, &[&s], None, false)))
    );
    assert_eq!(stored(&cache, "brief").compression(), 20);
}

#[test]
fn tdigest_merge_does_not_compress_what_later_writes_build_on() {
    // Two replicas apply the same log, which merges from `a` and `b` again
    // and again while they keep taking samples. `asked` also serves queries
    // on every key in between. In Redis each merge would compress `a` and
    // `b`; here they must go on as if they had never been merged from.
    let quiet = MyCache::new(2).unwrap();
    let asked = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut everywhere = |operation: Operation, expected: &str| {
        clock += 1;
        for cache in [&quiet, &asked] {
            let reply = text(apply(cache, operation.clone(), clock, None));
            assert_eq!(reply, expected, "operation {clock}");
        }
    };
    for (key, compression) in [("a", "20"), ("b", "50")] {
        let create = command(&["TDIGEST.CREATE", key, "COMPRESSION", compression]);
        everywhere(create, "+OK\r\n");
    }

    let (mut a, mut b) = (Vec::new(), Vec::new());
    let mut destination: Option<TDigest> = None;
    for round in 0..240_u32 {
        let batch: Vec<f64> = (0..3)
            .map(|at| f64::from((round * 3 + at) * 7919 % 409) / 4.0)
            .collect();
        a.extend_from_slice(&batch[..2]);
        b.extend_from_slice(&batch[1..]);
        everywhere(add("a", &batch[..2]), "+OK\r\n");
        everywhere(add("b", &batch[1..]), "+OK\r\n");

        // What the sources hold is what their samples alone built.
        let (from_a, from_b) = (built(20, &a), built(50, &b));
        let (arguments, expected): (&[&str], TDigest) = match round % 4 {
            0 => (
                &["2", "a", "b"],
                merged(destination.as_ref(), &[&from_a, &from_b], None, false),
            ),
            1 => (
                &["1", "a", "COMPRESSION", "30"],
                merged(destination.as_ref(), &[&from_a], Some(30), false),
            ),
            2 => (
                &["3", "b", "a", "b"],
                merged(
                    destination.as_ref(),
                    &[&from_b, &from_a, &from_b],
                    None,
                    false,
                ),
            ),
            _ => (
                &["2", "b", "a", "OVERRIDE"],
                merged(destination.as_ref(), &[&from_b, &from_a], None, true),
            ),
        };
        let args = [&["TDIGEST.MERGE", "to"][..], arguments].concat();
        everywhere(command(&args), "+OK\r\n");
        for cache in [&quiet, &asked] {
            assert_eq!(
                bytes(&stored(cache, "to")),
                bytes(&expected),
                "round {round}"
            );
            assert_eq!(bytes(&stored(cache, "a")), bytes(&from_a), "round {round}");
            assert_eq!(bytes(&stored(cache, "b")), bytes(&from_b), "round {round}");
        }
        if round % 3 == 0 {
            for key in ["a", "b", "to"] {
                quantiles(&asked, key, &[0.1, 0.5, 0.9]);
            }
        }
        destination = Some(expected);
    }
    assert!(stored(&quiet, "a").total_compressions() > 3);
    assert!(stored(&quiet, "b").total_compressions() > 0);

    // A digest that was merged from keeps the centroids that were read, as
    // one that was asked does, until its next write. MEMORY USAGE shows them.
    let usage = |cache: &MyCache, key: &str| {
        let entry = cache.databases[0].mocha.get_entry(key.as_bytes()).unwrap();
        entry.value.data.estimated_memory_usage(0)
    };
    let nodes = stored(&quiet, "a").estimated_heap_usage();
    let with_centroids = usage(&quiet, "a");
    everywhere(add("a", &[1.0]), "+OK\r\n");
    let without = usage(&quiet, "a");
    assert!(with_centroids > without, "{with_centroids} {without}");
    assert!(nodes <= 130 * 16, "{nodes}");
}

#[test]
fn tdigest_merge_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["TDIGEST.CREATE", "a"],
        &["TDIGEST.MERGE", "m", "1", "a"],
        &["TDIGEST.ADD", "a", "3", "1", "2"],
        &["TDIGEST.MERGE", "m", "2", "a", "a"],
        &["TDIGEST.QUANTILE", "m", "0", "1"],
        &["TDIGEST.MERGE", "m", "1", "none"],
        &["TDIGEST.MERGE", "text", "1", "a"],
        &["TDIGEST.MERGE", "m", "1", "a", "COMPRESSION", "x"],
        &["TDIGEST.MERGE", "a", "1", "m", "OVERRIDE"],
        &["TDIGEST.QUANTILE", "a", "0.5"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        text(reply),
        format!(
            "*10\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n{}{KEY_NOT_FOUND}{WRONG_TYPE}{BAD_COMPRESSION}+OK\r\n{}",
            doubles(&["1", "3"]),
            doubles(&["2"]),
        )
    );
    let a = built(100, &[3.0, 1.0, 2.0]);
    let m = merged(Some(&empty(100)), &[&a, &a], None, false);
    assert_eq!(digest(&cache, "m"), Some((None, m.clone())));
    assert_eq!(
        digest(&cache, "a"),
        Some((None, merged(None, &[&m], None, false)))
    );
    assert_eq!(stored(&cache, "a").observations(), 6);

    // A script can merge and go on with what the merged digest answers.
    let script = eval(
        "redis.call('TDIGEST.MERGE', KEYS[1], 2, KEYS[2], KEYS[3], 'COMPRESSION', 40) \
         local q = redis.call('TDIGEST.QUANTILE', KEYS[1], 1) \
         redis.call('TDIGEST.ADD', KEYS[2], q[1] * 2) \
         return q",
        &["lua", "a", "m"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), doubles(&["3"]));
    assert_eq!(
        digest(&cache, "lua"),
        Some((
            None,
            merged(None, &[&stored(&cache, "m"), &m], Some(40), false)
        ))
    );
    assert_eq!(stored(&cache, "a").observations(), 7);
    let missing = eval(
        "return redis.pcall('TDIGEST.MERGE', KEYS[1], 1, KEYS[2])",
        &["lua", "none"],
        &[],
    );
    assert_eq!(text(apply(&cache, missing, 30, None)), KEY_NOT_FOUND);
    let options = eval(
        "return redis.pcall('TDIGEST.MERGE', KEYS[1], 1, KEYS[2], 'SIZE', 5)",
        &["lua", "a"],
        &[],
    );
    assert_eq!(text(apply(&cache, options, 40, None)), WRONG_KEYWORD);
}

#[test]
fn tdigest_merge_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally. The other is in the snapshot
    // `Start` phase, where the merged digest is recorded as the value the
    // destination gets, so that replaying the record needs no source.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    // Each operation with its reply and whether it changes anything.
    let mut operations: Vec<(Operation, &str, bool)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n", true),
        (
            command(&["TDIGEST.CREATE", "a", "COMPRESSION", "10"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["TDIGEST.CREATE", "b", "COMPRESSION", "25"]),
            "+OK\r\n",
            true,
        ),
        (
            command(&["TDIGEST.MERGE", "to", "1", "none"]),
            KEY_NOT_FOUND,
            false,
        ),
        (
            command(&["TDIGEST.MERGE", "text", "1", "a"]),
            WRONG_TYPE,
            false,
        ),
        (
            command(&["TDIGEST.MERGE", "to", "1", "a", "SIZE", "5"]),
            WRONG_KEYWORD,
            false,
        ),
    ];
    for round in 0..150_u32 {
        let batch: Vec<f64> = (0..4)
            .map(|at| f64::from((round * 4 + at) * 7919 % 307) / 2.0)
            .collect();
        operations.push((add("a", &batch), "+OK\r\n", true));
        operations.push((add("b", &batch[1..]), "+OK\r\n", true));
        let merge: &[&str] = match round % 5 {
            0 => &["TDIGEST.MERGE", "to", "2", "a", "b"],
            1 => &["TDIGEST.MERGE", "to", "2", "to", "a"],
            2 => &["TDIGEST.MERGE", "to", "1", "b", "COMPRESSION", "15"],
            3 => &["TDIGEST.MERGE", "a", "1", "b"],
            _ => &["TDIGEST.MERGE", "to", "3", "b", "a", "b", "OVERRIDE"],
        };
        operations.push((command(merge), "+OK\r\n", true));
        if round % 20 == 0 {
            operations.push((
                command(&["TDIGEST.MERGE", "to", "2", "a", "text"]),
                WRONG_TYPE,
                false,
            ));
        }
    }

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
        // A refused merge leaves no record and takes no revision.
        assert_eq!(
            (queue.len(), revision) != before,
            changes,
            "operation {clock}: {reply}"
        );
    }
    // Every merge is recorded as the digest it stored, not as itself.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::Insert(_)))
        .count();
    assert_eq!(recorded, 150);

    for key in ["a", "b", "to"] {
        let expected = stored(&plain, key);
        assert_eq!(
            bytes(&stored(&snapshotting, key)),
            bytes(&expected),
            "{key}"
        );
        assert!(expected.total_compressions() > 0, "{key}");
    }
}

#[tokio::test]
async fn tdigest_merge_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    let samples =
        |from: u32, count: u32| -> Vec<f64> { (from..from + count).map(f64::from).collect() };
    // Before the scan: two sources, a destination that stays, one that is
    // deleted during the scan, and one that expires during it.
    for (key, from) in [
        ("a", 0),
        ("b", 100),
        ("old", 200),
        ("gone", 300),
        ("brief", 400),
    ] {
        let create = command(&["TDIGEST.CREATE", key, "COMPRESSION", "2"]);
        assert_eq!(text(apply(&cache, create, tick(), None)), "+OK\r\n");
        let reply = apply(&cache, add(key, &samples(from, 30)), tick(), None);
        assert_eq!(text(reply), "+OK\r\n");
    }
    let expire = command(&["PEXPIRE", "brief", "40"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let operations = [
        (command(&["TDIGEST.MERGE", "old", "1", "a"]), true),
        (command(&["TDIGEST.MERGE", "fresh", "2", "a", "b"]), true),
        (add("a", &samples(30, 25)), true),
        (
            command(&["TDIGEST.MERGE", "fresh", "2", "fresh", "a"]),
            true,
        ),
        (command(&["TDIGEST.MERGE", "fresh", "1", "absent"]), false),
        (
            command(&["TDIGEST.MERGE", "old", "1", "a", "SIZE", "3"]),
            false,
        ),
        (command(&["DEL", "gone"]), true),
        (command(&["TDIGEST.MERGE", "gone", "1", "gone"]), false),
        (
            command(&["TDIGEST.MERGE", "gone", "2", "b", "a", "COMPRESSION", "4"]),
            true,
        ),
        (command(&["TDIGEST.MERGE", "brief", "1", "b"]), true),
        (add("b", &samples(130, 40)), true),
        (command(&["DEL", "fresh"]), true),
        (
            command(&["TDIGEST.MERGE", "fresh", "3", "b", "old", "b", "OVERRIDE"]),
            true,
        ),
        (
            exec(&[
                &["TDIGEST.MERGE", "batch", "1", "a"],
                &["TDIGEST.ADD", "batch", "-1"],
                &["TDIGEST.MERGE", "batch", "1", "absent"],
                &["TDIGEST.MERGE", "old", "2", "batch", "b"],
            ]),
            true,
        ),
        (command(&["TDIGEST.MERGE", "a", "1", "b"]), true),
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
    // The merge into `brief` dropped its TTL, so it is still there long
    // after it would have expired, and can be merged into again.
    while tick() < 400 {}
    let merge = command(&["TDIGEST.MERGE", "brief", "1", "a"]);
    let reply = apply(&cache, merge, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    cuts.push(dump(&cache).await);

    let keys = ["a", "b", "old", "gone", "brief", "fresh", "batch", "absent"];
    let expected = keys.map(|key| digest(&cache, key));
    assert!(
        expected[..7]
            .iter()
            .all(|entry| matches!(entry, Some((None, _))))
    );
    assert_eq!(expected[7], None);
    let observations = |at: usize| expected[at].as_ref().unwrap().1.observations();
    // `brief`: its 30 samples, 70 of `b`, then `a` after it took in `b`.
    assert_eq!(observations(4), 30 + 30 + 55 + 70);
    assert_eq!(expected[3].as_ref().unwrap().1.compression(), 4);
    assert_eq!(observations(3), 30 + 55);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        for (key, expected) in keys.iter().zip(&expected) {
            let actual = digest(&restored, key);
            assert_eq!(
                actual.as_ref().map(|(ttl, digest)| (*ttl, bytes(digest))),
                expected.as_ref().map(|(ttl, digest)| (*ttl, bytes(digest))),
                "{key}, scan after operation {cut}"
            );
        }
    }
}

#[test]
fn tdigest_merge_is_refused_whole_when_the_samples_can_no_longer_be_counted() {
    // `test_negative_tdigest_merge_crashes_recursive` of RedisBloom: merge z
    // 5 x y x y x, then z into itself five times over, again and again.
    // Every round multiplies the samples by six until `i64::MAX` is passed.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 0;
    let mut everywhere = |operation: Operation| -> (String, bool) {
        clock += 1;
        let expected = text(apply(&plain, operation.clone(), clock, None));
        let before = (queue.len(), revision);
        let snapshot = Some((&mut queue, &mut revision));
        let reply = text(apply(&snapshotting, operation, clock, snapshot));
        assert_eq!(reply, expected);
        (reply, (queue.len(), revision) != before)
    };
    for (key, from) in [("x", 1), ("y", 101)] {
        let create = command(&["TDIGEST.CREATE", key, "COMPRESSION", "1000"]);
        assert_eq!(everywhere(create).0, "+OK\r\n");
        let samples: Vec<f64> = (from..from + 20).map(f64::from).collect();
        assert_eq!(everywhere(add(key, &samples)).0, "+OK\r\n");
    }

    let mut rounds = 0;
    let before = loop {
        let grow = command(&["TDIGEST.MERGE", "z", "5", "x", "y", "x", "y", "x"]);
        assert_eq!(everywhere(grow), ("+OK\r\n".to_string(), true));
        let before = digest(&plain, "z");
        let sixfold = command(&["TDIGEST.MERGE", "z", "5", "z", "z", "z", "z", "z"]);
        match everywhere(sixfold) {
            (reply, true) if reply == "+OK\r\n" => rounds += 1,
            // The merge that does not fit is refused and recorded nowhere.
            refused => {
                assert_eq!(refused, (OVERFLOW.to_string(), false));
                break before;
            }
        }
    };
    assert_eq!(rounds, 21);

    // Part of the new digest was built when the merge was given up, but the
    // destination still holds the old one, every bit of it. (Redis has
    // compressed it by then, as it compresses every digest it merges from.)
    assert_eq!(digest(&plain, "z"), before);
    let z = stored(&plain, "z");
    assert_eq!(z.observations(), 2_632_434_076_845_342_740);
    assert!(z.observations().checked_mul(6).is_none());
    assert_eq!(bytes(&stored(&snapshotting, "z")), bytes(&z));
    assert_eq!(quantiles(&plain, "z", &[0.0, 1.0]), [1.0, 120.0]);

    // What does fit is still merged. Weights this large are rounded when a
    // digest is compressed, as in Redis, so the count is close to twice the
    // old one, not exactly that.
    let x = stored(&plain, "x");
    let small = command(&["TDIGEST.MERGE", "z", "2", "z", "x"]);
    assert_eq!(everywhere(small), ("+OK\r\n".to_string(), true));
    let doubled = stored(&plain, "z");
    assert_eq!(
        bytes(&doubled),
        bytes(&merged(Some(&z), &[&z, &x], None, false))
    );
    assert_eq!(bytes(&stored(&snapshotting, "z")), bytes(&doubled));
    let exact = 2 * i128::from(z.observations()) + 20;
    assert!((i128::from(doubled.observations()) - exact).abs() < 4096);
}

#[test]
fn tdigest_merge_never_shows_a_destination_half_built() {
    // A merge builds a new digest from many centroids, compressing it on the
    // way, and only then stores it. A lease read runs beside the apply thread
    // and must see the destination before or after a merge, never in between,
    // and the sources untouched.
    let cache = MyCache::new(2).unwrap();
    for key in ["a", "b"] {
        let args = ["TDIGEST.CREATE", key, "COMPRESSION", "10"];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    }
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "a", "0"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "b", "0"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.MERGE", "to", "2", "a", "b"])),
        "+OK\r\n"
    );

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut largest = 0.0;
                loop {
                    let finished = done.load(Ordering::Acquire);
                    // The samples are 0, 1, 2, ... and every merge takes in
                    // all of them so far: the minimum never moves, the
                    // maximum only grows, and the values between are in
                    // order.
                    let values = quantiles(&cache, "to", &[0.0, 0.25, 0.5, 0.75, 1.0]);
                    assert_eq!(values[0], 0.0);
                    assert!(
                        values.windows(2).all(|pair| pair[0] <= pair[1]),
                        "{values:?}"
                    );
                    assert!(values[4] >= largest, "{values:?} after {largest}");
                    assert_eq!(values[4].fract(), 0.0);
                    largest = values[4];
                    for key in ["a", "b"] {
                        let values = quantiles(&cache, key, &[0.0, 1.0]);
                        assert_eq!(values[0], 0.0);
                        assert_eq!(values[1].fract(), 0.0);
                    }
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase.
        let mut queue = Vec::new();
        let mut revision = 0;
        let mut clock = 0;
        for step in 1..=1_500_u32 {
            let key = if step % 2 == 0 { "a" } else { "b" };
            let merge: &[&str] = if step % 3 == 0 {
                &["TDIGEST.MERGE", "to", "2", "a", "b", "OVERRIDE"]
            } else {
                &[
                    "TDIGEST.MERGE",
                    "to",
                    "3",
                    "b",
                    "a",
                    "b",
                    "OVERRIDE",
                    "COMPRESSION",
                    "7",
                ]
            };
            for operation in [add(key, &[f64::from(step)]), command(merge)] {
                clock += 1;
                let snapshot = (step > 750).then_some((&mut queue, &mut revision));
                assert_eq!(text(apply(&cache, operation, clock, snapshot)), "+OK\r\n");
            }
        }
        done.store(true, Ordering::Release);
    });

    // `a` took the even samples and `b` the odd ones, after a zero each.
    let samples = |odd: u32| -> Vec<f64> {
        let later = (1..=1_500_u32).filter(|at| at % 2 == odd);
        std::iter::once(0).chain(later).map(f64::from).collect()
    };
    let (a, b) = (samples(0), samples(1));
    let (a, b) = (built(10, &a), built(10, &b));
    assert_eq!(bytes(&stored(&cache, "a")), bytes(&a));
    assert_eq!(bytes(&stored(&cache, "b")), bytes(&b));
    assert_eq!(
        bytes(&stored(&cache, "to")),
        bytes(&merged(None, &[&a, &b], None, false))
    );
}

#[test]
fn tdigest_min_and_max_answer_with_the_extreme_samples_and_change_nothing() {
    let cache = MyCache::new(2).unwrap();
    // `test_tdigest_min_max` of RedisBloom: nothing to answer before the
    // first sample, then the smallest and the largest of 1 to 100.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    assert_eq!(min_and_max(&cache, "t"), [double("nan"), double("nan")]);
    let samples: Vec<f64> = (1..=100).map(f64::from).collect();
    let reply = apply(&cache, add("t", &samples), 1_000, None);
    assert_eq!(text(reply), "+OK\r\n");
    let (_, before) = digest(&cache, "t").unwrap();
    let counted = memory_usage(&cache, "t");

    // A bulk string in RESP2, a double in RESP3.
    let answers = [double("1"), double("100")];
    assert_eq!(both(&run(&cache, &["tdigest.min", "t"])), answers[0]);
    assert_eq!(both(&run(&cache, &["tdigest.max", "t"])), answers[1]);

    // The digest is as the log left it, all 100 samples still in the tail.
    // A query for a quantile builds centroids beside it; these two do not.
    let (ttl, after) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(bytes(&after), bytes(&before));
    assert_eq!((after.node_count(), after.total_compressions()), (100, 0));
    assert_eq!(memory_usage(&cache, "t"), counted);
    assert_eq!(quantiles(&cache, "t", &[0.0, 1.0]), [1.0, 100.0]);
    assert!(memory_usage(&cache, "t") > counted);
    assert_eq!(min_and_max(&cache, "t"), answers);

    // The values are printed as Redis prints a double.
    let printed = [
        ("f", &["2.25", "-1.5", "1e21"][..], "-1.5", "1e+21"),
        ("large", &["3e21", "1e21"], "1e+21", "3e+21"),
        ("tiny", &["1", "5e-324"], "5e-324", "1"),
        (
            "lowest",
            &["0", "-1.7976931348623157e308"],
            "-1.7976931348623157e+308",
            "0",
        ),
        (
            "highest",
            &["1.7976931348623157e308", "0"],
            "0",
            "1.7976931348623157e+308",
        ),
        (
            "tenth",
            &["0.30000000000000004", "0.1"],
            "0.1",
            "0.30000000000000004",
        ),
        // A single sample is both.
        ("one", &["-7.5"], "-7.5", "-7.5"),
        // Of two zeros the one that came first stays, as either extreme.
        ("zero", &["0", "-0"], "0", "0"),
        ("minus", &["-0", "0"], "-0", "-0"),
    ];
    for (key, samples, smallest, largest) in printed {
        assert_eq!(text(run(&cache, &["TDIGEST.CREATE", key])), "+OK\r\n");
        let args = [&["TDIGEST.ADD", key][..], samples].concat();
        assert_eq!(text(run(&cache, &args)), "+OK\r\n", "{key}");
        let expected = [double(smallest), double(largest)];
        assert_eq!(min_and_max(&cache, key), expected, "{key}");
    }

    // Asking does not touch the TTL either.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let (ttl, _) = digest(&cache, "t").unwrap();
    assert_eq!(min_and_max(&cache, "t"), answers);
    let (kept, stored) = digest(&cache, "t").unwrap();
    assert!(ttl.is_some() && kept == ttl);
    assert_eq!(bytes(&stored), bytes(&before));
}

#[test]
fn tdigest_min_and_max_need_a_digest_and_take_the_key_alone() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "t", "3", "1", "2"])),
        "+OK\r\n"
    );

    let commands = [
        ("TDIGEST.MIN", MIN_ARITY, "$1\r\n1\r\n"),
        ("TDIGEST.MAX", MAX_ARITY, "$1\r\n3\r\n"),
    ];
    for (name, arity, answer) in commands {
        assert_eq!(text(run(&cache, &[name, "t"])), answer);
        assert_eq!(text(run(&cache, &[name, "none"])), KEY_NOT_FOUND);
        for key in ["text", "cuckoo"] {
            let args = [name, key];
            assert_eq!(text(run(&cache, &args)), WRONG_TYPE, "{args:?}");
        }

        // The argument count is checked before the key.
        assert_eq!(text(run(&cache, &[name])), arity);
        for key in ["t", "text", "none"] {
            for extra in ["1", key] {
                let args = [name, key, extra];
                assert_eq!(text(run(&cache, &args)), arity, "{args:?}");
            }
        }
    }
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // A digest that has expired is a missing key, by the clock of the read.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let expiry = digest(&cache, "t").unwrap().0.unwrap();
    for (name, _, answer) in commands {
        let args = [name, "t"];
        assert_eq!(read_at(&cache, &args, expiry - 1), answer);
        assert_eq!(read_at(&cache, &args, expiry), KEY_NOT_FOUND);
    }
}

#[test]
fn tdigest_min_and_max_agree_with_the_outermost_quantiles_as_the_redisbloom_tests_expect() {
    let cache = MyCache::new(2).unwrap();
    // `test_tdigest_quantile`: compression 500 and x * 0.01 for x in
    // 1..10000.
    let args = ["TDIGEST.CREATE", "from", "COMPRESSION", "500"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let samples: Vec<f64> = (1..10_000).map(|x| f64::from(x) * 0.01).collect();
    for chunk in samples.chunks(100) {
        let reply = apply(&cache, add("from", chunk), 1_000, None);
        assert_eq!(text(reply), "+OK\r\n");
    }
    let outermost = [samples[0], samples[9_998]];
    assert_eq!(outermost[0], 0.01);
    assert_eq!(extremes(&cache, "from"), outermost);
    assert_eq!(quantiles(&cache, "from", &[0.0, 1.0]), outermost);

    // `test_tdigest_merge_percentile`: the same holds for the digest a merge
    // builds from it.
    let args = ["TDIGEST.MERGE", "to", "1", "from", "COMPRESSION", "500"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(extremes(&cache, "to"), outermost);
    assert_eq!(quantiles(&cache, "to", &[0.0, 1.0]), outermost);
}

#[test]
fn tdigest_min_and_max_of_a_merged_digest_are_the_extreme_samples_it_took_in() {
    let cache = MyCache::new(2).unwrap();
    // Coarse digests: nearly every centroid stands for many samples, and a
    // merge takes in centroids. The extreme samples still come through.
    let sources = [
        ("a", "1", 40..400),
        ("b", "2", -7..900),
        ("c", "100", 3..50),
    ];
    for (key, compression, samples) in sources {
        let args = ["TDIGEST.CREATE", key, "COMPRESSION", compression];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
        // From a third of the way up to the largest, then on from the
        // smallest: neither extreme arrives first or last.
        let mut samples: Vec<f64> = samples.map(f64::from).collect();
        let third = samples.len() / 3;
        samples.rotate_left(third);
        let reply = apply(&cache, add(key, &samples), 1_000, None);
        assert_eq!(text(reply), "+OK\r\n", "{key}");
    }
    let untouched = ["a", "b", "c"].map(|key| bytes(&stored(&cache, key)));
    assert_eq!(
        ["a", "b", "c"].map(|key| extremes(&cache, key)),
        [[40.0, 399.0], [-7.0, 899.0], [3.0, 49.0]]
    );

    let args = ["TDIGEST.MERGE", "d", "2", "a", "c", "COMPRESSION", "1"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(extremes(&cache, "d"), [3.0, 399.0]);
    // The destination that is kept counts, and so does what was merged
    // before.
    let args = ["TDIGEST.MERGE", "d", "1", "b"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(extremes(&cache, "d"), [-7.0, 899.0]);
    let args = ["TDIGEST.MERGE", "e", "2", "a", "d", "COMPRESSION", "3"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(extremes(&cache, "e"), [-7.0, 899.0]);
    assert!(stored(&cache, "e").node_count() < 20);
    // OVERRIDE drops what the destination held, its extremes included.
    let args = ["TDIGEST.MERGE", "d", "1", "a", "OVERRIDE"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(extremes(&cache, "d"), [40.0, 399.0]);

    // A digest merged from empty ones has no samples and no extremes.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "empty"])), "+OK\r\n");
    let args = ["TDIGEST.MERGE", "none", "2", "empty", "empty"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(min_and_max(&cache, "none"), [double("nan"), double("nan")]);

    assert_eq!(
        ["a", "b", "c"].map(|key| bytes(&stored(&cache, key))),
        untouched
    );
}

const ADD_BEYOND_BOTH: &str = "local low = redis.call('TDIGEST.MIN', KEYS[1]) \
                               local high = redis.call('TDIGEST.MAX', KEYS[1]) \
                               redis.call('TDIGEST.ADD', KEYS[1], low - 1, high + 1) \
                               redis.call('SET', KEYS[2], low .. ':' .. high) \
                               return {low, high}";

#[test]
fn tdigest_min_and_max_inside_exec_and_lua_see_the_writes_before_them() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["TDIGEST.CREATE", "t"],
        &["TDIGEST.MIN", "t"],
        &["TDIGEST.MAX", "t"],
        &["TDIGEST.ADD", "t", "30", "10", "20"],
        &["TDIGEST.MIN", "t"],
        &["TDIGEST.MAX", "t"],
        &["TDIGEST.ADD", "t", "-4.5"],
        &["TDIGEST.MIN", "t"],
        &["TDIGEST.MAX", "t"],
        &["TDIGEST.MIN", "none"],
        &["TDIGEST.MAX", "none"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let expected = [0, 1].map(|protocol| {
        let [nothing, ten, thirty, lowest] =
            ["nan", "10", "30", "-4.5"].map(|value| double(value)[protocol].clone());
        format!(
            "*11\r\n+OK\r\n{nothing}{nothing}+OK\r\n{ten}{thirty}+OK\r\n{lowest}{thirty}\
             {KEY_NOT_FOUND}{KEY_NOT_FOUND}"
        )
    });
    assert_eq!(both(&reply), expected);
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, -4.5])))
    );

    // A script gets the values as it gets them from Redis, bulk strings, and
    // can go on to write what it read.
    let script = eval(ADD_BEYOND_BOTH, &["t", "seen"], &[]);
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        doubles(&["-4.5", "30"])
    );
    assert_eq!(text(run(&cache, &["GET", "seen"])), "$7\r\n-4.5:30\r\n");
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, -4.5, -5.5, 31.0])))
    );
    assert_eq!(extremes(&cache, "t"), [-5.5, 31.0]);

    let create = command(&["TDIGEST.CREATE", "e"]);
    assert_eq!(text(apply(&cache, create, 30, None)), "+OK\r\n");
    let cases = [
        ("call", "e", "$3\r\nnan\r\n"),
        ("pcall", "none", KEY_NOT_FOUND),
        ("pcall", "seen", WRONG_TYPE),
    ];
    let mut clock = 30;
    for name in ["TDIGEST.MIN", "TDIGEST.MAX"] {
        for (call, key, expected) in cases {
            clock += 10;
            let script = format!("return redis.{call}('{name}', KEYS[1])");
            let reply = apply(&cache, eval(&script, &[key], &[]), clock, None);
            assert_eq!(text(reply), expected, "{script} on {key}");
        }
    }
}

#[tokio::test]
async fn tdigest_min_and_max_answer_the_same_on_every_replica_when_a_script_writes_them_back() {
    // The script adds a sample one below the minimum it read and one above
    // the maximum, so a replica that read differently would hold a different
    // digest from then on. One replica is in the snapshot `Start` phase, and
    // a third is restored from that snapshot.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let create = command(&["TDIGEST.CREATE", "t", "COMPRESSION", "5"]);
    for cache in [&plain, &snapshotting] {
        assert_eq!(text(apply(cache, create.clone(), 1, None)), "+OK\r\n");
        assert_eq!(
            text(apply(cache, add("t", &[1.0, 2.0, 3.0]), 2, None)),
            "+OK\r\n"
        );
    }
    let scan = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 2;
    // The extremes after each round, and what the last script found.
    let (mut low, mut high) = (1.0_f64, 3.0_f64);
    let mut seen = String::new();
    for round in 0..300_u32 {
        let samples = [f64::from(round * 31 % 53), f64::from(round % 7)];
        let operations = [
            add("t", &samples),
            eval(ADD_BEYOND_BOTH, &["t", "seen"], &[]),
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            assert!(!expected.starts_with('-'), "{expected}");
            // The plain replica also serves lease reads now and then.
            if round % 5 == 0 {
                extremes(&plain, "t");
            }
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
        }
        low = low.min(samples[0]).min(samples[1]);
        high = high.max(samples[0]).max(samples[1]);
        seen = format!("{low}:{high}");
        (low, high) = (low - 1.0, high + 1.0);
    }

    let restored = restore(&scan, &queue, clock).await;
    let (_, expected) = digest(&plain, "t").unwrap();
    assert_eq!(expected.observations(), 3 + 300 * 4);
    assert!(expected.total_compressions() > 20);
    // The first round added a zero, and from then on every script went one
    // below the minimum it found.
    assert_eq!(low, -300.0);
    assert!(high > 300.0, "{high}");
    let replicas = [
        ("plain", &plain),
        ("snapshotting", &snapshotting),
        ("restored", &restored),
    ];
    for (replica, cache) in replicas {
        let (_, stored) = digest(cache, "t").unwrap();
        assert_eq!(bytes(&stored), bytes(&expected), "{replica}");
        assert_eq!(extremes(cache, "t"), [low, high], "{replica}");
        assert_eq!(
            text(run(cache, &["GET", "seen"])),
            format!("${}\r\n{seen}\r\n", seen.len()),
            "{replica}"
        );
    }
}

#[test]
fn tdigest_min_and_max_never_observe_a_write_in_progress() {
    // A write moves an extreme, appends the node and counts it, and now and
    // then compresses first. A lease read runs beside the apply thread and
    // must see the digest only before or after a write.
    let cache = MyCache::new(2).unwrap();
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "10"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "t", "0"])), "+OK\r\n");

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let (mut lowest, mut highest) = (0.0, 0.0);
                loop {
                    let finished = done.load(Ordering::Acquire);
                    // The samples are 0, -1, 1, -2, 2, ... in this order:
                    // there are always extremes, they are among the samples,
                    // the minimum only falls and the maximum only rises.
                    let [low, high] = extremes(&cache, "t");
                    assert!(low <= lowest, "{low} after {lowest}");
                    assert!(high >= highest, "{high} after {highest}");
                    assert_eq!((low.fract(), high.fract()), (0.0, 0.0));
                    // The outermost quantiles, read later, cannot lie inside
                    // them.
                    let outer = quantiles(&cache, "t", &[0.0, 1.0]);
                    assert!(outer[0] <= low, "{outer:?} after {low}");
                    assert!(outer[1] >= high, "{outer:?} after {high}");
                    (lowest, highest) = (outer[0], outer[1]);
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where a write
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 1..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let sample = f64::from(step);
            let reply = apply(
                &cache,
                add("t", &[-sample, sample]),
                u64::from(step),
                snapshot,
            );
            assert_eq!(text(reply), "+OK\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });

    let later = (1..=6_000).flat_map(|step| [-f64::from(step), f64::from(step)]);
    let samples: Vec<f64> = std::iter::once(0.0).chain(later).collect();
    assert_eq!(bytes(&stored(&cache, "t")), bytes(&built(10, &samples)));
    assert_eq!(extremes(&cache, "t"), [-6_000.0, 6_000.0]);
}

#[test]
fn tdigest_cdf_answers_from_the_stored_digest_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    // The example in the Redis documentation, with its replies: below 3 lie
    // the three samples under it and half of the three at it.
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "1000"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let samples = [
        1.0, 2.0, 2.0, 3.0, 3.0, 3.0, 4.0, 4.0, 4.0, 4.0, 5.0, 5.0, 5.0, 5.0, 5.0,
    ];
    assert_eq!(
        text(apply(&cache, add("t", &samples), 1_000, None)),
        "+OK\r\n"
    );
    let before = stored(&cache, "t");

    let args = ["TDIGEST.CDF", "t", "0", "1", "2", "3", "4", "5", "6"];
    let expected = [
        "0",
        "0.03333333333333333",
        "0.13333333333333333",
        "0.3",
        "0.5333333333333333",
        "0.8333333333333334",
        "1",
    ];
    assert_eq!(
        both(&run(&cache, &args)),
        [doubles(&expected), doubles3(&expected)]
    );

    // Redis has compressed its digest by now. This one is as the log left
    // it: all 15 samples still wait in the tail.
    let (ttl, after) = digest(&cache, "t").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(bytes(&after), bytes(&before));
    assert_eq!((after.node_count(), after.total_compressions()), (15, 0));

    // The fractions come in the order the values were asked, repeats too.
    // Between two samples nothing is interpolated.
    let args = ["TDIGEST.CDF", "t", "6", "0", "3", "3", "1.5", "4.75"];
    assert_eq!(
        text(run(&cache, &args)),
        doubles(&[
            "1",
            "0",
            "0.3",
            "0.3",
            "0.06666666666666667",
            "0.6666666666666666"
        ])
    );
    // A value may be an infinity or far outside the samples.
    let args = ["TDIGEST.CDF", "t", "-inf", "inf", "1e300", "-1e300", "-0"];
    assert_eq!(
        text(run(&cache, &args)),
        doubles(&["0", "1", "1", "0", "0"])
    );

    // An empty digest has no fraction to give, whatever is asked; of a
    // single sample half is below it.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "e"])), "+OK\r\n");
    let reply = run(&cache, &["TDIGEST.CDF", "e", "0", "-inf", "inf"]);
    let nan = ["nan", "nan", "nan"];
    assert_eq!(both(&reply), [doubles(&nan), doubles3(&nan)]);
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "e", "123"])), "+OK\r\n");
    let args = ["TDIGEST.CDF", "e", "100", "123", "200"];
    assert_eq!(text(run(&cache, &args)), doubles(&["0", "0.5", "1"]));

    // `test_tdigest_cdf` of RedisBloom: 1 at about 0.01 and 99 at about
    // 0.99 of the numbers 1 to 99, in the order asked.
    let args = ["TDIGEST.CREATE", "u", "COMPRESSION", "500"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    for sample in 1..100 {
        let reply = apply(&cache, add("u", &[f64::from(sample)]), 1_000, None);
        assert_eq!(text(reply), "+OK\r\n");
    }
    assert_eq!(
        text(run(&cache, &["TDIGEST.CDF", "u", "1.0", "99.0"])),
        doubles(&["0.005050505050505051", "0.9949494949494949"])
    );
    assert_eq!(
        text(run(&cache, &["TDIGEST.CDF", "u", "99.0", "1.0"])),
        doubles(&["0.9949494949494949", "0.005050505050505051"])
    );

    // A query does not touch the TTL either.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let (ttl, _) = digest(&cache, "t").unwrap();
    assert_eq!(
        text(run(&cache, &["TDIGEST.CDF", "t", "3"])),
        doubles(&["0.3"])
    );
    let (kept, stored) = digest(&cache, "t").unwrap();
    assert!(ttl.is_some() && kept == ttl);
    assert_eq!(bytes(&stored), bytes(&before));
}

#[test]
fn tdigest_cdf_needs_a_digest_and_looks_at_the_key_before_the_values() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "t", "1", "2", "3"])),
        "+OK\r\n"
    );

    assert_eq!(
        text(run(&cache, &["TDIGEST.CDF", "none", "2"])),
        KEY_NOT_FOUND
    );
    for key in ["text", "cuckoo"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.CDF", key, "2"])),
            WRONG_TYPE,
            "{key}"
        );
    }

    // A value that cannot be read shows only when the key holds a digest,
    // and then nothing is answered, not even for the values before it.
    let bad_values = [
        &["two"][..],
        &["1", "", "2"],
        &["1", "nan"],
        &["1e400", "2"],
        &["2", " 3"],
    ];
    for values in bad_values {
        for (key, expected) in [
            ("t", BAD_CDF),
            ("text", WRONG_TYPE),
            ("none", KEY_NOT_FOUND),
        ] {
            let args = [&["TDIGEST.CDF", key][..], values].concat();
            assert_eq!(text(run(&cache, &args)), expected, "{args:?}");
        }
    }
    // The argument count is checked before the key.
    for key in ["t", "text", "none"] {
        assert_eq!(text(run(&cache, &["TDIGEST.CDF", key])), CDF_ARITY, "{key}");
    }
    assert_eq!(text(run(&cache, &["TDIGEST.CDF"])), CDF_ARITY);
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // A digest that has expired is a missing key, by the clock of the read.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let expiry = digest(&cache, "t").unwrap().0.unwrap();
    let args = ["TDIGEST.CDF", "t", "0", "2", "4"];
    assert_eq!(
        read_at(&cache, &args, expiry - 1),
        doubles(&["0", "0.5", "1"])
    );
    assert_eq!(read_at(&cache, &args, expiry), KEY_NOT_FOUND);
}

#[test]
fn tdigest_cdf_leaves_replicas_identical_however_often_it_is_asked() {
    // Three replicas apply the same log. `quiet` serves no query. `busy` is
    // asked between all writes, as a leader is. `copying` is asked too and is
    // in the snapshot `Start` phase, where every write works on a copy.
    let quiet = MyCache::new(2).unwrap();
    let busy = MyCache::new(2).unwrap();
    let copying = MyCache::new(2).unwrap();
    // The samples lie between 0 and 105.
    let asked = [-1.0, 0.0, 10.25, 52.5, 100.0, 105.0, 200.0];

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 0;
    let mut apply_everywhere = |operation: Operation| {
        clock += 1;
        for (cache, snapshotting) in [(&quiet, false), (&busy, false), (&copying, true)] {
            let snapshot = snapshotting.then_some((&mut queue, &mut revision));
            let reply = apply(cache, operation.clone(), clock, snapshot);
            assert_eq!(text(reply), "+OK\r\n");
        }
    };
    apply_everywhere(command(&["TDIGEST.CREATE", "t", "COMPRESSION", "20"]));

    let mut samples = Vec::new();
    for round in 0..900_u32 {
        // Batches of one to four samples with many equal values.
        let batch: Vec<f64> = (0..1 + round % 4)
            .map(|at| f64::from((round * 4 + at) * 7919 % 211) / 2.0)
            .collect();
        samples.extend_from_slice(&batch);
        apply_everywhere(add("t", &batch));

        // The answer is the one a digest that was never asked gives. It does
        // not matter which query came first after the write: TDIGEST.CDF and
        // TDIGEST.QUANTILE read the same centroids.
        if round % 3 != 0 {
            let fresh = built(20, &samples);
            let expected = fresh.cdf(&asked);
            for cache in [&busy, &copying] {
                if round % 2 == 0 {
                    let median = quantiles(cache, "t", &[0.5]);
                    assert_eq!(median, fresh.quantiles(&[0.5]), "round {round}");
                }
                assert_eq!(cdf(cache, "t", &asked), expected, "round {round}");
                assert_eq!(cdf(cache, "t", &asked), expected, "round {round}");
            }
        }
    }

    // All that asking left no trace in what the replicas hold.
    let expected = built(20, &samples);
    assert!(expected.total_compressions() > 15);
    for (replica, cache) in [("quiet", &quiet), ("busy", &busy), ("copying", &copying)] {
        assert_eq!(bytes(&stored(cache, "t")), bytes(&expected), "{replica}");
    }

    // A digest that was asked since its last write keeps the centroids it
    // answered from, and MEMORY USAGE counts them until the next write.
    let (asked_usage, plain_usage) = (memory_usage(&busy, "t"), memory_usage(&quiet, "t"));
    assert!(asked_usage > plain_usage, "{asked_usage} {plain_usage}");
    assert!(
        asked_usage < plain_usage + 130 * 16,
        "{asked_usage} {plain_usage}"
    );
    apply_everywhere(add("t", &[1.0]));
    assert_eq!(memory_usage(&busy, "t"), memory_usage(&quiet, "t"));
    // Only the writes were recorded for the snapshot: the creation and every
    // command that added samples.
    assert_eq!(queue.len(), 902);
}

/// Adds a sample computed from two fractions the digest answered with and
/// keeps both in a string: writes that depend on what a query answered.
const ADD_FROM_CDF: &str = "local f = redis.call('TDIGEST.CDF', KEYS[1], ARGV[1], ARGV[2]) \
                            redis.call('TDIGEST.ADD', KEYS[1], f[1] * 40 + f[2]) \
                            redis.call('SET', KEYS[2], f[1] .. ':' .. f[2]) \
                            return f";

#[test]
fn tdigest_cdf_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["TDIGEST.CREATE", "t"],
        &["TDIGEST.CDF", "t", "5"],
        &["TDIGEST.ADD", "t", "30", "10", "20"],
        &["TDIGEST.CDF", "t", "5", "10", "15", "20", "30", "35"],
        &["TDIGEST.ADD", "t", "40"],
        &["TDIGEST.CDF", "t", "40"],
        &["TDIGEST.CDF", "none", "5"],
        &["TDIGEST.CDF", "t", "x"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    let fractions = [
        "0",
        "0.16666666666666666",
        "0.3333333333333333",
        "0.5",
        "0.8333333333333334",
        "1",
    ];
    let expected = [doubles, doubles3].map(|array| {
        format!(
            "*8\r\n+OK\r\n{}+OK\r\n{}+OK\r\n{}{KEY_NOT_FOUND}{BAD_CDF}",
            array(&["nan"]),
            array(&fractions),
            array(&["0.875"]),
        )
    });
    assert_eq!(both(&reply), expected);
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, 40.0])))
    );

    // A script gets the fractions as it gets them from Redis, bulk strings,
    // and can go on to write what it read.
    let script = eval(ADD_FROM_CDF, &["t", "seen"], &["20", "35"]);
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        doubles(&["0.375", "0.75"])
    );
    assert_eq!(text(run(&cache, &["GET", "seen"])), "$10\r\n0.375:0.75\r\n");
    assert_eq!(
        digest(&cache, "t"),
        Some((None, built(100, &[30.0, 10.0, 20.0, 40.0, 15.75])))
    );

    let cases = [
        ("pcall", "t", "'x'", BAD_CDF),
        ("pcall", "none", "5", KEY_NOT_FOUND),
        ("pcall", "seen", "5", WRONG_TYPE),
        ("call", "t", "'-inf', 'inf'", "*2\r\n$1\r\n0\r\n$1\r\n1\r\n"),
    ];
    let mut clock = 20;
    for (call, key, values, expected) in cases {
        clock += 10;
        let script = format!("return redis.{call}('TDIGEST.CDF', KEYS[1], {values})");
        let reply = apply(&cache, eval(&script, &[key], &[]), clock, None);
        assert_eq!(text(reply), expected, "{script} on {key}");
    }
}

#[tokio::test]
async fn tdigest_cdf_answers_the_same_on_every_replica_when_a_script_writes_it_back() {
    // The script reads two fractions and adds a sample computed from them,
    // so a replica that read differently would hold a different digest from
    // then on. One replica is in the snapshot `Start` phase, and a third is
    // restored from that snapshot.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let create = command(&["TDIGEST.CREATE", "t", "COMPRESSION", "5"]);
    for cache in [&plain, &snapshotting] {
        assert_eq!(text(apply(cache, create.clone(), 1, None)), "+OK\r\n");
        assert_eq!(
            text(apply(cache, add("t", &[1.0, 2.0, 3.0]), 2, None)),
            "+OK\r\n"
        );
    }
    let scan = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 2;
    let mut answers = std::collections::HashSet::new();
    for round in 0..300_u32 {
        let operations = [
            add("t", &[f64::from(round * 31 % 53), f64::from(round % 7)]),
            eval(ADD_FROM_CDF, &["t", "seen"], &["3.5", "26"]),
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            assert!(!expected.starts_with('-'), "{expected}");
            // The plain replica also serves lease reads now and then.
            if round % 5 == 0 {
                cdf(&plain, "t", &[3.5, 26.0]);
            }
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
            answers.insert(expected);
        }
    }
    // The scripts read interpolated fractions that kept changing.
    assert!(answers.len() > 250, "{}", answers.len());

    let restored = restore(&scan, &queue, clock).await;
    let expected = stored(&plain, "t");
    assert_eq!(expected.observations(), 3 + 300 * 3);
    assert!(expected.total_compressions() > 20);
    let seen = text(run(&plain, &["GET", "seen"]));
    for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
        assert_eq!(bytes(&stored(cache, "t")), bytes(&expected), "{replica}");
        assert_eq!(text(run(cache, &["GET", "seen"])), seen, "{replica}");
        assert_eq!(
            cdf(cache, "t", &[3.5, 26.0]),
            expected.cdf(&[3.5, 26.0]),
            "{replica}"
        );
    }
}

#[test]
fn tdigest_cdf_never_observes_a_write_in_progress() {
    // A compression sorts and rewrites the node arrays, and the first query
    // after a write builds the centroids it reads while other queries wait
    // for them. A lease read runs beside the apply thread and must see the
    // digest only before or after a write, as it would in Redis.
    let cache = MyCache::new(2).unwrap();
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "10"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.ADD", "t", "0"])), "+OK\r\n");

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut at_smallest = 0.5;
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let asked = [-1.0, 0.0, 1_500.5, 3_000.5, 4_500.5, 6_000.0, 1e9];
                    let fractions = cdf(&cache, "t", &asked);
                    // The samples are 0, 1, 2, ... in this order. Nothing is
                    // below the first of them and everything below the last
                    // value asked; the fractions in between are in order.
                    assert_eq!((fractions[0], fractions[6]), (0.0, 1.0));
                    assert!(
                        fractions.windows(2).all(|pair| pair[0] <= pair[1]),
                        "{fractions:?}"
                    );
                    // Half of the smallest sample is below it, so its
                    // fraction tells how many samples the digest counted: a
                    // whole number that only grows.
                    let counted = 0.5 / fractions[1];
                    assert!((counted - counted.round()).abs() < 1e-6, "{fractions:?}");
                    assert!(
                        fractions[1] <= at_smallest,
                        "{fractions:?} after {at_smallest}"
                    );
                    at_smallest = fractions[1];
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where a write
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 1..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let reply = apply(
                &cache,
                add("t", &[f64::from(step)]),
                u64::from(step),
                snapshot,
            );
            assert_eq!(text(reply), "+OK\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });

    let samples: Vec<f64> = (0..=6_000).map(f64::from).collect();
    let expected = built(10, &samples);
    assert_eq!(bytes(&stored(&cache, "t")), bytes(&expected));
    let asked = [0.0, 1_500.5, 3_000.5, 6_000.0];
    assert_eq!(cdf(&cache, "t", &asked), expected.cdf(&asked));
}

#[test]
fn tdigest_info_reports_the_stored_digest_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    // The example in the Redis documentation. Its page shows 9768 bytes of
    // memory, from releases that counted a pointer where RedisBloom now
    // counts the 80 bytes of the digest itself.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");
    let args = ["TDIGEST.ADD", "t", "1", "2", "3", "4", "5"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let (ttl, before) = digest(&cache, "t").unwrap();
    let usage = memory_usage(&cache, "t");

    let fields = "+Compression\r\n:100\r\n+Capacity\r\n:610\r\n+Merged nodes\r\n:0\r\n\
                  +Unmerged nodes\r\n:5\r\n+Merged weight\r\n:0\r\n+Unmerged weight\r\n:5\r\n\
                  +Observations\r\n:5\r\n+Total compressions\r\n:0\r\n+Memory usage\r\n:9840\r\n";
    // A map in RESP3, the same names and numbers as a flat array in RESP2.
    assert_eq!(
        both(&run(&cache, &["TDIGEST.INFO", "t"])),
        [format!("*18\r\n{fields}"), format!("%9\r\n{fields}")]
    );
    assert_eq!(info(&cache, "t"), [100, 610, 0, 5, 0, 5, 5, 0, 9_840]);

    // Reading it changed neither the digest nor its TTL, and built nothing
    // beside it.
    let (kept, after) = digest(&cache, "t").unwrap();
    assert!(ttl.is_some() && kept == ttl);
    assert_eq!(bytes(&after), bytes(&before));
    assert_eq!(memory_usage(&cache, "t"), usage);

    // `test_tdigest_create` of RedisBloom: the compression a digest was
    // created with, 100 without one. Capacity and memory follow from it.
    for compression in (100..1_000).step_by(100) {
        let key = format!("c{compression}");
        let args = [
            "TDIGEST.CREATE",
            &key,
            "COMPRESSION",
            &compression.to_string(),
        ];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
        let capacity = 6 * compression + 10;
        assert_eq!(
            info(&cache, &key),
            [compression, capacity, 0, 0, 0, 0, 0, 0, 80 + 16 * capacity]
        );
    }
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "d"])), "+OK\r\n");
    assert_eq!(info(&cache, "d"), [100, 610, 0, 0, 0, 0, 0, 0, 9_840]);

    // `test_tdigest_info` of RedisBloom: 100 observations, and a memory that
    // more samples do not change. Compressions have merged most of them.
    let mut samples: Vec<f64> = (1..=100).map(f64::from).collect();
    assert_eq!(
        text(apply(&cache, add("d", &samples), 1_000, None)),
        "+OK\r\n"
    );
    assert_eq!(info(&cache, "d"), [100, 610, 0, 100, 0, 100, 100, 0, 9_840]);
    // RedisBloom has the nodes of the whole capacity by now and reports
    // them. Here a digest holds only the nodes in use, so this node takes
    // less than the reply says.
    assert!(memory_usage(&cache, "d") < 9_840 / 2);
    for sample in 1..=10_000 {
        samples.push(f64::from(sample));
        let reply = apply(&cache, add("d", &[f64::from(sample)]), 1_000, None);
        assert_eq!(text(reply), "+OK\r\n");
    }
    let numbers = info(&cache, "d");
    assert_eq!(numbers, info_of(&built(100, &samples)));
    assert_eq!((numbers[6], numbers[8]), (10_100, 9_840));
    assert_eq!(numbers[4] + numbers[5], 10_100);
    // One sample a node in the tail, many a centroid before it.
    assert_eq!(numbers[3], numbers[5]);
    assert!(numbers[2] > 0 && numbers[2] < 100, "{numbers:?}");
    assert!(numbers[7] > 15, "{numbers:?}");
    assert!(numbers[2] + numbers[3] <= 610, "{numbers:?}");
}

#[test]
fn tdigest_info_needs_a_digest_and_takes_the_key_alone() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cuckoo", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "t"])), "+OK\r\n");

    assert_eq!(text(run(&cache, &["TDIGEST.INFO", "none"])), KEY_NOT_FOUND);
    for key in ["text", "cuckoo"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.INFO", key])),
            WRONG_TYPE,
            "{key}"
        );
    }
    // The argument count is checked before the key.
    for key in ["t", "text", "none"] {
        assert_eq!(
            text(run(&cache, &["TDIGEST.INFO", key, "1"])),
            INFO_ARITY,
            "{key}"
        );
    }
    assert_eq!(text(run(&cache, &["TDIGEST.INFO"])), INFO_ARITY);
    assert_eq!(digest(&cache, "none"), None);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    // A digest that has expired is a missing key, by the clock of the read.
    assert_eq!(text(run(&cache, &["PEXPIRE", "t", "100000"])), ":1\r\n");
    let expiry = digest(&cache, "t").unwrap().0.unwrap();
    let args = ["TDIGEST.INFO", "t"];
    assert!(read_at(&cache, &args, expiry - 1).starts_with("*18\r\n+Compression\r\n:100\r\n"));
    assert_eq!(read_at(&cache, &args, expiry), KEY_NOT_FOUND);
}

#[test]
fn tdigest_info_shows_what_the_log_built_whatever_was_asked_since() {
    let cache = MyCache::new(2).unwrap();
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "20"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let samples: Vec<f64> = (0..500).map(|at| f64::from(at * 7919 % 211)).collect();
    assert_eq!(
        text(apply(&cache, add("t", &samples), 1_000, None)),
        "+OK\r\n"
    );
    let before = info(&cache, "t");
    assert_eq!(before, info_of(&built(20, &samples)));
    assert!(before[3] > 0 && before[7] > 0, "{before:?}");

    // In Redis each of these queries compresses the digest, and its master
    // then reports no unmerged nodes and one more compression. Here they
    // read centroids kept beside the digest, which MEMORY USAGE counts and
    // TDIGEST.INFO does not: it answers what a Redis replica answers, which
    // never saw the queries.
    let usage = memory_usage(&cache, "t");
    quantiles(&cache, "t", &[0.5]);
    cdf(&cache, "t", &[100.0]);
    extremes(&cache, "t");
    assert!(memory_usage(&cache, "t") > usage);
    assert_eq!(info(&cache, "t"), before);

    // A merge is a write, and the digest it stores is the one RedisBloom
    // builds: the example of the documentation has taken the first source
    // in, compressed, and holds the second in its tail.
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "m1"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["TDIGEST.CREATE", "m2"])), "+OK\r\n");
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "m1", "10", "20"])),
        "+OK\r\n"
    );
    assert_eq!(
        text(run(&cache, &["TDIGEST.ADD", "m2", "30", "40"])),
        "+OK\r\n"
    );
    let args = ["TDIGEST.MERGE", "m", "2", "m1", "m2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(info(&cache, "m"), [100, 610, 2, 2, 2, 2, 4, 1, 9_840]);
    // The sources were read, not compressed.
    for key in ["m1", "m2"] {
        assert_eq!(info(&cache, key), [100, 610, 0, 2, 0, 2, 2, 0, 9_840]);
    }
    // `test_tdigest_merge_itself` of RedisBloom: every merge of a digest
    // into itself doubles what it counts.
    for round in 1..=5 {
        let args = ["TDIGEST.MERGE", "m", "1", "m"];
        assert_eq!(text(run(&cache, &args)), "+OK\r\n");
        let numbers = info(&cache, "m");
        assert_eq!(numbers[4] + numbers[5], 4 << round, "{numbers:?}");
        assert_eq!(numbers[6], 4 << round, "{numbers:?}");
    }
}

#[test]
fn tdigest_info_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    // Compression 1 has room for 16 nodes: the sixteenth sample merges the
    // fifteen before it into three centroids.
    let samples: Vec<String> = (1..=16).map(|sample| sample.to_string()).collect();
    let mut add_sixteen = vec!["TDIGEST.ADD", "t"];
    add_sixteen.extend(samples.iter().map(String::as_str));
    let transaction = exec(&[
        &["TDIGEST.INFO", "t"],
        &["TDIGEST.CREATE", "t", "COMPRESSION", "1"],
        &["TDIGEST.INFO", "t"],
        &add_sixteen,
        &["TDIGEST.INFO", "t"],
        &["TDIGEST.INFO", "text"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    // Each info is a map of its own in RESP3 and eighteen elements in RESP2.
    let [resp2, resp3] = both(&reply);
    assert!(resp2.starts_with(&format!(
        "*6\r\n{KEY_NOT_FOUND}+OK\r\n*18\r\n+Compression\r\n:1\r\n+Capacity\r\n:16\r\n"
    )));
    assert!(resp3.starts_with(&format!(
        "*6\r\n{KEY_NOT_FOUND}+OK\r\n%9\r\n+Compression\r\n:1\r\n+Capacity\r\n:16\r\n"
    )));
    assert_eq!(resp2.matches("*18\r\n").count(), 2);
    assert_eq!(resp3.matches("%9\r\n").count(), 2);
    assert!(resp2.ends_with(WRONG_TYPE) && resp3.ends_with(WRONG_TYPE));
    let Value::Array(Some(replies)) = reply else {
        panic!("{reply:?}");
    };
    let numbers = [2, 4].map(|index| info_numbers(replies[index].clone()));
    assert_eq!(numbers[0], [1, 16, 0, 0, 0, 0, 0, 0, 336]);
    assert_eq!(numbers[1], [1, 16, 3, 1, 15, 1, 16, 1, 336]);

    // A script reads the numbers by position and can decide on them: this
    // one adds samples until the digest has been compressed three times.
    let script = eval(
        "local added = 0 \
         while redis.call('TDIGEST.INFO', KEYS[1])[16] < 3 do \
           redis.call('TDIGEST.ADD', KEYS[1], added) \
           added = added + 1 \
         end \
         local info = redis.call('TDIGEST.INFO', KEYS[1]) \
         return {added, info[2], info[4], info[6], info[8], info[10], info[12], info[14], \
                 info[16], info[18]}",
        &["t"],
        &[],
    );
    let reply = apply(&cache, script, 20, None);
    let after = stored(&cache, "t");
    assert_eq!(after.total_compressions(), 3);
    let added = after.observations() - 16;
    let expected: String = std::iter::once(added)
        .chain(info_of(&after))
        .map(|number| format!(":{number}\r\n"))
        .collect();
    assert_eq!(text(reply), format!("*10\r\n{expected}"));
    assert!(added > 12, "{added}");

    let missing = eval(
        "return redis.pcall('TDIGEST.INFO', KEYS[1])",
        &["none"],
        &[],
    );
    assert_eq!(text(apply(&cache, missing, 30, None)), KEY_NOT_FOUND);
    assert_eq!(digest(&cache, "none"), None);
}

/// Adds samples computed from what TDIGEST.INFO reports and keeps the
/// numbers in a string: writes that depend on every number that changes, and
/// on the memory.
const ADD_FROM_INFO: &str = "local i = redis.call('TDIGEST.INFO', KEYS[1]) \
                             redis.call('TDIGEST.ADD', KEYS[1], i[6] + i[8] / 2, i[10] - i[12], \
                               i[16] + i[18] / 100) \
                             local seen = i[6] .. ':' .. i[8] .. ':' .. i[10] .. ':' .. i[12] \
                               .. ':' .. i[14] .. ':' .. i[16] .. ':' .. i[18] \
                             redis.call('SET', KEYS[2], seen) \
                             return {i[6], i[8], i[10], i[12], i[14], i[16], i[18]}";

#[tokio::test]
async fn tdigest_info_in_the_log_agrees_on_replicas_whatever_they_hold_beside_the_digest() {
    // What the script adds follows from the node counts, the weights, the
    // compressions and the memory it read, so a replica that reported any of
    // them differently would hold a different digest from then on. The
    // replicas differ in everything that is local: `plain` grows its arrays
    // in place and has answered queries, `snapshotting` is in the snapshot
    // `Start` phase and publishes an exact copy for every write, and a third
    // is restored from that snapshot.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let create = command(&["TDIGEST.CREATE", "t", "COMPRESSION", "5"]);
    for cache in [&plain, &snapshotting] {
        assert_eq!(text(apply(cache, create.clone(), 1, None)), "+OK\r\n");
        assert_eq!(
            text(apply(cache, add("t", &[1.0, 2.0, 3.0]), 2, None)),
            "+OK\r\n"
        );
    }
    let scan = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 2;
    let mut answers = std::collections::HashSet::new();
    let mut local_memory_differed = false;
    for round in 0..300_u32 {
        let operations = [
            add("t", &[f64::from(round * 31 % 53), f64::from(round % 7)]),
            eval(ADD_FROM_INFO, &["t", "seen"], &[]),
        ];
        for operation in operations {
            clock += 1;
            let expected = text(apply(&plain, operation.clone(), clock, None));
            assert!(!expected.starts_with('-'), "{expected}");
            // The plain replica also serves lease reads now and then.
            if round % 3 == 0 {
                quantiles(&plain, "t", &[0.5]);
                cdf(&plain, "t", &[10.0]);
            }
            let reply = apply(
                &snapshotting,
                operation,
                clock,
                Some((&mut queue, &mut revision)),
            );
            assert_eq!(text(reply), expected, "round {round}");
            answers.insert(expected);
        }
        assert_eq!(info(&plain, "t"), info(&snapshotting, "t"), "round {round}");
        local_memory_differed |= memory_usage(&plain, "t") != memory_usage(&snapshotting, "t");
    }
    // The numbers kept changing, and what the two replicas had allocated was
    // not the same on the way.
    assert!(answers.len() > 250, "{}", answers.len());
    assert!(local_memory_differed);
    // The info itself is not recorded for the snapshot. The writes are: the
    // samples of each round, and the samples and the string of each script.
    assert_eq!(queue.len(), 900);

    let restored = restore(&scan, &queue, clock).await;
    let expected = stored(&plain, "t");
    assert_eq!(expected.observations(), 3 + 300 * 5);
    assert!(expected.total_compressions() > 20);
    let seen = text(run(&plain, &["GET", "seen"]));
    for (replica, cache) in [("snapshotting", &snapshotting), ("restored", &restored)] {
        assert_eq!(bytes(&stored(cache, "t")), bytes(&expected), "{replica}");
        assert_eq!(text(run(cache, &["GET", "seen"])), seen, "{replica}");
        assert_eq!(info(cache, "t"), info_of(&expected), "{replica}");
    }
}

#[test]
fn tdigest_info_never_observes_a_write_in_progress() {
    // A write appends nodes and counts them, and now and then compresses
    // first, which rewrites the arrays and moves every count. A lease read
    // runs beside the apply thread, and its nine numbers must describe one
    // state of the digest: before a write or after it.
    let cache = MyCache::new(2).unwrap();
    let args = ["TDIGEST.CREATE", "t", "COMPRESSION", "10"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let (mut observations, mut compressions) = (0, 0);
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let numbers = info(&cache, "t");
                    let [_, _, merged, unmerged, merged_weight, unmerged_weight, ..] = numbers;
                    assert_eq!((numbers[0], numbers[1], numbers[8]), (10, 70, 1_200));
                    assert_eq!(merged_weight + unmerged_weight, numbers[6], "{numbers:?}");
                    // One sample a node in the tail; centroids for at least
                    // one sample each, and none without samples.
                    assert_eq!(unmerged, unmerged_weight, "{numbers:?}");
                    assert!(merged <= merged_weight, "{numbers:?}");
                    assert_eq!(merged == 0, merged_weight == 0, "{numbers:?}");
                    assert!(merged + unmerged <= 70, "{numbers:?}");
                    // No compression before the first tail was full, and
                    // nothing merged without one.
                    assert_eq!(numbers[7] == 0, merged == 0, "{numbers:?}");
                    assert!(numbers[6] >= observations, "{numbers:?}");
                    assert!(numbers[7] >= compressions, "{numbers:?}");
                    (observations, compressions) = (numbers[6], numbers[7]);
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where a write
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for step in 1..=6_000_u32 {
            let snapshot = (step > 3_000).then_some((&mut queue, &mut revision));
            let batch: Vec<f64> = (0..1 + step % 3).map(|at| f64::from(step + at)).collect();
            let reply = apply(&cache, add("t", &batch), u64::from(step), snapshot);
            assert_eq!(text(reply), "+OK\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });

    let samples: Vec<f64> = (1..=6_000_u32)
        .flat_map(|step| (0..1 + step % 3).map(move |at| f64::from(step + at)))
        .collect();
    let expected = built(10, &samples);
    assert_eq!(bytes(&stored(&cache, "t")), bytes(&expected));
    assert_eq!(info(&cache, "t"), info_of(&expected));
    assert_eq!(info(&cache, "t")[6], 12_000);
}
