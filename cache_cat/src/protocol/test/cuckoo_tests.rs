//! Cuckoo filter commands. Every slot byte is replicated state, so these tests
//! compare whole filters between replicas and across snapshot replay, not just
//! replies.

use crate::error::ProtocolError;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{MyCache, MyValue, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::{base_request, do_request, read_request};
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::cuckoo_filter::CuckooFilter;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{AtomicRequest, Operation, RedisOperation, Request};
use bytes::Bytes;
use parking_lot::RwLock;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const MAX_EXPANSIONS: &str = "-Maximum expansions reached\r\n";
const NOT_FOUND: &str = "-Not found\r\n";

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

/// TTL and a copy of the filter stored at `key`.
fn filter(cache: &MyCache, key: &str) -> Option<(Option<u64>, CuckooFilter)> {
    let entry = cache.databases[0].mocha.get_entry(key.as_bytes())?;
    let ValueObject::Cuckoo(filter) = entry.value.data else {
        panic!("{key} is not a cuckoo filter");
    };
    Some((entry.expire_at, filter.read().clone()))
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
fn cf_add_creates_a_default_filter_and_allows_duplicates() {
    let cache = MyCache::new(2).unwrap();
    let added = run(&cache, &["CF.ADD", "cf", "a"]);
    assert_eq!(added.encode_proto(2), b":1\r\n");
    assert_eq!(added.encode_proto(3), b"#t\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "cf"])), "+MBbloomCF\r\n");

    // CF.ADD does not look for the item first; a second copy is stored.
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", ""])), ":1\r\n");
    let (ttl, stored) = filter(&cache, "cf").unwrap();
    assert_eq!(ttl, None);
    assert_eq!((stored.num_items(), stored.filter_count()), (3, 1));
    assert!(stored.contains(b"a") && stored.contains(b"") && !stored.contains(b"b"));

    // MEMORY USAGE counts the 1024 slot bytes plus the containers around them.
    let entry = cache.databases[0].mocha.get_entry("cf".as_bytes()).unwrap();
    let usage = entry.value.data.estimated_memory_usage(0);
    assert!((1024..2048).contains(&usage), "{usage}");
}

#[test]
fn cf_add_checks_arity_and_key_type_and_keeps_the_ttl() {
    let cache = MyCache::new(2).unwrap();
    for args in [&["CF.ADD", "cf"][..], &["CF.ADD", "cf", "a", "b"]] {
        assert_eq!(
            text(run(&cache, args)),
            "-ERR wrong number of arguments for 'cf.add' command\r\n",
            "{args:?}"
        );
    }
    assert_eq!(filter(&cache, "cf"), None);

    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "text", "a"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["CF.ADD", "bloom", "a"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "cf", "a"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");

    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let (ttl, _) = filter(&cache, "cf").unwrap();
    assert!(ttl.is_some());
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "b"])), ":1\r\n");
    let (kept, stored) = filter(&cache, "cf").unwrap();
    assert_eq!(kept, ttl);
    assert_eq!(stored.num_items(), 2);
}

#[test]
fn cf_add_refuses_a_filter_that_reached_the_maximum_expansions() {
    let cache = MyCache::new(2).unwrap();
    // One item fits four times into a sub-filter (two buckets of two slots).
    // Copy 4n+1 opens sub-filter n+1, so copy 125 opens the 32nd.
    for copy in 1..=125 {
        assert_eq!(
            text(run(&cache, &["CF.ADD", "cf", "dup"])),
            ":1\r\n",
            "{copy}"
        );
        let (_, stored) = filter(&cache, "cf").unwrap();
        assert_eq!(stored.filter_count(), (copy + 3) / 4, "{copy}");
    }
    let (_, full) = filter(&cache, "cf").unwrap();
    assert_eq!((full.num_items(), full.filter_count()), (125, 32));

    // The newest sub-filter is almost empty, yet no insert command may proceed.
    for item in ["dup", "other"] {
        assert_eq!(
            text(run(&cache, &["CF.ADD", "cf", item])),
            MAX_EXPANSIONS,
            "{item}"
        );
    }
    assert_eq!(filter(&cache, "cf").unwrap().1, full);
}

#[test]
fn cf_add_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    let transaction = exec(&[
        &["CF.ADD", "cf", "a"],
        &["CF.ADD", "cf", "a"],
        &["TYPE", "cf"],
        &["CF.ADD", "text", "a"],
    ]);
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        format!("*4\r\n:1\r\n:1\r\n+MBbloomCF\r\n{WRONG_TYPE}")
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        format!("*4\r\n#t\r\n#t\r\n+MBbloomCF\r\n{WRONG_TYPE}")
    );

    // Scripts speak RESP2 unless they ask otherwise: the reply is the number 1.
    let script = eval(
        "local added = 0 \
         for i = 1, 123 do added = added + redis.call('CF.ADD', KEYS[1], 'a') end \
         return added",
        &["cf"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), ":123\r\n");
    assert_eq!(filter(&cache, "cf").unwrap().1.filter_count(), 32);

    let refused = eval("return redis.pcall('CF.ADD', KEYS[1], 'a')", &["cf"], &[]);
    assert_eq!(text(apply(&cache, refused, 30, None)), MAX_EXPANSIONS);
    assert_eq!(filter(&cache, "cf").unwrap().1.num_items(), 125);
}

#[test]
fn cf_add_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally and changes filters in place; the
    // other is in the snapshot `Start` phase and works on copies, which it
    // drops whenever a command reports no change.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    for cache in [&plain, &snapshotting] {
        // A filter that cannot expand, to reach `Filter is full`.
        let fixed = CuckooFilter::new(16, 2, 20, 0).unwrap();
        cache.databases[0].mocha.insert_persistent(
            "fixed".into(),
            MyValue::new(ValueObject::Cuckoo(Arc::new(RwLock::new(fixed)))),
        );
    }

    let mut operations = Vec::new();
    for item in 0..1200 {
        operations.push(vec![
            "CF.ADD".to_string(),
            "grow".into(),
            format!("item:{item}"),
        ]);
    }
    for item in 0..40 {
        operations.push(vec![
            "CF.ADD".to_string(),
            "fixed".into(),
            format!("item:{item}"),
        ]);
    }
    for _ in 0..130 {
        operations.push(vec!["CF.ADD".to_string(), "dup".into(), "same".into()]);
    }

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut full = 0;
    let mut refused = 0;
    for (step, args) in operations.iter().enumerate() {
        let args = args.iter().map(String::as_str).collect::<Vec<_>>();
        let clock = step as u64 + 1;
        let expected = text(apply(&plain, command(&args), clock, None));
        let recorded = queue.len();
        let reply = text(apply(
            &snapshotting,
            command(&args),
            clock,
            Some((&mut queue, &mut revision)),
        ));
        assert_eq!(reply, expected, "{args:?}");
        match reply.as_str() {
            ":1\r\n" => assert_eq!(queue.len(), recorded + 1),
            "-Filter is full\r\n" => full += 1,
            MAX_EXPANSIONS => refused += 1,
            other => panic!("{args:?}: {other}"),
        }
        // Refused commands leave no delta record.
        if reply != ":1\r\n" {
            assert_eq!(queue.len(), recorded, "{args:?}");
        }
    }
    assert!(full > 0);
    assert_eq!(refused, 5);

    for key in ["grow", "fixed", "dup"] {
        let expected = filter(&plain, key).unwrap();
        assert_eq!(filter(&snapshotting, key).unwrap(), expected, "{key}");
    }
    assert!(filter(&plain, "grow").unwrap().1.filter_count() > 1);
    assert_eq!(filter(&plain, "fixed").unwrap().1.filter_count(), 1);
}

#[tokio::test]
async fn cf_add_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // `kept` is well filled before the scan starts, so the writes during the
    // scan evict fingerprints and open a second sub-filter.
    for item in 0..700 {
        let args = ["CF.ADD", "kept", &format!("old:{item}")];
        assert_eq!(text(apply(&cache, command(&args), tick(), None)), ":1\r\n");
    }
    apply(
        &cache,
        command(&["PEXPIRE", "kept", "100000000"]),
        tick(),
        None,
    );
    assert_eq!(filter(&cache, "kept").unwrap().1.filter_count(), 1);

    let batch = (0..40)
        .map(|item| vec!["CF.ADD".to_string(), "kept".into(), format!("exec:{item}")])
        .collect::<Vec<_>>();
    let batch = batch
        .iter()
        .map(|args| args.iter().map(String::as_str).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let batch = batch.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let operations = [
        command(&["CF.ADD", "kept", "single"]),
        exec(&batch),
        eval(
            "for i = 1, 300 do redis.call('CF.ADD', KEYS[1], ARGV[1] .. i) end return 1",
            &["kept"],
            &["lua:"],
        ),
        command(&["CF.ADD", "fresh", "a"]),
        command(&["CF.ADD", "fresh", "a"]),
        eval(
            "for i = 1, 125 do redis.call('CF.ADD', KEYS[1], 'dup') end return 1",
            &["full"],
            &[],
        ),
        command(&["DEL", "fresh"]),
        command(&["CF.ADD", "fresh", "b"]),
        command(&["CF.ADD", "kept", "last"]),
    ];

    let mut cuts = vec![dump(&cache).await];
    let mut queue = Vec::new();
    let mut revision = 7;
    for operation in operations {
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert!(!matches!(reply, Value::Error(_)), "{reply:?}");
        cuts.push(dump(&cache).await);
    }

    // Each CF.ADD is recorded as itself, inside EXEC and Lua as well.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CfAdd(_)))
        .count();
    assert_eq!(recorded, 1 + 40 + 300 + 2 + 125 + 2);
    assert_eq!(queue.len(), recorded + 1);

    // A refused CF.ADD leaves no record and takes no revision.
    let before = (queue.len(), revision);
    for key in ["full", "text"] {
        apply(&cache, command(&["SET", "text", "value"]), tick(), None);
        let reply = apply(
            &cache,
            command(&["CF.ADD", key, "more"]),
            tick(),
            Some((&mut queue, &mut revision)),
        );
        assert!(matches!(reply, Value::Error(_)), "{reply:?}");
        assert_eq!((queue.len(), revision), before);
    }

    let keys = ["kept", "fresh", "full", "absent"];
    let expected = keys.map(|key| filter(&cache, key));
    let (ttl, kept) = expected[0].clone().unwrap();
    assert!(ttl.is_some());
    assert_eq!(kept.num_items(), 700 + 342);
    assert!(kept.filter_count() > 1);
    assert_eq!(expected[1].as_ref().unwrap().1.num_items(), 1);
    assert_eq!(expected[2].as_ref().unwrap().1.filter_count(), 32);
    assert_eq!(expected[3], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| filter(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

/// The usual way to store an item once: look it up, add it when it is absent.
/// The lookup decides whether the script writes, so it must give the same
/// answer on every replica.
const ADD_ONCE: &str = "if redis.call('CF.EXISTS', KEYS[1], ARGV[1]) == 1 then return 0 end \
                        return redis.call('CF.ADD', KEYS[1], ARGV[1])";

#[test]
fn cf_exists_reports_stored_items_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    // A missing key answers like an empty filter and is not created.
    let missing = run(&cache, &["CF.EXISTS", "cf", "a"]);
    assert_eq!(missing.encode_proto(2), b":0\r\n");
    assert_eq!(missing.encode_proto(3), b"#f\r\n");
    assert_eq!(filter(&cache, "cf"), None);

    for item in ["a", ""] {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", item])), ":1\r\n");
    }
    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let stored = filter(&cache, "cf").unwrap();
    assert!(stored.0.is_some());

    let found = run(&cache, &["CF.EXISTS", "cf", "a"]);
    assert_eq!(found.encode_proto(2), b":1\r\n");
    assert_eq!(found.encode_proto(3), b"#t\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cf", ""])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cf", "b"])), ":0\r\n");
    // A lookup changes neither a slot nor the TTL.
    assert_eq!(filter(&cache, "cf").unwrap(), stored);

    // The filter is gone for a read whose clock has reached the expiration.
    let expire_at = stored.0.unwrap();
    let lookup = ["CF.EXISTS", "cf", "a"];
    assert_eq!(read_at(&cache, &lookup, expire_at - 1), ":1\r\n");
    assert_eq!(read_at(&cache, &lookup, expire_at), ":0\r\n");
}

#[test]
fn cf_exists_checks_arity_and_reads_other_types_as_empty() {
    let cache = MyCache::new(2).unwrap();
    for args in [&["CF.EXISTS", "cf"][..], &["CF.EXISTS", "cf", "a", "b"]] {
        assert_eq!(
            text(run(&cache, args)),
            "-ERR wrong number of arguments for 'cf.exists' command\r\n",
            "{args:?}"
        );
    }

    // RedisBloom does not reply WRONGTYPE to a lookup.
    assert_eq!(text(run(&cache, &["SET", "text", "a"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    for key in ["text", "bloom"] {
        let reply = run(&cache, &["CF.EXISTS", key, "a"]);
        assert_eq!(reply.encode_proto(2), b":0\r\n", "{key}");
        assert_eq!(reply.encode_proto(3), b"#f\r\n", "{key}");
    }
    assert_eq!(text(run(&cache, &["GET", "text"])), "$1\r\na\r\n");
    assert_eq!(text(run(&cache, &["BF.EXISTS", "bloom", "a"])), ":1\r\n");
}

#[test]
fn cf_exists_finds_every_stored_item_in_every_sub_filter() {
    let cache = MyCache::new(2).unwrap();
    let lookups = |prefix: &str| {
        (0..3000)
            .filter(|item| {
                let item = format!("{prefix}:{item}");
                text(run(&cache, &["CF.EXISTS", "cf", &item])) == ":1\r\n"
            })
            .count()
    };
    for item in 0..3000 {
        let item = format!("stored:{item}");
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", &item])), ":1\r\n");
    }
    // The early items stay in the oldest sub-filter, and inserts into a
    // crowded sub-filter moved fingerprints to their other bucket.
    assert!(filter(&cache, "cf").unwrap().1.filter_count() > 2);

    // Without deletions a cuckoo filter has no false negatives.
    assert_eq!(lookups("stored"), 3000);
    // One-byte fingerprints give some false positives, but only a few.
    let false_positives = lookups("absent");
    assert!((1..300).contains(&false_positives), "{false_positives}");
}

#[test]
fn cf_exists_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CF.EXISTS", "cf", "a"],
        &["CF.ADD", "cf", "a"],
        &["CF.EXISTS", "cf", "a"],
        &["CF.EXISTS", "text", "a"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(reply.encode_proto(2), b"*4\r\n:0\r\n:1\r\n:1\r\n:0\r\n");
    assert_eq!(reply.encode_proto(3), b"*4\r\n#f\r\n#t\r\n#t\r\n#f\r\n");

    // Scripts speak RESP2 unless they ask otherwise: the reply is 0 or 1.
    let add_once = |item, clock| text(apply(&cache, eval(ADD_ONCE, &["cf"], &[item]), clock, None));
    assert_eq!(add_once("b", 20), ":1\r\n");
    assert_eq!(add_once("b", 30), ":0\r\n");
    assert_eq!(add_once("a", 40), ":0\r\n");
    assert_eq!(filter(&cache, "cf").unwrap().1.num_items(), 2);
}

#[tokio::test]
async fn cf_exists_in_the_log_agrees_on_replicas_and_leaves_no_snapshot_record() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where each CF.ADD publishes a changed copy of the filter
    // that the next lookup has to read.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let full = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut added = 0;
    let mut clock = 0;
    for step in 0..2000 {
        // The last 500 items repeat earlier ones, so the script skips them.
        let item = format!("item:{}", step % 1500);
        clock += 1;
        let expected = text(apply(
            &plain,
            eval(ADD_ONCE, &["cf"], &[&item]),
            clock,
            None,
        ));
        let recorded = queue.len();
        let reply = text(apply(
            &snapshotting,
            eval(ADD_ONCE, &["cf"], &[&item]),
            clock,
            Some((&mut queue, &mut revision)),
        ));
        assert_eq!(reply, expected, "{item}");
        // The lookup is not recorded; the CF.ADD it allowed is.
        let wrote = usize::from(reply == ":1\r\n");
        assert_eq!(queue.len(), recorded + wrote, "{item}");
        assert!(step < 1500 || wrote == 0, "{item}");
        added += wrote;
    }
    // A few first-time items were skipped as false positives. Every replica
    // has to skip the same ones.
    assert!((1350..1500).contains(&added), "{added}");
    let expected = filter(&plain, "cf").unwrap();
    assert_eq!(expected.1.num_items(), added as u64);
    assert!(expected.1.filter_count() > 1);
    assert_eq!(filter(&snapshotting, "cf").unwrap(), expected);
    assert!(
        queue
            .iter()
            .all(|delta| matches!(delta.request, BaseOperation::CfAdd(_)))
    );

    // Lookups alone take no record and no revision, and create no key.
    let before = (queue.len(), revision);
    let lookups = exec(&[&["CF.EXISTS", "cf", "item:1"], &["CF.EXISTS", "none", "a"]]);
    let reply = apply(
        &snapshotting,
        lookups,
        clock + 1,
        Some((&mut queue, &mut revision)),
    );
    assert_eq!(reply.encode_proto(2), b"*2\r\n:1\r\n:0\r\n");
    assert_eq!((queue.len(), revision), before);
    assert_eq!(filter(&snapshotting, "none"), None);

    // The snapshot taken before these writes plus the records gives the live
    // filter, so replay does not need the lookups.
    let restored = restore(&full, &queue, clock).await;
    assert_eq!(filter(&restored, "cf").unwrap(), expected);
}

#[test]
fn cf_exists_never_observes_an_insert_in_progress() {
    // An insert into a crowded sub-filter moves fingerprints between buckets
    // before it settles. A lease read runs beside the apply thread and must see
    // the filter only before or after such an insert, as it would in Redis.
    let cache = MyCache::new(2).unwrap();
    for item in 0..800 {
        let item = format!("old:{item}");
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", &item])), ":1\r\n");
    }
    let lookups = (0..800)
        .map(|item| command(&["CF.EXISTS", "cf", &format!("old:{item}")]))
        .collect::<Vec<_>>();
    let inserts = (0..4000)
        .map(|item| command(&["CF.ADD", "cf", &format!("new:{item}")]))
        .collect::<Vec<_>>();

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let finished = done.load(Ordering::Acquire);
                    for lookup in &lookups {
                        let Operation::Read(read) = lookup.clone() else {
                            unreachable!()
                        };
                        assert_eq!(text(read_request(&cache, read, 0, 1_000)), ":1\r\n");
                    }
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where an insert
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for (step, insert) in inserts.into_iter().enumerate() {
            let snapshot = (step >= 2000).then_some((&mut queue, &mut revision));
            let reply = apply(&cache, insert, 2_000 + step as u64, snapshot);
            assert_eq!(text(reply), ":1\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });
    assert_eq!(filter(&cache, "cf").unwrap().1.num_items(), 4800);
}

#[test]
fn cf_del_removes_one_copy_at_a_time_and_keeps_the_key() {
    let cache = MyCache::new(2).unwrap();
    for item in ["a", "a", "b"] {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", item])), ":1\r\n");
    }
    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let (ttl, _) = filter(&cache, "cf").unwrap();
    assert!(ttl.is_some());

    let deleted = run(&cache, &["CF.DEL", "cf", "a"]);
    assert_eq!(deleted.encode_proto(2), b":1\r\n");
    assert_eq!(deleted.encode_proto(3), b"#t\r\n");
    // The second copy is still there.
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.DEL", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "cf", "a"])), ":0\r\n");

    let unchanged = filter(&cache, "cf").unwrap();
    let missing = run(&cache, &["CF.DEL", "cf", "a"]);
    assert_eq!(missing.encode_proto(2), b":0\r\n");
    assert_eq!(missing.encode_proto(3), b"#f\r\n");
    assert_eq!(filter(&cache, "cf").unwrap(), unchanged);

    // Deleting the last item leaves an empty filter under the key and its TTL.
    assert_eq!(text(run(&cache, &["CF.DEL", "cf", "b"])), ":1\r\n");
    let (kept, stored) = filter(&cache, "cf").unwrap();
    assert_eq!(kept, ttl);
    assert_eq!((stored.num_items(), stored.filter_count()), (0, 1));
    assert_eq!(text(run(&cache, &["TYPE", "cf"])), "+MBbloomCF\r\n");
}

#[test]
fn cf_del_checks_arity_and_reports_a_missing_or_other_key_as_not_found() {
    let cache = MyCache::new(2).unwrap();
    for args in [&["CF.DEL", "cf"][..], &["CF.DEL", "cf", "a", "b"]] {
        assert_eq!(
            text(run(&cache, args)),
            "-ERR wrong number of arguments for 'cf.del' command\r\n",
            "{args:?}"
        );
    }

    let missing = run(&cache, &["CF.DEL", "cf", "a"]);
    assert_eq!(
        String::from_utf8(missing.encode_proto(2)).unwrap(),
        NOT_FOUND
    );
    assert_eq!(
        String::from_utf8(missing.encode_proto(3)).unwrap(),
        NOT_FOUND
    );
    assert_eq!(filter(&cache, "cf"), None);

    // RedisBloom does not reply WRONGTYPE here either.
    assert_eq!(text(run(&cache, &["SET", "text", "a"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    for key in ["text", "bloom"] {
        assert_eq!(text(run(&cache, &["CF.DEL", key, "a"])), NOT_FOUND, "{key}");
    }
    assert_eq!(text(run(&cache, &["GET", "text"])), "$1\r\na\r\n");
    assert_eq!(text(run(&cache, &["BF.EXISTS", "bloom", "a"])), ":1\r\n");
}

#[test]
fn cf_del_compacts_and_lets_a_full_chain_take_items_again() {
    let cache = MyCache::new(2).unwrap();
    let shape = || {
        let (_, stored) = filter(&cache, "cf").unwrap();
        (stored.num_items(), stored.filter_count())
    };
    // 31 sub-filters with four copies each and a 32nd with one.
    for _ in 0..125 {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", "dup"])), ":1\r\n");
    }
    assert_eq!(shape(), (125, 32));

    // Copies leave from the newest sub-filter. Eleven deletions empty three
    // sub-filters but stay within a tenth of the 114 items left, so nothing is
    // compacted and the chain still counts as fully expanded.
    for _ in 0..11 {
        assert_eq!(text(run(&cache, &["CF.DEL", "cf", "dup"])), ":1\r\n");
    }
    assert_eq!(shape(), (114, 32));
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "dup"])), MAX_EXPANSIONS);

    // The twelfth exceeds a tenth of 113. Compaction drops the three empty
    // sub-filters and stops at the 29th: its last copy fits nowhere older.
    assert_eq!(text(run(&cache, &["CF.DEL", "cf", "dup"])), ":1\r\n");
    assert_eq!(shape(), (113, 29));
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "dup"])), ":1\r\n");
    assert_eq!(shape(), (114, 29));
}

#[test]
fn cf_del_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CF.ADD", "cf", "a"],
        &["CF.DEL", "cf", "a"],
        &["CF.EXISTS", "cf", "a"],
        &["CF.DEL", "cf", "a"],
        &["CF.DEL", "none", "a"],
        &["CF.DEL", "text", "a"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        format!("*6\r\n:1\r\n:1\r\n:0\r\n:0\r\n{NOT_FOUND}{NOT_FOUND}")
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        format!("*6\r\n#t\r\n#t\r\n#f\r\n#f\r\n{NOT_FOUND}{NOT_FOUND}")
    );

    // Scripts speak RESP2 unless they ask otherwise: the reply is 0 or 1.
    let script = eval(
        "for i = 1, 3 do redis.call('CF.ADD', KEYS[1], ARGV[1]) end \
         local deleted = 0 \
         while redis.call('CF.DEL', KEYS[1], ARGV[1]) == 1 do deleted = deleted + 1 end \
         return deleted",
        &["cf"],
        &["b"],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), ":3\r\n");
    assert_eq!(filter(&cache, "cf").unwrap().1.num_items(), 0);

    let refused = eval("return redis.pcall('CF.DEL', KEYS[1], 'a')", &["none"], &[]);
    assert_eq!(text(apply(&cache, refused, 30, None)), NOT_FOUND);
    assert_eq!(filter(&cache, "none"), None);
}

#[test]
fn cf_del_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica deletes and compacts in place; the other is in the snapshot
    // `Start` phase and works on copies, which it drops whenever a command
    // reports no change.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    let mut operations = Vec::new();
    let mut push = |command: &str, key: &str, item: String| {
        operations.push(vec![command.to_string(), key.to_string(), item]);
    };
    for item in 0..2500 {
        push("CF.ADD", "grow", format!("item:{item}"));
    }
    for step in 0..3000 {
        // After 2500 steps the items repeat: those deletions find nothing.
        push("CF.DEL", "grow", format!("item:{}", step * 7 % 2500));
        if step % 5 == 0 {
            push("CF.ADD", "grow", format!("again:{step}"));
        }
        if step % 500 == 0 {
            push("CF.DEL", "none", format!("item:{step}"));
        }
    }

    let mut queue = Vec::new();
    let mut revision = 0;
    let (mut misses, mut not_found, mut widest) = (0, 0, 0);
    for (step, args) in operations.iter().enumerate() {
        let args = args.iter().map(String::as_str).collect::<Vec<_>>();
        let clock = step as u64 + 1;
        let expected = text(apply(&plain, command(&args), clock, None));
        let recorded = (queue.len(), revision);
        let reply = text(apply(
            &snapshotting,
            command(&args),
            clock,
            Some((&mut queue, &mut revision)),
        ));
        assert_eq!(reply, expected, "{args:?}");
        match reply.as_str() {
            // Every change is recorded as the command that made it.
            ":1\r\n" => assert_eq!(queue.len(), recorded.0 + 1, "{args:?}"),
            // A deletion that found nothing leaves no record and no revision.
            ":0\r\n" | NOT_FOUND => {
                assert_eq!((queue.len(), revision), recorded, "{args:?}");
                misses += usize::from(reply == ":0\r\n");
                not_found += usize::from(reply == NOT_FOUND);
            }
            other => panic!("{args:?}: {other}"),
        }
        widest = widest.max(filter(&plain, "grow").unwrap().1.filter_count());
    }
    assert!(misses > 0);
    assert_eq!(not_found, 6);

    // Compaction folded the chain on both replicas in the same way.
    let expected = filter(&plain, "grow").unwrap();
    assert!(widest > 2 && expected.1.filter_count() < widest);
    assert_eq!(filter(&snapshotting, "grow").unwrap(), expected);
    assert_eq!(filter(&snapshotting, "none"), None);
}

#[tokio::test]
async fn cf_del_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // `kept` has two sub-filters before the scan starts, so the deletions
    // during the scan cross the compaction threshold more than once.
    for item in 0..1500 {
        let args = ["CF.ADD", "kept", &format!("old:{item}")];
        assert_eq!(text(apply(&cache, command(&args), tick(), None)), ":1\r\n");
    }
    for _ in 0..3 {
        apply(&cache, command(&["CF.ADD", "gone", "a"]), tick(), None);
    }
    apply(
        &cache,
        command(&["PEXPIRE", "kept", "100000000"]),
        tick(),
        None,
    );
    assert_eq!(filter(&cache, "kept").unwrap().1.filter_count(), 2);

    let batch = (1..=150)
        .map(|item| vec!["CF.DEL".to_string(), "kept".into(), format!("old:{item}")])
        .collect::<Vec<_>>();
    let batch = batch
        .iter()
        .map(|args| args.iter().map(String::as_str).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let batch = batch.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let delete_range = "local deleted = 0 \
                        for i = tonumber(ARGV[1]), tonumber(ARGV[2]) do \
                          deleted = deleted + redis.call('CF.DEL', KEYS[1], 'old:' .. i) \
                        end \
                        return deleted";
    let operations = [
        (command(&["CF.DEL", "kept", "old:0"]), 1),
        (exec(&batch), 150),
        (eval(delete_range, &["kept"], &["151", "700"]), 550),
        (command(&["CF.ADD", "kept", "new"]), 0),
        (command(&["CF.DEL", "gone", "a"]), 1),
        (command(&["CF.DEL", "gone", "a"]), 1),
        (command(&["CF.DEL", "gone", "a"]), 1),
        (command(&["DEL", "gone"]), 0),
        (command(&["CF.ADD", "gone", "b"]), 0),
        (command(&["CF.DEL", "gone", "b"]), 1),
        (eval(delete_range, &["kept"], &["701", "1400"]), 700),
    ];

    let mut cuts = vec![dump(&cache).await];
    let mut queue = Vec::new();
    let mut revision = 7;
    let mut deletions = 0;
    for (operation, deleted) in operations {
        let reply = apply(&cache, operation, tick(), Some((&mut queue, &mut revision)));
        assert!(!matches!(reply, Value::Error(_)), "{reply:?}");
        deletions += deleted;
        cuts.push(dump(&cache).await);
    }

    // Each successful CF.DEL is recorded as itself, inside EXEC and Lua as well.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CfDel(_)))
        .count();
    assert_eq!(recorded, deletions);
    assert_eq!(queue.len(), recorded + 3);

    // A CF.DEL that deletes nothing leaves no record and takes no revision.
    apply(&cache, command(&["SET", "text", "value"]), tick(), None);
    let before = (queue.len(), revision);
    for (key, expected) in [("kept", ":0\r\n"), ("none", NOT_FOUND), ("text", NOT_FOUND)] {
        let reply = apply(
            &cache,
            command(&["CF.DEL", key, "old:0"]),
            tick(),
            Some((&mut queue, &mut revision)),
        );
        assert_eq!(text(reply), expected, "{key}");
        assert_eq!((queue.len(), revision), before, "{key}");
    }

    let keys = ["kept", "gone", "none"];
    let expected = keys.map(|key| filter(&cache, key));
    let (ttl, kept) = expected[0].clone().unwrap();
    assert!(ttl.is_some());
    // 99 old items and the new one are left, back in a single sub-filter.
    assert_eq!((kept.num_items(), kept.filter_count()), (100, 1));
    assert_eq!(expected[1].as_ref().unwrap().1.num_items(), 0);
    assert_eq!(expected[2], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| filter(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

#[test]
fn cf_exists_never_observes_a_delete_or_compaction_in_progress() {
    // Compaction moves the fingerprints of items that stay into other
    // sub-filters. A lease read beside the apply thread must find those items
    // at every moment, as it would in Redis.
    let cache = MyCache::new(2).unwrap();
    let add = |item: String| assert_eq!(text(run(&cache, &["CF.ADD", "cf", &item])), ":1\r\n");
    for item in 0..3000 {
        add(format!("drop:{item}"));
        if item % 4 == 0 {
            add(format!("keep:{item}"));
        }
    }
    let sub_filters = filter(&cache, "cf").unwrap().1.filter_count();
    assert!(sub_filters > 2);

    let lookups = (0..3000)
        .step_by(4)
        .map(|item| command(&["CF.EXISTS", "cf", &format!("keep:{item}")]))
        .collect::<Vec<_>>();
    let deletions = (0..3000)
        .map(|item| command(&["CF.DEL", "cf", &format!("drop:{item}")]))
        .collect::<Vec<_>>();

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let finished = done.load(Ordering::Acquire);
                    for lookup in &lookups {
                        let Operation::Read(read) = lookup.clone() else {
                            unreachable!()
                        };
                        assert_eq!(text(read_request(&cache, read, 0, 1_000)), ":1\r\n");
                    }
                    if finished {
                        break;
                    }
                }
            });
        }

        // The second half runs in the snapshot `Start` phase, where a deletion
        // changes a copy and then publishes it.
        let mut queue = Vec::new();
        let mut revision = 0;
        for (step, deletion) in deletions.into_iter().enumerate() {
            let snapshot = (step >= 1500).then_some((&mut queue, &mut revision));
            let reply = apply(&cache, deletion, 2_000 + step as u64, snapshot);
            assert_eq!(text(reply), ":1\r\n", "{step}");
        }
        done.store(true, Ordering::Release);
    });
    let (_, stored) = filter(&cache, "cf").unwrap();
    assert_eq!(stored.num_items(), 750);
    assert!(stored.filter_count() < sub_filters);
}

/// The number in an integer reply.
fn integer(reply: Value) -> u64 {
    let reply = text(reply);
    let digits = reply
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix("\r\n"));
    digits
        .and_then(|digits| digits.parse().ok())
        .unwrap_or_else(|| panic!("not an integer reply: {reply:?}"))
}

#[test]
fn cf_count_reports_the_copies_of_an_item_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    // A missing key answers like an empty filter and is not created. The reply
    // is an integer in RESP3 as well.
    let missing = run(&cache, &["CF.COUNT", "cf", "a"]);
    assert_eq!(missing.encode_proto(2), b":0\r\n");
    assert_eq!(missing.encode_proto(3), b":0\r\n");
    assert_eq!(filter(&cache, "cf"), None);

    for item in ["a", "a", "a", "b"] {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", item])), ":1\r\n");
    }
    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let stored = filter(&cache, "cf").unwrap();

    let copies = run(&cache, &["CF.COUNT", "cf", "a"]);
    assert_eq!(copies.encode_proto(2), b":3\r\n");
    assert_eq!(copies.encode_proto(3), b":3\r\n");
    assert_eq!(text(run(&cache, &["CF.COUNT", "cf", "b"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.COUNT", "cf", "c"])), ":0\r\n");
    // Counting changes neither a slot nor the TTL.
    assert_eq!(filter(&cache, "cf").unwrap(), stored);

    // The filter is gone for a read whose clock has reached the expiration.
    let expire_at = stored.0.unwrap();
    let count = ["CF.COUNT", "cf", "a"];
    assert_eq!(read_at(&cache, &count, expire_at - 1), ":3\r\n");
    assert_eq!(read_at(&cache, &count, expire_at), ":0\r\n");

    assert_eq!(text(run(&cache, &["CF.DEL", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.COUNT", "cf", "a"])), ":2\r\n");
}

#[test]
fn cf_count_checks_arity_and_reads_other_types_as_empty() {
    let cache = MyCache::new(2).unwrap();
    for args in [&["CF.COUNT", "cf"][..], &["CF.COUNT", "cf", "a", "b"]] {
        assert_eq!(
            text(run(&cache, args)),
            "-ERR wrong number of arguments for 'cf.count' command\r\n",
            "{args:?}"
        );
    }

    // RedisBloom does not reply WRONGTYPE to a lookup.
    assert_eq!(text(run(&cache, &["SET", "text", "a"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    for key in ["text", "bloom"] {
        let reply = run(&cache, &["CF.COUNT", key, "a"]);
        assert_eq!(reply.encode_proto(2), b":0\r\n", "{key}");
        assert_eq!(reply.encode_proto(3), b":0\r\n", "{key}");
    }
    assert_eq!(text(run(&cache, &["GET", "text"])), "$1\r\na\r\n");
    assert_eq!(text(run(&cache, &["BF.EXISTS", "bloom", "a"])), ":1\r\n");
}

#[test]
fn cf_count_adds_up_every_sub_filter() {
    let cache = MyCache::new(2).unwrap();
    // Four copies per sub-filter, so the count has to cross all 32 of them.
    for copies in 1..=125 {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", "dup"])), ":1\r\n");
        assert_eq!(integer(run(&cache, &["CF.COUNT", "cf", "dup"])), copies);
    }
    assert_eq!(filter(&cache, "cf").unwrap().1.filter_count(), 32);
    assert_eq!(integer(run(&cache, &["CF.COUNT", "cf", "other"])), 0);

    // Deletions and the compaction they start keep the count exact.
    for copies in (0..125).rev() {
        assert_eq!(text(run(&cache, &["CF.DEL", "cf", "dup"])), ":1\r\n");
        assert_eq!(integer(run(&cache, &["CF.COUNT", "cf", "dup"])), copies);
    }
    assert_eq!(filter(&cache, "cf").unwrap().1.filter_count(), 1);
}

#[test]
fn cf_count_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CF.COUNT", "cf", "a"],
        &["CF.ADD", "cf", "a"],
        &["CF.ADD", "cf", "a"],
        &["CF.COUNT", "cf", "a"],
        &["CF.DEL", "cf", "a"],
        &["CF.COUNT", "cf", "a"],
        &["CF.COUNT", "text", "a"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        reply.encode_proto(2),
        b"*7\r\n:0\r\n:1\r\n:1\r\n:2\r\n:1\r\n:1\r\n:0\r\n"
    );
    assert_eq!(
        reply.encode_proto(3),
        b"*7\r\n:0\r\n#t\r\n#t\r\n:2\r\n#t\r\n:1\r\n:0\r\n"
    );

    // The count decides how often the script writes.
    let fill = eval(
        "while redis.call('CF.COUNT', KEYS[1], ARGV[1]) < tonumber(ARGV[2]) do \
           redis.call('CF.ADD', KEYS[1], ARGV[1]) \
         end \
         return redis.call('CF.COUNT', KEYS[1], ARGV[1])",
        &["cf"],
        &["a", "7"],
    );
    assert_eq!(text(apply(&cache, fill, 20, None)), ":7\r\n");
    assert_eq!(filter(&cache, "cf").unwrap().1.num_items(), 7);
}

#[tokio::test]
async fn cf_count_in_the_log_agrees_on_replicas_and_leaves_no_snapshot_record() {
    // Stores an item until the filter reports two copies of it. The count
    // includes other items with the same fingerprint and bucket, so it decides
    // which commands write and has to be the same on every replica.
    const TOP_UP: &str = "local copies = redis.call('CF.COUNT', KEYS[1], ARGV[1]) \
                          if copies < 2 then redis.call('CF.ADD', KEYS[1], ARGV[1]) end \
                          return copies";
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where each CF.ADD publishes a changed copy of the filter
    // that the next count has to read.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let full = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut written = 0;
    let mut shared = 0;
    let mut clock = 0;
    for step in 0..3000 {
        // Every item comes three times; its third round must find two copies.
        let item = format!("item:{}", step % 1000);
        clock += 1;
        let expected = integer(apply(&plain, eval(TOP_UP, &["cf"], &[&item]), clock, None));
        let recorded = queue.len();
        let copies = integer(apply(
            &snapshotting,
            eval(TOP_UP, &["cf"], &[&item]),
            clock,
            Some((&mut queue, &mut revision)),
        ));
        assert_eq!(copies, expected, "{item}");
        // The count is not recorded; the CF.ADD it allowed is.
        let wrote = usize::from(copies < 2);
        assert_eq!(queue.len(), recorded + wrote, "{item}");
        assert!(step < 2000 || wrote == 0, "{item}");
        written += wrote;
        shared += usize::from(copies > step / 1000);
    }
    // Some items found copies that other items had stored and wrote less.
    assert!(shared > 0 && written < 2000, "{shared} {written}");
    let expected = filter(&plain, "cf").unwrap();
    assert_eq!(expected.1.num_items(), written as u64);
    assert!(expected.1.filter_count() > 1);
    assert_eq!(filter(&snapshotting, "cf").unwrap(), expected);
    assert!(
        queue
            .iter()
            .all(|delta| matches!(delta.request, BaseOperation::CfAdd(_)))
    );

    // Counts alone take no record and no revision, and create no key.
    let before = (queue.len(), revision);
    let counts = exec(&[&["CF.COUNT", "cf", "item:1"], &["CF.COUNT", "none", "a"]]);
    let reply = apply(
        &snapshotting,
        counts,
        clock + 1,
        Some((&mut queue, &mut revision)),
    );
    assert_eq!(reply.encode_proto(2), b"*2\r\n:2\r\n:0\r\n");
    assert_eq!((queue.len(), revision), before);
    assert_eq!(filter(&snapshotting, "none"), None);

    // The snapshot taken before these writes plus the records gives the live
    // filter, so replay does not need the counts.
    let restored = restore(&full, &queue, clock).await;
    assert_eq!(filter(&restored, "cf").unwrap(), expected);
}

#[test]
fn cf_count_never_observes_a_write_in_progress() {
    // An insert takes a fingerprint out of its slot before it puts it into the
    // other bucket, and compaction copies one to an older sub-filter before it
    // clears the slot it came from. A count taken in between would be one too
    // low or one too high. Seen from a lease read, the count of an item that
    // is never deleted therefore only rises while other items are added and
    // only falls, never below one, while they are deleted.
    let cache = MyCache::new(2).unwrap();
    for item in 0..800 {
        let item = format!("keep:{item}");
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", &item])), ":1\r\n");
    }
    let counts = (0..800)
        .map(|item| command(&["CF.COUNT", "cf", &format!("keep:{item}")]))
        .collect::<Vec<_>>();
    let writes = |name: &str| {
        (0..4000)
            .map(|item| command(&[name, "cf", &format!("other:{item}")]))
            .collect::<Vec<_>>()
    };

    let observe = |rising: bool, operations: Vec<Operation>, clock: u64| {
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let mut seen = vec![if rising { 1 } else { u64::MAX }; counts.len()];
                    loop {
                        let finished = done.load(Ordering::Acquire);
                        for (count, seen) in counts.iter().zip(&mut seen) {
                            let Operation::Read(read) = count.clone() else {
                                unreachable!()
                            };
                            let now = integer(read_request(&cache, read, 0, 1_000));
                            let in_order = if rising { now >= *seen } else { now <= *seen };
                            assert!(now >= 1 && in_order, "{seen} then {now}");
                            *seen = now;
                        }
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
            for (step, operation) in operations.into_iter().enumerate() {
                let snapshot = (step >= 2000).then_some((&mut queue, &mut revision));
                let reply = apply(&cache, operation, clock + step as u64, snapshot);
                assert_eq!(text(reply), ":1\r\n", "{step}");
            }
            done.store(true, Ordering::Release);
        });
    };

    observe(true, writes("CF.ADD"), 2_000);
    let grown = filter(&cache, "cf").unwrap().1;
    assert_eq!(grown.num_items(), 4800);
    assert!(grown.filter_count() > 2);

    observe(false, writes("CF.DEL"), 10_000);
    let (_, shrunk) = filter(&cache, "cf").unwrap();
    assert_eq!(shrunk.num_items(), 800);
    assert!(shrunk.filter_count() < grown.filter_count());
}

const ITEM_EXISTS: &str = "-ERR item exists\r\n";
const FILTER_FULL: &str = "-Filter is full\r\n";

/// Creates the filter on first use and then stores the item. The reservation
/// decides the layout every later write works on.
const RESERVE_ONCE: &str = "if redis.call('EXISTS', KEYS[1]) == 0 then \
                              redis.call('CF.RESERVE', KEYS[1], ARGV[1], 'EXPANSION', ARGV[2]) \
                            end \
                            return redis.call('CF.ADD', KEYS[1], ARGV[3])";

/// The filter the engine builds from the same parameters and inserts. An
/// insert the engine refuses changes nothing.
fn built(
    (capacity, bucket_size, max_iterations, expansion): (u64, u8, u16, u16),
    items: &[&str],
) -> CuckooFilter {
    let mut filter = CuckooFilter::new(capacity, bucket_size, max_iterations, expansion).unwrap();
    for item in items {
        let _ = filter.insert(item.as_bytes());
    }
    filter
}

#[test]
fn cf_reserve_creates_an_empty_filter_with_the_requested_layout() {
    let cache = MyCache::new(2).unwrap();
    let reserved = run(&cache, &["CF.RESERVE", "cf", "1000"]);
    assert_eq!(reserved.encode_proto(2), b"+OK\r\n");
    assert_eq!(reserved.encode_proto(3), b"+OK\r\n");
    assert_eq!(text(run(&cache, &["TYPE", "cf"])), "+MBbloomCF\r\n");

    // No TTL, and the default bucket size, eviction limit and expansion. 1000
    // slots round up to the 512 buckets CF.ADD starts a filter with.
    let (ttl, stored) = filter(&cache, "cf").unwrap();
    assert_eq!(ttl, None);
    assert_eq!(stored, built((1000, 2, 20, 1), &[]));
    assert_eq!(stored, CuckooFilter::redis_default().unwrap());

    // Options in any order and case; EXPANSION 3 rounds up to 4.
    let args = [
        "cf.reserve",
        "custom",
        "1000",
        "expansion",
        "3",
        "BucketSize",
        "3",
        "MAXITERATIONS",
        "7",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let (_, custom) = filter(&cache, "custom").unwrap();
    assert_eq!(custom, built((1000, 3, 7, 3), &[]));
    assert_eq!(custom, built((1000, 3, 7, 4), &[]));
    assert_ne!(custom, stored);

    // The smallest and the most finely divided filters RedisBloom accepts.
    let args = [
        "CF.RESERVE",
        "tiny",
        "2",
        "BUCKETSIZE",
        "1",
        "EXPANSION",
        "0",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(filter(&cache, "tiny").unwrap().1, built((2, 1, 20, 0), &[]));
    let args = ["CF.RESERVE", "wide", "510", "BUCKETSIZE", "255"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(
        filter(&cache, "wide").unwrap().1,
        built((510, 255, 20, 1), &[])
    );

    // A reserved filter is empty but present: CF.DEL misses instead of
    // reporting a missing key, and the other commands work on it.
    assert_eq!(text(run(&cache, &["CF.EXISTS", "custom", "a"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["CF.COUNT", "custom", "a"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["CF.DEL", "custom", "a"])), ":0\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "custom", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.EXISTS", "custom", "a"])), ":1\r\n");
    assert_eq!(
        filter(&cache, "custom").unwrap().1,
        built((1000, 3, 7, 3), &["a"])
    );
}

#[test]
fn cf_reserve_refuses_a_key_that_holds_a_value() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "added", "a"])), ":1\r\n");
    let args = ["CF.RESERVE", "cf", "64", "BUCKETSIZE", "4"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let before = ["cf", "added"].map(|key| filter(&cache, key));
    assert!(before[0].as_ref().unwrap().0.is_some());

    // A cuckoo filter is never replaced or resized, however it was created.
    for args in [
        &["CF.RESERVE", "cf", "64", "BUCKETSIZE", "4"][..],
        &["CF.RESERVE", "cf", "100000"],
        &["CF.RESERVE", "added", "64"],
    ] {
        assert_eq!(text(run(&cache, args)), ITEM_EXISTS, "{args:?}");
    }
    for key in ["text", "bloom"] {
        assert_eq!(
            text(run(&cache, &["CF.RESERVE", key, "64"])),
            WRONG_TYPE,
            "{key}"
        );
    }
    assert_eq!(["cf", "added"].map(|key| filter(&cache, key)), before);
    assert_eq!(text(run(&cache, &["GET", "text"])), "$5\r\nvalue\r\n");
    assert_eq!(text(run(&cache, &["BF.EXISTS", "bloom", "a"])), ":1\r\n");

    // The arguments are checked before the key is looked at.
    for key in ["cf", "text", "none"] {
        assert_eq!(
            text(run(&cache, &["CF.RESERVE", key, "many"])),
            "-Bad capacity\r\n",
            "{key}"
        );
        assert_eq!(
            text(run(&cache, &["CF.RESERVE", key, "64", "BUCKETSIZE"])),
            "-ERR wrong number of arguments for 'cf.reserve' command\r\n",
            "{key}"
        );
        assert_eq!(
            text(run(&cache, &["CF.RESERVE", key, "3"])),
            "-Capacity must be in the range [2 * BUCKETSIZE, 1073741824]\r\n",
            "{key}"
        );
    }
    assert_eq!(filter(&cache, "none"), None);

    // Once the key is deleted or has expired, it can be reserved again, with
    // another layout and without the old TTL.
    assert_eq!(text(run(&cache, &["DEL", "added"])), ":1\r\n");
    let args = ["CF.RESERVE", "added", "8", "EXPANSION", "0"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(
        filter(&cache, "added"),
        Some((None, built((8, 2, 20, 0), &[])))
    );

    let expiry = before[0].as_ref().unwrap().0.unwrap();
    let reserve = || command(&["CF.RESERVE", "cf", "8", "MAXITERATIONS", "3"]);
    assert_eq!(
        text(apply(&cache, reserve(), expiry - 1, None)),
        ITEM_EXISTS
    );
    assert_eq!(text(apply(&cache, reserve(), expiry, None)), "+OK\r\n");
    assert_eq!(filter(&cache, "cf"), Some((None, built((8, 2, 3, 1), &[]))));
}

#[test]
fn cf_reserve_parameters_decide_how_the_filter_fills_and_grows() {
    let cache = MyCache::new(2).unwrap();
    // EXPANSION 0 fixes the filter at its eight slots.
    let args = ["CF.RESERVE", "fixed", "8", "EXPANSION", "0"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let mut model = built((8, 2, 20, 0), &[]);
    let mut refused = 0;
    for item in 0..40 {
        let item = format!("item:{item}");
        let expected = match model.insert(item.as_bytes()) {
            Ok(()) => ":1\r\n",
            Err(_) => {
                refused += 1;
                FILTER_FULL
            }
        };
        assert_eq!(
            text(run(&cache, &["CF.ADD", "fixed", &item])),
            expected,
            "{item}"
        );
    }
    assert!(refused >= 32, "{refused}");
    assert_eq!(filter(&cache, "fixed").unwrap().1, model);
    assert_eq!(model.filter_count(), 1);

    // The same capacity with EXPANSION 2 doubles every new sub-filter: the
    // seventh holds 8 * 2^6 slots.
    let args = ["CF.RESERVE", "grow", "8", "EXPANSION", "2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let mut model = built((8, 2, 20, 2), &[]);
    for item in 0..400 {
        let item = format!("item:{item}");
        model.insert(item.as_bytes()).unwrap();
        assert_eq!(
            text(run(&cache, &["CF.ADD", "grow", &item])),
            ":1\r\n",
            "{item}"
        );
    }
    let (_, grown) = filter(&cache, "grow").unwrap();
    assert_eq!(grown, model);
    assert!((6..=8).contains(&grown.filter_count()), "{grown:?}");
    assert!(grown.estimated_heap_usage() >= 8 * ((1 << grown.filter_count()) - 1));

    // The limit on the number of sub-filters is not a parameter: a reserved
    // filter stops at 32 like any other.
    let args = ["CF.RESERVE", "chain", "4", "MAXITERATIONS", "1"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    let mut replies = (0..200).map(|_| text(run(&cache, &["CF.ADD", "chain", "dup"])));
    assert!(replies.any(|reply| reply == MAX_EXPANSIONS));
    assert_eq!(filter(&cache, "chain").unwrap().1.filter_count(), 32);
}

#[test]
fn cf_reserve_runs_inside_exec_and_lua() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CF.RESERVE", "cf", "64", "BUCKETSIZE", "4"],
        &["CF.RESERVE", "cf", "64", "BUCKETSIZE", "4"],
        &["CF.ADD", "cf", "a"],
        &["CF.COUNT", "cf", "a"],
        &["CF.RESERVE", "text", "64"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        format!("*5\r\n+OK\r\n{ITEM_EXISTS}:1\r\n:1\r\n{WRONG_TYPE}")
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        format!("*5\r\n+OK\r\n{ITEM_EXISTS}#t\r\n:1\r\n{WRONG_TYPE}")
    );
    assert_eq!(
        filter(&cache, "cf").unwrap().1,
        built((64, 4, 20, 1), &["a"])
    );

    // A script passes numbers as they are and gets the status reply back.
    let script = eval(
        "return redis.call('CF.RESERVE', KEYS[1], 64, 'EXPANSION', 2)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, script, 20, None)), "+OK\r\n");
    assert_eq!(filter(&cache, "lua").unwrap().1, built((64, 2, 20, 2), &[]));
    let again = eval(
        "return redis.pcall('CF.RESERVE', KEYS[1], 64)",
        &["lua"],
        &[],
    );
    assert_eq!(text(apply(&cache, again, 30, None)), ITEM_EXISTS);
    let invalid = eval(
        "return redis.pcall('CF.RESERVE', KEYS[1], 64, 'BUCKETSIZE', 0)",
        &["other"],
        &[],
    );
    assert_eq!(
        text(apply(&cache, invalid, 40, None)),
        "-BUCKETSIZE: value must be in the range [1, 255]\r\n"
    );
    assert_eq!(filter(&cache, "other"), None);

    // Only the first call reserves; the layout it chose stays.
    for (clock, capacity, item) in [(50, "16", "a"), (60, "4096", "b")] {
        let script = eval(RESERVE_ONCE, &["once"], &[capacity, "0", item]);
        assert_eq!(text(apply(&cache, script, clock, None)), ":1\r\n");
    }
    assert_eq!(
        filter(&cache, "once").unwrap().1,
        built((16, 2, 20, 0), &["a", "b"])
    );
}

#[test]
fn cf_reserve_keeps_replicas_identical_whether_or_not_they_are_snapshotting() {
    // One replica applies the log normally; the other is in the snapshot
    // `Start` phase, where a write is recorded only if it changed something.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();

    let mut operations: Vec<(Operation, &str)> = vec![
        (command(&["SET", "text", "value"]), "+OK\r\n"),
        (command(&["CF.RESERVE", "text", "64"]), WRONG_TYPE),
        (
            command(&[
                "CF.RESERVE",
                "grow",
                "64",
                "BUCKETSIZE",
                "4",
                "EXPANSION",
                "2",
            ]),
            "+OK\r\n",
        ),
        (command(&["CF.RESERVE", "grow", "1000"]), ITEM_EXISTS),
        (
            command(&["CF.RESERVE", "fixed", "16", "EXPANSION", "0"]),
            "+OK\r\n",
        ),
        (
            command(&["CF.RESERVE", "fixed", "16", "EXPANSION", "0"]),
            ITEM_EXISTS,
        ),
    ];
    for item in 0..300 {
        let item = format!("item:{item}");
        operations.push((eval(RESERVE_ONCE, &["once"], &["8", "2", &item]), ":1\r\n"));
    }
    operations.extend([
        (command(&["DEL", "fixed"]), ":1\r\n"),
        (
            command(&["CF.RESERVE", "fixed", "32", "MAXITERATIONS", "2"]),
            "+OK\r\n",
        ),
        (
            command(&["CF.RESERVE", "fixed", "32", "MAXITERATIONS", "2"]),
            ITEM_EXISTS,
        ),
    ]);

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 0;
    for (operation, expected) in operations {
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
        // A refused reservation leaves no record and takes no revision.
        let refused = reply.starts_with('-');
        assert_eq!((queue.len(), revision) == before, refused, "{reply}");
    }
    // Each reservation is recorded as itself: the three sent directly and the
    // one the script made on its first run.
    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CfReserve(_)))
        .count();
    assert_eq!(recorded, 4);

    // The same items go into both replicas after the reservations.
    for item in 0..600 {
        let item = format!("item:{item}");
        for key in ["grow", "fixed"] {
            clock += 1;
            let args = ["CF.ADD", key, &item];
            let expected = text(apply(&plain, command(&args), clock, None));
            let reply = text(apply(
                &snapshotting,
                command(&args),
                clock,
                Some((&mut queue, &mut revision)),
            ));
            assert_eq!(reply, expected, "{args:?}");
        }
    }
    for key in ["grow", "fixed", "once"] {
        let expected = filter(&plain, key).unwrap();
        assert_eq!(filter(&snapshotting, key).unwrap(), expected, "{key}");
        assert!(expected.1.filter_count() > 1, "{key}");
    }
    assert_eq!(filter(&plain, "once").unwrap().1.num_items(), 300);
}

#[tokio::test]
async fn cf_reserve_snapshot_cas_replays_every_scan_cut() {
    let cache = MyCache::new(2).unwrap();
    let mut clock = 0;
    let mut tick = || {
        clock += 1;
        clock
    };
    // Before the scan: a filter that stays, one that is deleted during the
    // scan, and one that expires during it.
    for (key, capacity) in [("old", "64"), ("gone", "128"), ("brief", "256")] {
        let reserve = command(&["CF.RESERVE", key, capacity, "EXPANSION", "2"]);
        assert_eq!(text(apply(&cache, reserve, tick(), None)), "+OK\r\n");
        for item in 0..100 {
            let args = ["CF.ADD", key, &format!("old:{item}")];
            assert_eq!(text(apply(&cache, command(&args), tick(), None)), ":1\r\n");
        }
    }
    let expire = command(&["PEXPIRE", "brief", "20"]);
    assert_eq!(text(apply(&cache, expire, tick(), None)), ":1\r\n");

    let script = |item: &str| eval(RESERVE_ONCE, &["once"], &["16", "4", item]);
    let operations = [
        (
            command(&["CF.RESERVE", "fresh", "64", "BUCKETSIZE", "4"]),
            true,
        ),
        (command(&["CF.ADD", "fresh", "a"]), true),
        (command(&["CF.RESERVE", "fresh", "8"]), false),
        (command(&["CF.RESERVE", "old", "8"]), false),
        (command(&["DEL", "fresh"]), true),
        (
            command(&["CF.RESERVE", "fresh", "8", "EXPANSION", "0"]),
            true,
        ),
        (command(&["CF.ADD", "fresh", "b"]), true),
        (command(&["DEL", "gone"]), true),
        (
            command(&["CF.RESERVE", "gone", "32", "MAXITERATIONS", "3"]),
            true,
        ),
        (command(&["CF.ADD", "gone", "c"]), true),
        (
            exec(&[
                &["CF.RESERVE", "batch", "16", "EXPANSION", "8"],
                &["CF.ADD", "batch", "d"],
                &["CF.RESERVE", "batch", "16"],
                &["CF.ADD", "old", "d"],
            ]),
            true,
        ),
        (script("e"), true),
        (script("f"), true),
        (command(&["CF.ADD", "old", "last"]), true),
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
    // `brief` has expired by now; reserving it again is a creation.
    while tick() < 400 {}
    let reserve = command(&["CF.RESERVE", "brief", "8", "BUCKETSIZE", "1"]);
    let reply = apply(&cache, reserve, tick(), Some((&mut queue, &mut revision)));
    assert_eq!(text(reply), "+OK\r\n");
    cuts.push(dump(&cache).await);

    let recorded = queue
        .iter()
        .filter(|delta| matches!(delta.request, BaseOperation::CfReserve(_)))
        .count();
    assert_eq!(recorded, 6);

    let keys = ["old", "gone", "brief", "fresh", "batch", "once", "absent"];
    let expected = keys.map(|key| filter(&cache, key));
    assert_eq!(expected[0].as_ref().unwrap().1.num_items(), 102);
    assert_eq!(expected[1], Some((None, built((32, 2, 3, 1), &["c"]))));
    assert_eq!(expected[2], Some((None, built((8, 1, 20, 1), &[]))));
    assert_eq!(expected[3], Some((None, built((8, 2, 20, 0), &["b"]))));
    assert_eq!(expected[4], Some((None, built((16, 2, 20, 8), &["d"]))));
    assert_eq!(
        expected[5],
        Some((None, built((16, 2, 20, 4), &["e", "f"])))
    );
    assert_eq!(expected[6], None);
    for (cut, full) in cuts.iter().enumerate() {
        let restored = restore(full, &queue, cache.get_write_clock()).await;
        let actual = keys.map(|key| filter(&restored, key));
        assert_eq!(actual, expected, "scan after operation {cut}");
    }
}

const KEY_NOT_FOUND: &str = "-ERR not found\r\n";

/// CF.INFO of a default filter that holds one item, as RESP2 sends it. RESP3
/// sends the same names and numbers as a map of eight entries.
const DEFAULT_INFO: &str = "*16\r\n\
    +Size\r\n:1080\r\n\
    +Number of buckets\r\n:512\r\n\
    +Number of filters\r\n:1\r\n\
    +Number of items inserted\r\n:1\r\n\
    +Number of items deleted\r\n:0\r\n\
    +Bucket size\r\n:2\r\n\
    +Expansion rate\r\n:1\r\n\
    +Max iterations\r\n:20\r\n";

/// The numbers of a CF.INFO reply in its order: size, buckets, filters, items
/// inserted, items deleted, bucket size, expansion rate, max iterations.
fn info(reply: Value) -> [u64; 8] {
    let Value::Map(fields) = reply else {
        panic!("not a CF.INFO reply: {reply:?}");
    };
    let numbers = fields
        .into_iter()
        .map(|(_, number)| integer(number))
        .collect::<Vec<_>>();
    numbers.try_into().unwrap()
}

#[test]
fn cf_info_reports_the_layout_and_counters_and_changes_nothing() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["PEXPIRE", "cf", "100000"])), ":1\r\n");
    let stored = filter(&cache, "cf").unwrap();

    let reply = run(&cache, &["CF.INFO", "cf"]);
    assert_eq!(
        String::from_utf8(reply.encode_proto(2)).unwrap(),
        DEFAULT_INFO
    );
    assert_eq!(
        String::from_utf8(reply.encode_proto(3)).unwrap(),
        DEFAULT_INFO.replacen("*16", "%8", 1)
    );
    assert_eq!(info(reply), [1080, 512, 1, 1, 0, 2, 1, 20]);
    // Reading changes neither a byte of the filter nor the TTL.
    assert_eq!(filter(&cache, "cf").unwrap(), stored);

    // The filter is gone for a read whose clock has reached the expiration.
    let expire_at = stored.0.unwrap();
    assert_eq!(
        read_at(&cache, &["CF.INFO", "cf"], expire_at - 1),
        DEFAULT_INFO
    );
    assert_eq!(
        read_at(&cache, &["CF.INFO", "cf"], expire_at),
        KEY_NOT_FOUND
    );

    // The item count follows deletions. The deletion count adds up as long as
    // the filter is not compacted, and a deletion that misses is not counted.
    for (args, expected) in [
        (["CF.ADD", "cf", "b"], [1080, 512, 1, 2, 0, 2, 1, 20]),
        (["CF.DEL", "cf", "a"], [1080, 512, 1, 1, 1, 2, 1, 20]),
        (["CF.DEL", "cf", "a"], [1080, 512, 1, 1, 1, 2, 1, 20]),
        (["CF.DEL", "cf", "b"], [1080, 512, 1, 0, 2, 2, 1, 20]),
        (["CF.ADD", "cf", "c"], [1080, 512, 1, 1, 2, 2, 1, 20]),
    ] {
        run(&cache, &args);
        assert_eq!(info(run(&cache, &["CF.INFO", "cf"])), expected, "{args:?}");
    }

    // A reserved filter reports its layout as rounded at creation: 333 buckets
    // became 512 and expansion 3 became 4. Without expansion the rate is 0.
    let args = [
        "CF.RESERVE",
        "custom",
        "1000",
        "BUCKETSIZE",
        "3",
        "MAXITERATIONS",
        "7",
        "EXPANSION",
        "3",
    ];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(
        info(run(&cache, &["CF.INFO", "custom"])),
        [40 + 16 + 1536, 512, 1, 0, 0, 3, 4, 7]
    );
    let args = ["CF.RESERVE", "fixed", "8", "EXPANSION", "0"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    assert_eq!(
        info(run(&cache, &["CF.INFO", "fixed"])),
        [40 + 16 + 8, 4, 1, 0, 0, 2, 0, 20]
    );
}

#[test]
fn cf_info_checks_arity_and_tells_a_missing_key_from_another_type() {
    let cache = MyCache::new(2).unwrap();
    for args in [&["CF.INFO"][..], &["CF.INFO", "cf", "SIZE"]] {
        assert_eq!(
            text(run(&cache, args)),
            "-ERR wrong number of arguments for 'cf.info' command\r\n",
            "{args:?}"
        );
    }

    // Unlike the lookups and CF.DEL, CF.INFO reports another type as such.
    let missing = run(&cache, &["CF.INFO", "cf"]);
    assert_eq!(missing.encode_proto(2), KEY_NOT_FOUND.as_bytes());
    assert_eq!(missing.encode_proto(3), KEY_NOT_FOUND.as_bytes());
    assert_eq!(filter(&cache, "cf"), None);

    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    assert_eq!(text(run(&cache, &["BF.ADD", "bloom", "a"])), ":1\r\n");
    for key in ["text", "bloom"] {
        assert_eq!(text(run(&cache, &["CF.INFO", key])), WRONG_TYPE, "{key}");
    }
    assert_eq!(text(run(&cache, &["CF.ADD", "cf", "a"])), ":1\r\n");
    assert_eq!(text(run(&cache, &["BF.INFO", "cf"])), WRONG_TYPE);
    assert_eq!(text(run(&cache, &["CF.INFO", "cf"])), DEFAULT_INFO);
}

#[test]
fn cf_info_follows_growth_deletion_and_compaction() {
    let cache = MyCache::new(2).unwrap();
    // One item fits four times into a sub-filter of the default layout, and
    // each sub-filter adds 16 bytes and 1024 slots to the size.
    for copy in 1..=125 {
        assert_eq!(text(run(&cache, &["CF.ADD", "cf", "dup"])), ":1\r\n");
        let filters = (copy + 3) / 4;
        assert_eq!(
            info(run(&cache, &["CF.INFO", "cf"])),
            [40 + filters * 1040, 512, filters, copy, 0, 2, 1, 20],
            "{copy}"
        );
    }

    // Deletions empty the newest sub-filters but leave them in the chain,
    // until the twelfth exceeds a tenth of the 113 remaining items. The
    // compaction drops three empty sub-filters and starts the count again.
    for deleted in 1..=11 {
        assert_eq!(text(run(&cache, &["CF.DEL", "cf", "dup"])), ":1\r\n");
        assert_eq!(
            info(run(&cache, &["CF.INFO", "cf"])),
            [33320, 512, 32, 125 - deleted, deleted, 2, 1, 20],
            "{deleted}"
        );
    }
    assert_eq!(text(run(&cache, &["CF.DEL", "cf", "dup"])), ":1\r\n");
    assert_eq!(
        info(run(&cache, &["CF.INFO", "cf"])),
        [40 + 29 * 1040, 512, 29, 113, 0, 2, 1, 20]
    );

    // With EXPANSION 2 sub-filter k holds 8 * 2^k slots. The bucket count
    // reported is still that of the first one.
    let args = ["CF.RESERVE", "grow", "8", "EXPANSION", "2"];
    assert_eq!(text(run(&cache, &args)), "+OK\r\n");
    for item in 0..400 {
        let args = ["CF.ADD", "grow", &format!("item:{item}")];
        assert_eq!(text(run(&cache, &args)), ":1\r\n");
        let [size, buckets, filters, items, ..] = info(run(&cache, &["CF.INFO", "grow"]));
        assert_eq!(size, 40 + 16 * filters + 8 * ((1 << filters) - 1), "{item}");
        assert_eq!((buckets, items), (4, item + 1));
    }
    let [.., bucket_size, expansion, max_iterations] = info(run(&cache, &["CF.INFO", "grow"]));
    assert_eq!((bucket_size, expansion, max_iterations), (2, 2, 20));
    assert!(filter(&cache, "grow").unwrap().1.filter_count() >= 6);
}

#[test]
fn cf_info_inside_exec_and_lua_sees_the_writes_before_it() {
    let cache = MyCache::new(2).unwrap();
    assert_eq!(text(run(&cache, &["SET", "text", "value"])), "+OK\r\n");
    let transaction = exec(&[
        &["CF.INFO", "cf"],
        &["CF.RESERVE", "cf", "64", "BUCKETSIZE", "4"],
        &["CF.INFO", "cf"],
        &["CF.ADD", "cf", "a"],
        &["CF.ADD", "cf", "a"],
        &["CF.INFO", "cf"],
        &["CF.DEL", "cf", "a"],
        &["CF.INFO", "cf"],
        &["CF.INFO", "text"],
    ]);
    let reply = apply(&cache, transaction, 10, None);
    // Each info is a map of its own in RESP3 and sixteen elements in RESP2.
    let resp2 = String::from_utf8(reply.encode_proto(2)).unwrap();
    let resp3 = String::from_utf8(reply.encode_proto(3)).unwrap();
    assert!(resp2.starts_with(&format!(
        "*9\r\n{KEY_NOT_FOUND}+OK\r\n*16\r\n+Size\r\n:120\r\n"
    )));
    assert!(resp3.starts_with(&format!(
        "*9\r\n{KEY_NOT_FOUND}+OK\r\n%8\r\n+Size\r\n:120\r\n"
    )));
    assert_eq!(resp2.matches("*16\r\n").count(), 3);
    assert_eq!(resp3.matches("%8\r\n").count(), 3);
    assert!(resp2.ends_with(WRONG_TYPE) && resp3.ends_with(WRONG_TYPE));

    let Value::Array(Some(replies)) = reply else {
        panic!("{reply:?}");
    };
    let numbers = [2, 5, 7].map(|index| info(replies[index].clone()));
    assert_eq!(numbers[0], [120, 16, 1, 0, 0, 4, 1, 20]);
    assert_eq!(numbers[1], [120, 16, 1, 2, 0, 4, 1, 20]);
    assert_eq!(numbers[2], [120, 16, 1, 1, 1, 4, 1, 20]);

    // A script reads the numbers by position and can decide on them: this one
    // stores copies of an item until the filter has three sub-filters.
    let script = eval(
        "redis.call('CF.RESERVE', KEYS[1], 1024) \
         while redis.call('CF.INFO', KEYS[1])[6] < 3 do \
           redis.call('CF.ADD', KEYS[1], ARGV[1]) \
         end \
         local info = redis.call('CF.INFO', KEYS[1]) \
         return {info[2], info[4], info[6], info[8], info[10]}",
        &["lua"],
        &["dup"],
    );
    assert_eq!(
        text(apply(&cache, script, 20, None)),
        "*5\r\n:3160\r\n:512\r\n:3\r\n:9\r\n:0\r\n"
    );
    assert_eq!(filter(&cache, "lua").unwrap().1.num_items(), 9);

    let missing = eval("return redis.pcall('CF.INFO', KEYS[1])", &["none"], &[]);
    assert_eq!(text(apply(&cache, missing, 30, None)), KEY_NOT_FOUND);
    assert_eq!(filter(&cache, "none"), None);
}

#[tokio::test]
async fn cf_info_in_the_log_agrees_on_replicas_and_leaves_no_snapshot_record() {
    // Stores an item only while the filter is smaller than a limit, so the
    // size CF.INFO reports decides which commands write. A size taken from
    // allocated capacity would differ between the two replicas below.
    const BOUNDED: &str = "local info = redis.call('CF.INFO', KEYS[1]) \
                           if info[2] < tonumber(ARGV[2]) then \
                             redis.call('CF.ADD', KEYS[1], ARGV[1]) \
                           end \
                           return {info[2], info[6], info[8]}";
    // One replica applies the log normally and grows the filter in place; the
    // other is in the snapshot `Start` phase and publishes a copy per write.
    let plain = MyCache::new(2).unwrap();
    let snapshotting = MyCache::new(2).unwrap();
    let full = dump(&snapshotting).await;

    let mut queue = Vec::new();
    let mut revision = 0;
    let mut clock = 1;
    let reserve = || command(&["CF.RESERVE", "cf", "8", "EXPANSION", "2"]);
    assert_eq!(text(apply(&plain, reserve(), clock, None)), "+OK\r\n");
    let snapshot = Some((&mut queue, &mut revision));
    assert_eq!(
        text(apply(&snapshotting, reserve(), clock, snapshot)),
        "+OK\r\n"
    );

    let mut written = 0;
    for step in 0..1500 {
        let item = format!("item:{step}");
        clock += 1;
        let script = || eval(BOUNDED, &["cf"], &[&item, "1000"]);
        let expected = text(apply(&plain, script(), clock, None));
        let recorded = queue.len();
        let snapshot = Some((&mut queue, &mut revision));
        let reply = text(apply(&snapshotting, script(), clock, snapshot));
        assert_eq!(reply, expected, "{item}");
        // The info is not recorded; the CF.ADD it allowed is.
        written += queue.len() - recorded;
        assert!(queue.len() - recorded <= 1, "{item}");
    }
    // The seventh sub-filter took the size past the limit, and nothing was
    // stored after that.
    let expected = filter(&plain, "cf").unwrap();
    assert_eq!(filter(&snapshotting, "cf").unwrap(), expected);
    assert_eq!(expected.1.num_items(), written as u64);
    assert!((1..1500).contains(&written), "{written}");
    assert_eq!(
        info(read_request_info(&plain, "cf")),
        [40 + 16 * 7 + 8 * 127, 4, 7, written as u64, 0, 2, 2, 20]
    );
    assert_eq!(queue.len(), written + 1);
    assert!(matches!(queue[0].request, BaseOperation::CfReserve(_)));
    assert!(
        queue[1..]
            .iter()
            .all(|delta| matches!(delta.request, BaseOperation::CfAdd(_)))
    );

    // Infos alone take no record and no revision, and create no key.
    let before = (queue.len(), revision);
    let infos = exec(&[&["CF.INFO", "cf"], &["CF.INFO", "none"]]);
    let snapshot = Some((&mut queue, &mut revision));
    let reply = text(apply(&snapshotting, infos, clock + 1, snapshot));
    assert!(
        reply.starts_with("*2\r\n*16\r\n+Size\r\n:1168\r\n"),
        "{reply}"
    );
    assert!(reply.ends_with(KEY_NOT_FOUND), "{reply}");
    assert_eq!((queue.len(), revision), before);
    assert_eq!(filter(&snapshotting, "none"), None);

    // The snapshot taken before these writes plus the records gives the live
    // filter, so replay does not need the infos.
    let restored = restore(&full, &queue, clock).await;
    assert_eq!(filter(&restored, "cf").unwrap(), expected);
    assert_eq!(
        info(read_request_info(&restored, "cf")),
        info(read_request_info(&plain, "cf"))
    );
}

/// CF.INFO of `key` on the lease-read path.
fn read_request_info(cache: &MyCache, key: &str) -> Value {
    let Operation::Read(read) = command(&["CF.INFO", key]) else {
        unreachable!()
    };
    read_request(cache, read, 0, 1_000_000)
}

#[test]
fn cf_info_never_observes_a_write_in_progress() {
    // One item fits four times into a sub-filter, so while copies of it are
    // added the filter has exactly (items + 3) / 4 sub-filters. An info that
    // took the counter and the chain from different moments would break that.
    const KEYS: u64 = 40;
    const COPIES: u64 = 125;
    let cache = MyCache::new(2).unwrap();
    let keys = (0..KEYS).map(|key| format!("cf:{key}")).collect::<Vec<_>>();

    let observe = |adding: bool, clock: u64| {
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let mut seen = vec![if adding { 0 } else { COPIES }; keys.len()];
                    loop {
                        let finished = done.load(Ordering::Acquire);
                        for (key, seen) in keys.iter().zip(&mut seen) {
                            let reply = read_request_info(&cache, key);
                            if matches!(reply, Value::Error(_)) {
                                // Not created yet.
                                assert!(adding && *seen == 0, "{key}");
                                continue;
                            }
                            let [size, _, filters, items, deletes, ..] = info(reply);
                            assert_eq!(size, 40 + filters * 1040, "{key}");
                            if adding {
                                assert!(items >= *seen, "{key}: {seen} then {items}");
                                assert_eq!((filters, deletes), ((items + 3) / 4, 0), "{key}");
                            } else {
                                // Deletions never add a sub-filter, and the
                                // count since the last compaction cannot
                                // exceed the deletions so far.
                                assert!(items <= *seen, "{key}: {seen} then {items}");
                                assert!(filters >= (items + 3) / 4 && filters <= 32, "{key}");
                                assert!(deletes <= COPIES - items, "{key}");
                            }
                            *seen = items;
                        }
                        if finished {
                            break;
                        }
                    }
                });
            }

            // The second half of the keys is written in the snapshot `Start`
            // phase, where a write changes a copy and then publishes it.
            let mut queue = Vec::new();
            let mut revision = 0;
            let name = if adding { "CF.ADD" } else { "CF.DEL" };
            let mut clock = clock;
            for (index, key) in keys.iter().enumerate() {
                for _ in 0..COPIES {
                    clock += 1;
                    let snapshot = (index >= keys.len() / 2).then_some((&mut queue, &mut revision));
                    let reply = apply(&cache, command(&[name, key, "dup"]), clock, snapshot);
                    assert_eq!(text(reply), ":1\r\n", "{key}");
                }
            }
            done.store(true, Ordering::Release);
        });
    };

    observe(true, 2_000);
    for key in &keys {
        assert_eq!(
            info(read_request_info(&cache, key)),
            [33320, 512, 32, 125, 0, 2, 1, 20]
        );
    }
    observe(false, 20_000);
    for key in &keys {
        let [_, _, filters, items, ..] = info(read_request_info(&cache, key));
        assert_eq!((filters, items), (1, 0), "{key}");
    }
}
