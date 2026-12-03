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

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const MAX_EXPANSIONS: &str = "-Maximum expansions reached\r\n";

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
