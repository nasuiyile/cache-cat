use super::snapshot_support::{self, SnapshotRun};
use crate::mocha::{ExpirePolicy, MochaOperation};
use crate::protocol::raft_command::RaftCommandFactory;
use crate::raft::types::core::mocha::cas::ComputedWrite;
use crate::raft::types::core::mocha::core::{MyCache, MyValue, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::hll::RedisHll;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::request::Operation;
use bytes::Bytes;
use std::collections::HashSet;
use std::sync::Arc;

const DB: u16 = 1;
const CLOCK: u64 = 1_000;
const EXPIRES_AT: u64 = 10_000;

fn request(args: &[&str]) -> Operation {
    let items = args
        .iter()
        .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
        .collect::<Vec<_>>();
    RaftCommandFactory::init_lua()
        .parse_request(&items)
        .unwrap()
}

#[test]
fn all_multi_key_writes_parse_as_redis_operations() {
    for args in [
        vec!["SUNIONSTORE", "dest", "source"],
        vec!["SINTERSTORE", "dest", "source"],
        vec!["SDIFFSTORE", "dest", "source"],
        vec!["PFMERGE", "dest", "source"],
        vec!["BITOP", "OR", "dest", "source"],
        vec!["RENAME", "source", "dest"],
        vec!["RENAMENX", "source", "dest"],
    ] {
        assert!(matches!(request(&args), Operation::Redis(_)), "{}", args[0]);
    }
}

fn apply(cache: &MyCache, operation: Operation) -> Value {
    let mut update_type = UpdateType::None;
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number: DB,
        write_clock: cache.set_write_clock(CLOCK),
        update_type: &mut update_type,
    };
    do_request(cache, operation, &mut update, true)
}

fn during(cache: &MyCache, snapshot: &mut SnapshotRun<'_>, args: &[&str]) -> Value {
    snapshot_support::apply(cache, request(args), DB, CLOCK, Some(snapshot))
}

fn seed(cache: &MyCache, key: &str, value: ValueObject, expires_at: u64) {
    cache.set_write_clock(CLOCK);
    let key = Bytes::copy_from_slice(key.as_bytes());
    let mocha = &cache.databases[DB as usize].mocha;
    if expires_at == 0 {
        mocha.insert_persistent(key, MyValue::new(value));
    } else {
        mocha.insert_absolute(key, MyValue::new(value), expires_at);
    }
}

fn entry(cache: &MyCache, key: &str) -> Option<crate::mocha::EntrySnapshot<MyValue>> {
    cache.databases[DB as usize].mocha.get_entry(key.as_bytes())
}

fn string(value: &str) -> ValueObject {
    ValueObject::String(Bytes::copy_from_slice(value.as_bytes()))
}

fn bytes_at(cache: &MyCache, key: &str) -> Bytes {
    let entry = cache.databases[DB as usize]
        .mocha
        .get_entry(key.as_bytes())
        .unwrap();
    let ValueObject::String(value) = entry.value.data else {
        panic!("{key} must contain a string");
    };
    value
}

fn members(value: &ValueObject) -> HashSet<Bytes> {
    let ValueObject::Set(set) = value else {
        panic!("expected a set");
    };
    set.lock().iter().cloned().collect()
}

fn expected_members(values: &[&str]) -> HashSet<Bytes> {
    values
        .iter()
        .map(|value| Bytes::copy_from_slice(value.as_bytes()))
        .collect()
}

#[tokio::test]
async fn all_set_stores_preserve_the_original_destination_and_sources() {
    for (command, expected) in [
        ("SUNIONSTORE", vec!["a", "b", "c"]),
        ("SINTERSTORE", vec!["b"]),
        ("SDIFFSTORE", vec!["a"]),
    ] {
        let cache = MyCache::new(2).unwrap();
        apply(&cache, request(&["SADD", "left", "a", "b"]));
        apply(&cache, request(&["SADD", "right", "b", "c"]));
        seed(&cache, "dest", string("old destination"), EXPIRES_AT);
        let mut snapshot = SnapshotRun::begin(&cache);
        let response = during(&cache, &mut snapshot, &[command, "dest", "left", "right"]);
        assert_eq!(
            response.encode(),
            format!(":{}\r\n", expected.len()).as_bytes()
        );
        let expected = expected_members(&expected);
        let dest = entry(&cache, "dest").unwrap();
        assert_eq!(members(&dest.value.data), expected);
        assert_eq!(dest.expire_at, None);
        during(
            &cache,
            &mut snapshot,
            &["SADD", "dest", "later-destination-member"],
        );
        during(
            &cache,
            &mut snapshot,
            &["SADD", "left", "later-source-member"],
        );
        during(
            &cache,
            &mut snapshot,
            &["SET", "right", "now the wrong type"],
        );
        let original = snapshot.restore_start().await;
        assert_eq!(bytes_at(&original, "dest").as_ref(), b"old destination");
        assert_eq!(
            entry(&original, "dest").unwrap().expire_at,
            Some(EXPIRES_AT)
        );
        assert_eq!(
            members(&entry(&original, "left").unwrap().value.data),
            expected_members(&["a", "b"])
        );
        assert_eq!(
            members(&entry(&original, "right").unwrap().value.data),
            expected_members(&["b", "c"])
        );
        let restored = snapshot.recover_at(0).await;
        let mut after = expected;
        after.insert("later-destination-member".into());
        assert_eq!(
            members(&entry(&restored, "dest").unwrap().value.data),
            after
        );
    }
}

#[tokio::test]
async fn empty_set_and_bitmap_results_delete_the_destination_after_the_cut() {
    for args in [
        vec!["SUNIONSTORE", "dest", "missing"],
        vec!["SINTERSTORE", "dest", "missing"],
        vec!["SDIFFSTORE", "dest", "missing"],
        vec!["BITOP", "OR", "dest", "missing"],
    ] {
        let cache = MyCache::new(2).unwrap();
        seed(&cache, "dest", string("old"), EXPIRES_AT);
        let mut snapshot = SnapshotRun::begin(&cache);
        assert_eq!(during(&cache, &mut snapshot, &args).encode(), b":0\r\n");
        assert!(entry(&cache, "dest").is_none());
        let original = snapshot.restore_start().await;
        assert_eq!(bytes_at(&original, "dest").as_ref(), b"old");
        assert_eq!(
            entry(&original, "dest").unwrap().expire_at,
            Some(EXPIRES_AT)
        );
        let restored = snapshot.recover_at(0).await;
        assert!(entry(&restored, "dest").is_none());
    }
}

#[tokio::test]
async fn bitop_preserves_both_inputs_when_destination_is_also_a_source() {
    let cache = MyCache::new(2).unwrap();
    seed(&cache, "dest", string("A"), EXPIRES_AT);
    seed(&cache, "source", string("B"), 0);
    let mut snapshot = SnapshotRun::begin(&cache);
    let reply = during(
        &cache,
        &mut snapshot,
        &["BITOP", "OR", "dest", "dest", "source"],
    );
    assert_eq!(reply.encode(), b":1\r\n");
    assert_eq!(bytes_at(&cache, "dest").as_ref(), b"C");
    assert_eq!(entry(&cache, "dest").unwrap().expire_at, None);
    during(&cache, &mut snapshot, &["SET", "source", "changed"]);
    let original = snapshot.restore_start().await;
    assert_eq!(bytes_at(&original, "dest").as_ref(), b"A");
    assert_eq!(bytes_at(&original, "source").as_ref(), b"B");
    let restored = snapshot.recover_at(0).await;
    assert_eq!(bytes_at(&restored, "dest").as_ref(), b"C");
}

fn hll(values: &[&str]) -> ValueObject {
    let mut hll = RedisHll::new();
    for value in values {
        hll.add(value.as_bytes());
    }
    ValueObject::String(hll.into_bytes())
}

#[tokio::test]
async fn pfmerge_preserves_the_starting_hll_and_destination_expiration() {
    let cache = MyCache::new(2).unwrap();
    seed(&cache, "dest", hll(&["one"]), EXPIRES_AT);
    seed(&cache, "source", hll(&["two", "three"]), 0);
    let mut snapshot = SnapshotRun::begin(&cache);
    let reply = during(&cache, &mut snapshot, &["PFMERGE", "dest", "source"]);
    assert_eq!(reply.encode(), b"+OK\r\n");
    let merged = bytes_at(&cache, "dest");
    assert_eq!(RedisHll::decode(&merged).unwrap().cardinality(), 3);
    during(&cache, &mut snapshot, &["SET", "source", "invalid HLL"]);
    let original = snapshot.restore_start().await;
    assert_eq!(
        RedisHll::decode(&bytes_at(&original, "dest"))
            .unwrap()
            .cardinality(),
        1
    );
    let restored = snapshot.recover_at(0).await;
    assert_eq!(bytes_at(&restored, "dest"), merged);
    assert_eq!(
        entry(&restored, "dest").unwrap().expire_at,
        Some(EXPIRES_AT)
    );
}

#[tokio::test]
async fn rename_variants_preserve_both_keys_and_ttl_at_the_cut() {
    for (command, replace, reply) in [
        ("RENAME", true, b"+OK\r\n".as_slice()),
        ("RENAMENX", false, b":1\r\n".as_slice()),
    ] {
        let cache = MyCache::new(2).unwrap();
        seed(&cache, "source", string("original source"), EXPIRES_AT);
        if replace {
            seed(&cache, "dest", string("old destination"), 0);
        }
        let mut snapshot = SnapshotRun::begin(&cache);
        assert_eq!(
            during(&cache, &mut snapshot, &[command, "source", "dest"]).encode(),
            reply
        );
        assert!(entry(&cache, "source").is_none());
        assert_eq!(bytes_at(&cache, "dest").as_ref(), b"original source");
        during(&cache, &mut snapshot, &["SET", "source", "newer source"]);
        let original = snapshot.restore_start().await;
        assert_eq!(bytes_at(&original, "source").as_ref(), b"original source");
        assert_eq!(
            entry(&original, "source").unwrap().expire_at,
            Some(EXPIRES_AT)
        );
        assert_eq!(entry(&original, "dest").is_some(), replace);
        if replace {
            assert_eq!(bytes_at(&original, "dest").as_ref(), b"old destination");
        }
        let restored = snapshot.recover_at(0).await;
        assert_eq!(bytes_at(&restored, "source").as_ref(), b"newer source");
        assert_eq!(bytes_at(&restored, "dest").as_ref(), b"original source");
        assert_eq!(
            entry(&restored, "dest").unwrap().expire_at,
            Some(EXPIRES_AT)
        );
    }
}

#[test]
fn rename_errors_and_noops_preserve_keys_during_snapshots() {
    for command in ["RENAME", "RENAMENX"] {
        let cache = MyCache::new(2).unwrap();
        seed(&cache, "dest", string("original"), EXPIRES_AT);
        let mut snapshot = SnapshotRun::begin(&cache);
        let old = snapshot.state();
        for args in [
            [command, "missing", "dest"],
            [command, "missing", "missing"],
        ] {
            let response = during(&cache, &mut snapshot, &args);
            assert!(matches!(response, Value::Error(error) if error.contains("no such key")));
            assert_eq!(snapshot.state(), old);
        }
        let response = during(&cache, &mut snapshot, &[command, "dest", "dest"]);
        let reply = if command == "RENAME" {
            b"+OK\r\n".as_slice()
        } else {
            b":0\r\n".as_slice()
        };
        assert_eq!(response.encode(), reply);
        assert_eq!(snapshot.state(), old);
        let dest = cache.databases[DB as usize]
            .mocha
            .get_entry(b"dest".as_slice())
            .unwrap();
        assert_eq!(dest.expire_at, Some(EXPIRES_AT));
        assert_eq!(bytes_at(&cache, "dest").as_ref(), b"original");
    }
    let cache = MyCache::new(2).unwrap();
    seed(&cache, "source", string("source"), EXPIRES_AT);
    seed(&cache, "dest", string("dest"), 0);
    let mut snapshot = SnapshotRun::begin(&cache);
    let response = during(&cache, &mut snapshot, &["RENAMENX", "source", "dest"]);
    assert_eq!(response.encode(), b":0\r\n");
    assert_eq!(bytes_at(&cache, "source").as_ref(), b"source");
    assert_eq!(bytes_at(&cache, "dest").as_ref(), b"dest");
}

#[test]
fn invalid_source_types_preserve_destinations_during_snapshots() {
    for args in [
        vec!["SUNIONSTORE", "dest", "missing", "invalid"],
        vec!["SINTERSTORE", "dest", "missing", "invalid"],
        vec!["SDIFFSTORE", "dest", "missing", "invalid"],
        vec!["PFMERGE", "dest", "invalid"],
        vec!["BITOP", "OR", "dest", "missing", "invalid-set"],
    ] {
        let cache = MyCache::new(2).unwrap();
        seed(&cache, "dest", string("original"), EXPIRES_AT);
        seed(&cache, "invalid", string("not a set or HLL"), 0);
        apply(&cache, request(&["SADD", "invalid-set", "member"]));
        let mut snapshot = SnapshotRun::begin(&cache);
        let response = during(&cache, &mut snapshot, &args);
        assert!(matches!(response, Value::Error(_)));
        assert_eq!(bytes_at(&cache, "dest").as_ref(), b"original");
        let dest = cache.databases[DB as usize]
            .mocha
            .get_entry(b"dest".as_slice())
            .unwrap();
        assert_eq!(dest.expire_at, Some(EXPIRES_AT));
    }
}

#[tokio::test]
async fn writes_to_a_new_mutable_destination_preserve_the_old_source() {
    for command in ["SUNIONSTORE", "RENAME", "RENAMENX"] {
        let cache = MyCache::new(2).unwrap();
        apply(&cache, request(&["SADD", "source", "original"]));
        let args = if command == "SUNIONSTORE" {
            vec![command, "dest", "source"]
        } else {
            vec![command, "source", "dest"]
        };
        let mut snapshot = SnapshotRun::begin(&cache);
        during(&cache, &mut snapshot, &args);
        let expected = expected_members(&["original"]);
        assert_eq!(
            members(&entry(&cache, "dest").unwrap().value.data),
            expected
        );
        during(&cache, &mut snapshot, &["SADD", "dest", "later"]);
        let start = snapshot.restore_start().await;
        assert_eq!(
            members(&entry(&start, "source").unwrap().value.data),
            expected
        );
        assert!(entry(&start, "dest").is_none());
        let restored = snapshot.recover_at(0).await;
        assert_eq!(
            members(&entry(&restored, "dest").unwrap().value.data),
            expected_members(&["original", "later"])
        );
    }
}

#[test]
fn normal_rename_moves_existing_container_without_cloning_its_contents() {
    for command in ["RENAME", "RENAMENX"] {
        let cache = MyCache::new(2).unwrap();
        apply(&cache, request(&["SADD", "source", "original"]));
        let source = cache.databases[DB as usize]
            .mocha
            .get_entry(b"source".as_slice())
            .unwrap();
        let ValueObject::Set(source_set) = source.value.data else {
            panic!("source must be a set");
        };
        apply(&cache, request(&[command, "source", "dest"]));
        let dest = cache.databases[DB as usize]
            .mocha
            .get_entry(b"dest".as_slice())
            .unwrap();
        let ValueObject::Set(dest_set) = dest.value.data else {
            panic!("destination must be a set");
        };
        assert!(Arc::ptr_eq(&source_set, &dest_set), "{command}");
        assert!(
            cache.databases[DB as usize]
                .mocha
                .get_entry(b"source".as_slice())
                .is_none()
        );
    }
}

#[tokio::test]
async fn computed_ttl_is_saved_as_an_absolute_expiration() {
    let cache = MyCache::new(2).unwrap();
    let mut update_type = UpdateType::None;
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number: DB,
        write_clock: cache.set_write_clock(CLOCK),
        update_type: &mut update_type,
    };
    cache.execute_computed_writes(
        vec![ComputedWrite {
            key: Bytes::from_static(b"dest"),
            operation: MochaOperation::Insert {
                value: MyValue::new(string("expires")),
                expire: ExpirePolicy::Ttl(25),
            },
        }],
        &mut update,
    );
    let restored = SnapshotRun::begin(&cache).restore_start().await;
    for cache in [&cache, &restored] {
        let dest = cache.databases[DB as usize]
            .mocha
            .get_entry(b"dest".as_slice())
            .unwrap();
        assert_eq!(dest.expire_at, Some(CLOCK + 25));
        cache.set_write_clock(CLOCK + 25);
        assert!(
            cache.databases[DB as usize]
                .mocha
                .get_entry(b"dest".as_slice())
                .is_none()
        );
    }
}

#[tokio::test]
async fn collection_removal_preserves_the_starting_members() {
    let cache = MyCache::new(2).unwrap();
    apply(&cache, request(&["SADD", "set", "member"]));
    let mut snapshot = SnapshotRun::begin(&cache);
    let response = during(&cache, &mut snapshot, &["SREM", "set", "member"]);
    assert_eq!(response.encode(), b":1\r\n");
    let start = snapshot.restore_start().await;
    assert_eq!(
        members(&entry(&start, "set").unwrap().value.data),
        expected_members(&["member"])
    );
    let restored = snapshot.recover_at(0).await;
    assert!(entry(&restored, "set").is_none());
}
