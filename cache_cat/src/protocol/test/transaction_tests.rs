//! Regression tests for Redis transaction queueing and execution semantics.
//!
//! This module is included from `protocol::command` so it can drive the same
//! command dispatch path as a client connection. Successful EXEC tests use a
//! single-node Raft cluster without starting an external transport.

use crate::cfg::config::Config;
use crate::node::parsed_config::ParsedConfig;
use crate::node::raft_node::RaftNode;
use crate::protocol::command::Client;
use crate::protocol::hash::hset::HSetReq;
use crate::protocol::string::set::SetParams;
use crate::protocol::transaction::QueuedOperation;
use crate::raft::network::redis_server::{RedisServer, RespCodec};
use crate::raft::types::core::mocha::core::{MyCache, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use crate::raft::types::raft_types::Node;
use bytes::Bytes;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::time::timeout;
use tokio_util::codec::Framed;

fn command(parts: &[&str]) -> Value {
    Value::Array(Some(
        parts
            .iter()
            .map(|part| Value::BulkString(Some(Bytes::copy_from_slice(part.as_bytes()))))
            .collect(),
    ))
}

/// Construct a command factory and a client connection without starting a
/// Redis listener.  `execute_command` only needs the application handle for
/// commands that actually reach Raft; the abort tests stop before that point.
async fn test_connection() -> (
    TempDir,
    RaftNode,
    RedisServer,
    Client,
    Framed<TcpStream, RespCodec>,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.raft.log_path = dir.path().to_str().unwrap().to_owned();
    config.raft.address = "127.0.0.1:0".into();
    config.redis.databases = 2;
    let config = ParsedConfig::from(&config).unwrap();
    let (shutdown_tx, _) = broadcast::channel(1);
    let node = RaftNode::create(config.clone(), shutdown_tx).await.unwrap();
    let server = RedisServer::new(node.app.clone(), "127.0.0.1:0".into(), &config).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (connection, _) = listener.accept().await.unwrap();
    let client = Client::new(1, connection, true);
    let replies = Framed::new(socket, RespCodec::new());
    (dir, node, server, client, replies)
}

async fn round_trip(
    server: &RedisServer,
    client: &mut Client,
    replies: &mut Framed<TcpStream, RespCodec>,
    parts: &[&str],
) -> Value {
    server
        .cmd_factory
        .execute_command(client, server, command(parts))
        .await
        .unwrap();
    timeout(Duration::from_secs(2), replies.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn initialize_single_node(node: &RaftNode) {
    let node_id = node.app.cluster.node_id();
    node.app
        .cluster
        .initialize(BTreeMap::from([(
            node_id,
            Node {
                node_id,
                endpoint: node.app.config.raft_advertise_endpoint.clone(),
            },
        )]))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while !node.app.cluster.is_leader() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("single-node test cluster must elect itself");
}

#[tokio::test]
async fn smismember_reads_the_set_at_its_position_in_exec() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    for (args, expected) in [
        (
            &["SMISMEMBER", "s", "x", "y"][..],
            b"*2\r\n:0\r\n:0\r\n".as_slice(),
        ),
        (&["SADD", "s", "x"], b":1\r\n"),
        (&["sMiSmEmBeR", "s", "x"], b"*1\r\n:1\r\n"),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            expected,
            "{args:?}"
        );
    }
    assert!(matches!(
        round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await,
        Value::Map(_)
    ));
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SMISMEMBER", "s", "x", "y", "x"],
            &["SREM", "s", "x"],
            &["SADD", "s", "y"],
            &["SMISMEMBER", "s", "x", "y", "x"],
            &["SET", "s", "text"],
            &["SMISMEMBER", "s", "x"],
            &["GET", "s"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode_proto(3),
        b"*7\r\n*3\r\n:1\r\n:0\r\n:1\r\n:1\r\n:1\r\n*3\r\n:0\r\n:1\r\n:0\r\n+OK\r\n\
          -WRONGTYPE Operation against a key holding the wrong kind of value\r\n$4\r\ntext\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn smismember_wrong_arity_aborts_exec_before_raft() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for args in [&["SMISMEMBER"][..], &["SMISMEMBER", "s"]] {
        queue_transaction(&server, &mut client, &mut replies, &[&["SADD", "s", "x"]]).await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            b"-ERR wrong number of arguments for 'smismember' command\r\n"
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn getdel_dispatches_through_raft_exec_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    for (args, expected) in [
        (&["SET", "k", "01"][..], b"+OK\r\n".as_slice()),
        (&["gEtDeL", "k"], b"$2\r\n01\r\n"),
        (&["GET", "k"], b"$-1\r\n"),
        (&["GETDEL", "k"], b"$-1\r\n"),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            expected,
            "{args:?}"
        );
    }

    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "k", "-42"],
            &["GETDEL", "k"],
            &["GETDEL", "k"],
            &["HSET", "h", "field", "value"],
            &["GETDEL", "h"],
            &["HGET", "h", "field"],
            &["SET", "k", "next"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"*7\r\n+OK\r\n$3\r\n-42\r\n$-1\r\n:1\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$5\r\nvalue\r\n+OK\r\n"
    );
    let script = "return {redis.call('GETDEL', KEYS[1]), redis.call('GET', KEYS[1])}";
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["EVAL", script, "1", "k"]
        )
        .await
        .encode(),
        b"*2\r\n$4\r\nnext\r\n$-1\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn getdel_wrong_arity_aborts_exec_before_raft() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for malformed in [&["GETDEL"][..], &["GETDEL", "k", "extra"]] {
        queue_transaction(&server, &mut client, &mut replies, &[&["SET", "k", "v"]]).await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, malformed)
                .await
                .encode(),
            b"-ERR wrong number of arguments for 'getdel' command\r\n"
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn getrange_dispatches_through_raft_reads_exec_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SET", "k", "hello"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["gEtRaNgE", "k", "1", "3"],
        )
        .await
        .encode(),
        b"$3\r\nell\r\n"
    );

    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["GETRANGE", "k", "0", "-1"],
            &["SET", "k", "world"],
            &["GETRANGE", "k", "-3", "-1"],
            &["HSET", "hash", "field", "value"],
            &["GETRANGE", "hash", "0", "-1"],
            &["SET", "later", "ok"],
            &["GETRANGE", "later", "0", "-1"],
            &["GETRANGE", "missing", "0", "-1"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"*8\r\n$5\r\nhello\r\n+OK\r\n$3\r\nrld\r\n:1\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n+OK\r\n$2\r\nok\r\n$0\r\n\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &[
                "EVAL",
                "local value = redis.call('GETRANGE', KEYS[1], 1, -2); redis.call('SET', KEYS[2], value); return value",
                "2",
                "k",
                "saved",
            ],
        )
        .await
        .encode(),
        b"$3\r\norl\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["GET", "saved"])
            .await
            .encode(),
        b"$3\r\norl\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn substr_dispatches_through_raft_reads_exec_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SET", "k", "a\0中b"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    let metadata = &node.app.state_machine.data.raft_meta_data;
    let after_set = metadata.lock().await.last_applied_log_id;
    for (args, expected) in [
        (
            &["sUbStR", "k", "1", "-3"],
            b"$3\r\n\0\xe4\xb8\r\n".as_slice(),
        ),
        (&["SUBSTR", "missing", "0", "-1"], b"$0\r\n\r\n"),
        (&["SUBSTR", "k", "-9", "-10"], b"$0\r\n\r\n"),
        (
            &["SUBSTR", "k", "+1", "2"],
            b"-ERR value is not an integer or out of range\r\n",
        ),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            expected,
            "{args:?}"
        );
    }
    assert_eq!(metadata.lock().await.last_applied_log_id, after_set);

    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "k", "-12345"],
            &["SUBSTR", "k", "0", "2"],
            &["SUBSTR", "k", "01", "-1"],
            &["SUBSTR", "k", "0", "9223372036854775808"],
            &["HSET", "h", "f", "v"],
            &["SUBSTR", "h", "5", "0"],
            &["SET", "k", "world"],
            &["SUBSTR", "k", "-3", "-1"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"*8\r\n+OK\r\n$3\r\n-12\r\n\
          -ERR value is not an integer or out of range\r\n\
          -ERR value is not an integer or out of range\r\n:1\r\n\
          -WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
          +OK\r\n$3\r\nrld\r\n"
    );
    let script = "return {
        redis.call('sUbStR', KEYS[1], 1, -2),
        redis.pcall('SUBSTR', KEYS[1], '00', 1),
        redis.pcall('SUBSTR', KEYS[1], 0)
    }";
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["EVAL", script, "1", "k"]
        )
        .await
        .encode(),
        b"*3\r\n$3\r\norl\r\n-ERR value is not an integer or out of range\r\n\
          -ERR Wrong number of args calling Redis command from script\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn getrange_and_substr_queue_errors_abort_exec_before_raft() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for (parts, expected) in [
        (
            vec!["GETRANGE", "k", "0"],
            b"-ERR wrong number of arguments for 'getrange' command\r\n".as_slice(),
        ),
        (
            vec!["sUbStR", "k", "0"],
            b"-ERR wrong number of arguments for 'substr' command\r\n".as_slice(),
        ),
        (
            vec!["SUBSTR", "k", "0", "1", "extra"],
            b"-ERR wrong number of arguments for 'substr' command\r\n".as_slice(),
        ),
        (
            vec!["GETRANGE", "k", "+1", "2"],
            b"-ERR value is not an integer or out of range\r\n".as_slice(),
        ),
        (
            vec!["GETRANGE", "k", "0", "9223372036854775808"],
            b"-ERR value is not an integer or out of range\r\n".as_slice(),
        ),
    ] {
        queue_transaction(
            &server,
            &mut client,
            &mut replies,
            &[&["SET", "k", "must-not-be-written"]],
        )
        .await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &parts)
                .await
                .encode(),
            expected
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
        assert!(
            node.app.state_machine.data.kvs.databases[0]
                .mocha
                .get_entry(&b"k"[..])
                .is_none()
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

async fn queue_transaction(
    server: &RedisServer,
    client: &mut Client,
    replies: &mut Framed<TcpStream, RespCodec>,
    commands: &[&[&str]],
) {
    let initial_db = client.db_number;
    assert_eq!(
        round_trip(server, client, replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    for parts in commands {
        assert_eq!(
            round_trip(server, client, replies, parts).await.encode(),
            b"+QUEUED\r\n",
            "{parts:?}"
        );
        assert_eq!(client.db_number, initial_db, "{parts:?}");
    }
}

#[tokio::test]
async fn zrevrange_uses_lease_reads_and_defers_runtime_errors_in_exec() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["ZADD", "z", "1", "a", "2", "b", "2", "c"]
        )
        .await
        .encode(),
        b":3\r\n"
    );
    let metadata = &node.app.state_machine.data.raft_meta_data;
    let after_write = metadata.lock().await.last_applied_log_id;
    for (args, expected) in [
        (
            &["zReVrAnGe", "z", "0", "1"][..],
            b"*2\r\n$1\r\nc\r\n$1\r\nb\r\n".as_slice(),
        ),
        (
            &["ZREVRANGE", "z", "-1", "-1", "withscores"],
            b"*2\r\n$1\r\na\r\n$1\r\n1\r\n",
        ),
        (&["ZREVRANGE", "absent", "0", "-1", "WITHSCORES"], b"*0\r\n"),
        (
            &["ZREVRANGE", "absent", "bad", "-1"],
            b"-ERR value is not an integer or out of range\r\n",
        ),
        (
            &["ZREVRANGE", "z", "0", "-1", "REV"],
            b"-ERR syntax error\r\n",
        ),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            expected,
            "{args:?}"
        );
    }
    assert_eq!(metadata.lock().await.last_applied_log_id, after_write);

    round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["ZREVRANGE", "z", "0", "0"],
            &["ZADD", "z", "3.5", "a"],
            &["ZREVRANGE", "z", "0", "0", "WITHSCORES"],
            &["ZREVRANGE", "z", "0", "01"],
            &["ZREVRANGE", "z", "0", "-1", "BYLEX"],
            &["ZREVRANGE", "z", "0", "-1", "LIMIT", "0", "1"],
            &["SET", "z", "text"],
            &["ZREVRANGE", "z", "9", "2"],
            &["GET", "z"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"]).await.encode_proto(3),
        b"*9\r\n*1\r\n$1\r\nc\r\n:0\r\n*1\r\n*2\r\n$1\r\na\r\n,3.5\r\n\
          -ERR value is not an integer or out of range\r\n-ERR syntax error\r\n\
          -ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX\r\n\
          +OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$4\r\ntext\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn zrevrangebyscore_uses_one_lease_read_and_queues_execution_errors() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    let add = ["ZADD", "z", "1", "a", "2", "b", "2", "c", "3", "d"];
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &add)
            .await
            .encode(),
        b":4\r\n"
    );
    let metadata = &node.app.state_machine.data.raft_meta_data;
    let after_add = metadata.lock().await.last_applied_log_id;
    for (q, expected) in [
        (
            &["zRevRangeByScore", "z", "(3", "1", "limit", "1", "-1"][..],
            b"*2\r\n$1\r\nb\r\n$1\r\na\r\n".as_slice(),
        ),
        (
            &["ZREVRANGEBYSCORE", "z", "2", "(1", "WiThScOrEs"],
            b"*4\r\n$1\r\nc\r\n$1\r\n2\r\n$1\r\nb\r\n$1\r\n2\r\n",
        ),
        (&["ZREVRANGEBYSCORE", "missing", "+inf", "-inf"], b"*0\r\n"),
        (
            &["ZREVRANGEBYSCORE", "missing", "+inf", "(NaN"],
            b"-ERR min or max is not a float\r\n",
        ),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, q)
                .await
                .encode(),
            expected,
            "{q:?}"
        );
    }
    assert_eq!(metadata.lock().await.last_applied_log_id, after_add);
    round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["ZREVRANGEBYSCORE", "z", "+inf", "3"],
            &["ZADD", "z", "3.5", "a"],
            &["ZREVRANGEBYSCORE", "z", "+inf", "(3", "WITHSCORES"],
            &["ZREVRANGEBYSCORE", "z", "bad", "0"],
            &["ZREVRANGEBYSCORE", "z", "bad", "0", "REV"],
            &["ZREVRANGEBYSCORE", "z", "bad", "0", "LIMIT", "01", "2"],
            &["SET", "z", "text"],
            &["ZREVRANGEBYSCORE", "z", "0", "1", "LIMIT", "0", "0"],
            &["GET", "z"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server,&mut client,&mut replies,&["EXEC"]).await.encode_proto(3),
        b"*9\r\n*1\r\n$1\r\nd\r\n:0\r\n*1\r\n*2\r\n$1\r\na\r\n,3.5\r\n\
          -ERR min or max is not a float\r\n-ERR syntax error\r\n-ERR value is not an integer or out of range\r\n\
          +OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$4\r\ntext\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn zrevrange_and_zrevrangebyscore_wrong_arity_abort_exec_before_raft() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for verb in ["zrevrange", "zrevrangebyscore"] {
        queue_transaction(
            &server,
            &mut client,
            &mut replies,
            &[&["ZADD", "z", "1", "a"]],
        )
        .await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &[verb, "z", "0"])
                .await
                .encode(),
            format!("-ERR wrong number of arguments for '{verb}' command\r\n").as_bytes()
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn zmscore_uses_lease_reads_and_observes_transaction_order() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["ZADD", "z", "-0", "a", "0.1", "b", "+inf", "c"],
        )
        .await
        .encode(),
        b":3\r\n"
    );
    let metadata = &node.app.state_machine.data.raft_meta_data;
    let after_write = metadata.lock().await.last_applied_log_id;
    let args = ["ZmScOrE", "z", "b", "missing", "a", "c", "b"];
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &args)
            .await
            .encode(),
        b"*5\r\n$3\r\n0.1\r\n$-1\r\n$2\r\n-0\r\n$3\r\ninf\r\n$3\r\n0.1\r\n"
    );
    round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &args)
            .await
            .encode_proto(3),
        b"*5\r\n,0.1\r\n_\r\n,-0\r\n,inf\r\n,0.1\r\n"
    );
    assert_eq!(metadata.lock().await.last_applied_log_id, after_write);

    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["ZMSCORE", "z", "b"],
            &["ZADD", "z", "2.5", "b"],
            &["ZREM", "z", "a", "c", "a"],
            &["ZMSCORE", "z", "a", "b", "c"],
            &["SELECT", "1"],
            &["ZMSCORE", "z", "a", "b"],
            &["SET", "z", "wrong-type"],
            &["ZMSCORE", "z", "a", "b"],
            &["GET", "z"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode_proto(3),
        b"*9\r\n*1\r\n,0.1\r\n:0\r\n:2\r\n*3\r\n_\r\n,2.5\r\n_\r\n+OK\r\n*2\r\n_\r\n_\r\n+OK\r\n\
          -WRONGTYPE Operation against a key holding the wrong kind of value\r\n$10\r\nwrong-type\r\n"
    );
    let script = "return {redis.pcall('ZMSCORE', KEYS[1], 'a'), redis.pcall('ZMSCORE', KEYS[1])}";
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["EVAL", script, "1", "z"]
        )
        .await
        .encode_proto(3),
        b"*2\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
          -ERR Wrong number of args calling Redis command from script\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn zmscore_wrong_arity_aborts_exec_before_raft() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for args in [&["ZMSCORE"][..], &["zmscore", "z"]] {
        queue_transaction(
            &server,
            &mut client,
            &mut replies,
            &[&["ZADD", "z", "1", "a"]],
        )
        .await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, args)
                .await
                .encode(),
            b"-ERR wrong number of arguments for 'zmscore' command\r\n"
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn module_list_matches_hello_in_resp2_and_resp3() {
    fn field<'a>(reply: &'a Value, name: &str) -> &'a Value {
        match reply {
            Value::Map(entries) => entries
                .iter()
                .find(|(key, _)| key.as_str_lossy().as_deref() == Some(name))
                .map(|(_, value)| value),
            Value::Array(Some(entries)) => entries
                .chunks_exact(2)
                .find(|pair| pair[0].as_str_lossy().as_deref() == Some(name))
                .map(|pair| &pair[1]),
            _ => None,
        }
        .unwrap_or_else(|| panic!("missing {name} in {reply:?}"))
    }

    // Module metadata is local and remains available without a Raft leader.
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    client.authenticated = false;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MODULE", "LIST"])
            .await
            .encode(),
        b"-NOAUTH Authentication required.\r\n"
    );
    client.authenticated = true;
    for (proto, version) in [(2, "2"), (3, "3")] {
        let hello = round_trip(&server, &mut client, &mut replies, &["HELLO", version]).await;
        let reply = round_trip(&server, &mut client, &mut replies, &["mOdUlE", "lIsT"]).await;
        assert_eq!(
            reply.encode_proto(proto),
            field(&hello, "modules").encode_proto(proto)
        );
        let Value::Array(Some(modules)) = reply else {
            panic!("MODULE LIST must return an array");
        };
        assert_eq!(modules.len(), 2);
        for (module, name) in modules.iter().zip(["bf", "ReJSON"]) {
            if proto == 2 {
                assert!(matches!(module, Value::Array(Some(fields)) if fields.len() == 8));
            } else {
                assert!(matches!(module, Value::Map(fields) if fields.len() == 4));
            }
            assert_eq!(field(module, "name").as_str_lossy().as_deref(), Some(name));
            assert!(matches!(field(module, "ver"), Value::Integer(80000)));
            assert_eq!(field(module, "path").encode(), b"$0\r\n\r\n");
            assert_eq!(field(module, "args").encode(), b"*0\r\n");
        }
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn module_list_is_queued_in_exec_and_rejected_in_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await;
    let expected = round_trip(&server, &mut client, &mut replies, &["MODULE", "LIST"]).await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[&["ECHO", "before"], &["MODULE", "LIST"], &["ECHO", "after"]],
    )
    .await;
    let Value::Array(Some(values)) =
        round_trip(&server, &mut client, &mut replies, &["EXEC"]).await
    else {
        panic!("EXEC must return an array");
    };
    assert_eq!(values.len(), 3);
    assert_eq!(values[0].encode(), b"$6\r\nbefore\r\n");
    assert_eq!(values[1].encode_proto(3), expected.encode_proto(3));
    assert_eq!(values[2].encode(), b"$5\r\nafter\r\n");
    let Value::Array(Some(errors)) = round_trip(
        &server,
        &mut client,
        &mut replies,
        &[
            "EVAL",
            "return {redis.pcall('MODULE'), redis.pcall('MODULE', 'LIST'), redis.pcall('MODULE', 'LIST', 'extra'), redis.pcall('MODULE', 'unknown')}",
            "0",
        ],
    )
    .await
    else {
        panic!("redis.pcall errors must remain individual Lua results");
    };
    assert_eq!(errors.len(), 4);
    assert_eq!(
        errors[0].encode(),
        b"-ERR Wrong number of args calling Redis command from script\r\n"
    );
    for error in &errors[1..] {
        assert_eq!(
            error.encode(),
            b"-ERR This Redis command is not allowed from scripts\r\n"
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn module_without_subcommand_aborts_exec_without_applying_writes() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[&["SET", "module-aborted", "value"]],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MODULE"])
            .await
            .encode(),
        b"-ERR wrong number of arguments for 'module' command\r\n"
    );
    assert!(client.transaction_failed);
    assert_eq!(
        client.transaction_queue.as_ref().unwrap().operations.len(),
        1
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
    assert!(
        node.app.state_machine.data.kvs.databases[0]
            .mocha
            .get_entry(b"module-aborted".as_slice())
            .is_none()
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn module_subcommand_errors_in_exec_do_not_discard_other_commands() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "before-module-error", "before"],
            &["MODULE", "LIST", "extra"],
            &["MODULE", "unknown"],
            &["SET", "after-module-error", "after"],
        ],
    )
    .await;
    assert!(!client.transaction_failed);
    let Value::Array(Some(values)) =
        round_trip(&server, &mut client, &mut replies, &["EXEC"]).await
    else {
        panic!("MODULE subcommand errors must be individual EXEC replies");
    };
    assert_eq!(values.len(), 4);
    assert_eq!(values[0].encode(), b"+OK\r\n");
    assert!(matches!(&values[1], Value::Error(error) if error.contains("'LIST'")));
    assert!(matches!(&values[2], Value::Error(error) if error.contains("'unknown'")));
    assert_eq!(values[3].encode(), b"+OK\r\n");
    for (key, expected) in [
        ("before-module-error", b"$6\r\nbefore\r\n".as_slice()),
        ("after-module-error", b"$5\r\nafter\r\n".as_slice()),
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["GET", key])
                .await
                .encode(),
            expected
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn select_in_exec_preserves_command_order_and_final_client_database() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    let Value::BulkString(Some(sha)) = round_trip(
        &server,
        &mut client,
        &mut replies,
        &["SCRIPT", "LOAD", "return redis.call('GET', KEYS[1])"],
    )
    .await
    else {
        panic!("SCRIPT LOAD must return the script SHA");
    };
    let sha = std::str::from_utf8(&sha).unwrap();
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "k", "zero"],
            &["EVALSHA", sha, "1", "k"],
            &["SELECT", "1"],
            &["SET", "k", "one"],
            &["EVALSHA", sha, "1", "k"],
            &["SELECT", "0"],
            &["GET", "k"],
            &["SELECT", "1"],
            &["GET", "k"],
        ],
    )
    .await;
    assert_eq!(
        client
            .transaction_queue
            .as_ref()
            .unwrap()
            .operations
            .iter()
            .map(|item| item.db_number)
            .collect::<Vec<_>>(),
        vec![0, 0, 1, 1, 1, 0, 0, 1, 1]
    );
    assert_eq!(
        timeout(
            Duration::from_secs(5),
            round_trip(&server, &mut client, &mut replies, &["EXEC"]),
        )
        .await
        .unwrap()
        .encode(),
        b"*9\r\n+OK\r\n$4\r\nzero\r\n+OK\r\n+OK\r\n$3\r\none\r\n+OK\r\n$4\r\nzero\r\n+OK\r\n$3\r\none\r\n"
    );
    assert_eq!(client.db_number, 1);
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["GET", "k"])
            .await
            .encode(),
        b"$3\r\none\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn final_select_in_exec_commits_database_from_nonzero_start() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SELECT", "1"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[&["SET", "k", "one"], &["SELECT", "0"]],
    )
    .await;
    let queued = client.transaction_queue.as_ref().unwrap();
    assert_eq!(queued.db_number, 0);
    assert_eq!(queued.operations[0].db_number, 1);
    assert_eq!(queued.operations[1].db_number, 0);
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"*2\r\n+OK\r\n+OK\r\n"
    );
    assert_eq!(client.db_number, 0);
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["GET", "k"])
            .await
            .encode(),
        b"$-1\r\n"
    );
    assert!(
        node.app.state_machine.data.kvs.databases[1]
            .mocha
            .get_entry(&b"k"[..])
            .is_some()
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn discard_keeps_database_selected_before_multi_and_discards_writes() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SELECT", "1"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "k", "one"],
            &["SELECT", "0"],
            &["SET", "k", "zero"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["DISCARD"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert_eq!(client.db_number, 1);
    for db in &node.app.state_machine.data.kvs.databases {
        assert!(db.mocha.get_entry(&b"k"[..]).is_none());
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_select_returns_exec_element_errors_without_switching_database() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SELECT", "1"],
            &["SELECT", "2"],
            &["SELECT", "invalid"],
            &["SET", "k", "one"],
            &["GET", "k"],
        ],
    )
    .await;
    assert_eq!(
        timeout(
            Duration::from_secs(5),
            round_trip(&server, &mut client, &mut replies, &["EXEC"]),
        )
        .await
        .unwrap()
        .encode(),
        b"*5\r\n+OK\r\n-ERR DB index is out of range\r\n-ERR invalid DB index\r\n+OK\r\n$3\r\none\r\n"
    );
    assert_eq!(client.db_number, 1);
    assert!(
        node.app.state_machine.data.kvs.databases[0]
            .mocha
            .get_entry(&b"k"[..])
            .is_none()
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn select_wrong_arity_aborts_exec_without_switching_database() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["SET", "k", "zero"],
            &["SELECT", "1"],
            &["SET", "k", "one"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SELECT"])
            .await
            .encode(),
        b"-ERR wrong number of arguments for 'select' command\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
    assert_eq!(client.db_number, 0);
    for db in &node.app.state_machine.data.kvs.databases {
        assert!(db.mocha.get_entry(&b"k"[..]).is_none());
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn select_in_exec_replays_each_database_after_the_snapshot() {
    let cache = MyCache::new(2).unwrap();
    let mut snapshot = super::snapshot_support::SnapshotRun::begin(&cache);
    let operations = vec![
        QueuedOperation::new(
            0,
            Operation::Redis(RedisOperation::RedisSet(SetParams::new("k", "old"))),
        ),
        QueuedOperation::new(1, Operation::Redis(RedisOperation::RedisReply(Value::ok()))),
        QueuedOperation::new(
            1,
            Operation::Redis(RedisOperation::RedisSet(SetParams::new("k", "one"))),
        ),
        QueuedOperation::new(0, Operation::Redis(RedisOperation::RedisReply(Value::ok()))),
        QueuedOperation::new(
            0,
            Operation::Redis(RedisOperation::RedisSet(SetParams::new("k", "zero"))),
        ),
    ];
    let response = super::snapshot_support::apply(
        &cache,
        Operation::Redis(RedisOperation::RedisExec(
            crate::protocol::transaction::exec::ExecParams { operations },
        )),
        0,
        1,
        Some(&mut snapshot),
    );
    assert_eq!(
        response.encode(),
        b"*5\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n"
    );
    let start = snapshot.restore_start().await;
    assert!(start.databases.iter().all(|db| db.mocha.len() == 0));
    let restored = snapshot.recover_at(0).await;
    for (db_number, expected) in [(0, b"zero".as_slice()), (1, b"one".as_slice())] {
        let entry = restored.databases[db_number]
            .mocha
            .get_entry(&b"k"[..])
            .unwrap();
        let crate::raft::types::core::value_object::ValueObject::String(value) = entry.value.data
        else {
            panic!("SET must restore a string");
        };
        assert_eq!(value.as_ref(), expected);
    }
}

#[tokio::test]
async fn zcount_dispatches_in_transactions_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    for parts in [
        vec!["ZADD", "scores", "1", "a", "2", "b", "3", "c"],
        vec!["ZCOUNT", "scores", "(1", "+inf"],
    ] {
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &parts)
                .await
                .encode(),
            b"+QUEUED\r\n"
        );
    }

    let cache = &node.app.state_machine.data.kvs;
    let mut update_type = UpdateType::None;
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number: 0,
        write_clock: 1,
        update_type: &mut update_type,
    };
    let reply = do_request(
        cache,
        Operation::Redis(RedisOperation::RedisExec(
            crate::protocol::transaction::exec::ExecParams {
                operations: client.transaction_queue.take().unwrap().operations,
            },
        )),
        &mut update,
        true,
    );
    assert_eq!(reply.encode(), b"*2\r\n:3\r\n:2\r\n");

    let reply = do_request(
        cache,
        Operation::Redis(RedisOperation::RedisEval(
            crate::protocol::lua::eval::EvalParams::new(
                "return redis.call('ZCOUNT', KEYS[1], '-inf', '2')".into(),
                1,
                vec!["scores".into()],
                Vec::new(),
            ),
        )),
        &mut update,
        true,
    );
    assert_eq!(reply.encode(), b":2\r\n");
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn hincrbyfloat_dispatches_bulk_replies_and_runtime_errors_in_exec_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["HiNcRbYfLoAt", "hash", "field", "0.1"],
        )
        .await
        .encode(),
        b"$3\r\n0.1\r\n"
    );
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["HINCRBYFLOAT", "hash", "field", "0.2"],
            &["HINCRBYFLOAT", "hash", "field", "invalid"],
            &["SET", "string", "text"],
            &["HINCRBYFLOAT", "string", "field", "0.25"],
            &["HINCRBYFLOAT", "hash", "field", "-0.3"],
            &["HGET", "hash", "field"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"*6\r\n$3\r\n0.3\r\n-ERR value is not a valid float\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$1\r\n0\r\n$1\r\n0\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &[
                "EVAL",
                "local value = redis.call('HINCRBYFLOAT', KEYS[1], 'field', ARGV[1]); return {type(value), value, redis.call('HGET', KEYS[1], 'field')}",
                "1",
                "hash",
                "1.25",
            ],
        )
        .await
        .encode(),
        b"*3\r\n$6\r\nstring\r\n$4\r\n1.25\r\n$4\r\n1.25\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &[
                "EVAL",
                "return {redis.pcall('HINCRBYFLOAT', KEYS[1], 'field', 'invalid'), redis.call('HINCRBYFLOAT', KEYS[1], 'field', '0.25')}",
                "1",
                "hash",
            ],
        )
        .await
        .encode(),
        b"*2\r\n-ERR value is not a valid float\r\n$3\r\n1.5\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn hincrbyfloat_wrong_arity_aborts_exec_without_creating_a_hash() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[&["HINCRBYFLOAT", "hash", "field", "1.5"]],
    )
    .await;
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["HINCRBYFLOAT", "hash", "field"],
        )
        .await
        .encode(),
        b"-ERR wrong number of arguments for 'hincrbyfloat' command\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
    assert!(
        node.app.state_machine.data.kvs.databases[0]
            .mocha
            .get_entry(b"hash".as_slice())
            .is_none()
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_queued_command_aborts_exec_and_discards_writes() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;

    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );

    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &["SET", "before-error", "value"],
        )
        .await
        .encode(),
        b"+QUEUED\r\n"
    );

    // SET's wrong arity is detected while queueing.  Redis marks the
    // transaction dirty but keeps it open so subsequent commands still reply
    // QUEUED.
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SET", "only-key"])
            .await
            .encode(),
        b"-ERR wrong number of arguments for 'set' command\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SET", "k", "v"])
            .await
            .encode(),
        b"+QUEUED\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode(),
        b"-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
    assert!(client.transaction_queue.is_none());
    assert!(!client.transaction_failed);
    assert!(!client.flag.multi);
    assert!(
        node.app.state_machine.data.kvs.databases[0]
            .mocha
            .get_entry(&b"k"[..])
            .is_none()
    );
    assert!(
        node.app.state_machine.data.kvs.databases[0]
            .mocha
            .get_entry(&b"before-error"[..])
            .is_none()
    );
}

#[tokio::test]
async fn incrbyfloat_dispatches_bulk_replies_in_resp2_resp3_exec_and_lua() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    initialize_single_node(&node).await;
    for (proto, increment, expected) in [(2, "0.1", "0.1"), (3, "0.2", "0.3")] {
        if proto == 3 {
            assert!(matches!(
                round_trip(&server, &mut client, &mut replies, &["HELLO", "3"]).await,
                Value::Map(_)
            ));
        }
        let reply = round_trip(
            &server,
            &mut client,
            &mut replies,
            &["InCrByFlOaT", "number", increment],
        )
        .await;
        assert!(matches!(&reply, Value::BulkString(Some(_))));
        assert_eq!(
            reply.encode_proto(proto),
            format!("$3\r\n{expected}\r\n").as_bytes()
        );
    }
    queue_transaction(
        &server,
        &mut client,
        &mut replies,
        &[
            &["INCRBYFLOAT", "number", "0.2"],
            &["INCRBYFLOAT", "number", "invalid"],
            &["HSET", "hash", "field", "1"],
            &["INCRBYFLOAT", "hash", "invalid"],
            &["SET", "bad", "text"],
            &["INCRBYFLOAT", "bad", "1"],
            &["INCRBYFLOAT", "number", "-0.5"],
            &["GET", "number"],
        ],
    )
    .await;
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["EXEC"])
            .await
            .encode_proto(3),
        b"*8\r\n$3\r\n0.5\r\n-ERR value is not a valid float\r\n:1\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n+OK\r\n-ERR value is not a valid float\r\n$1\r\n0\r\n$1\r\n0\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &[
                "EVAL",
                "redis.setresp(3); local value = redis.call('INCRBYFLOAT', KEYS[1], ARGV[1]); return {type(value), value, redis.call('GET', KEYS[1])}",
                "1",
                "number",
                "1.25",
            ],
        )
        .await
        .encode_proto(3),
        b"*3\r\n$6\r\nstring\r\n$4\r\n1.25\r\n$4\r\n1.25\r\n"
    );
    assert_eq!(
        round_trip(
            &server,
            &mut client,
            &mut replies,
            &[
                "EVAL",
                "return {redis.pcall('INCRBYFLOAT', KEYS[1]), redis.pcall('INCRBYFLOAT', KEYS[1], 'invalid'), redis.call('INCRBYFLOAT', KEYS[1], '0.25')}",
                "1",
                "number",
            ],
        )
        .await
        .encode_proto(3),
        b"*3\r\n-ERR Wrong number of args calling Redis command from script\r\n-ERR value is not a valid float\r\n$3\r\n1.5\r\n"
    );
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn incrbyfloat_wrong_arity_aborts_exec_without_writing() {
    let (_dir, node, server, mut client, mut replies) = test_connection().await;
    for malformed in [
        vec!["INCRBYFLOAT", "number"],
        vec!["INCRBYFLOAT", "number", "1.5", "extra"],
    ] {
        queue_transaction(
            &server,
            &mut client,
            &mut replies,
            &[&["INCRBYFLOAT", "number", "1.5"]],
        )
        .await;
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &malformed)
                .await
                .encode(),
            b"-ERR wrong number of arguments for 'incrbyfloat' command\r\n"
        );
        assert_eq!(
            round_trip(&server, &mut client, &mut replies, &["EXEC"])
                .await
                .encode(),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
        assert!(
            node.app.state_machine.data.kvs.databases[0]
                .mocha
                .get_entry(b"number".as_slice())
                .is_none()
        );
    }
    node.app.cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_queued_command_is_dirty_but_discard_resets_transaction() {
    let (_dir, _node, server, mut client, mut replies) = test_connection().await;

    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["NO_SUCH_COMMAND"])
            .await
            .encode(),
        b"-ERR unknown command 'NO_SUCH_COMMAND'\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["DISCARD"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert!(client.transaction_queue.is_none());
    assert!(!client.transaction_failed);
    assert!(!client.flag.multi);

    // A new transaction after DISCARD must be usable.  This also catches a
    // dirty flag that is accidentally kept after the queue is cleared.
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["SET", "k", "v"])
            .await
            .encode(),
        b"+QUEUED\r\n"
    );
    assert!(
        client
            .transaction_queue
            .as_ref()
            .is_some_and(|q| !q.is_empty())
    );
}

#[tokio::test]
async fn ping_and_echo_are_replied_to_by_exec_in_queue_order() {
    let (_dir, _node, server, mut client, mut replies) = test_connection().await;

    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["MULTI"])
            .await
            .encode(),
        b"+OK\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["PING"])
            .await
            .encode(),
        b"+QUEUED\r\n"
    );
    assert_eq!(
        round_trip(&server, &mut client, &mut replies, &["ECHO", "hello"])
            .await
            .encode(),
        b"+QUEUED\r\n"
    );
    // The test node is intentionally not started as a cluster leader.  Apply
    // the captured queue directly to verify the same state-machine path used
    // by EXEC without depending on Raft forwarding.
    let operations = client.transaction_queue.take().unwrap().operations;
    // Both are queued as reads; neither needs a write of its own.
    assert!(
        operations
            .iter()
            .all(|queued| matches!(queued.operation, Operation::Read(_)))
    );
    let cache = MyCache::new(1).unwrap();
    let mut update_type = UpdateType::None;
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number: 0,
        write_clock: 1,
        update_type: &mut update_type,
    };
    let response = do_request(
        &cache,
        Operation::Redis(RedisOperation::RedisExec(
            crate::protocol::transaction::exec::ExecParams { operations },
        )),
        &mut update,
        true,
    );
    assert_eq!(response.encode(), b"*2\r\n+PONG\r\n$5\r\nhello\r\n");
}

#[test]
fn ping_and_echo_are_read_only_in_lua() -> anyhow::Result<()> {
    let cache = MyCache::new(1)?;
    let build = cache.begin_snapshot()?;
    let reply = {
        let mut update_type = UpdateType::Snapshot(build.capture());
        let mut update = Update {
            effects: None,
            waiters: None,
            db_number: 0,
            write_clock: 1,
            update_type: &mut update_type,
        };
        do_request(
            &cache,
            Operation::Redis(RedisOperation::RedisEval(
                crate::protocol::lua::eval::EvalParams::new(
                    "return {redis.call('PING'), redis.call('ping', ARGV[1]), \
                     redis.call('ECHO', ARGV[1]), redis.pcall('ECHO').err ~= nil, \
                     redis.pcall('PING', 'a', 'b').err ~= nil}"
                        .into(),
                    0,
                    Vec::new(),
                    vec!["hello".into()],
                ),
            )),
            &mut update,
            true,
        )
    };
    assert_eq!(
        reply.encode(),
        b"*5\r\n+PONG\r\n$5\r\nhello\r\n$5\r\nhello\r\n:1\r\n:1\r\n"
    );
    assert_eq!(cache.databases[0].mocha.len(), 0);
    Ok(())
}

#[test]
fn flushall_and_bf_card_dispatch_in_lua() {
    fn eval(cache: &MyCache, db_number: u16, script: &'static str) -> Value {
        let mut update_type = UpdateType::None;
        let mut update = Update {
            effects: None,
            waiters: None,
            db_number,
            write_clock: 1,
            update_type: &mut update_type,
        };
        do_request(
            cache,
            Operation::Redis(RedisOperation::RedisEval(
                crate::protocol::lua::eval::EvalParams::new(
                    script.into(),
                    1,
                    vec!["filter".into()],
                    Vec::new(),
                ),
            )),
            &mut update,
            true,
        )
    }
    let cache = MyCache::new(2).unwrap();
    assert_eq!(
        eval(&cache, 0, "return redis.call('SET', 'other', 'value')").encode(),
        b"+OK\r\n"
    );
    let reply = eval(
        &cache,
        1,
        "redis.call('BF.ADD', KEYS[1], 'a'); \
         redis.call('BF.ADD', KEYS[1], 'b'); \
         redis.call('BF.ADD', KEYS[1], 'a'); \
         local before = redis.call('BF.CARD', KEYS[1]); \
         local flushed = redis.call('FLUSHALL'); \
         return {before, flushed.ok, redis.call('BF.CARD', KEYS[1])}",
    );
    assert_eq!(reply.encode(), b"*3\r\n:2\r\n$2\r\nOK\r\n:0\r\n");
    // FLUSHALL is not scoped to the database the script runs in.
    assert_eq!(
        eval(&cache, 0, "return redis.call('EXISTS', 'other')").encode(),
        b":0\r\n"
    );
}

#[test]
fn exec_returns_each_runtime_error_and_continues_with_later_commands() {
    let cache = MyCache::new(1).unwrap();
    let key: Bytes = "k".into();
    let later: Bytes = "later".into();
    let operations = vec![
        Operation::Redis(RedisOperation::RedisSet(SetParams::new(key.clone(), "v"))),
        Operation::Base(BaseOperation::HSet(HSetReq {
            key: key.clone(),
            elements: vec![("field".into(), "value".into())],
        })),
        Operation::Redis(RedisOperation::RedisSet(SetParams::new(
            later.clone(),
            "ok",
        ))),
    ]
    .into_iter()
    .map(|operation| QueuedOperation::new(0, operation))
    .collect();
    let mut update_type = UpdateType::None;
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number: 0,
        write_clock: 1,
        update_type: &mut update_type,
    };

    let response = do_request(
        &cache,
        Operation::Redis(RedisOperation::RedisExec(
            crate::protocol::transaction::exec::ExecParams { operations },
        )),
        &mut update,
        true,
    );
    let Value::Array(Some(values)) = response else {
        panic!("EXEC must return one response per queued command");
    };
    assert_eq!(values.len(), 3);
    assert_eq!(values[0].encode(), b"+OK\r\n");
    assert_eq!(
        values[1].encode(),
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
    );
    assert_eq!(values[2].encode(), b"+OK\r\n");
    assert!(cache.databases[0].mocha.get_entry(&b"k"[..]).is_some());
    assert!(cache.databases[0].mocha.get_entry(&b"later"[..]).is_some());
}
