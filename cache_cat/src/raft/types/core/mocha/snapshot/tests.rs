use super::*;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::protocol::string::set::SetReq;
use crate::protocol::transaction::{QueuedOperation, exec::ExecParams};
use crate::raft::types::core::mocha::core::{Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::value_object::{HashValue, ValueObject};
use crate::raft::types::entry::request::{Operation, RedisOperation};
use anyhow::{Context, Result, anyhow, bail};
use bytes::Buf;

fn command(args: &[&str]) -> Result<Operation> {
    let values: Vec<_> = args
        .iter()
        .map(|s| Value::BulkString(Some(Bytes::copy_from_slice(s.as_bytes()))))
        .collect();
    RaftCommandFactory::init_lua()
        .parse_request(&values)
        .with_context(|| format!("parse {args:?}"))
}

fn apply(cache: &MyCache, op: Operation, ty: UpdateType<'_>) -> Value {
    let mut update = Update {
        db_number: 0,
        write_clock: cache.get_write_clock(),
        update_type: &ty,
        effects: None,
        waiters: None,
    };
    do_request(cache, op, &mut update, true)
}

fn put(cache: &MyCache, capture: &SnapshotCapture, key: Bytes, value: Bytes) {
    let mut update = Update {
        db_number: 0,
        write_clock: cache.get_write_clock(),
        update_type: &UpdateType::Snapshot(capture),
        effects: None,
        waiters: None,
    };
    cache.execute_compute(
        SetReq {
            key,
            value,
            ex_time: 0,
        },
        &mut update,
    );
}

async fn restore(cache: &MyCache, build: SnapshotBuild) -> Result<MyCache> {
    let clock = build.capture().clock;
    let mut bytes = Vec::new();
    cache.write_snapshot_body(build, &mut bytes).await?;
    let restored = MyCache::new(1)?;
    restored.restore_bytes(&bytes)?;
    restored.set_write_clock(clock);
    Ok(restored)
}

#[tokio::test]
async fn rename_then_mutate_preserves_both_original_values_once() -> Result<()> {
    let cache = MyCache::new(1)?;
    for args in [&["LPUSH", "a", "original"], &["SET", "b", "destination"]] {
        apply(&cache, command(args)?, UpdateType::None);
    }
    let build = cache.begin_snapshot()?;
    let run = |args: &[&str]| -> Result<Value> {
        Ok(apply(
            &cache,
            command(args)?,
            UpdateType::Snapshot(build.capture()),
        ))
    };
    assert_eq!(run(&["RENAME", "a", "b"])?.encode(), b"+OK\r\n");
    let bytes = build.capture.pending_bytes();
    assert!(bytes > 0);
    for _ in 0..64 {
        run(&["LPUSH", "b", "later"])?;
    }
    run(&["SET", "a", "created"])?;
    assert_eq!(build.capture.pending_bytes(), bytes);
    let restored = restore(&cache, build).await?;
    let get = |args: &[&str]| -> Result<_> {
        Ok(apply(&restored, command(args)?, UpdateType::None).encode())
    };
    assert_eq!(
        get(&["LRANGE", "a", "0", "-1"])?,
        b"*1\r\n$8\r\noriginal\r\n"
    );
    assert_eq!(get(&["GET", "b"])?, b"$11\r\ndestination\r\n");
    Ok(())
}

#[tokio::test]
async fn oversize_record_and_repeated_flush_preserve_only_the_original_key() -> Result<()> {
    let cache = MyCache::new(1)?;
    let value = Bytes::from(vec![42; QUEUE_BYTES + 1]);
    cache.databases[0].mocha.insert_persistent(
        "big".into(),
        MyValue::new(ValueObject::String(value.clone())),
    );
    let build = cache.begin_snapshot()?;
    put(&cache, build.capture(), "big".into(), "new".into());
    assert_eq!(build.capture.pending_bytes(), 0);
    for _ in 0..2 {
        apply(
            &cache,
            command(&["FLUSHALL"])?,
            UpdateType::Snapshot(build.capture()),
        );
        put(&cache, build.capture(), "other".into(), "after".into());
    }
    let restored = restore(&cache, build).await?;
    let map = &restored.databases[0].mocha;
    assert_eq!(map.len(), 1);
    assert!(
        matches!(map.get(b"big".as_slice()).context("missing jumbo record")?.data, ValueObject::String(bytes) if bytes == value)
    );
    Ok(())
}

#[tokio::test]
async fn stalled_scan_releases_guards_and_survives_growth_without_duplicates() -> Result<()> {
    let cache = MyCache::new(1)?;
    let map = &cache.databases[0].mocha;
    const INITIAL: i64 = 2048;
    let key = |i: i64| Bytes::copy_from_slice(&i.to_be_bytes());
    for i in 0..INITIAL {
        map.insert_persistent(key(i), MyValue::new(ValueObject::Int(i)));
    }
    let build = cache.begin_snapshot()?;
    let mut cursor = Default::default();
    let mut page = Page::default();
    assert!(build.capture.scan_page(0, map, &mut cursor, &mut page)?);
    page.flush(&build.capture.output, Priority::Background)?;
    // Replace some entries on both sides of the cursor. New keys force
    // several migrations while the old table is no longer pinned.
    for i in (0..INITIAL).step_by(3).chain(INITIAL..12 * INITIAL) {
        put(&cache, build.capture(), key(i), "new".into());
    }
    while build.capture.scan_page(0, map, &mut cursor, &mut page)? {}
    page.flush(&build.capture.output, Priority::Background)?;
    let mut file = build.finish(Ok(())).await?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let mut body = &bytes[..];
    assert_eq!(body.try_get_u16()?, 1);
    let mut count = 0;
    loop {
        let len = usize::try_from(body.try_get_u64()?)?;
        body = body.get(len..).context("truncated frame")?;
        if len == 0 {
            break;
        }
        count += 1;
    }
    assert!(body.is_empty());
    assert_eq!(count, INITIAL);
    let restored = MyCache::new(1)?;
    restored.restore_bytes(&bytes)?;
    let map = &restored.databases[0].mocha;
    assert_eq!(map.len(), INITIAL as usize);
    for i in 0..INITIAL {
        assert!(
            matches!(map.get(&key(i)).context("missing migrated key")?.data, ValueObject::Int(n) if n == i)
        );
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_exec_holds_both_read_barriers_during_prewrite_encoding() -> Result<()> {
    let cache = MyCache::new(1)?;
    let map = &cache.databases[0].mocha;
    apply(
        &cache,
        command(&["LPUSH", "b", "before"])?,
        UpdateType::None,
    );
    let ValueObject::List(list) = map
        .get(b"b".as_slice())
        .context("LPUSH did not create b")?
        .data
    else {
        bail!("LPUSH did not produce a list")
    };
    let build = cache.begin_snapshot()?;
    let exec = Operation::Redis(RedisOperation::RedisExec(ExecParams {
        operations: vec![
            QueuedOperation::new(0, command(&["SET", "a", "after"])?),
            QueuedOperation::new(0, command(&["LPUSH", "b", "after"])?),
        ],
    }));
    std::thread::scope(|scope| -> Result<()> {
        // Stall the second command on the old list's value lock. An internal
        // lookup can see the first SET, but neither client read path may enter.
        let blocked = list.lock();
        let apply_thread = scope.spawn(|| {
            let _writer = cache.write_lock.blocking_lock();
            apply(&cache, exec, UpdateType::Snapshot(build.capture()))
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !map.contains_key(b"a".as_slice()) {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(cache.read_lock.try_read().is_none());
        assert!(cache.write_lock.try_lock().is_err());
        drop(blocked);
        assert_eq!(
            apply_thread
                .join()
                .map_err(|_| anyhow!("EXEC worker panicked"))?
                .encode(),
            b"*2\r\n+OK\r\n:2\r\n"
        );
        Ok(())
    })?;
    let restored = restore(&cache, build).await?;
    assert!(restored.databases[0].mocha.get(b"a".as_slice()).is_none());
    assert_eq!(
        apply(&restored, command(&["LLEN", "b"])?, UpdateType::None).encode(),
        b":1\r\n"
    );
    Ok(())
}

#[test]
fn snapshot_dense_encodings_match_bincode_including_wraparound_and_integer_fields() -> Result<()> {
    use crate::raft::types::core::structure::scan_map::ScanMap;
    use std::collections::VecDeque;
    let mut list = VecDeque::with_capacity(4);
    for i in 0..4 {
        list.push_back(Bytes::from(vec![i; i as usize]));
    }
    list.pop_front();
    list.push_back(Bytes::from_static(b"\0\xff"));
    let mut map = ScanMap::new();
    map.insert(Bytes::new(), HashValue::Int(i64::MIN));
    map.insert(
        Bytes::from_static(b"\xff"),
        HashValue::Str(Bytes::from_static(b"001")),
    );
    for value in [
        ValueObject::List(Arc::new(Mutex::new(list))),
        ValueObject::Hash(Arc::new(Mutex::new(map))),
        ValueObject::List(Default::default()),
        ValueObject::Hash(Arc::new(Mutex::new(ScanMap::new()))),
    ] {
        let cache = MyCache::new(1)?;
        let key = Bytes::from_static(b"\0\xff");
        let db = &cache.databases[0].mocha;
        db.insert_absolute(key.clone(), MyValue::new(value), 1234);
        let stored = db.get_entry(&key).context("missing test entry")?;
        let reference = bincode2::serialize(&(7u16, &key, Some(1234u64), &stored.value))?;
        let mut page = Page::default();
        let mut encoded = None;
        db.visit_key(&key, |key, entry| {
            encoded = Some(page.record(&Output::default(), Priority::Apply, 7, key, entry));
        });
        encoded.context("entry was not visited")??;
        let mut bytes = page.as_bytes();
        assert_eq!(bytes.try_get_u64()?, reference.len() as u64);
        assert_eq!(bytes, reference);
    }
    Ok(())
}

#[tokio::test]
async fn malformed_entry_lengths_and_database_numbers_fail_before_insertion() -> Result<()> {
    let source = MyCache::new(1)?;
    source.databases[0]
        .mocha
        .insert_persistent("k".into(), MyValue::new(ValueObject::Int(17)));
    let mut bytes = Vec::new();
    source.dump_cache_to_writer(&mut bytes).await?;
    let n = bytes.get(2..).context("missing body")?.try_get_u64()?;
    for len in [n - 1, n + 1, u64::MAX] {
        let mut bad = bytes.clone();
        bad[2..10].copy_from_slice(&len.to_be_bytes());
        let restored = MyCache::new(1)?;
        assert!(restored.restore_bytes(&bad).is_err());
        assert_eq!(restored.databases[0].mocha.len(), 0);
    }
    bytes[10..12].copy_from_slice(&1u16.to_le_bytes());
    let restored = MyCache::new(2)?;
    assert!(restored.restore_bytes(&bytes).is_err());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn file_queue_progresses_with_scanner_stopped_and_one_tokio_worker() -> Result<()> {
    let cache = MyCache::new(1)?;
    let data = Bytes::from(vec![123; 256 * 1024]);
    for i in 0..48 {
        cache.databases[0].mocha.insert_persistent(
            Bytes::from(format!("big-{i}")),
            MyValue::new(ValueObject::String(data.clone())),
        );
    }
    let build = cache.begin_snapshot()?;
    // The writer has to submit more than three times the queue budget in
    // one operation. Neither the scanner nor Tokio can help drain it.
    assert_eq!(
        apply(
            &cache,
            command(&["FLUSHALL"])?,
            UpdateType::Snapshot(build.capture())
        )
        .encode(),
        b"+OK\r\n"
    );
    assert_eq!(cache.databases[0].mocha.len(), 0);
    let restored = restore(&cache, build).await?;
    assert_eq!(restored.databases[0].mocha.len(), 48);
    for i in 0..48 {
        let key = Bytes::from(format!("big-{i}"));
        assert!(
            matches!(restored.databases[0].mocha.get(&key).context("missing restored value")?.data,
            ValueObject::String(v) if v == data)
        );
    }
    Ok(())
}

#[tokio::test]
async fn jumbo_streams_match_bincode_at_page_boundaries_and_large_keys() -> Result<()> {
    use crate::raft::types::core::structure::scan_map::ScanMap;
    use std::collections::VecDeque;
    let cache = MyCache::new(1)?;
    let map = &cache.databases[0].mocha;
    let small = Bytes::from_static(b"k");
    let base = bincode2::serialized_size(&(
        0u16,
        &small,
        None::<u64>,
        MyValue::new(ValueObject::String(Bytes::new())),
    ))? as usize
        + 8;
    let mut values = Vec::new();
    for size in [
        PAGE_BYTES - 1,
        PAGE_BYTES,
        PAGE_BYTES + 1,
        2 * PAGE_BYTES,
        QUEUE_BYTES + 17,
    ] {
        values.push(ValueObject::String(Bytes::from(vec![
            size as u8;
            size - base
        ])));
    }
    let mut list = VecDeque::new();
    let mut hash = ScanMap::new();
    for i in 0..24_000_u32 {
        let bytes = Bytes::copy_from_slice(&i.to_be_bytes());
        list.push_front(bytes.clone());
        let value = if i % 2 == 0 {
            HashValue::Str(bytes.clone())
        } else {
            HashValue::Int(i.into())
        };
        hash.insert(bytes, value);
    }
    values.push(ValueObject::Hash(Arc::new(Mutex::new(hash))));
    values.push(ValueObject::List(Arc::new(Mutex::new(list))));
    for value in values {
        map.insert_persistent(small.clone(), MyValue::new(value));
        let expected = map.get(&small).context("missing original value")?;
        let reference = bincode2::serialize(&(0u16, &small, None::<u64>, &expected))?;
        let mut bytes = Vec::new();
        cache.dump_cache_to_writer(&mut bytes).await?;
        assert_eq!(&bytes[2..10], &(reference.len() as u64).to_be_bytes());
        assert_eq!(&bytes[10..bytes.len() - 8], reference);
        map.remove(&small);
    }

    let key = Bytes::from(vec![0xff; PAGE_BYTES * 3 + 9]);
    map.insert_absolute(key.clone(), MyValue::new(ValueObject::Int(99)), 1000);
    let build = cache.begin_snapshot()?;
    put(&cache, build.capture(), key.clone(), "changed".into());
    let restored = restore(&cache, build).await?;
    let e = restored.databases[0]
        .mocha
        .get_entry(&key)
        .context("missing original key")?;
    assert_eq!(e.expire_at, Some(1000));
    assert!(matches!(e.value.data, ValueObject::Int(99)));
    Ok(())
}

#[tokio::test]
async fn blocked_jumbo_holds_one_claim_and_does_not_block_another_key() -> Result<()> {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    let cache = MyCache::new(1)?;
    let map = &cache.databases[0].mocha;
    let big = Bytes::from(vec![0xab; QUEUE_BYTES + 1]);
    map.insert_persistent("big".into(), MyValue::new(ValueObject::String(big.clone())));
    map.insert_persistent("small".into(), MyValue::new(ValueObject::Int(3)));
    let (release, paused) = mpsc::channel();
    let build = cache.begin_capture(move |body| {
        paused
            .recv_timeout(Duration::from_secs(10))
            .map_err(io::Error::other)?;
        let mut file = tempfile::tempfile()?;
        body.write_to(&mut file)?;
        Ok(file)
    })?;
    let key = Bytes::from_static(b"big");
    // Model a disk stall while the scanner holds the original value. Several
    // contenders see BUSY before the scanner can publish its final page.
    std::thread::scope(|scope| -> Result<()> {
        let state = build.capture();
        let scanner = scope.spawn(|| cache.scan_snapshot(state));
        let wait_for = |value| {
            let limit = Instant::now() + Duration::from_secs(5);
            loop {
                let mut mark = 0;
                map.visit_key(&key, |_, e| mark = e.captured.load(Ordering::Acquire));
                if mark == value {
                    break;
                }
                assert!(Instant::now() < limit, "claim was {mark}");
                std::thread::yield_now();
            }
        };
        wait_for(BUSY);
        let waiters = (0..6)
            .map(|_| {
                scope.spawn(|| {
                    map.visit_key(&key, |_, entry| assert!(state.claim(entry).is_none()));
                })
            })
            .collect::<Vec<_>>();
        wait_for(WAITING);
        put(&cache, build.capture(), "small".into(), "after".into());
        let apply = scope.spawn(|| put(&cache, build.capture(), key.clone(), "new".into()));
        release.send(())?;
        scanner.join().map_err(|_| anyhow!("scanner panicked"))??;
        for waiter in waiters {
            waiter.join().map_err(|_| anyhow!("waiter panicked"))?;
        }
        apply.join().map_err(|_| anyhow!("writer panicked"))?;
        Ok(())
    })?;
    let mut file = build.finish(Ok(())).await?;
    file.rewind()?;
    let restored = MyCache::new(1)?;
    restored.restore_body(&file, file.metadata()?.len())?;
    let old = &restored.databases[0].mocha;
    assert!(
        matches!(old.get(&key).context("missing original key")?.data,ValueObject::String(s) if s==big)
    );
    assert!(matches!(
        old.get(b"small".as_slice())
            .context("missing small key")?
            .data,
        ValueObject::Int(3)
    ));
    assert!(
        matches!(map.get(&key).context("missing live key")?.data,ValueObject::String(s) if s==b"new"[..])
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_build_and_late_drop_do_not_disarm_next_snapshot() -> Result<()> {
    let cache = MyCache::new(1)?;
    let old = cache.begin_snapshot()?;
    assert_eq!(
        cache
            .begin_snapshot()
            .err()
            .context("overlapping capture accepted")?
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    // Detachment must happen before polling finish, while apply is excluded.
    let finishing = old.finish(Ok(()));
    drop(cache.begin_snapshot()?);
    let map = &cache.databases[0].mocha;
    map.insert_absolute("expires".into(), MyValue::new(ValueObject::Int(123)), 10);
    let active = cache.begin_snapshot()?;
    drop(finishing);
    cache.set_write_clock(12);
    map.active_expire_cycle_blocking();
    assert!(map.get(b"expires".as_slice()).is_none());
    let restored = restore(&cache, active).await?;
    assert_eq!(
        restored.databases[0]
            .mocha
            .get_entry(b"expires".as_slice())
            .context("live-at-cut entry lost")?
            .expire_at,
        Some(10)
    );
    Ok(())
}

#[tokio::test]
async fn finish_reports_the_original_producer_error_and_releases_listeners() -> Result<()> {
    let cache = MyCache::new(1)?;
    let build = cache.begin_snapshot()?;
    build.capture.output.close(Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "injected encoder failure",
    )));
    // A scanner that observed the closed queue must not mask the first failure.
    let error = build
        .finish(Err(io::Error::other("snapshot output closed")))
        .await
        .err()
        .context("published a failed capture")?;
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "injected encoder failure");

    cache.dump_cache_to_writer(&mut Vec::new()).await?;
    Ok(())
}

#[tokio::test]
async fn writer_error_releases_blocked_apply_and_keeps_the_committed_write() -> Result<()> {
    use std::sync::mpsc;
    use std::time::Duration;
    let cache = MyCache::new(1)?;
    let map = &cache.databases[0].mocha;
    map.insert_persistent(
        "key".into(),
        MyValue::new(ValueObject::String(Bytes::from(vec![9; QUEUE_BYTES + 1]))),
    );
    let (release, paused) = mpsc::channel();
    let build = cache.begin_capture(move |_body| -> io::Result<()> {
        paused
            .recv_timeout(Duration::from_secs(10))
            .map_err(io::Error::other)?;
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "injected open error",
        ))
    })?;
    let op = command(&["SET", "key", "committed"])?;
    std::thread::scope(|scope| -> Result<()> {
        let writer = scope.spawn(|| {
            let _guard = cache.write_lock.blocking_lock();
            apply(&cache, op, UpdateType::Snapshot(build.capture()))
        });
        let limit = std::time::Instant::now() + Duration::from_secs(5);
        while !build.capture.output.full() {
            assert!(
                std::time::Instant::now() < limit,
                "producer never filled the queue"
            );
            std::thread::yield_now();
        }
        release.send(())?;
        let reply = writer.join().map_err(|_| anyhow!("apply failed"))?;
        assert_eq!(reply.encode(), b"+OK\r\n");
        Ok(())
    })?;
    let failure = build
        .finish(Ok(()))
        .await
        .err()
        .context("failed writer published a body")?;
    assert_eq!(failure.kind(), io::ErrorKind::PermissionDenied);
    let restored = restore(&cache, cache.begin_snapshot()?).await?;
    let result = apply(&restored, command(&["GET", "key"])?, UpdateType::None);
    assert_eq!(result.encode(), b"$9\r\ncommitted\r\n");
    Ok(())
}
