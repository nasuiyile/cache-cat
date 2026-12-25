use crate::protocol::key::del::{DelParams, DelReq};
use crate::protocol::key::expire::ExpireReq;
use crate::protocol::key::flushall::FlushAllReq;
use crate::protocol::key::flushdb::FlushDBReq;
use crate::protocol::key::keys::KeysParams;
use crate::protocol::key::persist::PersistReq;
use crate::protocol::key::pexpire::PExpireReq;
use crate::protocol::key::unlink::{UnlinkParams, UnlinkReq};
use crate::protocol::set::spop::SPopReq;
use crate::raft::types::core::mocha::core::{MyCache, Update, UpdateType};
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::InsertReq;

impl MyCache {
    pub fn redis_del(&self, params: DelParams, update: &mut Update<'_>, external: bool) -> Value {
        let mut count = 0;
        let _exclusive_lock = if external {
            Some(self.read_lock.write())
        } else {
            None
        };

        for key in params.keys {
            let del = DelReq { key };
            match self.del(del, update) {
                Value::Error(err) => return Value::Error(err),
                Value::Integer(num) => count += num,
                _ => {}
            }
        }
        Value::Integer(count)
    }

    pub fn persist(&self, persist: PersistReq, update: &mut Update) -> Value {
        self.execute_compute(persist, update)
    }
    pub fn dbsize(&self, db_number: u16) -> Value {
        let cache = match self.get_cache(db_number) {
            Err(err) => return err,
            Ok(cache) => &cache.mocha,
        };
        Value::Integer(cache.len() as i64)
    }

    pub fn expire(&self, param: ExpireReq, update: &mut Update) -> Value {
        if let Err(error) = param.checked_deadline(update.write_clock) {
            return error.into();
        }
        self.execute_compute(param, update)
    }

    pub fn p_expire(&self, param: PExpireReq, update: &mut Update) -> Value {
        if let Err(error) = param.checked_deadline(update.write_clock) {
            return error.into();
        }
        self.execute_compute(param, update)
    }

    pub fn redis_unlink(
        &self,
        params: UnlinkParams,
        update: &mut Update<'_>,
        external: bool,
    ) -> Value {
        let mut count = 0;
        let _exclusive_lock = if external {
            Some(self.read_lock.write())
        } else {
            None
        };
        for key in params.keys {
            let del = UnlinkReq { key };
            match self.unlink(del, update) {
                Value::Error(err) => return Value::Error(err),
                Value::Integer(num) => count += num,
                _ => {}
            }
        }
        Value::Integer(count)
    }

    pub fn unlink(&self, del_req: UnlinkReq, update: &mut Update) -> Value {
        let cache = match self.get_cache(update.db_number) {
            Err(err) => return err,
            Ok(cache) => &cache.mocha,
        };
        if let UpdateType::Snapshot(capture) = update.update_type {
            capture.preserve_key(update.db_number, cache, &del_req.key);
        }
        Value::Integer(i64::from(cache.unlink(&del_req.key)))
    }

    pub fn del(&self, del_req: DelReq, update: &mut Update) -> Value {
        let cache = match self.get_cache(update.db_number) {
            Err(err) => return err,
            Ok(cache) => &cache.mocha,
        };
        if let UpdateType::Snapshot(capture) = update.update_type {
            capture.preserve_key(update.db_number, cache, &del_req.key);
        }
        Value::Integer(i64::from(cache.remove(&del_req.key).is_some()))
    }

    pub fn flush_db(&self, _req: FlushDBReq, update: &mut Update, external: bool) -> Value {
        let _lock = if external {
            Some(self.read_lock.write())
        } else {
            None
        };
        let cache = match self.get_cache(update.db_number) {
            Err(err) => return err,
            Ok(cache) => &cache.mocha,
        };
        if let UpdateType::Snapshot(capture) = update.update_type {
            capture.preserve_db(update.db_number, cache);
        }
        cache.clear();
        Value::ok()
    }

    pub fn flush_all(&self, _req: FlushAllReq, update: &mut Update, external: bool) -> Value {
        let _lock = if external {
            Some(self.read_lock.write())
        } else {
            None
        };
        for (db, database) in self.databases.iter().enumerate() {
            if let UpdateType::Snapshot(capture) = update.update_type {
                capture.preserve_db(db as u16, &database.mocha);
            }
            database.mocha.clear();
        }
        Value::ok()
    }

    pub fn s_pop(&self, param: SPopReq, update: &mut Update) -> Value {
        self.execute_compute(param, update)
    }

    pub fn insert(&self, insert_req: InsertReq, update: &mut Update) -> Value {
        self.execute_compute(insert_req, update)
    }

    pub fn keys(&self, param: KeysParams, db_number: u16, read_clock: Option<u64>) -> Value {
        param.execute(self, db_number, read_clock)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::types::core::mocha::core::MyValue;
    use crate::raft::types::core::value_object::ValueObject;
    use bytes::Bytes;

    #[test]
    fn snapshot_deletes_of_missing_or_expired_keys_do_not_enqueue() -> anyhow::Result<()> {
        for unlink in [false, true] {
            let cache = MyCache::new(1)?;
            // Keep the expired entry physically present to exercise the command's
            // logical expiration check rather than a background worker deletion.
            cache.pause_expire_workers();
            cache.databases[0].mocha.insert_absolute(
                Bytes::from_static(b"expired"),
                MyValue::new(ValueObject::Int(10)),
                10,
            );
            cache.set_write_clock(10);
            let build = cache.begin_snapshot()?;
            {
                let mut update_type = UpdateType::Snapshot(build.capture());
                let mut update = Update {
                    effects: None,
                    waiters: None,
                    db_number: 0,
                    write_clock: 10,
                    update_type: &mut update_type,
                };
                for key in [b"missing".as_slice(), b"expired".as_slice()] {
                    let key = Bytes::copy_from_slice(key);
                    let reply = if unlink {
                        cache.unlink(UnlinkReq { key }, &mut update)
                    } else {
                        cache.del(DelReq { key }, &mut update)
                    };
                    assert_eq!(reply.encode(), b":0\r\n");
                }
            }
            assert_eq!(build.capture().pending_bytes(), 0);
            cache.resume_expire_workers();
        }
        Ok(())
    }

    #[tokio::test]
    async fn flush_preserves_the_original_entries_and_database_scope() -> anyhow::Result<()> {
        for all in [false, true] {
            let cache = MyCache::new(2)?;
            for database in &cache.databases {
                database.mocha.insert_persistent(
                    Bytes::from_static(b"old"),
                    MyValue::new(ValueObject::Int(42)),
                );
            }
            let build = cache.begin_snapshot()?;
            let mut update_type = UpdateType::Snapshot(build.capture());
            let mut update = Update {
                effects: None,
                waiters: None,
                db_number: 1,
                write_clock: 0,
                update_type: &mut update_type,
            };
            let reply = if all {
                cache.flush_all(FlushAllReq { async_mode: false }, &mut update, true)
            } else {
                cache.flush_db(FlushDBReq { async_mode: false }, &mut update, true)
            };
            assert_eq!(reply.encode(), b"+OK\r\n");
            let mut body = Vec::new();
            cache.write_snapshot_body(build, &mut body).await?;
            let restored = MyCache::new(2)?;
            restored.restore_bytes(&body)?;
            for (index, database) in cache.databases.iter().enumerate() {
                assert_eq!(
                    database.mocha.get(b"old".as_slice()).is_none(),
                    all || index == 1
                );
                assert!(
                    restored.databases[index]
                        .mocha
                        .get(b"old".as_slice())
                        .is_some()
                );
            }
        }
        Ok(())
    }
}
