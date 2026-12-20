use crate::raft::types::core::mocha::bloom_filter::BloomObject;
use crate::raft::types::core::size_estimate::{
    estimate_bloom_usage, estimate_count_min_usage, estimate_cuckoo_usage, estimate_hash_usage,
    estimate_list_usage, estimate_set_usage, estimate_tdigest_usage, estimate_zset_usage,
    estimated_bytes_heap_usage,
};
use crate::raft::types::core::structure::count_min_sketch::CountMinSketch;
use crate::raft::types::core::structure::cuckoo_filter::CuckooFilter;
use crate::raft::types::core::structure::scan_set::ScanSet;
use crate::raft::types::core::structure::json::JsonDocument;
use crate::raft::types::core::structure::sorted_set::SortedSet;
use crate::raft::types::core::structure::stream::RedisStream;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::structure::scan_map::ScanMap as HashMap;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum HashValue {
    Str(Bytes),
    Int(i64),
}

impl HashValue {
    pub(crate) fn to_bytes(&self) -> Bytes {
        match self {
            HashValue::Str(value) => value.clone(),
            HashValue::Int(value) => value.to_string().into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ValueObject {
    Int(i64),
    String(Bytes),
    #[serde(with = "mutex_vecdeque_serde")]
    List(Arc<Mutex<VecDeque<Bytes>>>),
    #[serde(with = "mutex_hashmap_serde")]
    Hash(Arc<Mutex<HashMap<Bytes, HashValue>>>),
    #[serde(with = "mutex_zset_serde")]
    ZSet(Arc<Mutex<SortedSet>>),
    #[serde(with = "mutex_hashset_serde")]
    Set(Arc<Mutex<ScanSet<Bytes>>>),
    #[serde(with = "mutex_bloom_serde")]
    Bloom(Arc<Mutex<BloomObject>>),
    #[serde(with = "mutex_stream_serde")]
    Stream(Arc<RwLock<RedisStream>>),
    #[serde(with = "mutex_json_serde")]
    Json(Arc<Mutex<JsonDocument>>),
    #[serde(with = "rwlock_cuckoo_serde")]
    Cuckoo(Arc<RwLock<CuckooFilter>>),
    #[serde(with = "rwlock_tdigest_serde")]
    TDigest(Arc<RwLock<TDigest>>),
    #[serde(with = "rwlock_count_min_serde")]
    CountMin(Arc<RwLock<CountMinSketch>>),
}

impl ValueObject {
    /// Copy mutable containers so a queued INSERT retains its computed value
    /// when later commands mutate the live cache. Immutable bytes can be shared.
    pub(crate) fn snapshot_clone(&self) -> Self {
        match self {
            Self::Int(value) => Self::Int(*value),
            Self::String(value) => Self::String(value.clone()),
            Self::List(value) => Self::List(Arc::new(Mutex::new(value.lock().clone()))),
            Self::Hash(value) => Self::Hash(Arc::new(Mutex::new(value.lock().clone()))),
            Self::ZSet(value) => Self::ZSet(Arc::new(Mutex::new(value.lock().clone()))),
            Self::Set(value) => Self::Set(Arc::new(Mutex::new(value.lock().clone()))),
            Self::Bloom(value) => Self::Bloom(Arc::new(Mutex::new(value.lock().clone()))),
            Self::Stream(value) => Self::Stream(Arc::new(RwLock::new(value.read().clone()))),
            Self::Json(value) => Self::Json(Arc::new(Mutex::new(value.lock().clone()))),
            Self::Cuckoo(value) => Self::Cuckoo(Arc::new(RwLock::new(value.read().clone()))),
            Self::TDigest(value) => Self::TDigest(Arc::new(RwLock::new(value.read().clone()))),
            Self::CountMin(value) => Self::CountMin(Arc::new(RwLock::new(value.read().clone()))),
        }
    }

    pub fn estimated_memory_usage(&self, samples: usize) -> usize {
        size_of::<Self>().saturating_add(self.estimated_heap_usage(samples))
    }

    pub fn estimated_heap_usage(&self, samples: usize) -> usize {
        match self {
            ValueObject::Int(_) => 0,
            ValueObject::String(value) => estimated_bytes_heap_usage(value),
            ValueObject::List(value) => estimate_list_usage(value, samples),
            ValueObject::Hash(value) => estimate_hash_usage(value, samples),
            ValueObject::ZSet(value) => estimate_zset_usage(value, samples),
            ValueObject::Set(value) => estimate_set_usage(value, samples),
            ValueObject::Bloom(value) => estimate_bloom_usage(value),
            ValueObject::Stream(value) => {
                value.write().memory_usage_with_samples(samples).total_bytes
            }
            ValueObject::Json(value) => {
                crate::raft::types::core::size_estimate::estimate_arc_allocation::<Mutex<JsonDocument>>()
                    .saturating_add(value.lock().estimated_heap_usage())
            }
            ValueObject::Cuckoo(value) => estimate_cuckoo_usage(value),
            ValueObject::TDigest(value) => estimate_tdigest_usage(value),
            ValueObject::CountMin(value) => estimate_count_min_usage(value),
        }
    }
}

// 通用 Arc<Mutex<T>> serde 实现宏
macro_rules! impl_mutex_serde {
    ($mod_name:ident, $inner_type:ty) => {
        mod $mod_name {
            use super::*;
            use serde::de::Deserializer;
            use serde::{Deserialize, Serialize};

            pub fn serialize<S>(
                data: &Arc<Mutex<$inner_type>>,
                serializer: S,
            ) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                let guard = data.lock();

                guard.serialize(serializer)
            }

            pub fn deserialize<'de, D>(deserializer: D) -> Result<Arc<Mutex<$inner_type>>, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = <$inner_type>::deserialize(deserializer)?;

                Ok(Arc::new(Mutex::new(value)))
            }
        }
    };
}
macro_rules! impl_rwlock_serde {
    ($mod_name:ident, $inner_type:ty) => {
        mod $mod_name {
            use super::*;
            use serde::Deserialize;
            use serde::de::Deserializer;

            pub fn serialize<S>(
                data: &Arc<RwLock<$inner_type>>,
                serializer: S,
            ) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                let guard = data.read();
                guard.serialize(serializer)
            }

            pub fn deserialize<'de, D>(
                deserializer: D,
            ) -> Result<Arc<RwLock<$inner_type>>, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = <$inner_type>::deserialize(deserializer)?;
                Ok(Arc::new(RwLock::new(value)))
            }
        }
    };
}

impl_mutex_serde!(mutex_vecdeque_serde, VecDeque<Bytes>);

impl_mutex_serde!(
    mutex_hashmap_serde,
    HashMap<Bytes, HashValue>
);

impl_mutex_serde!(mutex_zset_serde, SortedSet);

impl_mutex_serde!(mutex_hashset_serde, ScanSet<Bytes>);

impl_mutex_serde!(mutex_bloom_serde, BloomObject);

impl_rwlock_serde!(mutex_stream_serde, RedisStream);

impl_mutex_serde!(mutex_json_serde, JsonDocument);

impl_rwlock_serde!(rwlock_cuckoo_serde, CuckooFilter);

impl_rwlock_serde!(rwlock_tdigest_serde, TDigest);

impl_rwlock_serde!(rwlock_count_min_serde, CountMinSketch);
