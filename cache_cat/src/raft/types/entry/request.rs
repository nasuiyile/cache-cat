use crate::protocol::bitmap::bitop::BitOpReq;
use crate::protocol::cms::cms_merge::CmsMergeReq;
use crate::protocol::geo::georadius::GeoRadiusStoreReq;
use crate::protocol::geo::georadiusbymember::GeoRadiusByMemberStoreReq;
use crate::protocol::key::rename::RenameParams;
use crate::protocol::key::renamenx::RenameNxParams;
use crate::protocol::key::unlink::UnlinkParams;
use crate::protocol::lua::eval::EvalParams;
use crate::protocol::lua::evalsha::EvalShaParams;
use crate::protocol::server::info::InfoParams;
use crate::protocol::set::sdiffstore::SDiffStoreReq;
use crate::protocol::set::sinterstore::SInterStoreReq;
use crate::protocol::set::sunionstore::SUnionStoreReq;
use crate::protocol::string::getset::GetSetParams;
use crate::protocol::string::mset::MsetParams;
use crate::protocol::string::pfmerge::PFMergeReq;
use crate::protocol::string::set::SetParams;
use crate::protocol::string::setex::SetExParams;
use crate::protocol::string::setnx::SetNxParams;
use crate::protocol::tdigest::tdigest_merge::TDigestMergeReq;
use crate::protocol::transaction::exec::ExecParams;
use crate::protocol::{key::del::DelParams, string::psetex::PSetExParams};
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::read_operation::ReadOperation;
use crate::utils::{OptionalU64, merge_u64};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Operation {
    Base(BaseOperation),
    Read(ReadOperation),
    Redis(RedisOperation),
}

/// A request to the KV store.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub number: u64,
    pub operation: Operation,
}

impl Request {
    #[inline]
    pub fn new(write_clock: u64, db_number: u16, operation: Operation) -> Self {
        Request {
            number: merge_u64(write_clock, db_number),
            operation,
        }
    }

    #[inline]
    pub fn set_write_clock(&mut self, high_bits: u64) {
        let masked = high_bits << 16; // 48 high displacement to high position
        self.number = (self.number & 0xFFFF) | (masked & 0xFFFFFFFFFFFF0000);
    }

    #[inline]
    pub fn split_u64(&self) -> (u64, u16) {
        let high_48: u64 = self.number >> 16; // Take the highest 48 bits as the current timestamp value in milliseconds
        let low_16: u16 = (self.number & 0xFFFF) as u16; // Take the lower 16 digits as the database number
        (high_48, low_16)
    }

    #[inline]
    pub fn get_db_number(&self) -> u16 {
        // The database number lives in the low 16 bits (see `split_u64`).
        (self.number & 0xFFFF) as u16
    }
}

/// Commands expanded into concrete BaseOperations while applying a Raft log.
/// Snapshot queues record the resulting writes rather than these commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RedisOperation {
    RedisSet(SetParams),
    RedisSetNx(SetNxParams),
    RedisSetEx(SetExParams),
    RedisPSetEx(PSetExParams),
    RedisGetSet(GetSetParams),
    RedisMset(MsetParams),
    RedisDel(DelParams),
    RedisRename(RenameParams),
    RedisRenameNx(RenameNxParams),
    RedisBitOp(BitOpReq),
    RedisSInterStore(SInterStoreReq),
    RedisSUnionStore(SUnionStoreReq),
    RedisSDiffStore(SDiffStoreReq),
    RedisPFMerge(PFMergeReq),
    RedisEval(EvalParams),
    RedisExec(ExecParams),
    RedisUnlink(UnlinkParams),
    /// A deterministic connection-level reply captured while queueing a
    /// command such as SELECT or MODULE LIST in MULTI.
    RedisReply(crate::raft::types::core::response_value::Value),
    /// Local observability output.  The server-side fields are resolved at
    /// EXEC time; keyspace fields are rendered while the log is applied.
    RedisInfo(InfoParams),
    RedisGeoRadiusStore(GeoRadiusStoreReq),
    /// Boxed so that its three keys do not enlarge every other request.
    RedisGeoRadiusByMemberStore(Box<GeoRadiusByMemberStoreReq>),
    RedisTDigestMerge(TDigestMergeReq),
    RedisCmsMerge(CmsMergeReq),
    /// Local MULTI placeholder; EXEC must resolve the script before replication.
    #[serde(skip)]
    RedisEvalSha {
        params: EvalShaParams,
        proto: u8,
    },
}

impl fmt::Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.operation {
            Operation::Read(op) => match op {
                ReadOperation::Get(req) => write!(f, "Get: {}", req),
                ReadOperation::GetRange(req) => write!(f, "GetRange: {}", req),
                ReadOperation::JsonGet(req) => write!(f, "JsonGet: {}", req),
                ReadOperation::JsonMGet(req) => write!(f, "JsonMGet: {}", req),
                ReadOperation::JsonType(req) => write!(f, "JsonType: {}", req),
                ReadOperation::JsonArrLen(req) => write!(f, "JsonArrLen: {}", req),
                ReadOperation::JsonObjLen(req) => write!(f, "JsonObjLen: {}", req),
                ReadOperation::JsonObjKeys(req) => write!(f, "JsonObjKeys: {}", req),
                ReadOperation::MGet(req) => write!(f, "MGet: {}", req),
                ReadOperation::XRead(req) => write!(f, "XRead: {}", req),
                ReadOperation::ZRange(req) => write!(f, "ZRange: {}", req),
                ReadOperation::Exists(req) => write!(f, "Exists: {}", req),
                ReadOperation::LRange(req) => write!(f, "LRange: {}", req),
                ReadOperation::HGet(req) => write!(f, "HGet: {}", req),
                ReadOperation::SMembers(req) => write!(f, "SMembers: {}", req),
                ReadOperation::SScan(req) => write!(f, "SScan: {}", req),
                ReadOperation::HMGet(req) => write!(f, "HMGet: {}", req),
                ReadOperation::GetBit(req) => write!(f, "GetBit: {}", req),
                ReadOperation::ZRangeByScore(req) => write!(f, "ZRangeByScore: {}", req),
                ReadOperation::StrLen(req) => write!(f, "StrLen: {}", req),
                ReadOperation::HGetAll(req) => write!(f, "HGetAll: {}", req),
                ReadOperation::HScan(req) => write!(f, "HScan: {}", req),
                ReadOperation::HKeys(req) => write!(f, "HKeys: {}", req),
                ReadOperation::HVals(req) => write!(f, "HVals: {}", req),
                ReadOperation::LLen(req) => write!(f, "HVals: {}", req),
                ReadOperation::Type(req) => write!(f, "Type: {}", req),
                ReadOperation::LIndex(req) => write!(f, "LIndex: {}", req),
                ReadOperation::SIsMember(req) => write!(f, "SIsMember: {}", req),
                ReadOperation::HExists(req) => write!(f, "HExists: {}", req),
                ReadOperation::PTtl(req) => write!(f, "Pttl: {}", req),
                ReadOperation::Ttl(req) => write!(f, "Ttl: {}", req),
                ReadOperation::HLen(req) => write!(f, "HLen: {}", req),
                ReadOperation::HRandField(req) => write!(f, "HRandField: {}", req),
                ReadOperation::HStrLen(req) => write!(f, "HStrLen: {}", req),
                ReadOperation::BitCount(req) => write!(f, "BitCount: {}", req),
                ReadOperation::BitPos(req) => write!(f, "BitPos: {}", req),
                ReadOperation::SCard(req) => write!(f, "SCard: {}", req),
                ReadOperation::SRandMember(req) => write!(f, "SRandMember: {}", req),
                ReadOperation::SInter(req) => write!(f, "SInter: {}", req),
                ReadOperation::SUnion(req) => write!(f, "SUnion: {}", req),
                ReadOperation::SDiff(req) => write!(f, "SDiff: {}", req),
                ReadOperation::Keys(req) => write!(f, "Keys: {}", req),
                ReadOperation::Scan(req) => write!(f, "Scan: {}", req),
                ReadOperation::ZScore(req) => write!(f, "ZScore: {}", req),
                ReadOperation::ZScan(req) => write!(f, "ZScan: {}", req),
                ReadOperation::ZCard(req) => write!(f, "ZCard: {}", req),
                ReadOperation::ZCount(req) => write!(f, "ZCount: {}", req),
                ReadOperation::ZRank(req) => write!(f, "ZRank: {}", req),
                ReadOperation::ZRevRank(req) => write!(f, "ZRevRank: {}", req),
                ReadOperation::DbSize(req) => write!(f, "DbSize: {}", req),
                ReadOperation::MemoryUsage(req) => write!(f, "MemoryUsage: {}", req),
                ReadOperation::PFCount(req) => write!(f, "PFCount: {}", req),
                ReadOperation::BfExists(req) => write!(f, "BfExists: {}", req),
                ReadOperation::BfMExists(req) => write!(f, "BfMExists: {}", req),
                ReadOperation::BfInfo(req) => write!(f, "BfInfo: {}", req),
                ReadOperation::BfCard(req) => write!(f, "BfCard: {}", req),
                ReadOperation::BfScanDump(req) => write!(f, "BfScanDump: {}", req),
                ReadOperation::CfExists(req) => write!(f, "CfExists: {}", req),
                ReadOperation::CfCount(req) => write!(f, "CfCount: {}", req),
                ReadOperation::CfInfo(req) => write!(f, "CfInfo: {}", req),
                ReadOperation::TDigestQuantile(req) => write!(f, "TDigestQuantile: {}", req),
                ReadOperation::TDigestMin(req) => write!(f, "TDigestMin: {}", req),
                ReadOperation::TDigestMax(req) => write!(f, "TDigestMax: {}", req),
                ReadOperation::TDigestCdf(req) => write!(f, "TDigestCdf: {}", req),
                ReadOperation::TDigestInfo(req) => write!(f, "TDigestInfo: {}", req),
                ReadOperation::CmsQuery(req) => write!(f, "CmsQuery: {}", req),
                ReadOperation::Ping(req) => write!(f, "Ping: {}", req),
                ReadOperation::Echo(req) => write!(f, "Echo: {}", req),
                ReadOperation::GeoHash(req) => write!(f, "GeoHash: {}", req),
                ReadOperation::GeoPos(req) => write!(f, "GeoPos: {}", req),
                ReadOperation::GeoDist(req) => write!(f, "GeoDist: {}", req),
                ReadOperation::GeoRadius(req) => write!(f, "GeoRadius: {}", req),
                ReadOperation::GeoRadiusByMember(req) => {
                    write!(f, "GeoRadiusByMember: {}", req)
                }
            },
            Operation::Base(op) => match op {
                BaseOperation::Empty => write!(f, "None"),
                BaseOperation::Set(req) => write!(f, "Set: {}", req),
                BaseOperation::JsonSet(req) => write!(f, "JsonSet: {}", req),
                BaseOperation::JsonNumIncrBy(req) => write!(f, "JsonNumIncrBy: {}", req),
                BaseOperation::JsonStrAppend(req) => write!(f, "JsonStrAppend: {}", req),
                BaseOperation::JsonArrAppend(req) => write!(f, "JsonArrAppend: {}", req),
                BaseOperation::JsonDel(req) => write!(f, "JsonDel: {}", req),
                BaseOperation::XAdd(req) => write!(f, "XAdd: {}", req),
                BaseOperation::LPush(req) => write!(f, "LPush: {}", req),
                BaseOperation::Del(req) => write!(f, "DEL: {}", req),
                BaseOperation::Incr(req) => write!(f, "Incr: {}", req),
                BaseOperation::IncrBy(req) => write!(f, "IncrBy: {}", req),
                BaseOperation::IncrByFloat(req) => write!(f, "IncrByFloat: {}", req),
                BaseOperation::Expire(req) => write!(f, "Expire: {}", req),
                BaseOperation::PExpire(req) => write!(f, "PExpire: {}", req),
                BaseOperation::Append(req) => write!(f, "Append: {}", req),
                BaseOperation::HSet(req) => write!(f, "HSet: {}", req),
                BaseOperation::ZAdd(req) => write!(f, "ZAdd: {}", req),
                BaseOperation::SAdd(req) => write!(f, "SAdd: {}", req),
                BaseOperation::HIncr(req) => write!(f, "HIncr: {}", req),
                BaseOperation::HIncrByFloat(req) => write!(f, "HIncrByFloat: {}", req),
                BaseOperation::Persist(req) => write!(f, "Persist: {}", req),
                BaseOperation::Insert(insert) => write!(f, "Insert: {}", insert),
                BaseOperation::HDel(req) => write!(f, "HDel: {}", req),
                BaseOperation::SRem(req) => write!(f, "SRem: {}", req),
                BaseOperation::SetBit(req) => write!(f, "SetBit: {}", req),
                BaseOperation::LPop(req) => write!(f, "LPop: {}", req),
                BaseOperation::RPush(req) => write!(f, "RPush: {}", req),
                BaseOperation::RPop(req) => write!(f, "RPop: {}", req),
                BaseOperation::LRem(req) => write!(f, "LRem: {}", req),
                BaseOperation::LSet(req) => write!(f, "LSet: {}", req),
                BaseOperation::DecrBy(req) => write!(f, "DecrBy: {}", req),
                BaseOperation::HSetNx(req) => write!(f, "HSetNx: {}", req),
                BaseOperation::Decr(req) => write!(f, "Decr: {}", req),
                BaseOperation::ZRem(req) => write!(f, "ZRem: {}", req),
                BaseOperation::LTrim(req) => write!(f, "LTrim: {}", req),
                BaseOperation::FlushDB(req) => write!(f, "FlushDB: {}", req),
                BaseOperation::FlushAll(req) => write!(f, "FlushAll: {}", req),
                BaseOperation::SPop(req) => write!(f, "SPop: {}", req),
                BaseOperation::BitField(req) => write!(f, "BitField: {}", req),
                BaseOperation::ZPopMin(req) => write!(f, "ZPopMin: {}", req),
                BaseOperation::Unlink(req) => write!(f, "Unlink: {}", req),
                BaseOperation::ZIncrBy(req) => write!(f, "ZIncrBy: {}", req),
                BaseOperation::HMSet(req) => write!(f, "HMSet: {}", req),
                BaseOperation::PfAdd(req) => write!(f, "PfAdd: {}", req),
                BaseOperation::BfAdd(req) => write!(f, "BfAdd: {}", req),
                BaseOperation::BfMAdd(req) => write!(f, "BfMAdd: {}", req),
                BaseOperation::BfReserve(req) => write!(f, "BfReserve: {}", req),
                BaseOperation::BfInsert(req) => write!(f, "BfInsert: {}", req),
                BaseOperation::BfLoadChunk(req) => write!(f, "BfLoadChunk: {}", req),
                BaseOperation::XGroup(req) => write!(f, "XGroup: {}", req),
                BaseOperation::GeoAdd(req) => write!(f, "GeoAdd: {}", req),
                BaseOperation::CfAdd(req) => write!(f, "CfAdd: {}", req),
                BaseOperation::CfDel(req) => write!(f, "CfDel: {}", req),
                BaseOperation::CfReserve(req) => write!(f, "CfReserve: {}", req),
                BaseOperation::TDigestCreate(req) => write!(f, "TDigestCreate: {}", req),
                BaseOperation::TDigestAdd(req) => write!(f, "TDigestAdd: {}", req),
                BaseOperation::CmsInitByDim(req) => write!(f, "CmsInitByDim: {}", req),
                BaseOperation::CmsInitByProb(req) => write!(f, "CmsInitByProb: {}", req),
                BaseOperation::CmsIncrBy(req) => write!(f, "CmsIncrBy: {}", req),
            },
            Operation::Redis(op) => match op {
                RedisOperation::RedisSet(req) => write!(f, "RedisSet: {}", req),
                RedisOperation::RedisSetNx(req) => write!(f, "RedisSetNx: {}", req),
                RedisOperation::RedisSetEx(req) => write!(f, "RedisSetEx: {}", req),
                RedisOperation::RedisPSetEx(req) => write!(f, "RedisPSetEx: {}", req),
                RedisOperation::RedisMset(req) => write!(f, "RedisMset: {}", req),
                RedisOperation::RedisDel(req) => write!(f, "RedisDel: {}", req),
                RedisOperation::RedisRename(req) => write!(f, "RedisRename: {}", req),
                RedisOperation::RedisBitOp(req) => write!(f, "RedisBitOp: {}", req),
                RedisOperation::RedisSInterStore(req) => write!(f, "RedisSInterStore: {}", req),
                RedisOperation::RedisSUnionStore(req) => write!(f, "RedisSUnionStore: {}", req),
                RedisOperation::RedisSDiffStore(req) => write!(f, "RedisSDiffStore: {}", req),
                RedisOperation::RedisGeoRadiusStore(req) => {
                    write!(f, "RedisGeoRadiusStore: {}", req)
                }
                RedisOperation::RedisGeoRadiusByMemberStore(req) => {
                    write!(f, "RedisGeoRadiusByMemberStore: {}", req)
                }
                RedisOperation::RedisTDigestMerge(req) => {
                    write!(f, "RedisTDigestMerge: {}", req)
                }
                RedisOperation::RedisPFMerge(req) => write!(f, "RedisPFMerge: {}", req),
                RedisOperation::RedisCmsMerge(req) => write!(f, "RedisCmsMerge: {}", req),
                RedisOperation::RedisEval(req) => write!(f, "RedisEval: {}", req),
                RedisOperation::RedisExec(req) => write!(f, "RedisExec: {}", req),
                RedisOperation::RedisRenameNx(req) => write!(f, "RedisRenameNx: {}", req),
                RedisOperation::RedisGetSet(req) => write!(f, "RedisGetSet: {}", req),
                RedisOperation::RedisUnlink(req) => write!(f, "RedisUnlink: {}", req),
                RedisOperation::RedisReply(req) => write!(f, "RedisReply: {:?}", req),
                RedisOperation::RedisInfo(req) => write!(f, "RedisInfo: {:?}", req),
                RedisOperation::RedisEvalSha { params, .. } => {
                    write!(f, "RedisEvalSha: {}", params)
                }
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AtomicRequest {
    pub request: BaseOperation,
    /// Required pre-state; NONE means the key did not exist when executed.
    pub expected_revision: OptionalU64,
    /// Node-local snapshot revision, also used as the cutoff for FLUSH.
    pub version: u64,
    pub write_clock: u64,
    pub db_number: u16,
}
