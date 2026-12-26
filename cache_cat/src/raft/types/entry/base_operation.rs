use crate::protocol::bf::bf_add::BfAddReq;
use crate::protocol::bf::bf_insert::BfInsertReq;
use crate::protocol::bf::bf_loadchunk::BfLoadChunkReq;
use crate::protocol::bf::bf_madd::BfMAddReq;
use crate::protocol::bf::bf_reserve::BfReserveReq;
use crate::protocol::bitmap::bitfield::BitFieldReq;
use crate::protocol::cf::cf_add::CfAddReq;
use crate::protocol::cf::cf_del::CfDelReq;
use crate::protocol::cf::cf_reserve::CfReserveReq;
use crate::protocol::cms::cms_incrby::CmsIncrByReq;
use crate::protocol::cms::cms_initbydim::CmsInitByDimReq;
use crate::protocol::cms::cms_initbyprob::CmsInitByProbReq;
use crate::protocol::bitmap::setbit::SetBitReq;
use crate::protocol::geo::geoadd::GeoAddReq;
use crate::protocol::hash::hdel::HDelReq;
use crate::protocol::hash::hincrby::HIncrReq;
use crate::protocol::hash::hincrbyfloat::HIncrByFloatReq;
use crate::protocol::hash::hmset::HMSetReq;
use crate::protocol::hash::hset::HSetReq;
use crate::protocol::hash::hsetnx::HSetNxReq;
use crate::protocol::key::del::DelReq;
use crate::protocol::json::arrappend::JsonArrAppendReq;
use crate::protocol::json::del::JsonDelReq;
use crate::protocol::json::numincrby::JsonNumIncrByReq;
use crate::protocol::json::set::JsonSetReq;
use crate::protocol::json::strappend::JsonStrAppendReq;
use crate::protocol::key::expire::ExpireReq;
use crate::protocol::key::flushall::FlushAllReq;
use crate::protocol::key::flushdb::FlushDBReq;
use crate::protocol::key::persist::PersistReq;
use crate::protocol::key::pexpire::PExpireReq;
use crate::protocol::key::unlink::UnlinkReq;
use crate::protocol::list::lpop::LPopReq;
use crate::protocol::list::lpush::LPushReq;
use crate::protocol::list::lrem::LRemReq;
use crate::protocol::list::lset::LSetReq;
use crate::protocol::list::ltrim::LTrimReq;
use crate::protocol::list::rpop::RPopReq;
use crate::protocol::list::rpush::RPushReq;
use crate::protocol::set::sadd::SAddReq;
use crate::protocol::set::spop::SPopReq;
use crate::protocol::set::srem::SRemReq;
use crate::protocol::stream::xadd::XAddReq;
use crate::protocol::stream::xgroup::XGroupReq;
use crate::protocol::string::append::AppendReq;
use crate::protocol::string::decr::DecrReq;
use crate::protocol::string::decrby::DecrByReq;
use crate::protocol::string::fadd::PfAddReq;
use crate::protocol::string::getdel::GetDelReq;
use crate::protocol::string::incr::IncrReq;
use crate::protocol::string::incrby::IncrByReq;
use crate::protocol::string::incrbyfloat::IncrByFloatReq;
use crate::protocol::string::set::SetReq;
use crate::protocol::tdigest::tdigest_add::TDigestAddReq;
use crate::protocol::tdigest::tdigest_create::TDigestCreateReq;
use crate::protocol::zset::zadd::ZAddReq;
use crate::protocol::zset::zincrby::ZIncrByReq;
use crate::protocol::zset::zpopmin::ZPopMinReq;
use crate::protocol::zset::zrem::ZRemReq;
use crate::raft::types::core::value_object::ValueObject;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fmt::Display;

/// Operations eligible for snapshot replay. Commands that read other keys to
/// produce their writes belong to RedisOperation and first compute a write set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BaseOperation {
    // Just used to push the clock
    Empty,
    // key
    Del(DelReq),
    Expire(ExpireReq),
    PExpire(PExpireReq),
    Persist(PersistReq),
    Insert(InsertReq),
    FlushDB(FlushDBReq),
    FlushAll(FlushAllReq),
    //string
    Set(SetReq),
    Incr(IncrReq),
    IncrBy(IncrByReq),
    IncrByFloat(IncrByFloatReq),
    Append(AppendReq),
    SetBit(SetBitReq),
    BitField(BitFieldReq),
    DecrBy(DecrByReq),
    Decr(DecrReq),
    PfAdd(PfAddReq),
    // list
    LPush(LPushReq),
    RPush(RPushReq),
    LPop(LPopReq),
    RPop(RPopReq),
    LRem(LRemReq),
    LSet(LSetReq),
    LTrim(LTrimReq),
    //hash
    HSet(HSetReq),
    HIncr(HIncrReq),
    HIncrByFloat(HIncrByFloatReq),
    HDel(HDelReq),
    HSetNx(HSetNxReq),
    HMSet(HMSetReq),
    // zset
    ZAdd(ZAddReq),
    ZRem(ZRemReq),
    ZPopMin(ZPopMinReq),
    ZIncrBy(ZIncrByReq),
    // set
    SAdd(SAddReq),
    SRem(SRemReq),
    SPop(SPopReq),
    Unlink(UnlinkReq),
    //bf
    BfAdd(BfAddReq),
    BfMAdd(BfMAddReq),
    BfReserve(BfReserveReq),
    BfInsert(BfInsertReq),
    BfLoadChunk(BfLoadChunkReq),
    //stream
    XAdd(XAddReq),
    XGroup(XGroupReq),
    JsonSet(JsonSetReq),
    JsonDel(JsonDelReq),
    // geo
    GeoAdd(GeoAddReq),
    JsonNumIncrBy(JsonNumIncrByReq),
    JsonStrAppend(JsonStrAppendReq),
    JsonArrAppend(JsonArrAppendReq),
    // cf
    CfAdd(CfAddReq),
    CfDel(CfDelReq),
    CfReserve(CfReserveReq),
    // tdigest
    TDigestCreate(TDigestCreateReq),
    TDigestAdd(TDigestAddReq),
    // cms
    CmsInitByDim(CmsInitByDimReq),
    CmsInitByProb(CmsInitByProbReq),
    CmsIncrBy(CmsIncrByReq),
    // string
    GetDel(GetDelReq),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct InsertReq {
    pub key: Bytes,
    pub value: ValueObject,
    pub expires_at: u64,
}

impl Display for InsertReq {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "InsertReq {{ key: {}, value: {:?}, expires_at: {} }}",
            String::from_utf8_lossy(&self.key),
            self.value,
            self.expires_at
        )
    }
}
