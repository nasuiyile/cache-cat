use crate::protocol::bf::bf_card::BfCardParams;
use crate::protocol::bf::bf_exits::BfExistsParams;
use crate::protocol::bf::bf_info::BfInfoParams;
use crate::protocol::bf::bf_mexits::BfMExistsParams;
use crate::protocol::bf::bf_scandump::BfScanDumpParams;
use crate::protocol::bitmap::bitcount::BitCountParams;
use crate::protocol::bitmap::bitpos::BitPosParams;
use crate::protocol::bitmap::getbit::GetBitParams;
use crate::protocol::cf::cf_count::CfCountParams;
use crate::protocol::cf::cf_exists::CfExistsParams;
use crate::protocol::cf::cf_info::CfInfoParams;
use crate::protocol::cms::cms_query::CmsQueryParams;
use crate::protocol::connection::echo::EchoParams;
use crate::protocol::connection::ping::PingParam;
use crate::protocol::geo::geodist::GeoDistParams;
use crate::protocol::geo::geohash::GeoHashParams;
use crate::protocol::geo::geopos::GeoPosParams;
use crate::protocol::geo::georadius::GeoRadiusParams;
use crate::protocol::geo::georadiusbymember::GeoRadiusByMemberParams;
use crate::protocol::hash::hexists::HExistsParams;
use crate::protocol::hash::hget::HGetParams;
use crate::protocol::hash::hgetall::HGetAllParams;
use crate::protocol::hash::hkeys::HKeysParams;
use crate::protocol::hash::hlen::HLenParams;
use crate::protocol::hash::hmget::HMGetParams;
use crate::protocol::hash::hrandfield::HRandFieldParams;
use crate::protocol::hash::hscan::HScanParams;
use crate::protocol::hash::hstrlen::HStrLenParams;
use crate::protocol::hash::hvals::HValsParams;
use crate::protocol::key::dbsize::DbsizeParams;
use crate::protocol::json::arrlen::JsonArrLenParams;
use crate::protocol::json::get::JsonGetParams;
use crate::protocol::json::mget::JsonMGetParams;
use crate::protocol::json::objkeys::JsonObjKeysParams;
use crate::protocol::json::objlen::JsonObjLenParams;
use crate::protocol::json::type_::JsonTypeParams;
use crate::protocol::key::exists::ExistsParams;
use crate::protocol::key::keys::KeysParams;
use crate::protocol::key::pttl::PTtlParams;
use crate::protocol::key::scan::ScanParams;
use crate::protocol::key::ttl::TtlParams;
use crate::protocol::key::type_::TypeParams;
use crate::protocol::list::lindex::LIndexParams;
use crate::protocol::list::llen::LLenParams;
use crate::protocol::list::lrange::LRangeParams;
use crate::protocol::server::memory::usage::MemoryUsageParams;
use crate::protocol::set::scard::SCardParams;
use crate::protocol::set::sdiff::SDiffParams;
use crate::protocol::set::sinter::SInterParams;
use crate::protocol::set::sismember::SIsMemberParams;
use crate::protocol::set::smembers::SMembersParams;
use crate::protocol::set::smismember::SMIsMemberParams;
use crate::protocol::set::sscan::SScanParams;
use crate::protocol::set::srandmember::SRandMemberParams;
use crate::protocol::set::sunion::SUnionParams;
use crate::protocol::stream::xread::XReadParams;
use crate::protocol::string::get::GetParams;
use crate::protocol::string::getrange::GetRangeParams;
use crate::protocol::string::len::StrLenParams;
use crate::protocol::string::mget::MgetParams;
use crate::protocol::string::pfcount::PfcountParams;
use crate::protocol::tdigest::tdigest_cdf::TDigestCdfParams;
use crate::protocol::tdigest::tdigest_info::TDigestInfoParams;
use crate::protocol::tdigest::tdigest_max::TDigestMaxParams;
use crate::protocol::tdigest::tdigest_min::TDigestMinParams;
use crate::protocol::tdigest::tdigest_quantile::TDigestQuantileParams;
use crate::protocol::zset::zcard::ZCardParams;
use crate::protocol::zset::zcount::ZCountParams;
use crate::protocol::zset::zmscore::ZMScoreParams;
use crate::protocol::zset::zrange::ZRangeParams;
use crate::protocol::zset::zrangegetscore::ZRangeByScoreParams;
use crate::protocol::zset::zrank::ZRankParams;
use crate::protocol::zset::zrevrank::ZRevRankParams;
use crate::protocol::zset::zscore::ZScoreParams;
use crate::protocol::zset::zscan::ZScanParams;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReadOperation {
    Exists(ExistsParams),
    Get(GetParams),
    MGet(MgetParams),
    LRange(LRangeParams),
    ZRange(ZRangeParams),
    HGet(HGetParams),
    SMembers(SMembersParams),
    HMGet(HMGetParams),
    GetBit(GetBitParams),
    ZRangeByScore(ZRangeByScoreParams),
    StrLen(StrLenParams),
    HGetAll(HGetAllParams),
    HKeys(HKeysParams),
    HVals(HValsParams),
    LLen(LLenParams),
    Type(TypeParams),
    LIndex(LIndexParams),
    SIsMember(SIsMemberParams),
    HExists(HExistsParams),
    PTtl(PTtlParams),
    Ttl(TtlParams),
    HLen(HLenParams),
    HRandField(HRandFieldParams),
    HStrLen(HStrLenParams),
    BitCount(BitCountParams),
    BitPos(BitPosParams),
    SCard(SCardParams),
    SRandMember(SRandMemberParams),
    SInter(SInterParams),
    SUnion(SUnionParams),
    SDiff(SDiffParams),
    Keys(KeysParams),
    ZScore(ZScoreParams),
    ZCard(ZCardParams),
    ZCount(ZCountParams),
    ZRank(ZRankParams),
    ZRevRank(ZRevRankParams),
    DbSize(DbsizeParams),
    MemoryUsage(MemoryUsageParams),
    PFCount(PfcountParams),
    BfExists(BfExistsParams),
    BfMExists(BfMExistsParams),
    BfInfo(BfInfoParams),
    BfCard(BfCardParams),
    BfScanDump(BfScanDumpParams),
    XRead(XReadParams),
    HScan(HScanParams),
    ZScan(ZScanParams),
    SScan(SScanParams),
    Scan(ScanParams),
    GetRange(GetRangeParams),
    JsonGet(JsonGetParams),
    Ping(PingParam),
    Echo(EchoParams),
    GeoHash(GeoHashParams),
    GeoPos(GeoPosParams),
    GeoDist(GeoDistParams),
    GeoRadius(GeoRadiusParams),
    GeoRadiusByMember(GeoRadiusByMemberParams),
    JsonType(JsonTypeParams),
    JsonArrLen(JsonArrLenParams),
    JsonObjLen(JsonObjLenParams),
    JsonObjKeys(JsonObjKeysParams),
    JsonMGet(JsonMGetParams),
    CfExists(CfExistsParams),
    CfCount(CfCountParams),
    CfInfo(CfInfoParams),
    TDigestQuantile(TDigestQuantileParams),
    TDigestMin(TDigestMinParams),
    TDigestMax(TDigestMaxParams),
    TDigestCdf(TDigestCdfParams),
    TDigestInfo(TDigestInfoParams),
    CmsQuery(CmsQueryParams),
    SMIsMember(SMIsMemberParams),
    ZMScore(ZMScoreParams),
}
