use crate::error::ProtocolError;
use crate::protocol::bf::bf_add::BfAddCommand;
use crate::protocol::bf::bf_card::BfCardCommand;
use crate::protocol::bf::bf_exits::BfExistsCommand;
use crate::protocol::bf::bf_info::BfInfoCommand;
use crate::protocol::bf::bf_insert::BfInsertCommand;
use crate::protocol::bf::bf_loadchunk::BfLoadChunkCommand;
use crate::protocol::bf::bf_madd::BfMAddCommand;
use crate::protocol::bf::bf_mexits::BfMExistsCommand;
use crate::protocol::bf::bf_reserve::BfReserveCommand;
use crate::protocol::bf::bf_scandump::BfScanDumpCommand;
use crate::protocol::bitmap::bitcount::BitCountCommand;
use crate::protocol::bitmap::bitfield::BitFieldCommand;
use crate::protocol::bitmap::bitop::BitOpCommand;
use crate::protocol::bitmap::bitpos::BitPosCommand;
use crate::protocol::bitmap::getbit::GetBitCommand;
use crate::protocol::bitmap::setbit::SetBitCommand;
use crate::protocol::cf::cf_add::CfAddCommand;
use crate::protocol::cf::cf_count::CfCountCommand;
use crate::protocol::cf::cf_del::CfDelCommand;
use crate::protocol::cf::cf_exists::CfExistsCommand;
use crate::protocol::cf::cf_info::CfInfoCommand;
use crate::protocol::cf::cf_reserve::CfReserveCommand;
use crate::protocol::cms::cms_incrby::CmsIncrByCommand;
use crate::protocol::cms::cms_initbydim::CmsInitByDimCommand;
use crate::protocol::cms::cms_initbyprob::CmsInitByProbCommand;
use crate::protocol::cms::cms_merge::CmsMergeCommand;
use crate::protocol::cms::cms_query::CmsQueryCommand;
use crate::protocol::connection::echo::EchoCommand;
use crate::protocol::connection::ping::PingCommand;
use crate::protocol::geo::geoadd::GeoAddCommand;
use crate::protocol::geo::geodist::GeoDistCommand;
use crate::protocol::geo::geohash::GeoHashCommand;
use crate::protocol::geo::geopos::GeoPosCommand;
use crate::protocol::geo::georadius::GeoRadiusCommand;
use crate::protocol::geo::georadiusbymember::GeoRadiusByMemberCommand;
use crate::protocol::hash::hdel::HDelCommand;
use crate::protocol::hash::hexists::HExistsCommand;
use crate::protocol::hash::hget::HGetCommand;
use crate::protocol::hash::hgetall::HGetAllCommand;
use crate::protocol::hash::hincrby::HIncrByCommand;
use crate::protocol::hash::hincrbyfloat::HIncrByFloatCommand;
use crate::protocol::hash::hkeys::HKeysCommand;
use crate::protocol::hash::hlen::HLenCommand;
use crate::protocol::hash::hmget::HMGetCommand;
use crate::protocol::hash::hmset::HMSetCommand;
use crate::protocol::hash::hrandfield::HRandFieldCommand;
use crate::protocol::hash::hscan::HScanCommand;
use crate::protocol::hash::hset::HSetCommand;
use crate::protocol::hash::hsetnx::HSetNxCommand;
use crate::protocol::hash::hstrlen::HStrLenCommand;
use crate::protocol::hash::hvals::HValsCommand;
use crate::protocol::key::dbsize::DbsizeCommand;
use crate::protocol::key::del::DelCommand;
use crate::protocol::key::exists::ExistsCommand;
use crate::protocol::key::expire::ExpireCommand;
use crate::protocol::key::flushall::FlushAllCommand;
use crate::protocol::key::flushdb::FlushDBCommand;
use crate::protocol::key::keys::KeysCommand;
use crate::protocol::key::scan::ScanCommand;
use crate::protocol::key::persist::PersistCommand;
use crate::protocol::key::pexpire::PExpireCommand;
use crate::protocol::key::pttl::PTtlCommand;
use crate::protocol::key::rename::RenameCommand;
use crate::protocol::key::renamenx::RenameNxCommand;
use crate::protocol::key::ttl::TtlCommand;
use crate::protocol::key::type_::TypeCommand;
use crate::protocol::key::unlink::UnlinkCommand;
use crate::protocol::list::lindex::LIndexCommand;
use crate::protocol::list::llen::LLenCommand;
use crate::protocol::list::lpop::LPopCommand;
use crate::protocol::list::lpush::LPushCommand;
use crate::protocol::list::lrange::LRangeCommand;
use crate::protocol::list::lrem::LRemCommand;
use crate::protocol::list::lset::LSetCommand;
use crate::protocol::list::ltrim::LTrimCommand;
use crate::protocol::list::rpop::RPopCommand;
use crate::protocol::list::rpush::RPushCommand;
use crate::protocol::server::module::ModuleCommand;
use crate::protocol::set::sadd::SAddCommand;
use crate::protocol::set::scard::SCardCommand;
use crate::protocol::set::sdiff::SDiffCommand;
use crate::protocol::set::sdiffstore::SDiffStoreCommand;
use crate::protocol::set::sinter::SInterCommand;
use crate::protocol::set::sinterstore::SInterStoreCommand;
use crate::protocol::set::sismember::SIsMemberCommand;
use crate::protocol::set::smembers::SMembersCommand;
use crate::protocol::set::smismember::SMIsMemberCommand;
use crate::protocol::set::spop::SPopCommand;
use crate::protocol::set::srandmember::SRandMemberCommand;
use crate::protocol::set::srem::SRemCommand;
use crate::protocol::set::sscan::SScanCommand;
use crate::protocol::set::sunion::SUnionCommand;
use crate::protocol::set::sunionstore::SUnionStoreCommand;
use crate::protocol::stream::xadd::XAddCommand;
use crate::protocol::stream::xgroup::XGroupCommand;
use crate::protocol::stream::xread::XReadCommand;
use crate::protocol::string::append::AppendCommand;
use crate::protocol::string::decr::DecrCommand;
use crate::protocol::string::decrby::DecrByCommand;
use crate::protocol::string::fadd::PfAddCommand;
use crate::protocol::string::get::GetCommand;
use crate::protocol::string::getdel::GetDelCommand;
use crate::protocol::string::getrange::GetRangeCommand;
use crate::protocol::json::{
    arrappend::JsonArrAppendCommand, arrlen::JsonArrLenCommand, del::JsonDelCommand,
    get::JsonGetCommand, mget::JsonMGetCommand, numincrby::JsonNumIncrByCommand,
    objkeys::JsonObjKeysCommand, objlen::JsonObjLenCommand, set::JsonSetCommand,
    strappend::JsonStrAppendCommand, type_::JsonTypeCommand,
};
use crate::protocol::string::getset::GetSetCommand;
use crate::protocol::string::incr::IncrCommand;
use crate::protocol::string::incrby::IncrByCommand;
use crate::protocol::string::incrbyfloat::IncrByFloatCommand;
use crate::protocol::string::len::StrLenCommand;
use crate::protocol::string::mget::MgetCommand;
use crate::protocol::string::mset::MsetCommand;
use crate::protocol::string::pfcount::PfcountCommand;
use crate::protocol::string::pfmerge::PFMergeCommand;
use crate::protocol::string::psetex::PSetExCommand;
use crate::protocol::string::set::SetCommand;
use crate::protocol::string::setex::SetExCommand;
use crate::protocol::string::setnx::SetNxCommand;
use crate::protocol::tdigest::tdigest_add::TDigestAddCommand;
use crate::protocol::tdigest::tdigest_cdf::TDigestCdfCommand;
use crate::protocol::tdigest::tdigest_create::TDigestCreateCommand;
use crate::protocol::tdigest::tdigest_info::TDigestInfoCommand;
use crate::protocol::tdigest::tdigest_max::TDigestMaxCommand;
use crate::protocol::tdigest::tdigest_merge::TDigestMergeCommand;
use crate::protocol::tdigest::tdigest_min::TDigestMinCommand;
use crate::protocol::tdigest::tdigest_quantile::TDigestQuantileCommand;
use crate::protocol::zset::zadd::ZAddCommand;
use crate::protocol::zset::zcard::ZCardCommand;
use crate::protocol::zset::zcount::ZCountCommand;
use crate::protocol::zset::zincrby::ZIncrByCommand;
use crate::protocol::zset::zmscore::ZMScoreCommand;
use crate::protocol::zset::zpopmin::ZPopMinCommand;
use crate::protocol::zset::zrange::ZRangeCommand;
use crate::protocol::zset::zrangegetscore::ZRangeByScoreCommand;
use crate::protocol::zset::zrank::ZRankCommand;
use crate::protocol::zset::zrem::ZRemCommand;
use crate::protocol::zset::zrevrange::ZRevRangeCommand;
use crate::protocol::zset::zrevrangebyscore::ZRevRangeByScoreCommand;
use crate::protocol::zset::zrevrank::ZRevRankCommand;
use crate::protocol::zset::zscore::ZScoreCommand;
use crate::protocol::zset::zscan::ZScanCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::read_operation::ReadOperation;
use crate::raft::types::entry::request::Operation;
use std::collections::HashMap;
use std::fmt;
use tracing::warn;

pub trait RaftCommand: Send + Sync {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError>;
}

pub trait ReadRaftCommand: RaftCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError>;
}

impl<T: ReadRaftCommand> RaftCommand for T {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        let operation = self.read_operation(items)?;
        Ok(Operation::Read(operation))
    }
}

/// Command factory for creating and executing commands
///
pub struct RaftCommandFactory {
    commands: HashMap<String, Box<dyn RaftCommand>>,
}
impl fmt::Debug for RaftCommandFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftCommandFactory")
            .field("commands", &self.commands.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl RaftCommandFactory {
    /// Create a new empty command factory
    fn new() -> Self {
        Self {
            commands: HashMap::new(),
        }
    }

    /// Register a command with given name
    fn register<C: RaftCommand + 'static>(&mut self, name: impl Into<String>, cmd: C) {
        self.commands.insert(name.into(), Box::new(cmd));
    }

    /// Initialize the command factory with all supported commands
    pub fn init_lua() -> Self {
        let mut factory = Self::new();
        // MODULE is known to Redis but is not allowed inside scripts.
        factory.register("MODULE", ModuleCommand);
        // Register connection commands
        factory.register("PING", PingCommand);
        factory.register("ECHO", EchoCommand);
        factory.register("GET", GetCommand);
        factory.register("GETDEL", GetDelCommand);
        factory.register("GETRANGE", GetRangeCommand);
        factory.register("SUBSTR", GetRangeCommand);
        factory.register("JSON.GET", JsonGetCommand);
        factory.register("JSON.MGET", JsonMGetCommand);
        factory.register("JSON.TYPE", JsonTypeCommand);
        factory.register("JSON.SET", JsonSetCommand);
        factory.register("JSON.NUMINCRBY", JsonNumIncrByCommand);
        factory.register("JSON.STRAPPEND", JsonStrAppendCommand);
        factory.register("JSON.ARRAPPEND", JsonArrAppendCommand);
        factory.register("JSON.ARRLEN", JsonArrLenCommand);
        factory.register("JSON.OBJLEN", JsonObjLenCommand);
        factory.register("JSON.OBJKEYS", JsonObjKeysCommand);
        factory.register("JSON.DEL", JsonDelCommand);
        factory.register("SET", SetCommand);
        factory.register("DEL", DelCommand);
        factory.register("INCR", IncrCommand);
        factory.register("INCRBY", IncrByCommand);
        factory.register("INCRBYFLOAT", IncrByFloatCommand);
        factory.register("MSET", MsetCommand);
        factory.register("MGET", MgetCommand);
        factory.register("LPUSH", LPushCommand);
        factory.register("LRANGE", LRangeCommand);
        factory.register("EXPIRE", ExpireCommand);
        factory.register("PEXPIRE", PExpireCommand);
        factory.register("APPEND", AppendCommand);
        factory.register("HSET", HSetCommand);
        factory.register("HGET", HGetCommand);
        factory.register("HGETALL", HGetAllCommand);
        factory.register("HSCAN", HScanCommand);
        factory.register("HKEYS", HKeysCommand);
        factory.register("ZADD", ZAddCommand);
        factory.register("ZRANGE", ZRangeCommand);
        factory.register("ZREVRANGE", ZRevRangeCommand);
        factory.register("ZRANGEBYSCORE", ZRangeByScoreCommand);
        factory.register("ZREVRANGEBYSCORE", ZRevRangeByScoreCommand);
        factory.register("SADD", SAddCommand);
        factory.register("HINCRBY", HIncrByCommand);
        factory.register("HINCRBYFLOAT", HIncrByFloatCommand);
        factory.register("EXISTS", ExistsCommand);
        factory.register("PERSIST", PersistCommand);
        factory.register("RENAME", RenameCommand);
        factory.register("RENAMENX", RenameNxCommand);
        factory.register("SMEMBERS", SMembersCommand);
        factory.register("SSCAN", SScanCommand);
        factory.register("HMGET", HMGetCommand);
        factory.register("HMSET", HMSetCommand);
        factory.register("HDEL", HDelCommand);
        // factory.register("EVAL", EvalCommand); // Prohibiting nesting (not prohibited)
        factory.register("SREM", SRemCommand);
        factory.register("SETBIT", SetBitCommand);
        factory.register("GETBIT", GetBitCommand);
        factory.register("LPOP", LPopCommand);
        factory.register("RPOP", RPopCommand);
        factory.register("PSETEX", PSetExCommand);
        factory.register("SETEX", SetExCommand);
        factory.register("SETNX", SetNxCommand);
        factory.register("STRLEN", StrLenCommand);
        factory.register("HVALS", HValsCommand);
        factory.register("LLEN", LLenCommand);
        factory.register("RPUSH", RPushCommand);
        factory.register("TYPE", TypeCommand);
        factory.register("LINDEX", LIndexCommand);
        factory.register("LREM", LRemCommand);
        factory.register("LSET", LSetCommand);
        factory.register("SISMEMBER", SIsMemberCommand);
        factory.register("SMISMEMBER", SMIsMemberCommand);
        factory.register("HEXISTS", HExistsCommand);
        factory.register("DECRBY", DecrByCommand);
        factory.register("PTTL", PTtlCommand);
        factory.register("TTL", TtlCommand);
        factory.register("HLEN", HLenCommand);
        factory.register("HSETNX", HSetNxCommand);
        factory.register("HRANDFIELD", HRandFieldCommand);
        factory.register("HSTRLEN", HStrLenCommand);
        factory.register("DECR", DecrCommand);
        factory.register("GETSET", GetSetCommand);
        factory.register("ZREM", ZRemCommand);
        factory.register("LTRIM", LTrimCommand);
        factory.register("FLUSHDB", FlushDBCommand);
        factory.register("FLUSHALL", FlushAllCommand);
        factory.register("BITCOUNT", BitCountCommand);
        factory.register("BITPOS", BitPosCommand);
        factory.register("SCARD", SCardCommand);
        factory.register("BITFIELD", BitFieldCommand);
        factory.register("SPOP", SPopCommand);
        factory.register("SRANDMEMBER", SRandMemberCommand);
        factory.register("SINTER", SInterCommand);
        factory.register("SUNION", SUnionCommand);
        factory.register("SDIFF", SDiffCommand);
        factory.register("SINTERSTORE", SInterStoreCommand);
        factory.register("SUNIONSTORE", SUnionStoreCommand);
        factory.register("SDIFFSTORE", SDiffStoreCommand);
        factory.register("KEYS", KeysCommand);
        factory.register("SCAN", ScanCommand);
        factory.register("ZSCORE", ZScoreCommand);
        factory.register("ZMSCORE", ZMScoreCommand);
        factory.register("ZSCAN", ZScanCommand);
        factory.register("ZCARD", ZCardCommand);
        factory.register("ZCOUNT", ZCountCommand);
        factory.register("ZRANK", ZRankCommand);
        factory.register("ZPOPMIN", ZPopMinCommand);
        factory.register("UNLINK", UnlinkCommand);
        factory.register("ZREVRANK", ZRevRankCommand);
        factory.register("ZINCRBY", ZIncrByCommand);
        factory.register("GEOADD", GeoAddCommand);
        factory.register("GEOHASH", GeoHashCommand);
        factory.register("GEOPOS", GeoPosCommand);
        factory.register("GEODIST", GeoDistCommand);
        factory.register("GEORADIUS", GeoRadiusCommand);
        factory.register("GEORADIUSBYMEMBER", GeoRadiusByMemberCommand);
        factory.register("DBSIZE", DbsizeCommand);
        factory.register("PFCOUNT", PfcountCommand);
        factory.register("PFADD", PfAddCommand);
        factory.register("PFMERGE", PFMergeCommand);
        factory.register("BITOP", BitOpCommand);
        factory.register("XADD", XAddCommand);
        factory.register("XREAD", XReadCommand);
        factory.register("XGROUP", XGroupCommand);
        factory.register("BF.ADD", BfAddCommand);
        factory.register("BF.EXISTS", BfExistsCommand);
        factory.register("BF.MADD", BfMAddCommand);
        factory.register("BF.MEXISTS", BfMExistsCommand);
        factory.register("BF.RESERVE", BfReserveCommand);
        factory.register("BF.INFO", BfInfoCommand);
        factory.register("BF.INSERT", BfInsertCommand);
        factory.register("BF.CARD", BfCardCommand);
        factory.register("BF.SCANDUMP", BfScanDumpCommand);
        factory.register("BF.LOADCHUNK", BfLoadChunkCommand);
        factory.register("CF.ADD", CfAddCommand);
        factory.register("CF.EXISTS", CfExistsCommand);
        factory.register("CF.DEL", CfDelCommand);
        factory.register("CF.COUNT", CfCountCommand);
        factory.register("CF.RESERVE", CfReserveCommand);
        factory.register("CF.INFO", CfInfoCommand);
        factory.register("TDIGEST.CREATE", TDigestCreateCommand);
        factory.register("TDIGEST.ADD", TDigestAddCommand);
        factory.register("TDIGEST.QUANTILE", TDigestQuantileCommand);
        factory.register("TDIGEST.MERGE", TDigestMergeCommand);
        factory.register("TDIGEST.MIN", TDigestMinCommand);
        factory.register("TDIGEST.MAX", TDigestMaxCommand);
        factory.register("TDIGEST.CDF", TDigestCdfCommand);
        factory.register("TDIGEST.INFO", TDigestInfoCommand);
        factory.register("CMS.INITBYDIM", CmsInitByDimCommand);
        factory.register("CMS.INITBYPROB", CmsInitByProbCommand);
        factory.register("CMS.INCRBY", CmsIncrByCommand);
        factory.register("CMS.QUERY", CmsQueryCommand);
        factory.register("CMS.MERGE", CmsMergeCommand);
        factory
    }

    pub fn parse_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        if items.is_empty() {
            return Err(ProtocolError::InvalidArgument("command"));
        }
        let cmd_name = match &items[0] {
            Value::BulkString(Some(data)) => String::from_utf8_lossy(data).to_ascii_uppercase(),
            Value::SimpleString(s) => s.to_ascii_uppercase(),
            _ => return Err(ProtocolError::InvalidArgument("command")),
        };
        match self.commands.get(&cmd_name) {
            Some(cmd) => match cmd.raft_request(items) {
                Ok(v) => Ok(v),
                Err(e) => {
                    warn!("Command '{}' error: {}", cmd_name, e);
                    Err(e) // Error → Value::Error
                }
            },
            None => {
                warn!("Unknown command: {}", cmd_name);
                Err(ProtocolError::UnknownCommand(cmd_name))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::types::entry::base_operation::BaseOperation;

    #[test]
    fn lua_factory_rejects_empty_commands_without_panicking() {
        assert!(matches!(
            RaftCommandFactory::init_lua().parse_request(&[]),
            Err(ProtocolError::InvalidArgument("command"))
        ));
    }

    #[test]
    fn lua_command_names_use_ascii_case_insensitivity() {
        let factory = RaftCommandFactory::init_lua();
        for name in ["sEt", "ſet"] {
            for value in [
                Value::BulkString(Some(name.into())),
                Value::SimpleString(name.into()),
            ] {
                let args = [
                    value,
                    Value::BulkString(Some("key".into())),
                    Value::BulkString(Some("value".into())),
                ];
                let result = factory.parse_request(&args);
                if name == "sEt" {
                    assert!(result.is_ok(), "{result:?}");
                } else {
                    assert!(matches!(result, Err(ProtocolError::UnknownCommand(_))));
                }
            }
        }
    }

    #[test]
    fn lua_factory_dispatches_hmset_to_its_compute_operation() {
        let args =
            ["HMSET", "hash", "field", "value"].map(|value| Value::BulkString(Some(value.into())));
        let operation = RaftCommandFactory::init_lua().parse_request(&args).unwrap();
        let Operation::Base(BaseOperation::HMSet(request)) = operation else {
            panic!("expected HMSET compute operation");
        };
        assert_eq!(request.key.as_ref(), b"hash");
        assert_eq!(request.fields, vec![("field".into(), "value".into())]);
    }

    #[test]
    fn lua_factory_dispatches_hdel_and_json_del_to_their_compute_operations() {
        let factory = RaftCommandFactory::init_lua();
        let parse = |args: &[&'static str]| {
            let args = args
                .iter()
                .map(|value| Value::BulkString(Some((*value).into())))
                .collect::<Vec<_>>();
            factory.parse_request(&args)
        };
        let Ok(Operation::Base(BaseOperation::HDel(request))) = parse(&["hdel", "hash", "a", "b"])
        else {
            panic!("expected HDEL compute operation");
        };
        assert_eq!(request.key.as_ref(), b"hash");
        assert_eq!(
            request.fields,
            vec![
                bytes::Bytes::from_static(b"a"),
                bytes::Bytes::from_static(b"b")
            ]
        );
        assert!(matches!(
            parse(&["HDEL", "hash"]),
            Err(ProtocolError::WrongArgCount("hdel"))
        ));
        // Redis defaults JSON.DEL to the root and ignores arguments after the path.
        for (args, path) in [
            (vec!["JSON.DEL", "doc"], "$"),
            (vec!["json.del", "doc", "$.a", "ignored"], "$.a"),
        ] {
            let Ok(Operation::Base(BaseOperation::JsonDel(request))) = parse(&args) else {
                panic!("expected JSON.DEL compute operation");
            };
            assert_eq!(request.key.as_ref(), b"doc");
            assert_eq!(request.path, path);
        }
        assert!(matches!(
            parse(&["JSON.DEL"]),
            Err(ProtocolError::WrongArgCount("json.del"))
        ));
    }

    #[test]
    fn lua_factory_dispatches_flushall_and_bf_card() {
        let factory = RaftCommandFactory::init_lua();
        let parse = |args: &[&'static str]| {
            let args = args
                .iter()
                .map(|value| Value::BulkString(Some((*value).into())))
                .collect::<Vec<_>>();
            factory.parse_request(&args)
        };
        for (args, async_mode) in [
            (vec!["flushall"], false),
            (vec!["FLUSHALL", "SYNC"], false),
            (vec!["FLUSHALL", "async"], true),
        ] {
            let Ok(Operation::Base(BaseOperation::FlushAll(request))) = parse(&args) else {
                panic!("expected FLUSHALL base operation");
            };
            assert_eq!(request.async_mode, async_mode, "{args:?}");
        }
        assert!(matches!(
            parse(&["FLUSHALL", "later"]),
            Err(ProtocolError::SyntaxError)
        ));
        let Ok(Operation::Read(ReadOperation::BfCard(params))) = parse(&["bf.card", "filter"])
        else {
            panic!("expected BF.CARD read operation");
        };
        assert_eq!(params.key.as_ref(), b"filter");
        for args in [vec!["BF.CARD"], vec!["BF.CARD", "filter", "extra"]] {
            assert!(matches!(
                parse(&args),
                Err(ProtocolError::WrongArgCount("bf.card"))
            ));
        }
    }

    #[test]
    fn lua_factory_dispatches_ping_and_echo_as_reads() {
        let factory = RaftCommandFactory::init_lua();
        let parse = |args: &[&'static str]| {
            let args = args
                .iter()
                .map(|value| Value::BulkString(Some((*value).into())))
                .collect::<Vec<_>>();
            factory.parse_request(&args)
        };
        let Ok(Operation::Read(ReadOperation::Ping(params))) = parse(&["ping"]) else {
            panic!("expected PING read operation");
        };
        assert_eq!(params.message, None);
        assert_eq!(params.execute().encode(), b"+PONG\r\n");
        let Ok(Operation::Read(ReadOperation::Ping(params))) = parse(&["PING", "hello"]) else {
            panic!("expected PING read operation");
        };
        assert_eq!(params.execute().encode(), b"$5\r\nhello\r\n");
        let Ok(Operation::Read(ReadOperation::Echo(params))) = parse(&["echo", "hello"]) else {
            panic!("expected ECHO read operation");
        };
        assert_eq!(params.execute().encode(), b"$5\r\nhello\r\n");
        for (args, name) in [
            (vec!["PING", "a", "b"], "ping"),
            (vec!["ECHO"], "echo"),
            (vec!["ECHO", "a", "b"], "echo"),
        ] {
            assert!(
                matches!(
                    parse(&args),
                    Err(ProtocolError::WrongArgCount(command)) if command == name
                ),
                "{args:?}"
            );
        }
    }
}
