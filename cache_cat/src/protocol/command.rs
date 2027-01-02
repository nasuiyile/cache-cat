use crate::error::CacheCatError;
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
use crate::protocol::connection::auth::AuthCommand;
use crate::protocol::connection::client::core::ClientCommand;
use crate::protocol::connection::echo::EchoCommand;
use crate::protocol::connection::hello::HelloCommand;
use crate::protocol::connection::ping::PingCommand;
use crate::protocol::connection::quit::QuitCommand;
use crate::protocol::connection::reset::ResetCommand;
use crate::protocol::connection::select::SelectCommand;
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
use crate::protocol::lua::eval::EvalCommand;
use crate::protocol::lua::evalsha::EvalShaCommand;
use crate::protocol::lua::script::ScriptCommand;
use crate::protocol::pub_sub::psubscribe::PsubscribeCommand;
use crate::protocol::pub_sub::publish::PublishCommand;
use crate::protocol::pub_sub::pubsub::PubSubCommand;
use crate::protocol::pub_sub::punsubscribe::PunsubscribeCommand;
use crate::protocol::pub_sub::subscribe::SubscribeCommand;
use crate::protocol::pub_sub::unsubscribe::UnsubscribeCommand;
use crate::protocol::sentinel::core::SentinelCommand;
use crate::protocol::server::bgsave::BgsaveCommand;
use crate::protocol::server::info::InfoCommand;
use crate::protocol::server::memory::core::MemoryCommand;
use crate::protocol::server::module::ModuleCommand;
use crate::protocol::server::save::SaveCommand;
use crate::protocol::server::shutdown::ShutdownCommand;
use crate::protocol::server::time::TimeCommand;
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
use crate::protocol::transaction::TransactionQueue;
use crate::protocol::transaction::discard::DiscardCommand;
use crate::protocol::transaction::exec::ExecCommand;
use crate::protocol::transaction::multi::MultiCommand;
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
use crate::raft::network::connection::Connection;
use crate::raft::network::redis_server::{RedisServer, RespCodec};
use crate::raft::types::core::response_value::Value;
use crate::utils::now_ms;
use async_trait::async_trait;
use futures::SinkExt;
use futures::StreamExt;
use std::collections::HashMap;
use std::fmt;
use std::fmt::{Display, Formatter};
use tokio::select;
use tokio::sync::mpsc;
use tokio_util::codec::Framed;
use tracing::{error, warn};

#[async_trait]
pub trait Command: Send + Sync {
    /// Execute the command with given RESP items and server context
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError>;
}

#[async_trait]
pub trait BlockCommand: Send + Sync {
    /// Execute the command with given RESP items and server context
    /// Returns initial response and a queue receiver for subsequent messages
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<(Value, mpsc::UnboundedReceiver<Value>), CacheCatError>;
    async fn execute_during_block(
        &self,
        client: &mut Client,
        cmd: &ParsedCommand,
        server: &RedisServer,
    ) -> Result<Value, CacheCatError>;
}

/// Command trait for sub-command registration
#[async_trait]
pub trait SubCommand: Send + Sync {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError>;
}

pub struct Client {
    pub id: u64,
    pub db_number: u16,
    pub transaction_queue: Option<TransactionQueue>,
    /// Whether command validation failed while a MULTI transaction was open.
    ///
    /// Redis keeps the transaction queue after a queue-time error, but marks
    /// it as unusable. EXEC then discards the queue and returns EXECABORT.
    pub transaction_failed: bool,
    pub closed: bool,
    pub authenticated: bool,
    pub framed: Framed<Connection, RespCodec<true>>,
    pub name: String,
    pub connection_time: u64,
    pub last_interaction: u64,
    pub flag: ClientFlag,
    pub last_cmd: String,
    pub lib_name: String,
    pub lib_ver: String,
}

impl Client {
    pub fn new<T: Into<Connection>>(id: u64, connection: T, auth: bool) -> Self {
        Self {
            id,
            db_number: 0,
            transaction_queue: None,
            transaction_failed: false,
            closed: false,
            authenticated: auth,
            framed: Framed::new(connection.into(), RespCodec::for_requests()),
            name: "".to_string(),
            connection_time: now_ms(),
            last_interaction: now_ms(),
            flag: ClientFlag::new(),
            last_cmd: "".to_string(),
            lib_name: "".to_string(),
            lib_ver: "".to_string(),
        }
    }

    /// Mark the current transaction as unusable after a queue-time error.
    /// This does nothing when MULTI is not active.
    #[inline]
    pub fn mark_transaction_failed(&mut self) {
        if self.transaction_queue.is_some() {
            self.transaction_failed = true;
        }
    }

    /// Protocol failures get one error reply before the connection is closed.
    /// Transport failures keep their existing handling and do not generate RESP.
    async fn reply_to_decode_error(&mut self, error: &std::io::Error) {
        if let Some(error) = error.get_ref().and_then(|source| {
            source.downcast_ref::<crate::protocol::common::resp::RespParseError>()
        }) {
            let _ = self.framed.send(Value::error(format!("ERR {error}"))).await;
        }
    }
}
pub struct ClientFlag {
    pub in_sub: bool,
    pub multi: bool,
    pub blocking: bool,
}

impl ClientFlag {
    pub const fn new() -> Self {
        Self {
            in_sub: false,
            multi: false,
            blocking: false,
        }
    }
}

impl Default for ClientFlag {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl Display for ClientFlag {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut flags = String::new();

        if self.in_sub {
            flags.push('P');
        }
        if self.multi {
            flags.push('x');
        }
        if self.blocking {
            flags.push('b');
        }
        // Redis rule: Display N when there are no other flags
        if flags.is_empty() {
            flags.push('N');
        }
        write!(f, "{flags}")
    }
}

/// Parsed command information
pub struct ParsedCommand {
    pub name: String,
    pub items: Vec<Value>,
}

/// Command factory for creating and executing commands
pub struct CommandFactory {
    commands: HashMap<String, Box<dyn Command>>,
    block_commands: HashMap<String, Box<dyn BlockCommand>>,
}

impl CommandFactory {
    /// Create a new empty command factory
    fn new() -> Self {
        Self {
            commands: HashMap::new(),
            block_commands: HashMap::new(),
        }
    }

    /// Register a command with given name
    fn register<C: Command + 'static>(&mut self, name: impl Into<String>, cmd: C) {
        self.commands.insert(name.into(), Box::new(cmd));
    }

    fn register_block<C: BlockCommand + 'static>(&mut self, name: impl Into<String>, cmd: C) {
        self.block_commands.insert(name.into(), Box::new(cmd));
    }

    /// Initialize the command factory with all supported commands
    pub fn init() -> Self {
        let mut factory = Self::new();
        // Register connection commands
        factory.register("PING", PingCommand);
        factory.register("ECHO", EchoCommand);
        factory.register("TIME", TimeCommand);
        factory.register("SELECT", SelectCommand);
        factory.register("QUIT", QuitCommand);
        factory.register("RESET", ResetCommand);
        factory.register("AUTH", AuthCommand);
        factory.register("CLIENT", ClientCommand::new());
        factory.register("HELLO", HelloCommand);
        factory.register("MEMORY", MemoryCommand::new());
        factory.register("INFO", InfoCommand);
        factory.register("MODULE", ModuleCommand);
        // Register data commands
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
        factory.register("APPEND", AppendCommand);
        factory.register("EXPIRE", ExpireCommand);
        factory.register("PEXPIRE", PExpireCommand);
        factory.register("EXISTS", ExistsCommand);
        factory.register("PERSIST", PersistCommand);
        factory.register("RENAME", RenameCommand);
        factory.register("RENAMENX", RenameNxCommand);
        factory.register("PSETEX", PSetExCommand);
        factory.register("SETEX", SetExCommand);
        factory.register("SETNX", SetNxCommand);
        factory.register("STRLEN", StrLenCommand);
        factory.register("TYPE", TypeCommand);
        factory.register("DECRBY", DecrByCommand);
        factory.register("PTTL", PTtlCommand);
        factory.register("TTL", TtlCommand);
        factory.register("DECR", DecrCommand);
        factory.register("GETSET", GetSetCommand);
        factory.register("FLUSHDB", FlushDBCommand);
        factory.register("FLUSHALL", FlushAllCommand);
        factory.register("KEYS", KeysCommand);
        factory.register("SCAN", ScanCommand);
        factory.register("UNLINK", UnlinkCommand);
        factory.register("DBSIZE", DbsizeCommand);
        factory.register("PFCOUNT", PfcountCommand);
        factory.register("PFADD", PfAddCommand);
        factory.register("PFMERGE", PFMergeCommand);
        factory.register("BITOP", BitOpCommand);
        // List commands
        factory.register("LPUSH", LPushCommand);
        factory.register("RPUSH", RPushCommand);
        factory.register("LRANGE", LRangeCommand);
        factory.register("LLEN", LLenCommand);
        factory.register("LPOP", LPopCommand);
        factory.register("RPOP", RPopCommand);
        factory.register("LINDEX", LIndexCommand);
        factory.register("LREM", LRemCommand);
        factory.register("LSET", LSetCommand);
        factory.register("LTRIM", LTrimCommand);
        // Hash commands
        factory.register("HSET", HSetCommand);
        factory.register("HGET", HGetCommand);
        factory.register("HINCRBY", HIncrByCommand);
        factory.register("HINCRBYFLOAT", HIncrByFloatCommand);
        factory.register("HMGET", HMGetCommand);
        factory.register("HMSET", HMSetCommand);
        factory.register("HDEL", HDelCommand);
        factory.register("HGETALL", HGetAllCommand);
        factory.register("HSCAN", HScanCommand);
        factory.register("HKEYS", HKeysCommand);
        factory.register("HVALS", HValsCommand);
        factory.register("HEXISTS", HExistsCommand);
        factory.register("HLEN", HLenCommand);
        factory.register("HSETNX", HSetNxCommand);
        factory.register("HRANDFIELD", HRandFieldCommand);
        factory.register("HSTRLEN", HStrLenCommand);
        // Set commands
        factory.register("SADD", SAddCommand);
        factory.register("SMEMBERS", SMembersCommand);
        factory.register("SSCAN", SScanCommand);
        factory.register("SREM", SRemCommand);
        factory.register("SISMEMBER", SIsMemberCommand);
        factory.register("SMISMEMBER", SMIsMemberCommand);
        factory.register("SPOP", SPopCommand);
        factory.register("SRANDMEMBER", SRandMemberCommand);
        factory.register("SINTER", SInterCommand);
        factory.register("SINTERSTORE", SInterStoreCommand);
        factory.register("SUNION", SUnionCommand);
        factory.register("SUNIONSTORE", SUnionStoreCommand);
        factory.register("SDIFF", SDiffCommand);
        factory.register("SDIFFSTORE", SDiffStoreCommand);
        // ZSet commands
        factory.register("ZADD", ZAddCommand);
        factory.register("ZRANGE", ZRangeCommand);
        factory.register("ZREVRANGE", ZRevRangeCommand);
        factory.register("ZRANGEBYSCORE", ZRangeByScoreCommand);
        factory.register("ZREVRANGEBYSCORE", ZRevRangeByScoreCommand);
        factory.register("ZREM", ZRemCommand);
        factory.register("ZSCORE", ZScoreCommand);
        factory.register("ZMSCORE", ZMScoreCommand);
        factory.register("ZSCAN", ZScanCommand);
        factory.register("ZCARD", ZCardCommand);
        factory.register("ZCOUNT", ZCountCommand);
        factory.register("ZRANK", ZRankCommand);
        factory.register("ZPOPMIN", ZPopMinCommand);
        factory.register("ZREVRANK", ZRevRankCommand);
        factory.register("ZINCRBY", ZIncrByCommand);
        // Geo commands
        factory.register("GEOADD", GeoAddCommand);
        factory.register("GEOHASH", GeoHashCommand);
        factory.register("GEOPOS", GeoPosCommand);
        factory.register("GEODIST", GeoDistCommand);
        factory.register("GEORADIUS", GeoRadiusCommand);
        factory.register("GEORADIUSBYMEMBER", GeoRadiusByMemberCommand);
        // Bitmap commands
        factory.register("SETBIT", SetBitCommand);
        factory.register("GETBIT", GetBitCommand);
        factory.register("BITCOUNT", BitCountCommand);
        factory.register("BITPOS", BitPosCommand);
        factory.register("SCARD", SCardCommand);
        factory.register("BITFIELD", BitFieldCommand);
        // Lua scripting
        factory.register("EVAL", EvalCommand);
        factory.register("EVALSHA", EvalShaCommand);
        factory.register("SCRIPT", ScriptCommand);
        // Transaction commands
        factory.register("MULTI", MultiCommand);
        factory.register("DISCARD", DiscardCommand);
        factory.register("EXEC", ExecCommand);
        // Connection management
        factory.register("BGSAVE", BgsaveCommand);
        factory.register("SAVE", SaveCommand);
        factory.register("SHUTDOWN", ShutdownCommand);
        // Pub/Sub commands
        factory.register("PUBLISH", PublishCommand);
        factory.register_block("SUBSCRIBE", SubscribeCommand);
        factory.register("UNSUBSCRIBE", UnsubscribeCommand);
        factory.register_block("PSUBSCRIBE", PsubscribeCommand);
        factory.register("PUNSUBSCRIBE", PunsubscribeCommand);
        factory.register("PUBSUB", PubSubCommand);
        //Sentinel
        factory.register("SENTINEL", SentinelCommand::new());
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
        // Stream
        factory.register("XADD", XAddCommand);
        factory.register("XREAD", XReadCommand);
        factory.register("XGROUP", XGroupCommand);
        factory
    }

    /// Parse a RESP value into command name and items
    fn parse_command(value: &Value) -> Result<ParsedCommand, ProtocolError> {
        match value {
            Value::Array(Some(items)) if !items.is_empty() => {
                let name = match &items[0] {
                    Value::BulkString(Some(data)) => {
                        String::from_utf8_lossy(data).to_ascii_uppercase()
                    }
                    Value::SimpleString(s) => s.to_ascii_uppercase(),
                    _ => {
                        return Err(ProtocolError::InvalidFormat(
                            "invalid command name".to_string(),
                        ));
                    }
                };
                Ok(ParsedCommand {
                    name,
                    items: items.clone(),
                })
            }
            _ => Err(ProtocolError::InvalidFormat("expected array".to_string())),
        }
    }

    /// Commands that still need the subscription handler in RESP3 mode.
    const SUBSCRIBE_MODE_COMMANDS: [&'static str; 6] = [
        "SUBSCRIBE",
        "UNSUBSCRIBE",
        "PSUBSCRIBE",
        "PUNSUBSCRIBE",
        "QUIT",
        "RESET",
    ];

    #[inline]
    fn mark_transaction_error(client: &mut Client, parsed: &ParsedCommand) {
        // A valid nested MULTI is an immediate command error that does not
        // dirty the transaction. Other command validation errors do.
        if !(parsed.name == "MULTI" && parsed.items.len() == 1) {
            client.mark_transaction_failed();
        }
    }

    /// Handle a command in blocking context (checking if it's allowed)
    async fn handle_command_in_blocking_context(
        &self,
        parsed: ParsedCommand,
        client: &mut Client,
        server: &RedisServer,
        block_cmd: &dyn BlockCommand,
    ) -> Result<Value, CacheCatError> {
        // RESP3 semantics: a subscribed client may issue *any* command, not
        // just the subscribe-family ones. RESP2 clients stay restricted.
        if client.framed.codec().proto_version() == 3
            && !Self::SUBSCRIBE_MODE_COMMANDS.contains(&parsed.name.as_str())
        {
            if let Some(cmd) = self.commands.get(&parsed.name) {
                let resp = match cmd.execute(client, &parsed.items, server).await {
                    Ok(v) => v,
                    Err(e) => {
                        Self::mark_transaction_error(client, &parsed);
                        warn!("Command '{}' error: {}", parsed.name, e);
                        Value::from(e)
                    }
                };
                return Ok(resp);
            }

            client.mark_transaction_failed();
            let resp = Value::from(ProtocolError::UnknownCommand(parsed.name));
            return Ok(resp);
        }

        match block_cmd
            .execute_during_block(client, &parsed, server)
            .await
        {
            Ok(reply) => Ok(reply),
            Err(error) => {
                Self::mark_transaction_error(client, &parsed);
                Ok(Value::from(error))
            }
        }
    }

    /// Process the blocking command subscription stream
    async fn process_blocking_stream(
        &self,
        client: &mut Client,
        server: &RedisServer,
        block_cmd: &dyn BlockCommand,
        initial_resp: Value,
        mut stream: mpsc::UnboundedReceiver<Value>,
    ) -> Result<(), CacheCatError> {
        // Send initial response
        client.framed.send(initial_resp).await?;
        // Enter blocking mode: listen to both subscription stream and new commands
        loop {
            select! {
                // Subscription stream has new data
                message = stream.recv() => {
                    match message {
                        Some(value) => client.framed.send(value).await?,
                        None => return Ok(()), // Subscription ended
                    }
                }

                // Client sent a new command
                maybe_cmd = client.framed.next() => {
                    match maybe_cmd {
                        Some(Ok(value)) => {
                            let parsed = match Self::parse_command(&value) {
                                Ok(cmd) => cmd,
                                Err(e) => {
                                    client.framed.send(Value::from(e)).await?;
                                    continue;
                                }
                            };

                            let previous_proto = client.framed.codec().proto_version();
                            let resp = self.handle_command_in_blocking_context(
                                parsed,
                                client,
                                server,
                                block_cmd,
                            ).await?;
                            if stream.is_closed() {
                                // Deliver queued messages before the final unsubscribe
                                // or RESET reply. RESET changes the protocol, but
                                // messages already queued belong to the old one.
                                let reply_proto = client.framed.codec().proto_version();
                                if previous_proto == 3 {
                                    client.framed.codec_mut().switch_resp3();
                                } else {
                                    client.framed.codec_mut().switch_resp2();
                                }
                                while let Some(value) = stream.recv().await {
                                    client.framed.send(value).await?;
                                }
                                if reply_proto == 3 {
                                    client.framed.codec_mut().switch_resp3();
                                } else {
                                    client.framed.codec_mut().switch_resp2();
                                }
                            }
                            client.framed.send(resp).await?;
                            if client.closed || stream.is_closed() {
                                return Ok(());
                            }
                        }
                        Some(Err(e)) => {
                            error!("Read error in blocking mode: {}", e);
                            client.reply_to_decode_error(&e).await;
                            return Err(CacheCatError::from(e));
                        }
                        None => return Ok(()), // Connection closed
                    }
                }
            }
        }
    }

    pub async fn process_connection(
        &self,
        server: &RedisServer,
        mut client: Client,
    ) -> Result<(), CacheCatError> {
        loop {
            // Read a command from the transport
            let value = match client.framed.next().await {
                Some(Ok(v)) => v,
                Some(Err(e)) => {
                    error!("Read error: {}", e);
                    client.reply_to_decode_error(&e).await;
                    return Err(CacheCatError::from(e));
                }
                None => return Ok(()), // Connection closed
            };
            // Parse and execute the command
            self.execute_command(&mut client, server, value).await?;
            if client.closed {
                return Ok(());
            }
        }
    }

    /// Execute a single command, including handling blocking command subscription stream
    pub async fn execute_command(
        &self,
        client: &mut Client,
        server: &RedisServer,
        value: Value,
    ) -> Result<(), CacheCatError> {
        client.last_interaction = now_ms();
        // Parse the command
        let parsed = match Self::parse_command(&value) {
            Ok(cmd) => cmd,
            Err(e) => {
                client.framed.send(Value::from(e)).await?;
                return Ok(());
            }
        };
        // Reuse the existing command-name allocation on persistent
        // connections; command names are short and this runs for every
        // request.
        client.last_cmd.clone_from(&parsed.name);
        if !client.authenticated
            && !matches!(parsed.name.as_str(), "AUTH" | "HELLO" | "QUIT" | "RESET")
        {
            client
                .framed
                .send(Value::from(ProtocolError::NotAuthenticated))
                .await?;
            return Ok(());
        }

        if let Some(cmd) = self.commands.get(&parsed.name) {
            let resp = match cmd.execute(client, &parsed.items, server).await {
                Ok(v) => v,
                Err(e) => {
                    // MULTI queue-time errors make the whole transaction
                    // abort at EXEC. A nested MULTI is a special command
                    // error in Redis and leaves the transaction usable.
                    Self::mark_transaction_error(client, &parsed);
                    warn!("Command '{}' error: {}", parsed.name, e);
                    Value::from(e)
                }
            };
            client.framed.send(resp).await?;
            return Ok(());
        }

        // Try blocking command
        if let Some(cmd) = self.block_commands.get(&parsed.name) {
            match cmd.execute(client, &parsed.items, server).await {
                Ok((initial_resp, stream)) => {
                    client.flag.blocking = true;
                    let result = self
                        .process_blocking_stream(client, server, cmd.as_ref(), initial_resp, stream)
                        .await;
                    client.flag.blocking = false;
                    client.flag.in_sub = false;
                    return result;
                }
                Err(e) => {
                    Self::mark_transaction_error(client, &parsed);
                    client.framed.send(Value::from(e)).await?;
                    return Ok(());
                }
            }
        }

        // Unknown command
        client.mark_transaction_failed();
        let resp = Value::from(ProtocolError::UnknownCommand(parsed.name));
        client.framed.send(resp).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::config::Config;
    use crate::node::parsed_config::ParsedConfig;
    use crate::node::raft_node::RaftNode;
    use crate::raft::store::statemachine::SnapshotState;
    use bytes::Bytes;
    use std::time::Duration;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::broadcast;
    use tokio::time::timeout;

    async fn reset_test_connection(
        password: Option<&str>,
    ) -> (
        tempfile::TempDir,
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
        config.redis.requirepass = password.map(str::to_owned);
        let config = ParsedConfig::from(&config).unwrap();
        let (shutdown_tx, _) = broadcast::channel(1);
        let node = RaftNode::create(config, shutdown_tx).await.unwrap();
        let server =
            RedisServer::new(node.app.clone(), "127.0.0.1:0".into(), &node.app.config).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (connection, _) = listener.accept().await.unwrap();
        let client = Client::new(1, connection, true);
        (
            dir,
            node,
            server,
            client,
            Framed::new(socket, RespCodec::new()),
        )
    }

    fn test_request(parts: &[&str]) -> Value {
        Value::Array(Some(
            parts
                .iter()
                .map(|part| Value::BulkString(Some(Bytes::copy_from_slice(part.as_bytes()))))
                .collect(),
        ))
    }

    async fn test_reply(replies: &mut Framed<TcpStream, RespCodec>) -> Value {
        timeout(Duration::from_secs(2), replies.next())
            .await
            .expect("command reply timed out")
            .expect("connection closed before its reply")
            .unwrap()
    }

    #[tokio::test]
    async fn reset_restores_connection_state_and_preserves_library_metadata() {
        for password in [None, Some("secret")] {
            let (_dir, node, server, mut client, mut replies) =
                reset_test_connection(password).await;
            client.db_number = 1;
            client.name = "worker".into();
            client.lib_name = "redis-test".into();
            client.lib_ver = "1.2.3".into();
            client.framed.codec_mut().switch_resp3();
            client.transaction_queue = Some(TransactionQueue::new(1));
            client.transaction_failed = true;
            client.flag.multi = true;
            client.flag.blocking = true;
            client.flag.in_sub = true;
            let (_, receiver) = server
                .broadcast
                .subscribe(vec![Bytes::from_static(b"updates")], client.id)
                .await;
            let mut receiver = receiver.unwrap();
            server
                .broadcast
                .psubscribe(vec![Bytes::from_static(b"updates*")], client.id)
                .await;

            let invalid =
                CommandFactory::parse_command(&test_request(&["RESET", "extra"])).unwrap();
            let error = ResetCommand
                .execute(&mut client, &invalid.items, &server)
                .await
                .unwrap_err();
            assert_eq!(
                Value::from(error).encode(),
                b"-ERR wrong number of arguments for 'reset' command\r\n"
            );
            assert_eq!(client.db_number, 1);
            assert_eq!(client.name, "worker");
            assert!(client.transaction_queue.is_some());
            assert!(client.authenticated);
            assert_eq!(client.framed.codec().proto_version(), 3);
            assert_eq!(
                server.broadcast.client_subscription_count(client.id).await,
                1
            );
            assert_eq!(server.broadcast.client_pattern_count(client.id).await, 1);

            server
                .cmd_factory
                .execute_command(&mut client, &server, test_request(&["RESET"]))
                .await
                .unwrap();
            assert_eq!(test_reply(&mut replies).await.encode(), b"+RESET\r\n");
            assert_eq!(client.db_number, 0);
            assert!(client.name.is_empty());
            assert_eq!(client.lib_name, "redis-test");
            assert_eq!(client.lib_ver, "1.2.3");
            assert!(client.transaction_queue.is_none());
            assert!(!client.transaction_failed);
            assert!(!client.flag.multi && !client.flag.in_sub && !client.flag.blocking);
            assert_eq!(client.authenticated, password.is_none());
            assert_eq!(client.framed.codec().proto_version(), 2);
            assert_eq!(
                server.broadcast.client_subscription_count(client.id).await,
                0
            );
            assert_eq!(server.broadcast.client_pattern_count(client.id).await, 0);
            assert!(
                timeout(Duration::from_secs(2), receiver.recv())
                    .await
                    .unwrap()
                    .is_none()
            );

            // RESET itself remains usable after resetting a password-protected
            // connection to its unauthenticated default state.
            server
                .cmd_factory
                .execute_command(&mut client, &server, test_request(&["RESET"]))
                .await
                .unwrap();
            assert_eq!(test_reply(&mut replies).await.encode(), b"+RESET\r\n");
            server
                .cmd_factory
                .execute_command(&mut client, &server, test_request(&["PING"]))
                .await
                .unwrap();
            let expected = if password.is_some() {
                b"-NOAUTH Authentication required.\r\n".as_slice()
            } else {
                b"+PONG\r\n".as_slice()
            };
            assert_eq!(test_reply(&mut replies).await.encode(), expected);
            node.app.cluster.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn subscription_argument_errors_keep_the_connection_and_dirty_multi() {
        for (proto, initial) in [
            (2, "SUBSCRIBE"),
            (2, "PSUBSCRIBE"),
            (3, "SUBSCRIBE"),
            (3, "PSUBSCRIBE"),
        ] {
            let (_dir, node, server, mut client, mut replies) = reset_test_connection(None).await;
            if proto == 3 {
                client.framed.codec_mut().switch_resp3();
                replies.codec_mut().switch_resp3();
            }
            let handler_server = server.clone();
            let handler = tokio::spawn(async move {
                handler_server
                    .cmd_factory
                    .process_connection(&handler_server, client)
                    .await
            });
            replies
                .send(test_request(&[initial, "updates"]))
                .await
                .unwrap();
            let initial_reply = test_reply(&mut replies).await;
            assert_eq!(matches!(initial_reply, Value::Push(_)), proto == 3);

            for (parts, command) in [
                (vec!["SUBSCRIBE"], "subscribe"),
                (vec!["PSUBSCRIBE"], "psubscribe"),
                (vec!["PING", "one", "two"], "ping"),
                (vec!["QUIT", "extra"], "quit"),
                (vec!["RESET", "extra"], "reset"),
            ] {
                replies.send(test_request(&parts)).await.unwrap();
                assert_eq!(
                    test_reply(&mut replies).await.encode(),
                    format!("-ERR wrong number of arguments for '{command}' command\r\n")
                        .as_bytes()
                );
                replies.send(test_request(&["PING"])).await.unwrap();
                let expected = if proto == 3 {
                    b"+PONG\r\n".as_slice()
                } else {
                    b"*2\r\n$4\r\npong\r\n$0\r\n\r\n".as_slice()
                };
                assert_eq!(test_reply(&mut replies).await.encode(), expected);
            }

            if proto == 3 {
                replies.send(test_request(&["MULTI"])).await.unwrap();
                assert_eq!(test_reply(&mut replies).await.encode(), b"+OK\r\n");
                for parts in [vec!["PING"], vec!["PING", "message"]] {
                    replies.send(test_request(&parts)).await.unwrap();
                    assert_eq!(test_reply(&mut replies).await.encode(), b"+QUEUED\r\n");
                }
                replies.send(test_request(&["DISCARD"])).await.unwrap();
                assert_eq!(test_reply(&mut replies).await.encode(), b"+OK\r\n");

                replies.send(test_request(&["MULTI"])).await.unwrap();
                assert_eq!(test_reply(&mut replies).await.encode(), b"+OK\r\n");
                replies
                    .send(test_request(&["PING", "one", "two"]))
                    .await
                    .unwrap();
                assert_eq!(
                    test_reply(&mut replies).await.encode(),
                    b"-ERR wrong number of arguments for 'ping' command\r\n"
                );
                replies.send(test_request(&["EXEC"])).await.unwrap();
                assert_eq!(
                    test_reply(&mut replies).await.encode(),
                    b"-EXECABORT Transaction discarded because of previous errors.\r\n"
                );
            }
            replies.send(test_request(&["RESET"])).await.unwrap();
            assert_eq!(test_reply(&mut replies).await.encode(), b"+RESET\r\n");
            replies.send(test_request(&["PING"])).await.unwrap();
            assert_eq!(test_reply(&mut replies).await.encode(), b"+PONG\r\n");
            drop(replies);
            timeout(Duration::from_secs(2), handler)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            node.app.cluster.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn reset_drains_pending_resp3_pushes_before_the_resp2_reply() {
        // Enqueue messages while RESET is being handled, so the regression
        // cannot pass merely because select! happened to read the queue first.
        struct PublishBeforeReset;
        #[async_trait::async_trait]
        impl BlockCommand for PublishBeforeReset {
            async fn execute(
                &self,
                client: &mut Client,
                items: &[Value],
                server: &RedisServer,
            ) -> Result<(Value, mpsc::UnboundedReceiver<Value>), CacheCatError> {
                SubscribeCommand.execute(client, items, server).await
            }
            async fn execute_during_block(
                &self,
                client: &mut Client,
                cmd: &ParsedCommand,
                server: &RedisServer,
            ) -> Result<Value, CacheCatError> {
                assert_eq!(cmd.name, "RESET");
                for payload in [b"first".as_slice(), b"second".as_slice()] {
                    server
                        .broadcast
                        .publish(
                            Bytes::from_static(b"updates"),
                            Bytes::copy_from_slice(payload),
                        )
                        .await;
                }
                SubscribeCommand
                    .execute_during_block(client, cmd, server)
                    .await
            }
        }

        let (_dir, node, server, mut client, mut replies) = reset_test_connection(None).await;
        client.framed.codec_mut().switch_resp3();
        client.flag.blocking = true;
        let subscribe =
            CommandFactory::parse_command(&test_request(&["SUBSCRIBE", "updates"])).unwrap();
        let (initial, receiver) = SubscribeCommand
            .execute(&mut client, &subscribe.items, &server)
            .await
            .unwrap();
        replies.send(test_request(&["RESET"])).await.unwrap();
        timeout(
            Duration::from_secs(2),
            server.cmd_factory.process_blocking_stream(
                &mut client,
                &server,
                &PublishBeforeReset,
                initial,
                receiver,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(matches!(test_reply(&mut replies).await, Value::Push(_)));
        for payload in ["first", "second"] {
            let reply = test_reply(&mut replies).await;
            assert!(
                matches!(&reply, Value::Push(_)),
                "queued message was re-encoded as RESP2: {reply:?}"
            );
            assert_eq!(
                reply.encode_proto(3),
                format!(
                    ">3\r\n$7\r\nmessage\r\n$7\r\nupdates\r\n${}\r\n{payload}\r\n",
                    payload.len()
                )
                .as_bytes()
            );
        }
        assert_eq!(test_reply(&mut replies).await.encode(), b"+RESET\r\n");
        assert_eq!(client.framed.codec().proto_version(), 2);
        assert!(!client.flag.in_sub);
        server
            .cmd_factory
            .execute_command(&mut client, &server, test_request(&["HELLO"]))
            .await
            .unwrap();
        assert!(matches!(
            test_reply(&mut replies).await,
            Value::Array(Some(_))
        ));
        node.app.cluster.shutdown().await.unwrap();
    }

    #[test]
    fn command_names_use_ascii_case_insensitivity() {
        let factory = CommandFactory::init();
        for (name, recognized) in [("sEt", true), ("ſet", false), ("pıng", false)] {
            for value in [
                Value::BulkString(Some(name.into())),
                Value::SimpleString(name.into()),
            ] {
                let parsed =
                    CommandFactory::parse_command(&Value::Array(Some(vec![value]))).unwrap();
                assert_eq!(
                    factory.commands.contains_key(&parsed.name),
                    recognized,
                    "{name}"
                );
            }
        }
    }

    #[tokio::test]
    async fn hello_authentication_reaches_handler_without_bypassing_access_checks() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.raft.log_path = dir.path().to_str().unwrap().to_owned();
        config.raft.address = "127.0.0.1:0".into();
        config.redis.databases = 1;
        config.redis.requirepass = Some("secret".into());
        let config = ParsedConfig::from(&config).unwrap();
        let (shutdown_tx, _) = broadcast::channel(1);
        let node = RaftNode::create(config, shutdown_tx).await.unwrap();
        let server =
            RedisServer::new(node.app.clone(), "127.0.0.1:0".into(), &node.app.config).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (connection, _) = listener.accept().await.unwrap();
        let mut client = Client::new(1, connection, false);
        let mut replies = Framed::new(socket, RespCodec::new());
        let command = |parts: &[&str]| {
            Value::Array(Some(
                parts
                    .iter()
                    .map(|part| Value::BulkString(Some(part.to_string().into())))
                    .collect(),
            ))
        };

        let cases: &[(&[&str], &[u8])] = &[
            (&["GET", "key"], b"-NOAUTH "),
            (&["HELLO", "3", "SETNAME", "rejected"], b"-NOAUTH "),
            (
                &[
                    "HELLO", "3", "AUTH", "default", "wrong", "SETNAME", "rejected",
                ],
                b"-WRONGPASS ",
            ),
            (
                &["HELLO", "3", "AUTH", "unknown-user", "secret"],
                b"-WRONGPASS ",
            ),
            (&["GET", "key"], b"-NOAUTH "),
        ];
        for (parts, expected_prefix) in cases {
            server
                .cmd_factory
                .execute_command(&mut client, &server, command(parts))
                .await
                .unwrap();
            let reply = timeout(Duration::from_secs(2), replies.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                reply.encode().starts_with(expected_prefix),
                "{parts:?}: {reply:?}"
            );
            assert!(!client.authenticated);
            assert_eq!(client.framed.codec().proto_version(), 2);
            assert!(client.name.is_empty());
        }

        server
            .cmd_factory
            .execute_command(
                &mut client,
                &server,
                command(&[
                    "HELLO", "3", "AUTH", "default", "secret", "SETNAME", "accepted",
                ]),
            )
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(2), replies.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(reply, Value::Map(_)));
        assert!(client.authenticated);
        assert_eq!(client.framed.codec().proto_version(), 3);
        assert_eq!(client.name, "accepted");

        server
            .cmd_factory
            .execute_command(&mut client, &server, command(&["ECHO", "authenticated"]))
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(2), replies.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply.encode(), b"$13\r\nauthenticated\r\n");
        node.app.cluster.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn connection_commands_preserve_state_and_validate_arguments() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.raft.log_path = dir.path().to_str().unwrap().to_owned();
        config.raft.address = "127.0.0.1:0".into();
        config.redis.databases = 2;
        let config = ParsedConfig::from(&config).unwrap();
        let (shutdown_tx, _) = broadcast::channel(1);
        let node = RaftNode::create(config, shutdown_tx).await.unwrap();
        let server =
            RedisServer::new(node.app.clone(), "127.0.0.1:0".into(), &node.app.config).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (connection, _) = listener.accept().await.unwrap();
        let mut client = Client::new(1, connection, true);
        let mut replies = Framed::new(socket, RespCodec::new());

        let cases: &[(&[&str], &[u8])] = &[
            (&["SELECT", "1"], b"+OK\r\n"),
            (
                &["SELECT"],
                b"-ERR wrong number of arguments for 'select' command\r\n",
            ),
            (&["SELECT", "-1"], b"-ERR DB index is out of range\r\n"),
            (&["SELECT", "65536"], b"-ERR DB index is out of range\r\n"),
            (&["SELECT", "01"], b"-ERR invalid DB index\r\n"),
            (&["SELECT", "+1"], b"-ERR invalid DB index\r\n"),
            (&["SELECT", "x"], b"-ERR invalid DB index\r\n"),
            (&["CLIENT", "SETINFO", "LIB-NAME", "redis-test"], b"+OK\r\n"),
            (&["CLIENT", "SETINFO", "LIB-VER", "1.2.3"], b"+OK\r\n"),
            (
                &["CLIENT", "SETNAME"],
                b"-ERR wrong number of arguments for 'client|setname' command\r\n",
            ),
            (
                &["CLIENT", "INFO", "extra"],
                b"-ERR wrong number of arguments for 'client|info' command\r\n",
            ),
            (
                &["PUBSUB", "CHANNELS", "*", "extra"],
                b"-ERR unknown subcommand or wrong number of arguments for 'CHANNELS'. Try PUBSUB HELP.\r\n",
            ),
            (
                &["SENTINEL", "MASTERS", "extra"],
                b"-ERR wrong number of arguments for 'sentinel|masters' command\r\n",
            ),
            (&["BGSAVE", "invalid"], b"-ERR syntax error\r\n"),
            (&["BGSAVE", "SCHEDULE", "extra"], b"-ERR syntax error\r\n"),
            (&["MULTI"], b"+OK\r\n"),
            (&["HMSET", "hash", "field", "value"], b"+QUEUED\r\n"),
            (&["DISCARD"], b"+OK\r\n"),
        ];
        for (parts, expected) in cases {
            let command = Value::Array(Some(
                parts
                    .iter()
                    .map(|part| Value::BulkString(Some(part.to_string().into())))
                    .collect(),
            ));
            server
                .cmd_factory
                .execute_command(&mut client, &server, command)
                .await
                .unwrap();
            let reply = timeout(Duration::from_secs(2), replies.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(reply.encode(), *expected, "{parts:?}");
            assert_eq!(
                client.db_number, 1,
                "failed SELECT must not change databases"
            );
        }
        assert_eq!(client.lib_name, "redis-test");
        assert_eq!(client.lib_ver, "1.2.3");
        assert!(client.transaction_queue.is_none());
        assert!(!client.flag.multi);
        let info = ClientCommand::new()
            .execute(
                &mut client,
                &[
                    Value::SimpleString("CLIENT".into()),
                    Value::SimpleString("INFO".into()),
                ],
                &server,
            )
            .await
            .unwrap();
        assert!(
            matches!(&info, Value::VerbatimString { format, data } if format == "txt" && data.ends_with(b"\n"))
        );
        assert_eq!(info.encode()[0], b'$');
        assert_eq!(info.encode_proto(3)[0], b'=');
        server
            .app
            .state_machine
            .data
            .raft_meta_data
            .lock()
            .await
            .snapshot_state = SnapshotState::Tail;
        for parts in [vec!["BGSAVE"], vec!["BGSAVE", "SCHEDULE"]] {
            let args = parts
                .into_iter()
                .map(|part| Value::BulkString(Some(part.into())))
                .collect::<Vec<_>>();
            let error = BgsaveCommand
                .execute(&mut client, &args, &server)
                .await
                .unwrap_err();
            assert_eq!(
                Value::from(error).encode(),
                b"-ERR Background save already in progress\r\n"
            );
        }
        server
            .app
            .state_machine
            .data
            .raft_meta_data
            .lock()
            .await
            .snapshot_state = SnapshotState::End;
        node.app.cluster.shutdown().await.unwrap();
    }
}
