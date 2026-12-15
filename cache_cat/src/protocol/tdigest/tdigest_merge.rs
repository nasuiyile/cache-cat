use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::protocol::tdigest::{
    CompressionError, OVERFLOW, existing_digest, is_option, parse_compression,
};
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::{ComputedWrite, MultiReadComputeCommand};
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// The reply when `td_init` gives no digest for the compression the merge
/// settled on. Only a COMPRESSION beyond what `t-digest-c` accepts can do
/// that here: the compression of an existing digest is always acceptable.
const ALLOCATION_FAILED: &str = "ERR T-Digest: allocation of destination digest failed";

/// What is wrong with the arguments after the destination, in the order
/// `TDigestSketch_Merge` finds it.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeArgumentError {
    /// `numkeys` is not an integer.
    NumkeysUnparsable,
    /// `numkeys` is zero or negative.
    NumkeysNotPositive,
    /// Fewer arguments follow `numkeys` than it announces, or COMPRESSION is
    /// the last argument and has no value.
    Arity,
    /// A bad COMPRESSION value, or arguments after the keys that name neither
    /// option.
    Option(CompressionError),
}

impl MergeArgumentError {
    fn reply(self) -> ProtocolError {
        match self {
            Self::NumkeysUnparsable => {
                ProtocolError::response("ERR T-Digest: error parsing numkeys")
            }
            Self::NumkeysNotPositive => {
                ProtocolError::response("ERR T-Digest: numkeys needs to be a positive integer")
            }
            Self::Arity => ProtocolError::WrongArgCount("tdigest.merge"),
            Self::Option(error) => ProtocolError::response(error.message()),
        }
    }
}

/// `numkeys`, the COMPRESSION value if one was given, and whether OVERRIDE
/// was.
type Options = (usize, Option<i64>, bool);

/// The arguments from `numkeys` on.
///
/// RedisBloom does not read the options one after the other. It looks each
/// name up with `RMUtil_ArgIndex` among the arguments that follow the keys:
/// the first one that spells it counts, wherever it stands, and for
/// COMPRESSION the argument after that one is the value. Arguments that name
/// no option are ignored as long as one of the two names is found.
fn parse_options(args: &[Value]) -> Result<Options, MergeArgumentError> {
    let numkeys = args[0]
        .parse_canonical_i64()
        .ok_or(MergeArgumentError::NumkeysUnparsable)?;
    if numkeys <= 0 {
        return Err(MergeArgumentError::NumkeysNotPositive);
    }
    let numkeys = usize::try_from(numkeys)
        .ok()
        .filter(|numkeys| *numkeys < args.len())
        .ok_or(MergeArgumentError::Arity)?;

    let options = &args[1 + numkeys..];
    let position = |name: &[u8]| options.iter().position(|arg| is_option(arg, name));
    let named = position(b"COMPRESSION");
    let compression = match named {
        Some(at) => {
            let value = options.get(at + 1).ok_or(MergeArgumentError::Arity)?;
            Some(parse_compression(value).map_err(MergeArgumentError::Option)?)
        }
        None => None,
    };
    let replace = position(b"OVERRIDE").is_some();
    if !options.is_empty() && named.is_none() && !replace {
        return Err(MergeArgumentError::Option(CompressionError::WrongKeyword));
    }
    Ok((numkeys, compression, replace))
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MergeArguments {
    /// The keys to merge from, in argument order. A key may be named more
    /// than once, and the destination may be among them.
    pub sources: Vec<Bytes>,
    /// The value of COMPRESSION, known to be positive. Whether a digest can
    /// have it is decided when the destination is built, after the sources
    /// have been looked at, as RedisBloom does.
    pub compression: Option<i64>,
    /// OVERRIDE: the destination does not keep what it holds.
    pub replace: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TDigestMergeReq {
    pub destination: Bytes,
    /// `Err` holds the reply for bad arguments after the destination.
    /// RedisBloom checks the type of the destination before it reads them, so
    /// the error is decided while parsing but sent only once the destination
    /// turns out not to hold another type.
    pub arguments: Result<MergeArguments, MergeArgumentError>,
}

impl fmt::Display for TDigestMergeReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TDIGEST.MERGE {}",
            String::from_utf8_lossy(&self.destination)
        )?;
        match &self.arguments {
            Ok(arguments) => {
                for source in &arguments.sources {
                    write!(f, " {}", String::from_utf8_lossy(source))?;
                }
                if let Some(compression) = arguments.compression {
                    write!(f, " COMPRESSION {compression}")?;
                }
                if arguments.replace {
                    write!(f, " OVERRIDE")?;
                }
                Ok(())
            }
            Err(error) => write!(f, " {error:?}"),
        }
    }
}

impl TDigestMergeReq {
    /// TDIGEST.MERGE destination numkeys source [source ...]
    /// [COMPRESSION compression] [OVERRIDE]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 4 {
            return Err(ProtocolError::WrongArgCount("tdigest.merge"));
        }
        let key = |item: &Value| {
            item.string_bytes_clone()
                .ok_or(ProtocolError::InvalidArgument("key"))
        };
        let destination = key(&items[1])?;

        let arguments = match parse_options(&items[2..]) {
            Ok((numkeys, compression, replace)) => Ok(MergeArguments {
                sources: items[3..3 + numkeys]
                    .iter()
                    .map(key)
                    .collect::<Result<_, _>>()?,
                compression,
                replace,
            }),
            Err(error) => Err(error),
        };

        Ok(Self {
            destination,
            arguments,
        })
    }
}

pub struct TDigestMergeCommand;

impl RaftCommand for TDigestMergeCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Redis(RedisOperation::RedisTDigestMerge(
            TDigestMergeReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for TDigestMergeCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        if let Some(queue) = client.transaction_queue.as_mut() {
            queue.push(self.raft_request(items)?);
            return Ok(Value::queued());
        }

        let operation = self.raft_request(items)?;

        server.app.write(operation, client.db_number).await
    }
}

impl MultiReadComputeCommand for TDigestMergeReq {
    /// The destination, then every source. With arguments that cannot be
    /// used, only the destination decides the reply.
    fn read_keys(&self) -> impl Iterator<Item = &Bytes> {
        let sources = match &self.arguments {
            Ok(arguments) => arguments.sources.as_slice(),
            Err(_) => &[],
        };
        std::iter::once(&self.destination).chain(sources)
    }

    /// Builds a new digest and writes it to the destination, in the steps of
    /// `TDigestSketch_Merge`:
    ///
    /// 1. A destination of another type is refused before anything else.
    /// 2. Bad arguments are reported.
    /// 3. Every source must hold a digest; the first that does not decides
    ///    the reply.
    /// 4. The new digest gets the COMPRESSION asked for. Without one, a
    ///    destination that is kept passes its own on, and otherwise the
    ///    largest among the sources is used.
    /// 5. The destination is merged in first, unless OVERRIDE drops it, and
    ///    then each source in order, as often as it is named.
    ///
    /// The destination is the only key written. RedisBloom also compresses
    /// every digest it merges from; here they are read through the centroids
    /// a compression would leave and stay as the log made them, the old
    /// destination included when the merge is refused. What is merged, and so
    /// the new digest, is the same either way.
    fn mutate_writes(
        self,
        read_entries: Vec<Option<EntrySnapshot<MyValue>>>,
        _write_clock: u64,
    ) -> (Vec<ComputedWrite>, Value) {
        let refused = |error: ProtocolError| (Vec::new(), error.into());
        let Some((destination, sources)) = read_entries.split_first() else {
            return refused(ProtocolError::InvalidArgument("key"));
        };
        let existing = match destination.as_ref().map(|entry| &entry.value.data) {
            None => None,
            Some(ValueObject::TDigest(digest)) => Some(digest),
            Some(_) => return refused(ProtocolError::WrongType),
        };
        let arguments = match self.arguments {
            Ok(arguments) => arguments,
            Err(error) => return refused(error.reply()),
        };
        // A source that names the destination needs no case of its own: it
        // was looked up like the others and holds what `existing` holds.
        let mut digests = Vec::with_capacity(sources.len());
        for source in sources {
            match existing_digest(source.as_ref()) {
                Ok(digest) => digests.push(digest),
                Err(error) => return refused(error),
            }
        }

        let kept = existing.filter(|_| !arguments.replace);
        let compression = arguments.compression.unwrap_or_else(|| {
            let of = |digest: &&Arc<RwLock<TDigest>>| i64::from(digest.read().compression());
            match &kept {
                Some(kept) => of(kept),
                None => digests.iter().map(of).max().unwrap_or(0),
            }
        });
        let created = u32::try_from(compression).ok().map(TDigest::new);
        let Some(Ok(mut merged)) = created else {
            return refused(ProtocolError::response(ALLOCATION_FAILED));
        };
        if let Some(kept) = kept {
            // RedisBloom ignores the result of this merge, unlike the ones
            // that follow, and carries on with what was taken in.
            let _ = merged.merge(&kept.read());
        }
        for digest in digests {
            if merged.merge(&digest.read()).is_err() {
                return refused(ProtocolError::response(OVERFLOW));
            }
        }

        // RedisBloom deletes the destination before it stores the new digest,
        // so a TTL the old one had is gone.
        let write = ComputedWrite {
            key: self.destination,
            operation: MochaOperation::Insert {
                value: MyValue::new(ValueObject::TDigest(Arc::new(RwLock::new(merged)))),
                expire: ExpirePolicy::Persistent,
            },
        };
        (vec![write], Value::ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.merge' command";
    const BAD_NUMKEYS: &str = "ERR T-Digest: error parsing numkeys";
    const NUMKEYS_NOT_POSITIVE: &str = "ERR T-Digest: numkeys needs to be a positive integer";
    const WRONG_KEYWORD: &str = "ERR T-Digest: wrong keyword";
    const BAD_COMPRESSION: &str = "ERR T-Digest: error parsing compression parameter";
    const COMPRESSION_NOT_POSITIVE: &str =
        "ERR T-Digest: compression parameter needs to be a positive integer";

    fn parse(args: &[&str]) -> Result<TDigestMergeReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestMergeReq::parse(&items).map_err(|error| error.to_string())
    }

    /// The sources, compression and OVERRIDE of the request, or the reply it
    /// holds back until the destination has been looked at.
    fn arguments(after: &[&str]) -> Result<(Vec<String>, Option<i64>, bool), String> {
        let args = [&["TDIGEST.MERGE", "to"][..], after].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.destination, "to");
        let arguments = request
            .arguments
            .map_err(|error| error.reply().to_string())?;
        let sources = arguments.sources.iter();
        let sources = sources.map(|key| String::from_utf8_lossy(key).into_owned());
        Ok((sources.collect(), arguments.compression, arguments.replace))
    }

    fn merge(after: &[&str]) -> (Vec<String>, Option<i64>, bool) {
        arguments(after).unwrap_or_else(|error| panic!("{after:?}: {error}"))
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn sources_follow_numkeys_and_options_follow_the_sources() {
        assert_eq!(merge(&["1", "a"]), (keys(&["a"]), None, false));
        assert_eq!(
            merge(&["3", "a", "b", "a"]),
            (keys(&["a", "b", "a"]), None, false)
        );
        assert_eq!(
            merge(&["2", "a", "b", "COMPRESSION", "50"]),
            (keys(&["a", "b"]), Some(50), false)
        );
        assert_eq!(merge(&["1", "a", "OVERRIDE"]), (keys(&["a"]), None, true));
        // Both, in either order and any case.
        for options in [
            &["compression", "500", "override"][..],
            &["Override", "Compression", "500"],
        ] {
            let after = [&["2", "to", "a"][..], options].concat();
            assert_eq!(merge(&after), (keys(&["to", "a"]), Some(500), true));
        }
        // A key may be spelled like an option; only what follows the keys is
        // searched for options.
        assert_eq!(
            merge(&["2", "COMPRESSION", "OVERRIDE"]),
            (keys(&["COMPRESSION", "OVERRIDE"]), None, false)
        );
    }

    #[test]
    fn at_least_one_source_is_required() {
        for args in [
            &["TDIGEST.MERGE"][..],
            &["TDIGEST.MERGE", "to"],
            &["TDIGEST.MERGE", "to", "1"],
            // Too short whatever `numkeys` says.
            &["TDIGEST.MERGE", "to", "x"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }

    #[test]
    fn numkeys_is_a_positive_integer_covered_by_the_arguments() {
        for numkeys in ["", "a", "1.0", "+1", "01", " 1", "9223372036854775808"] {
            assert_eq!(
                arguments(&[numkeys, "a"]).unwrap_err(),
                BAD_NUMKEYS,
                "{numkeys:?}"
            );
        }
        for numkeys in ["0", "-1", "-9223372036854775808"] {
            assert_eq!(
                arguments(&[numkeys, "a"]).unwrap_err(),
                NUMKEYS_NOT_POSITIVE,
                "{numkeys:?}"
            );
        }
        // More keys announced than arguments follow.
        for after in [
            &["2", "a"][..],
            &["3", "a", "b"],
            &["5", "a", "COMPRESSION", "3"],
            &["9223372036854775807", "a"],
        ] {
            assert_eq!(arguments(after).unwrap_err(), ARITY, "{after:?}");
        }
        // `numkeys` is judged before the options.
        assert_eq!(
            arguments(&["x", "a", "COMPRESSION"]).unwrap_err(),
            BAD_NUMKEYS
        );
        assert_eq!(
            arguments(&["0", "a", "extra"]).unwrap_err(),
            NUMKEYS_NOT_POSITIVE
        );
    }

    #[test]
    fn compression_is_a_positive_integer_and_must_have_a_value() {
        for value in ["a", "", "50.0", "+50", "10000000000000000000"] {
            assert_eq!(
                arguments(&["1", "a", "COMPRESSION", value]).unwrap_err(),
                BAD_COMPRESSION,
                "{value:?}"
            );
        }
        for value in ["0", "-5"] {
            assert_eq!(
                arguments(&["1", "a", "COMPRESSION", value]).unwrap_err(),
                COMPRESSION_NOT_POSITIVE,
                "{value:?}"
            );
        }
        assert_eq!(arguments(&["1", "a", "COMPRESSION"]).unwrap_err(), ARITY);
        assert_eq!(
            arguments(&["1", "a", "OVERRIDE", "COMPRESSION"]).unwrap_err(),
            ARITY
        );
        // A value no digest can have is still an argument that parses; the
        // destination is refused later, when it is built.
        assert_eq!(
            merge(&["1", "a", "COMPRESSION", "9223372036854775807"]),
            (keys(&["a"]), Some(i64::MAX), false)
        );
    }

    #[test]
    fn options_are_found_by_name_wherever_they_stand() {
        // Arguments that name neither option are refused only when no option
        // is found at all.
        for after in [
            &["1", "a", "extra-arg"][..],
            &["1", "a", "bad_keyword", "500"],
            &["1", "a", "COMPRESS", "5"],
        ] {
            assert_eq!(arguments(after).unwrap_err(), WRONG_KEYWORD, "{after:?}");
        }
        assert_eq!(
            merge(&["1", "a", "OVERRIDE", "extra-arg"]),
            (keys(&["a"]), None, true)
        );
        assert_eq!(
            merge(&["1", "a", "note", "COMPRESSION", "8", "end"]),
            (keys(&["a"]), Some(8), false)
        );
        // The first occurrence wins, and a later bad value is never read.
        assert_eq!(
            merge(&["1", "a", "COMPRESSION", "8", "COMPRESSION", "x"]),
            (keys(&["a"]), Some(8), false)
        );
        // The value of COMPRESSION can spell the other option, which is then
        // both a value that does not parse and an OVERRIDE; the value is
        // judged first.
        assert_eq!(
            arguments(&["1", "a", "COMPRESSION", "OVERRIDE"]).unwrap_err(),
            BAD_COMPRESSION
        );
        // A source beyond `numkeys` is an argument that names no option.
        assert_eq!(arguments(&["1", "a", "b"]).unwrap_err(), WRONG_KEYWORD);
        assert_eq!(
            merge(&["1", "a", "b", "OVERRIDE"]),
            (keys(&["a"]), None, true)
        );
    }
}
