use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::cf::error::{CuckooOperation, from_engine};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::cuckoo_filter::{
    CUCKOO_DEFAULT_BUCKET_SIZE, CUCKOO_DEFAULT_EXPANSION, CUCKOO_DEFAULT_MAX_ITERATIONS,
    CUCKOO_MAX_CAPACITY, CUCKOO_MAX_EXPANSION, CuckooFilter,
};
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::ops::RangeInclusive;
use std::sync::Arc;

/// RedisBloom sends this and the option errors below without an `ERR` prefix.
const BAD_CAPACITY: &str = "Bad capacity";

/// The reply when the key already holds a cuckoo filter.
const ITEM_EXISTS: &str = "ERR item exists";

/// One `NAME value` option of CF.RESERVE, with the default and the range that
/// RedisBloom takes from its configuration.
struct ReserveOption<T> {
    name: &'static str,
    default: T,
    range: RangeInclusive<T>,
}

const MAX_ITERATIONS: ReserveOption<u16> = ReserveOption {
    name: "MAXITERATIONS",
    default: CUCKOO_DEFAULT_MAX_ITERATIONS,
    range: 1..=u16::MAX,
};

const BUCKET_SIZE: ReserveOption<u8> = ReserveOption {
    name: "BUCKETSIZE",
    default: CUCKOO_DEFAULT_BUCKET_SIZE,
    range: 1..=u8::MAX,
};

const EXPANSION: ReserveOption<u16> = ReserveOption {
    name: "EXPANSION",
    default: CUCKOO_DEFAULT_EXPANSION,
    range: 0..=CUCKOO_MAX_EXPANSION,
};

impl<T> ReserveOption<T>
where
    T: Copy + PartialOrd + TryFrom<i64> + fmt::Display,
{
    /// RedisBloom does not read the options one after the other. It looks each
    /// name up with `RMUtil_ArgIndex`: the first argument that spells it, in
    /// any case and at any position, and the argument after it is the value.
    /// So a repeated option keeps its first value, arguments that name no
    /// option are ignored, and when the key itself spells an option, the
    /// capacity is that option's value as well.
    fn resolve(&self, items: &[Value]) -> Result<T, ProtocolError> {
        let name = self.name.as_bytes();
        let found = items.iter().position(|arg| {
            arg.string_bytes_clone()
                .is_some_and(|arg| arg.eq_ignore_ascii_case(name))
        });
        let Some(found) = found else {
            return Ok(self.default);
        };
        // An option in the last position has no value. RedisBloom reads past
        // the end of the arguments there; here it is a value that cannot be
        // parsed.
        let value = items
            .get(found + 1)
            .and_then(Value::parse_canonical_i64)
            .ok_or_else(|| ProtocolError::response(format!("Couldn't parse {}", self.name)))?;
        T::try_from(value)
            .ok()
            .filter(|value| self.range.contains(value))
            .ok_or_else(|| {
                ProtocolError::response(format!(
                    "{}: value must be in the range [{}, {}]",
                    self.name,
                    self.range.start(),
                    self.range.end(),
                ))
            })
    }
}

/// The log entry carries the resolved parameters, so a replica never fills in
/// a default of its own.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CfReserveReq {
    pub key: Bytes,
    pub capacity: u64,
    pub bucket_size: u8,
    pub max_iterations: u16,
    pub expansion: u16,
}

impl fmt::Display for CfReserveReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CfReserveReq {{ key: {}, capacity: {}, bucket_size: {}, max_iterations: {}, expansion: {} }}",
            String::from_utf8_lossy(&self.key),
            self.capacity,
            self.bucket_size,
            self.max_iterations,
            self.expansion,
        )
    }
}

impl CfReserveReq {
    /// CF.RESERVE key capacity [BUCKETSIZE n] [MAXITERATIONS n] [EXPANSION n],
    /// checked in the order of `CFReserve_RedisCommand`.
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        // Options come in pairs: every even argument count is refused, and no
        // odd one is too long.
        if items.len() < 3 || items.len() % 2 == 0 {
            return Err(ProtocolError::WrongArgCount("cf.reserve"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let capacity = items[2]
            .parse_canonical_i64()
            .ok_or_else(|| ProtocolError::response(BAD_CAPACITY))?;

        let max_iterations = MAX_ITERATIONS.resolve(items)?;
        let bucket_size = BUCKET_SIZE.resolve(items)?;
        let expansion = EXPANSION.resolve(items)?;

        // The lower bound depends on the bucket size, so the capacity is only
        // checked now, after every option.
        let capacity = u64::try_from(capacity)
            .ok()
            .filter(|capacity| {
                (2 * u64::from(bucket_size)..=CUCKOO_MAX_CAPACITY).contains(capacity)
            })
            .ok_or_else(|| {
                ProtocolError::response(format!(
                    "Capacity must be in the range [2 * BUCKETSIZE, {CUCKOO_MAX_CAPACITY}]"
                ))
            })?;

        Ok(Self {
            key,
            capacity,
            bucket_size,
            max_iterations,
            expansion,
        })
    }
}

pub struct CfReserveCommand;

impl RaftCommand for CfReserveCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::CfReserve(
            CfReserveReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for CfReserveCommand {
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

impl ComputeCommand for CfReserveReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CfReserve(self)
    }

    /// CF.RESERVE only creates: a key that holds anything is left as it is.
    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let error = match &entry.value.data {
            ValueObject::Cuckoo(_) => ProtocolError::response(ITEM_EXISTS),
            _ => ProtocolError::WrongType,
        };
        (MochaOperation::Abort, error.into())
    }

    fn init(self) -> (MochaOperation<MyValue>, Value) {
        let filter = match CuckooFilter::new(
            self.capacity,
            self.bucket_size,
            self.max_iterations,
            self.expansion,
        ) {
            Ok(filter) => filter,
            // `parse` lets nothing through that the engine refuses, but a log
            // entry is not trusted to have come from it.
            Err(error) => {
                return (
                    MochaOperation::Abort,
                    from_engine(error, CuckooOperation::Create).into(),
                );
            }
        };
        (
            MochaOperation::Insert {
                value: MyValue::new(ValueObject::Cuckoo(Arc::new(RwLock::new(filter)))),
                expire: ExpirePolicy::Persistent,
            },
            Value::ok(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<CfReserveReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CfReserveReq::parse(&items).map_err(|error| error.to_string())
    }

    fn layout(args: &[&str]) -> (u64, u8, u16, u16) {
        let request = parse(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        (
            request.capacity,
            request.bucket_size,
            request.max_iterations,
            request.expansion,
        )
    }

    const ARITY: &str = "ERR wrong number of arguments for 'cf.reserve' command";
    const CAPACITY_RANGE: &str = "Capacity must be in the range [2 * BUCKETSIZE, 1073741824]";

    #[test]
    fn defaults_and_options_resolve_to_the_layout_in_the_log() {
        assert_eq!(layout(&["CF.RESERVE", "cf", "1000"]), (1000, 2, 20, 1));
        // Any order, any case.
        assert_eq!(
            layout(&[
                "cf.reserve",
                "cf",
                "1000",
                "expansion",
                "3",
                "BucketSize",
                "4",
                "MAXITERATIONS",
                "7",
            ]),
            (1000, 4, 7, 3)
        );
        // The limits themselves are accepted.
        assert_eq!(
            layout(&[
                "CF.RESERVE",
                "cf",
                "1073741824",
                "BUCKETSIZE",
                "255",
                "MAXITERATIONS",
                "65535",
                "EXPANSION",
                "32768",
            ]),
            (1 << 30, 255, 65535, 32768)
        );
        assert_eq!(
            layout(&[
                "CF.RESERVE",
                "cf",
                "2",
                "BUCKETSIZE",
                "1",
                "MAXITERATIONS",
                "1",
                "EXPANSION",
                "0",
            ]),
            (2, 1, 1, 0)
        );
    }

    #[test]
    fn argument_count_must_be_odd_and_at_least_three() {
        for args in [
            &["CF.RESERVE"][..],
            &["CF.RESERVE", "cf"],
            &["CF.RESERVE", "cf", "100", "BUCKETSIZE"],
            &["CF.RESERVE", "cf", "100", "BUCKETSIZE", "2", "EXPANSION"],
            // The count is checked before anything is parsed.
            &["CF.RESERVE", "cf", "many", "BUCKETSIZE"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        // No odd count is too long; what names no option is ignored.
        let mut long = vec!["CF.RESERVE", "cf", "100"];
        long.extend(["filler"; 40]);
        assert_eq!(layout(&long), (100, 2, 20, 1));
    }

    #[test]
    fn numbers_follow_the_module_canonical_integer_rules() {
        for number in [
            "",
            "+8",
            "08",
            "-0",
            " 8",
            "8 ",
            "8\0",
            "8.0",
            "eight",
            "9223372036854775808",
        ] {
            assert_eq!(
                parse(&["CF.RESERVE", "cf", number]).unwrap_err(),
                "Bad capacity",
                "{number:?}"
            );
            for option in ["MAXITERATIONS", "BUCKETSIZE", "EXPANSION"] {
                assert_eq!(
                    parse(&["CF.RESERVE", "cf", "100", option, number]).unwrap_err(),
                    format!("Couldn't parse {option}"),
                    "{option} {number:?}"
                );
            }
        }
    }

    #[test]
    fn options_and_capacity_are_range_checked() {
        let ranges = [
            ("MAXITERATIONS", "[1, 65535]", ["0", "65536", "-1"]),
            ("BUCKETSIZE", "[1, 255]", ["0", "256", "-1"]),
            (
                "EXPANSION",
                "[0, 32768]",
                ["-1", "32769", "-9223372036854775808"],
            ),
        ];
        for (option, range, outside) in ranges {
            for value in outside {
                assert_eq!(
                    parse(&["CF.RESERVE", "cf", "100", option, value]).unwrap_err(),
                    format!("{option}: value must be in the range {range}"),
                    "{option} {value}"
                );
            }
        }

        // The capacity must hold two buckets of the chosen size.
        for args in [
            &["CF.RESERVE", "cf", "3"][..],
            &["CF.RESERVE", "cf", "0"],
            &["CF.RESERVE", "cf", "-1024"],
            &["CF.RESERVE", "cf", "1073741825"],
            &["CF.RESERVE", "cf", "9223372036854775807"],
            &["CF.RESERVE", "cf", "509", "BUCKETSIZE", "255"],
            &["CF.RESERVE", "cf", "1", "BUCKETSIZE", "1"],
        ] {
            assert_eq!(parse(args).unwrap_err(), CAPACITY_RANGE, "{args:?}");
        }
        assert_eq!(layout(&["CF.RESERVE", "cf", "4"]), (4, 2, 20, 1));
        assert_eq!(
            layout(&["CF.RESERVE", "cf", "510", "BUCKETSIZE", "255"]),
            (510, 255, 20, 1)
        );
    }

    #[test]
    fn errors_come_in_the_order_redisbloom_checks() {
        let error = |args: &[&str]| parse(args).unwrap_err();
        // Capacity syntax, then MAXITERATIONS, BUCKETSIZE and EXPANSION,
        // wherever they stand, then the capacity range.
        let mut args = [
            "CF.RESERVE",
            "cf",
            "x",
            "EXPANSION",
            "-1",
            "BUCKETSIZE",
            "0",
            "MAXITERATIONS",
            "x",
        ];
        assert_eq!(error(&args), "Bad capacity");
        args[2] = "1";
        assert_eq!(error(&args), "Couldn't parse MAXITERATIONS");
        args[8] = "0";
        assert_eq!(
            error(&args),
            "MAXITERATIONS: value must be in the range [1, 65535]"
        );
        args[8] = "1";
        assert_eq!(
            error(&args),
            "BUCKETSIZE: value must be in the range [1, 255]"
        );
        args[6] = "x";
        assert_eq!(error(&args), "Couldn't parse BUCKETSIZE");
        args[6] = "1";
        assert_eq!(
            error(&args),
            "EXPANSION: value must be in the range [0, 32768]"
        );
        args[4] = "x";
        assert_eq!(error(&args), "Couldn't parse EXPANSION");
        args[4] = "0";
        assert_eq!(error(&args), CAPACITY_RANGE);
        args[2] = "2";
        assert_eq!(layout(&args), (2, 1, 1, 0));
    }

    #[test]
    fn options_are_found_by_name_wherever_they_stand() {
        // The first occurrence wins, and a later bad value is never looked at.
        assert_eq!(
            layout(&[
                "CF.RESERVE",
                "cf",
                "100",
                "BUCKETSIZE",
                "4",
                "BUCKETSIZE",
                "x"
            ]),
            (100, 4, 20, 1)
        );
        // A name in a value position still counts.
        assert_eq!(
            layout(&["CF.RESERVE", "cf", "100", "note", "EXPANSION", "8", "end"]),
            (100, 2, 20, 8)
        );
        // The value of one option can be the name of another.
        assert_eq!(
            parse(&[
                "CF.RESERVE",
                "cf",
                "100",
                "MAXITERATIONS",
                "BUCKETSIZE",
                "4"
            ]),
            Err(ARITY.into())
        );
        assert_eq!(
            parse(&[
                "CF.RESERVE",
                "cf",
                "100",
                "MAXITERATIONS",
                "BUCKETSIZE",
                "4",
                "end"
            ]),
            Err("Couldn't parse MAXITERATIONS".into())
        );
        // Unknown names and their values are ignored.
        assert_eq!(
            layout(&["CF.RESERVE", "cf", "100", "NOCREATE", "ITEMS"]),
            (100, 2, 20, 1)
        );
        // An option that ends the command has no value to parse.
        for option in ["MAXITERATIONS", "BUCKETSIZE", "EXPANSION"] {
            assert_eq!(
                parse(&["CF.RESERVE", "cf", "100", "note", option]),
                Err(format!("Couldn't parse {option}")),
            );
        }
    }

    #[test]
    fn a_key_spelled_like_an_option_gives_it_the_capacity_as_value() {
        assert_eq!(
            layout(&["CF.RESERVE", "expansion", "100"]),
            (100, 2, 20, 100)
        );
        assert_eq!(
            layout(&["CF.RESERVE", "MaxIterations", "100"]),
            (100, 2, 100, 1)
        );
        // Bucket size 100 needs a capacity of 200.
        assert_eq!(
            parse(&["CF.RESERVE", "bucketsize", "100"]),
            Err(CAPACITY_RANGE.into())
        );
        assert_eq!(
            parse(&["CF.RESERVE", "bucketsize", "256"]),
            Err("BUCKETSIZE: value must be in the range [1, 255]".into())
        );
        // The key is found first, so an explicit option after it is not read.
        assert_eq!(
            layout(&["CF.RESERVE", "EXPANSION", "100", "EXPANSION", "2"]),
            (100, 2, 20, 100)
        );
    }
}
