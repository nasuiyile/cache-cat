use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::cms::{InitError, SketchLayout, create, refuse_existing};
use crate::protocol::command::{Client, Command};
use crate::protocol::common::float::parse_double;
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::count_min_sketch::dimensions_from_probability;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// The arguments after the key, checked in the order `parseCreateArgs` checks
/// them: the error, the probability, the dimensions that follow from the two,
/// and then what comes after them.
///
/// Both numbers are doubles as `RedisModule_StringToDouble` reads them, and
/// both must lie strictly between 0 and 1.
fn resolve_layout(args: &[Value]) -> Result<SketchLayout, InitError> {
    let fraction = |arg: &Value, error: InitError| {
        arg.string_bytes_clone()
            .and_then(|bytes| parse_double(&bytes))
            .filter(|fraction| *fraction > 0.0 && *fraction < 1.0)
            .ok_or(error)
    };
    let error = fraction(&args[0], InitError::InvalidOverestimation)?;
    let probability = fraction(&args[1], InitError::InvalidProbability)?;
    let (width, depth) = dimensions_from_probability(error, probability);
    SketchLayout::resolve(width, depth, &args[2..])
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CmsInitByProbReq {
    pub key: Bytes,
    /// The log entry carries the width and depth worked out from the error
    /// and the probability, and the counter width: a replica that applies it
    /// does no floating-point arithmetic.
    ///
    /// `Err` holds the reply for bad arguments after the key. RedisBloom looks
    /// at the key before it reads them, so the error is decided while parsing
    /// but sent only once the key turns out to be free.
    pub layout: Result<SketchLayout, InitError>,
}

impl fmt::Display for CmsInitByProbReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CmsInitByProbReq {{ key: {}, layout: {:?} }}",
            String::from_utf8_lossy(&self.key),
            self.layout,
        )
    }
}

impl CmsInitByProbReq {
    /// CMS.INITBYPROB key error probability [CELL_SIZE size]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        // The option is a pair: a fifth argument alone is refused, and so is
        // anything after the pair.
        if items.len() != 4 && items.len() != 6 {
            return Err(ProtocolError::WrongArgCount("cms.initbyprob"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        Ok(Self {
            key,
            layout: resolve_layout(&items[2..]),
        })
    }
}

pub struct CmsInitByProbCommand;

impl RaftCommand for CmsInitByProbCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::CmsInitByProb(
            CmsInitByProbReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for CmsInitByProbCommand {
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

impl ComputeCommand for CmsInitByProbReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CmsInitByProb(self)
    }

    /// CMS.INITBYPROB only creates: a key that holds anything is left as it
    /// is, and that is reported before any error in the arguments.
    fn mutate(
        self,
        _entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        refuse_existing()
    }

    fn init(self) -> (MochaOperation<MyValue>, Value) {
        create(self.layout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'cms.initbyprob' command";
    const INVALID_ERROR: &str = "CMS: invalid overestimation value";
    const INVALID_PROBABILITY: &str = "CMS: invalid prob value";
    const INVALID_DIMENSIONS: &str = "CMS: invalid init arguments";
    const UNKNOWN_ARGUMENT: &str = "CMS: unknown argument";
    const INVALID_CELL_SIZE: &str = "CMS: CELL_SIZE must be 1, 2, 4 or 8";
    const INSUFFICIENT_MEMORY: &str = "CMS: Insufficient memory to create the key";

    fn parse(args: &[&str]) -> Result<CmsInitByProbReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CmsInitByProbReq::parse(&items).map_err(|error| error.to_string())
    }

    /// Width, depth and counter width in the log entry, or the reply it holds
    /// back until the key has been looked at.
    fn layout(after_key: &[&str]) -> Result<(u64, u64, u8), &'static str> {
        let args = [&["CMS.INITBYPROB", "sketch"][..], after_key].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "sketch");
        request
            .layout
            .map(|layout| (layout.width, layout.depth, layout.cell_size))
            .map_err(InitError::message)
    }

    #[test]
    fn dimensions_are_worked_out_while_parsing_and_carried_in_the_log_entry() {
        // The example of the RedisBloom documentation.
        assert_eq!(layout(&["0.001", "0.01"]), Ok((2000, 7, 4)));
        for (error, probability, width, depth) in [
            ("0.01", "0.01", 200, 7),
            ("0.1", "0.1", 20, 4),
            ("0.001", "0.001", 2000, 10),
            ("0.0001", "0.0001", 20000, 14),
            ("0.003", "0.05", 667, 5),
            ("0.5", "0.5", 4, 1),
            // An error just below 1 still needs three counters in a row, and
            // a probability of a half or more one row.
            ("0.999999", "0.999999", 3, 1),
            ("0.7", "0.9", 3, 1),
        ] {
            assert_eq!(
                layout(&[error, probability]),
                Ok((width, depth, 4)),
                "{error} {probability}"
            );
        }
        // Counters are 4 bytes wide unless the command says otherwise.
        for (size, cell_size) in [("1", 1), ("2", 2), ("4", 4), ("8", 8)] {
            assert_eq!(
                layout(&["0.001", "0.01", "CELL_SIZE", size]),
                Ok((2000, 7, cell_size))
            );
        }
        // The command and the option in any case.
        let request = parse(&["cms.initbyprob", "k", "0.01", "0.1", "cell_size", "2"]).unwrap();
        let expected = SketchLayout {
            width: 200,
            depth: 4,
            cell_size: 2,
        };
        assert_eq!(request.key, "k");
        assert_eq!(request.layout, Ok(expected));
    }

    #[test]
    fn argument_count_is_four_or_six() {
        for args in [
            &["CMS.INITBYPROB"][..],
            &["CMS.INITBYPROB", "k"],
            &["CMS.INITBYPROB", "k", "0.001"],
            &["CMS.INITBYPROB", "k", "0.001", "0.01", "CELL_SIZE"],
            &["CMS.INITBYPROB", "k", "0.001", "0.01", "4"],
            &[
                "CMS.INITBYPROB",
                "k",
                "0.001",
                "0.01",
                "CELL_SIZE",
                "4",
                "more",
            ],
            // The count is checked before anything is parsed.
            &["CMS.INITBYPROB", "k", "often"],
            &["CMS.INITBYPROB", "k", "often", "rarely", "CELL_SIZE"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }

    #[test]
    fn error_and_probability_are_doubles_strictly_between_zero_and_one() {
        // Every spelling `strtod` reads in full is a number.
        for number in [
            "0.5", ".5", "+0.5", "5e-1", "5E-1", "0.50000", "0x1p-1", "00.5",
        ] {
            assert_eq!(layout(&[number, "0.5"]), Ok((4, 1, 4)), "{number:?}");
            assert_eq!(layout(&["0.5", number]), Ok((4, 1, 4)), "{number:?}");
        }
        for number in [
            // Not a number as Redis reads one.
            "",
            " 0.5",
            "0.5 ",
            "0.5\0",
            "0,5",
            "half",
            "0.5f",
            "1e",
            "nan",
            "-nan",
            // A number that underflows to zero is a parse error too.
            "1e-400",
            // Numbers outside the open interval, its ends included.
            "0",
            "0.0",
            "-0",
            "1",
            "1.0",
            "1e0",
            "1.0000000000000002",
            "-0.5",
            "-1e-10",
            "2",
            "100",
            "inf",
            "-inf",
            "1e400",
        ] {
            assert_eq!(layout(&[number, "0.01"]), Err(INVALID_ERROR), "{number:?}");
            assert_eq!(
                layout(&["0.001", number]),
                Err(INVALID_PROBABILITY),
                "{number:?}"
            );
        }
        // The values next to the ends are inside.
        assert_eq!(layout(&["0.9999999999999999", "0.9999999"]), Ok((3, 1, 4)));
    }

    #[test]
    fn dimensions_that_do_not_make_a_sketch_are_refused_as_redisbloom_refuses_them() {
        // A probability that is 1 as a `float` asks for no row at all.
        for probability in ["0.99999999", "0.9999999999999999"] {
            assert_eq!(
                layout(&["0.001", probability]),
                Err(INVALID_DIMENSIONS),
                "{probability}"
            );
        }
        // One that is 0 as a `float` has no logarithm.
        for probability in ["1e-46", "1e-100", "1e-300", "5e-324"] {
            assert_eq!(
                layout(&["0.001", probability]),
                Err(INVALID_DIMENSIONS),
                "{probability}"
            );
        }
        // The smallest probability a `float` holds asks for 149 rows.
        assert_eq!(layout(&["0.5", "1e-45"]), Ok((4, 149, 4)));
        // An error so small that the width does not fit a `long long`.
        for error in ["2e-19", "1e-19", "1e-100", "1e-300", "5e-324"] {
            assert_eq!(layout(&[error, "0.5"]), Err(INVALID_DIMENSIONS), "{error}");
        }
        // A width that fits, but not with more than one row of it.
        assert_eq!(layout(&["2.2e-19", "0.5"]), Err(INSUFFICIENT_MEMORY));
        assert_eq!(layout(&["2.2e-19", "0.4"]), Err(INVALID_DIMENSIONS));
    }

    #[test]
    fn a_sketch_beyond_the_size_limit_is_refused_while_parsing() {
        // 2^32 bytes of counters are the most a sketch can have.
        assert_eq!(layout(&["1e-6", "0.01"]), Ok((2_000_000, 7, 4)));
        assert_eq!(layout(&["1e-8", "0.5"]), Ok((200_000_000, 1, 4)));
        assert_eq!(
            layout(&["1e-9", "0.5", "CELL_SIZE", "1"]),
            Ok((2_000_000_000, 1, 1))
        );
        assert_eq!(
            layout(&["1e-9", "0.5", "CELL_SIZE", "2"]),
            Ok((2_000_000_000, 1, 2))
        );
        for args in [
            &["1e-9", "0.5"][..],
            &["1e-9", "0.5", "CELL_SIZE", "8"],
            &["1e-9", "0.01", "CELL_SIZE", "1"],
            &["1e-8", "0.01"],
            &["1e-12", "0.001"],
        ] {
            assert_eq!(layout(args), Err(INSUFFICIENT_MEMORY), "{args:?}");
        }
    }

    #[test]
    fn errors_come_in_the_order_redisbloom_checks() {
        // The error, the probability, the dimensions they give, the option
        // name, its value, and last whether a sketch of that size can exist.
        let mut args = ["x", "x", "SIZE", "x"];
        assert_eq!(layout(&args), Err(INVALID_ERROR));
        args[0] = "1";
        assert_eq!(layout(&args), Err(INVALID_ERROR));
        args[0] = "1e-19";
        assert_eq!(layout(&args), Err(INVALID_PROBABILITY));
        args[1] = "0";
        assert_eq!(layout(&args), Err(INVALID_PROBABILITY));
        args[1] = "0.5";
        assert_eq!(layout(&args), Err(INVALID_DIMENSIONS));
        args[0] = "1e-12";
        assert_eq!(layout(&args), Err(UNKNOWN_ARGUMENT));
        args[2] = "CELL_SIZE";
        assert_eq!(layout(&args), Err(INVALID_CELL_SIZE));
        args[3] = "3";
        assert_eq!(layout(&args), Err(INVALID_CELL_SIZE));
        args[3] = "1";
        assert_eq!(layout(&args), Err(INSUFFICIENT_MEMORY));
        args[0] = "1e-9";
        assert_eq!(layout(&args), Ok((2_000_000_000, 1, 1)));
    }

    #[test]
    fn the_option_is_read_as_for_the_command_that_takes_dimensions() {
        for name in ["CELL_SIZE", "cell_size", "CELL_SIZE\0", "cell_size\0x"] {
            assert_eq!(
                layout(&["0.001", "0.01", name, "8"]),
                Ok((2000, 7, 8)),
                "{name:?}"
            );
        }
        for name in ["", "CELLSIZE", "CELL_SIZES", "CELL_SIZE ", "8"] {
            assert_eq!(
                layout(&["0.001", "0.01", name, "8"]),
                Err(UNKNOWN_ARGUMENT),
                "{name:?}"
            );
        }
        for size in ["0", "3", "16", "-1", "256", "", "4.0", "+4", "four"] {
            assert_eq!(
                layout(&["0.001", "0.01", "CELL_SIZE", size]),
                Err(INVALID_CELL_SIZE),
                "{size:?}"
            );
        }
    }

    #[test]
    fn an_error_held_in_the_log_entry_is_the_reply_for_a_free_key() {
        for (error, reply) in [
            (InitError::InvalidOverestimation, INVALID_ERROR),
            (InitError::InvalidProbability, INVALID_PROBABILITY),
            (InitError::InvalidDimensions, INVALID_DIMENSIONS),
            (InitError::UnknownArgument, UNKNOWN_ARGUMENT),
            (InitError::InvalidCellSize, INVALID_CELL_SIZE),
            (InitError::InsufficientMemory, INSUFFICIENT_MEMORY),
        ] {
            let request = CmsInitByProbReq {
                key: Bytes::from_static(b"sketch"),
                layout: Err(error),
            };
            let (operation, sent) = request.init();
            assert!(matches!(operation, MochaOperation::Abort));
            // No `ERR` in front: RedisBloom sends these as they are.
            assert_eq!(sent.encode(), format!("-{reply}\r\n").into_bytes());
        }
    }

    #[test]
    fn a_log_entry_with_a_layout_the_sketch_refuses_creates_nothing() {
        let init = |width, depth, cell_size| {
            let request = CmsInitByProbReq {
                key: Bytes::from_static(b"sketch"),
                layout: Ok(SketchLayout {
                    width,
                    depth,
                    cell_size,
                }),
            };
            let (operation, reply) = request.init();
            assert!(matches!(operation, MochaOperation::Abort));
            String::from_utf8(reply.encode()).unwrap()
        };
        assert_eq!(init(2000, 0, 4), "-CMS: invalid init arguments\r\n");
        assert_eq!(
            init(2_000_000_000, 7, 4),
            "-CMS: Insufficient memory to create the key\r\n"
        );
    }
}
