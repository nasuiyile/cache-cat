use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::cms::{InitError, SketchLayout, create, refuse_existing};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// The arguments after the key, checked in the order `parseCreateArgs` checks
/// them: width, depth, the two together, and then what follows them.
fn resolve_layout(args: &[Value]) -> Result<SketchLayout, InitError> {
    let dimension = |arg: &Value, error: InitError| {
        arg.parse_canonical_i64()
            .filter(|dimension| *dimension >= 1)
            .ok_or(error)
    };
    let width = dimension(&args[0], InitError::InvalidWidth)?;
    let depth = dimension(&args[1], InitError::InvalidDepth)?;
    SketchLayout::resolve(width, depth, &args[2..])
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CmsInitByDimReq {
    pub key: Bytes,
    /// The log entry carries the resolved width, depth and counter width.
    ///
    /// `Err` holds the reply for bad arguments after the key. RedisBloom looks
    /// at the key before it reads them, so the error is decided while parsing
    /// but sent only once the key turns out to be free.
    pub layout: Result<SketchLayout, InitError>,
}

impl fmt::Display for CmsInitByDimReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CmsInitByDimReq {{ key: {}, layout: {:?} }}",
            String::from_utf8_lossy(&self.key),
            self.layout,
        )
    }
}

impl CmsInitByDimReq {
    /// CMS.INITBYDIM key width depth [CELL_SIZE size]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        // The option is a pair: a fifth argument alone is refused, and so is
        // anything after the pair.
        if items.len() != 4 && items.len() != 6 {
            return Err(ProtocolError::WrongArgCount("cms.initbydim"));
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

pub struct CmsInitByDimCommand;

impl RaftCommand for CmsInitByDimCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::CmsInitByDim(
            CmsInitByDimReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for CmsInitByDimCommand {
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

impl ComputeCommand for CmsInitByDimReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CmsInitByDim(self)
    }

    /// CMS.INITBYDIM only creates: a key that holds anything is left as it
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

    const ARITY: &str = "ERR wrong number of arguments for 'cms.initbydim' command";
    const INVALID_WIDTH: &str = "CMS: invalid width";
    const INVALID_DEPTH: &str = "CMS: invalid depth";
    const INVALID_DIMENSIONS: &str = "CMS: invalid init arguments";
    const UNKNOWN_ARGUMENT: &str = "CMS: unknown argument";
    const INVALID_CELL_SIZE: &str = "CMS: CELL_SIZE must be 1, 2, 4 or 8";
    const INSUFFICIENT_MEMORY: &str = "CMS: Insufficient memory to create the key";

    fn parse(args: &[&str]) -> Result<CmsInitByDimReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CmsInitByDimReq::parse(&items).map_err(|error| error.to_string())
    }

    /// Width, depth and counter width in the log entry, or the reply it holds
    /// back until the key has been looked at.
    fn layout(after_key: &[&str]) -> Result<(u64, u64, u8), &'static str> {
        let args = [&["CMS.INITBYDIM", "sketch"][..], after_key].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "sketch");
        request
            .layout
            .map(|layout| (layout.width, layout.depth, layout.cell_size))
            .map_err(InitError::message)
    }

    #[test]
    fn dimensions_and_counter_width_are_resolved_into_the_log_entry() {
        // Counters are 4 bytes wide unless the command says otherwise.
        assert_eq!(layout(&["2000", "7"]), Ok((2000, 7, 4)));
        assert_eq!(layout(&["1", "1"]), Ok((1, 1, 4)));
        for (size, cell_size) in [("1", 1), ("2", 2), ("4", 4), ("8", 8)] {
            assert_eq!(
                layout(&["2000", "7", "CELL_SIZE", size]),
                Ok((2000, 7, cell_size))
            );
        }
        // The command and the option in any case.
        let request = parse(&["cms.initbydim", "k", "10", "20", "Cell_Size", "2"]).unwrap();
        let expected = SketchLayout {
            width: 10,
            depth: 20,
            cell_size: 2,
        };
        assert_eq!(request.key, "k");
        assert_eq!(request.layout, Ok(expected));
    }

    #[test]
    fn argument_count_is_four_or_six() {
        for args in [
            &["CMS.INITBYDIM"][..],
            &["CMS.INITBYDIM", "k"],
            &["CMS.INITBYDIM", "k", "10"],
            &["CMS.INITBYDIM", "k", "10", "10", "CELL_SIZE"],
            &["CMS.INITBYDIM", "k", "10", "10", "4"],
            &["CMS.INITBYDIM", "k", "10", "10", "CELL_SIZE", "4", "more"],
            &[
                "CMS.INITBYDIM",
                "k",
                "10",
                "10",
                "CELL_SIZE",
                "4",
                "CELL_SIZE",
                "4",
            ],
            // The count is checked before anything is parsed.
            &["CMS.INITBYDIM", "k", "wide"],
            &["CMS.INITBYDIM", "k", "wide", "deep", "CELL_SIZE"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }

    #[test]
    fn dimensions_follow_the_module_canonical_integer_rules() {
        for number in [
            "",
            "+8",
            "08",
            "-0",
            " 8",
            "8 ",
            "8\0",
            "8.0",
            "1e2",
            "eight",
            "0x10",
            "9223372036854775808",
            // Integers, but no sketch has that many counters in a row.
            "0",
            "-1",
            "-9223372036854775808",
        ] {
            assert_eq!(layout(&[number, "7"]), Err(INVALID_WIDTH), "{number:?}");
            assert_eq!(layout(&["2000", number]), Err(INVALID_DEPTH), "{number:?}");
        }
    }

    #[test]
    fn counter_count_must_fit_a_c_long_long() {
        // width > LLONG_MAX / depth, in integer division.
        for (width, depth) in [
            ("9223372036854775807", "2"),
            ("2", "9223372036854775807"),
            ("4611686018427387904", "2"),
            ("3037000500", "3037000500"),
            ("9223372036854775807", "9223372036854775807"),
        ] {
            assert_eq!(
                layout(&[width, depth]),
                Err(INVALID_DIMENSIONS),
                "{width} x {depth}"
            );
        }
        // A product that still fits is a sketch RedisBloom tries to allocate.
        for (width, depth) in [
            ("9223372036854775807", "1"),
            ("1", "9223372036854775807"),
            ("4611686018427387903", "2"),
            ("3037000499", "3037000500"),
        ] {
            assert_eq!(
                layout(&[width, depth]),
                Err(INSUFFICIENT_MEMORY),
                "{width} x {depth}"
            );
        }
    }

    #[test]
    fn the_option_is_named_as_strcasecmp_reads_it() {
        for name in [
            "CELL_SIZE",
            "cell_size",
            "Cell_sIZE",
            // A C string ends at its first NUL byte.
            "CELL_SIZE\0",
            "cell_size\0anything",
        ] {
            assert_eq!(
                layout(&["10", "10", name, "8"]),
                Ok((10, 10, 8)),
                "{name:?}"
            );
        }
        for name in [
            "",
            "CELLSIZE",
            "CELL-SIZE",
            "CELL_SIZ",
            "CELL_SIZES",
            "CELL_SIZE ",
            " CELL_SIZE",
            "CELL\0_SIZE",
            "\0CELL_SIZE",
            "SIZE",
            "8",
        ] {
            assert_eq!(
                layout(&["10", "10", name, "8"]),
                Err(UNKNOWN_ARGUMENT),
                "{name:?}"
            );
            // The name is read first: not even a bad size is looked at.
            assert_eq!(
                layout(&["10", "10", name, "many"]),
                Err(UNKNOWN_ARGUMENT),
                "{name:?}"
            );
        }
        // The size is read from the last argument wherever the name stands.
        assert_eq!(
            layout(&["10", "10", "8", "CELL_SIZE"]),
            Err(UNKNOWN_ARGUMENT)
        );
        assert_eq!(
            layout(&["10", "10", "CELL_SIZE", "CELL_SIZE"]),
            Err(INVALID_CELL_SIZE)
        );
    }

    #[test]
    fn counter_width_is_one_of_four_canonical_integers() {
        for size in [
            "0",
            "3",
            "5",
            "6",
            "7",
            "9",
            "16",
            "32",
            "64",
            "-1",
            "-4",
            "256",
            "258",
            "9223372036854775807",
            "-9223372036854775808",
            "9223372036854775808",
            "",
            "+4",
            "04",
            " 4",
            "4 ",
            "4\0",
            "4.0",
            "four",
        ] {
            assert_eq!(
                layout(&["10", "10", "CELL_SIZE", size]),
                Err(INVALID_CELL_SIZE),
                "{size:?}"
            );
        }
    }

    #[test]
    fn errors_come_in_the_order_redisbloom_checks() {
        // Width, depth, the two together, the option name, its value, and
        // last whether a sketch of that size can exist.
        let mut args = ["x", "x", "SIZE", "x"];
        assert_eq!(layout(&args), Err(INVALID_WIDTH));
        args[0] = "0";
        assert_eq!(layout(&args), Err(INVALID_WIDTH));
        args[0] = "9223372036854775807";
        assert_eq!(layout(&args), Err(INVALID_DEPTH));
        args[1] = "0";
        assert_eq!(layout(&args), Err(INVALID_DEPTH));
        args[1] = "2";
        assert_eq!(layout(&args), Err(INVALID_DIMENSIONS));
        args[1] = "1";
        assert_eq!(layout(&args), Err(UNKNOWN_ARGUMENT));
        args[2] = "CELL_SIZE";
        assert_eq!(layout(&args), Err(INVALID_CELL_SIZE));
        args[3] = "3";
        assert_eq!(layout(&args), Err(INVALID_CELL_SIZE));
        args[3] = "1";
        assert_eq!(layout(&args), Err(INSUFFICIENT_MEMORY));
        args[0] = "4294967296";
        assert_eq!(layout(&args), Ok((1 << 32, 1, 1)));
    }

    #[test]
    fn a_sketch_beyond_the_size_limit_is_refused_while_parsing() {
        // 2^32 bytes of counters are the most a sketch can have, whatever the
        // dimensions and the counter width that make them up.
        for (args, expected) in [
            (&["1073741824", "1"][..], (1 << 30, 1, 4)),
            (&["1", "1073741824"], (1, 1 << 30, 4)),
            (&["32768", "32768"], (1 << 15, 1 << 15, 4)),
            (&["4294967296", "1", "CELL_SIZE", "1"], (1 << 32, 1, 1)),
            (&["2147483648", "1", "CELL_SIZE", "2"], (1 << 31, 1, 2)),
            (&["536870912", "1", "CELL_SIZE", "8"], (1 << 29, 1, 8)),
            (&["67108864", "8", "CELL_SIZE", "8"], (1 << 26, 8, 8)),
            // Too many 4-byte counters are not too many narrower ones.
            (
                &["1073741825", "1", "CELL_SIZE", "2"],
                ((1 << 30) + 1, 1, 2),
            ),
        ] {
            assert_eq!(layout(args), Ok(expected), "{args:?}");
        }
        for args in [
            &["1073741825", "1"][..],
            &["1", "1073741825"],
            &["32769", "32768"],
            &["4294967297", "1", "CELL_SIZE", "1"],
            &["2147483649", "1", "CELL_SIZE", "2"],
            &["536870913", "1", "CELL_SIZE", "8"],
            &["1073741824", "1", "CELL_SIZE", "8"],
            // 2^62 counters still fit a `long long`.
            &["2147483648", "2147483648", "CELL_SIZE", "1"],
        ] {
            assert_eq!(layout(args), Err(INSUFFICIENT_MEMORY), "{args:?}");
        }
    }

    #[test]
    fn a_log_entry_with_a_layout_the_sketch_refuses_creates_nothing() {
        let init = |width, depth, cell_size| {
            let request = CmsInitByDimReq {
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
        for (width, depth, cell_size) in [(0, 7, 4), (2000, 0, 4), (2000, 7, 0), (2000, 7, 3)] {
            assert_eq!(
                init(width, depth, cell_size),
                "-CMS: invalid init arguments\r\n"
            );
        }
        for (width, depth, cell_size) in [((1 << 30) + 1, 1, 4), (u64::MAX, u64::MAX, 8)] {
            assert_eq!(
                init(width, depth, cell_size),
                "-CMS: Insufficient memory to create the key\r\n"
            );
        }
    }

    #[test]
    fn an_error_held_in_the_log_entry_is_the_reply_for_a_free_key() {
        for (error, reply) in [
            (InitError::InvalidWidth, INVALID_WIDTH),
            (InitError::InvalidDepth, INVALID_DEPTH),
            (InitError::InvalidDimensions, INVALID_DIMENSIONS),
            (InitError::UnknownArgument, UNKNOWN_ARGUMENT),
            (InitError::InvalidCellSize, INVALID_CELL_SIZE),
            (InitError::InsufficientMemory, INSUFFICIENT_MEMORY),
        ] {
            let request = CmsInitByDimReq {
                key: Bytes::from_static(b"sketch"),
                layout: Err(error),
            };
            let (operation, sent) = request.init();
            assert!(matches!(operation, MochaOperation::Abort));
            // No `ERR` in front: RedisBloom sends these as they are.
            assert_eq!(sent.encode(), format!("-{reply}\r\n").into_bytes());
        }
    }
}
