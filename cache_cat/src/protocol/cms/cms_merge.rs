use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::cms::{KEY_NOT_FOUND, existing_sketch};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::{ComputedWrite, MultiReadComputeCommand};
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::count_min_sketch::{CountMinSketch, MergeError, Weighted};
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// The reply for a weight that is not an integer.
const INVALID_WEIGHT: &str = "CMS: invalid weight value";

/// The reply when a sketch cannot be merged from, or the sums do not fit.
fn refusal(error: MergeError) -> ProtocolError {
    ProtocolError::response(match error {
        MergeError::Dimensions => "CMS: width/depth is not equal",
        MergeError::CellSize => "CMS: cell size is not equal",
        MergeError::Overflow => "CMS: MERGE overflow",
    })
}

/// What is wrong with the arguments after the destination, in the order
/// `CMSketch_Merge` and `parseMergeArgs` find it.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeArgumentError {
    /// `numkeys` is not an integer.
    NumkeysUnparsable,
    /// `numkeys` is zero or negative.
    NumkeysNotPositive,
    /// Without WEIGHTS, the arguments after `numkeys` are not `numkeys` keys.
    KeyCount,
    /// WEIGHTS does not come right after `numkeys` keys, or is not followed
    /// by one weight for each of them.
    KeyOrWeightCount,
}

impl MergeArgumentError {
    fn message(self) -> &'static str {
        match self {
            Self::NumkeysUnparsable => "CMS: invalid numkeys",
            Self::NumkeysNotPositive => "CMS: Number of keys must be positive",
            Self::KeyCount => "CMS: wrong number of keys",
            Self::KeyOrWeightCount => "CMS: wrong number of keys/weights",
        }
    }
}

/// How many of the arguments after `numkeys` are source keys, and whether
/// WEIGHTS and one weight for each key follow them.
///
/// RedisBloom does not look for WEIGHTS after the keys. It takes the first
/// argument that spells it, in any case, wherever it stands
/// (`RMUtil_ArgIndex`), so a key of that name is not a source.
fn count_sources(numkeys: &Value, rest: &[Value]) -> Result<(usize, bool), MergeArgumentError> {
    let numkeys = numkeys
        .parse_canonical_i64()
        .ok_or(MergeArgumentError::NumkeysUnparsable)?;
    if numkeys <= 0 {
        return Err(MergeArgumentError::NumkeysNotPositive);
    }
    let numkeys = usize::try_from(numkeys).ok();

    let weights = rest.iter().position(|arg| {
        arg.string_bytes_clone()
            .is_some_and(|arg| arg.eq_ignore_ascii_case(b"WEIGHTS"))
    });
    match weights {
        None if numkeys == Some(rest.len()) => Ok((rest.len(), false)),
        None => Err(MergeArgumentError::KeyCount),
        Some(at) if numkeys == Some(at) && rest.len() == 1 + 2 * at => Ok((at, true)),
        Some(_) => Err(MergeArgumentError::KeyOrWeightCount),
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MergeArguments {
    /// The keys to merge from, each with its weight, in argument order. A
    /// key may be named more than once, and the destination may be among
    /// them. Without WEIGHTS every weight is 1.
    pub sources: Vec<(Bytes, i64)>,
    /// A weight is not an integer, and `sources` ends before the key it
    /// belongs to. RedisBloom reads the weight of a source right before it
    /// looks at that source, so the sources before it are checked first and
    /// the ones after it never are.
    pub invalid_weight: bool,
}

impl MergeArguments {
    /// What `parseMergeArgs` and `CMS_Merge` do once the destination is
    /// known to be a sketch. Every source must be a sketch of the same
    /// dimensions and then of the same counter width; the first that is not
    /// decides the reply. `entries` are what the sources hold, in order.
    ///
    /// The destination is locked for writing and merged into where it is.
    /// The sources are locked for reading for as long as that takes, each as
    /// often as it is named. A source that is the destination itself is read
    /// through the lock already held.
    fn merge_into(
        &self,
        target: &Arc<RwLock<CountMinSketch>>,
        entries: &[Option<EntrySnapshot<MyValue>>],
    ) -> Result<(), ProtocolError> {
        debug_assert_eq!(entries.len(), self.sources.len());
        let mut merged = target.write();
        let mut held = Vec::with_capacity(self.sources.len());
        for ((_, weight), entry) in self.sources.iter().zip(entries) {
            let sketch = existing_sketch(entry.as_ref())?;
            let source = (!Arc::ptr_eq(sketch, target)).then(|| sketch.read_recursive());
            if let Some(source) = &source {
                merged.can_merge(source).map_err(refusal)?;
            }
            held.push((source, *weight));
        }
        if self.invalid_weight {
            return Err(ProtocolError::response(INVALID_WEIGHT));
        }

        let sources: Vec<Weighted<'_>> = held
            .iter()
            .map(|(source, weight)| (source.as_deref(), *weight))
            .collect();
        merged.merge(&sources).map_err(refusal)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CmsMergeReq {
    pub destination: Bytes,
    /// `Err` holds the reply for bad arguments after the destination.
    /// RedisBloom looks at the destination before it reads them, so the
    /// error is decided while parsing but sent only once the destination
    /// turns out to hold a sketch.
    pub arguments: Result<MergeArguments, MergeArgumentError>,
}

impl fmt::Display for CmsMergeReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CMS.MERGE {}",
            String::from_utf8_lossy(&self.destination)
        )?;
        match &self.arguments {
            Ok(arguments) => {
                for (source, weight) in &arguments.sources {
                    write!(f, " {}*{weight}", String::from_utf8_lossy(source))?;
                }
                if arguments.invalid_weight {
                    write!(f, " InvalidWeight")?;
                }
                Ok(())
            }
            Err(error) => write!(f, " {error:?}"),
        }
    }
}

impl CmsMergeReq {
    /// CMS.MERGE destination numkeys source [source ...]
    /// [WEIGHTS weight [weight ...]]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 4 {
            return Err(ProtocolError::WrongArgCount("cms.merge"));
        }
        let key = |item: &Value| {
            item.string_bytes_clone()
                .ok_or(ProtocolError::InvalidArgument("key"))
        };
        let destination = key(&items[1])?;

        let rest = &items[3..];
        let (count, weighted) = match count_sources(&items[2], rest) {
            Ok(counted) => counted,
            Err(error) => {
                let arguments = Err(error);
                return Ok(Self {
                    destination,
                    arguments,
                });
            }
        };
        let weights = weighted.then(|| &rest[count + 1..]);
        let mut sources = Vec::with_capacity(count);
        let mut invalid_weight = false;
        for (at, source) in rest[..count].iter().enumerate() {
            let weight = match weights {
                None => 1,
                Some(weights) => match weights[at].parse_canonical_i64() {
                    Some(weight) => weight,
                    None => {
                        invalid_weight = true;
                        break;
                    }
                },
            };
            sources.push((key(source)?, weight));
        }

        let arguments = Ok(MergeArguments {
            sources,
            invalid_weight,
        });
        Ok(Self {
            destination,
            arguments,
        })
    }
}

pub struct CmsMergeCommand;

impl RaftCommand for CmsMergeCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Redis(RedisOperation::RedisCmsMerge(
            CmsMergeReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for CmsMergeCommand {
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

impl MultiReadComputeCommand for CmsMergeReq {
    /// The destination, then every source. With arguments that cannot be
    /// used, only the destination decides the reply.
    fn read_keys(&self) -> impl Iterator<Item = &Bytes> {
        let sources = match &self.arguments {
            Ok(arguments) => arguments.sources.as_slice(),
            Err(_) => &[],
        };
        std::iter::once(&self.destination).chain(sources.iter().map(|(key, _)| key))
    }

    /// The destination already holds a sketch of the right size, and
    /// RedisBloom merges into it where it is. So does this, and no second
    /// counter array is needed. Arguments that cannot be used write nothing.
    fn written_in_place(&self) -> Option<usize> {
        self.arguments.is_ok().then_some(0)
    }

    /// The steps of `CMSketch_Merge`:
    ///
    /// 1. The destination must hold a sketch. Unlike the commands that
    ///    create one, this command does not, and a missing key is an error.
    /// 2. Bad arguments are reported.
    /// 3. Every source must hold a sketch of the same layout.
    /// 4. The counters and the total count of the destination become the
    ///    weighted sums of those of the sources, unless a sum does not fit.
    ///    A merge that is refused changes nothing.
    ///
    /// The destination is the only key written, and it keeps its TTL.
    fn mutate_writes(
        self,
        read_entries: Vec<Option<EntrySnapshot<MyValue>>>,
        _write_clock: u64,
    ) -> (Vec<ComputedWrite>, Value) {
        let refused = |error: ProtocolError| (Vec::new(), error.into());
        let mut entries = read_entries.into_iter();
        let Some(entry) = entries.next().flatten() else {
            return refused(ProtocolError::response(KEY_NOT_FOUND));
        };
        let ValueObject::CountMin(target) = &entry.value.data else {
            return refused(ProtocolError::WrongType);
        };
        let arguments = match self.arguments {
            Ok(arguments) => arguments,
            Err(error) => return refused(ProtocolError::response(error.message())),
        };
        if let Err(error) = arguments.merge_into(target, entries.as_slice()) {
            return refused(error);
        }

        let expire = entry.get_expire_policy();
        let write = ComputedWrite {
            key: self.destination,
            operation: MochaOperation::Insert {
                value: entry.value,
                expire,
            },
        };
        (vec![write], Value::ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'cms.merge' command";

    fn parse(args: &[&str]) -> Result<CmsMergeReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CmsMergeReq::parse(&items).map_err(|error| error.to_string())
    }

    /// What a log entry holds for the arguments after the destination.
    fn arguments(rest: &[&str]) -> Result<MergeArguments, MergeArgumentError> {
        let args = [&["CMS.MERGE", "d"][..], rest].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.destination, "d");
        request.arguments
    }

    /// Sources that all have a weight that can be used.
    fn sources(pairs: &[(&str, i64)]) -> Result<MergeArguments, MergeArgumentError> {
        stopped(pairs).map(|arguments| MergeArguments {
            invalid_weight: false,
            ..arguments
        })
    }

    /// The sources before a weight that is not an integer.
    fn stopped(pairs: &[(&str, i64)]) -> Result<MergeArguments, MergeArgumentError> {
        Ok(MergeArguments {
            sources: pairs
                .iter()
                .map(|(key, weight)| (Bytes::copy_from_slice(key.as_bytes()), *weight))
                .collect(),
            invalid_weight: true,
        })
    }

    #[test]
    fn a_destination_a_count_and_one_more_argument_are_needed() {
        for args in [
            &["CMS.MERGE"][..],
            &["CMS.MERGE", "d"],
            &["CMS.MERGE", "d", "1"],
            // The number of arguments is checked before `numkeys` is read.
            &["CMS.MERGE", "d", "x"],
            &["CMS.MERGE", "d", "0"],
            &["CMS.MERGE", "d", "-1"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        assert_eq!(arguments(&["1", "a"]), sources(&[("a", 1)]));
        // The command in any case.
        let request = parse(&["cms.merge", "", "1", ""]).unwrap();
        assert_eq!(request.destination, "");
        assert_eq!(request.arguments, sources(&[("", 1)]));
    }

    #[test]
    fn numkeys_is_a_positive_integer_as_redis_reads_one() {
        for numkeys in [
            "",
            "x",
            " 1",
            "1 ",
            "+1",
            "01",
            "1.0",
            "1e0",
            "0x1",
            "-",
            "9223372036854775808",
        ] {
            let unparsable = Err(MergeArgumentError::NumkeysUnparsable);
            assert_eq!(arguments(&[numkeys, "a"]), unparsable, "{numkeys:?}");
            let weighted = [numkeys, "a", "WEIGHTS", "1"];
            assert_eq!(arguments(&weighted), unparsable, "{numkeys:?}");
        }
        // Whatever follows is not looked at when the count cannot be one.
        let not_positive = Err(MergeArgumentError::NumkeysNotPositive);
        for rest in [
            &["0", "a"][..],
            &["0", "weights"],
            &["-1", "a", "b"],
            &["-1", "a", "b", "weights", "1", "1"],
            &["-9223372036854775808", "a"],
        ] {
            assert_eq!(arguments(rest), not_positive, "{rest:?}");
        }
    }

    #[test]
    fn without_weights_every_argument_after_numkeys_is_a_source() {
        assert_eq!(arguments(&["2", "a", "b"]), sources(&[("a", 1), ("b", 1)]));
        // A key may come more than once, and the destination may be one.
        assert_eq!(
            arguments(&["4", "d", "a", "a", "d"]),
            sources(&[("d", 1), ("a", 1), ("a", 1), ("d", 1)])
        );
        // What looks like a number or a weight is a key here.
        assert_eq!(
            arguments(&["3", "1", "-2", "WEIGHT"]),
            sources(&[("1", 1), ("-2", 1), ("WEIGHT", 1)])
        );
        let wrong = Err(MergeArgumentError::KeyCount);
        for rest in [
            &["2", "a"][..],
            &["1", "a", "b"],
            &["3", "a", "b"],
            &["9223372036854775807", "a"],
        ] {
            assert_eq!(arguments(rest), wrong, "{rest:?}");
        }
        let many = [&["1000"][..], &["a"; 1000]].concat();
        assert_eq!(arguments(&many), sources(&[("a", 1); 1000]));
    }

    #[test]
    fn weights_follow_the_keys_one_for_each() {
        assert_eq!(
            arguments(&["2", "a", "b", "WEIGHTS", "3", "-4"]),
            sources(&[("a", 3), ("b", -4)])
        );
        for keyword in ["weights", "Weights", "wEiGhTs"] {
            assert_eq!(
                arguments(&["1", "a", keyword, "0"]),
                sources(&[("a", 0)]),
                "{keyword}"
            );
        }
        let wrong = Err(MergeArgumentError::KeyOrWeightCount);
        for rest in [
            // Too few weights, too many, and none.
            &["2", "a", "b", "WEIGHTS", "3"][..],
            &["2", "a", "b", "WEIGHTS", "3", "4", "5"],
            &["2", "a", "b", "WEIGHTS"],
            // The keyword is not where `numkeys` puts it.
            &["1", "a", "b", "WEIGHTS", "1", "2"],
            &["3", "a", "b", "WEIGHTS", "1", "2"],
            &["3", "a", "WEIGHTS", "1"],
            &["1", "WEIGHTS", "1"],
            &["9223372036854775807", "a", "WEIGHTS", "1"],
        ] {
            assert_eq!(arguments(rest), wrong, "{rest:?}");
        }
    }

    #[test]
    fn the_first_argument_that_spells_weights_is_taken_for_the_keyword() {
        // RedisBloom finds the keyword before it knows where the keys end,
        // so a key of that name cannot be merged from.
        let wrong = Err(MergeArgumentError::KeyOrWeightCount);
        assert_eq!(arguments(&["1", "weights"]), wrong);
        assert_eq!(arguments(&["2", "a", "weights"]), wrong);
        assert_eq!(
            arguments(&["2", "WEIGHTS", "a", "WEIGHTS", "1", "1"]),
            wrong
        );
        // After the keyword the same text is a weight, and a bad one.
        assert_eq!(arguments(&["1", "a", "WEIGHTS", "weights"]), stopped(&[]));
        // Only the whole name counts.
        for key in ["WEIGHT", "WEIGHTSS", " WEIGHTS", "WEIGHTS\0", "WEIGHTS "] {
            assert_eq!(
                arguments(&["2", "a", key]),
                sources(&[("a", 1), (key, 1)]),
                "{key:?}"
            );
        }
    }

    #[test]
    fn a_weight_is_a_64_bit_integer_as_redis_reads_one() {
        let largest = "9223372036854775807";
        let smallest = "-9223372036854775808";
        assert_eq!(
            arguments(&["3", "a", "b", "c", "WEIGHTS", largest, smallest, "0"]),
            sources(&[("a", i64::MAX), ("b", i64::MIN), ("c", 0)])
        );
        for weight in [
            "",
            "x",
            " 1",
            "1 ",
            "+1",
            "01",
            "-0",
            "1.5",
            "1e3",
            "0x10",
            "9223372036854775808",
        ] {
            // The sources before the bad weight are kept: they are looked at
            // first. The one it belongs to and those after it are not.
            let rest = ["3", "a", "b", "c", "WEIGHTS", weight, "2", "3"];
            assert_eq!(arguments(&rest), stopped(&[]), "{weight:?}");
            let rest = ["3", "a", "b", "c", "WEIGHTS", "1", weight, "3"];
            assert_eq!(arguments(&rest), stopped(&[("a", 1)]), "{weight:?}");
            let rest = ["3", "a", "b", "c", "WEIGHTS", "1", "2", weight];
            assert_eq!(
                arguments(&rest),
                stopped(&[("a", 1), ("b", 2)]),
                "{weight:?}"
            );
            // The first one that is bad ends the list.
            let rest = ["3", "a", "b", "c", "WEIGHTS", "1", weight, weight];
            assert_eq!(arguments(&rest), stopped(&[("a", 1)]), "{weight:?}");
        }
    }

    #[test]
    fn the_cases_redisbloom_tests_for_bad_arguments() {
        // `test_errors`, for a destination `foo` that holds a sketch.
        assert_eq!(arguments(&["2", "foo"]), Err(MergeArgumentError::KeyCount));
        let unparsable = Err(MergeArgumentError::NumkeysUnparsable);
        assert_eq!(arguments(&["B", "3", "foo"]), unparsable);
        assert_eq!(arguments(&["A", "foo", "weights", "1"]), unparsable);
        assert_eq!(arguments(&["1", "bar", "weights", "B"]), stopped(&[]));
        let wrong = Err(MergeArgumentError::KeyOrWeightCount);
        assert_eq!(arguments(&["3", "foo", "weights", "B"]), wrong);
        // The test leaves out a comma, which makes one key of two words.
        let rest = ["3", "bar", "bazweights", "1", "a"];
        assert_eq!(arguments(&rest), Err(MergeArgumentError::KeyCount));
        assert_eq!(
            arguments(&["3", "bar", "bazweights", "1"]),
            sources(&[("bar", 1), ("bazweights", 1), ("1", 1)])
        );
        let not_positive = Err(MergeArgumentError::NumkeysNotPositive);
        assert_eq!(arguments(&["0", "weights"]), not_positive);
        assert_eq!(arguments(&["-1", "foo", "bar"]), not_positive);
        let rest = ["-1", "foo", "bar", "weights", "1", "1"];
        assert_eq!(arguments(&rest), not_positive);
    }

    #[test]
    fn the_destination_is_read_first_and_written_where_it_is() {
        let keys = |request: &CmsMergeReq| -> Vec<Bytes> { request.read_keys().cloned().collect() };
        let request = parse(&[
            "CMS.MERGE",
            "d",
            "3",
            "b",
            "d",
            "b",
            "WEIGHTS",
            "1",
            "2",
            "3",
        ]);
        let request = request.unwrap();
        assert_eq!(keys(&request), ["d", "b", "d", "b"]);
        assert_eq!(request.written_in_place(), Some(0));
        assert_eq!(request.to_string(), "CMS.MERGE d b*1 d*2 b*3");

        // Past a bad weight no key is looked at.
        let request = parse(&["CMS.MERGE", "d", "2", "a", "b", "WEIGHTS", "1", "x"]).unwrap();
        assert_eq!(keys(&request), ["d", "a"]);
        assert_eq!(request.written_in_place(), Some(0));
        assert_eq!(request.to_string(), "CMS.MERGE d a*1 InvalidWeight");

        // With arguments that cannot be used the destination alone decides
        // the reply, and nothing will be written.
        let request = parse(&["CMS.MERGE", "d", "2", "a"]).unwrap();
        assert_eq!(keys(&request), ["d"]);
        assert_eq!(request.written_in_place(), None);
        assert_eq!(request.to_string(), "CMS.MERGE d KeyCount");
    }

    #[test]
    fn a_missing_destination_is_reported_before_the_arguments_are() {
        for args in [
            &["CMS.MERGE", "d", "1", "a"][..],
            &["CMS.MERGE", "d", "x", "a"],
            &["CMS.MERGE", "d", "0", "a"],
            &["CMS.MERGE", "d", "2", "a"],
            &["CMS.MERGE", "d", "1", "a", "WEIGHTS", "x"],
        ] {
            let request = parse(args).unwrap();
            let entries = request.read_keys().map(|_| None).collect();
            let (writes, reply) = request.mutate_writes(entries, 0);
            assert!(writes.is_empty(), "{args:?}");
            // No `ERR` in front: RedisBloom sends it as it is.
            assert_eq!(reply.encode(), b"-CMS: key does not exist\r\n", "{args:?}");
        }
        for (error, message) in [
            (
                MergeArgumentError::NumkeysUnparsable,
                "CMS: invalid numkeys",
            ),
            (
                MergeArgumentError::NumkeysNotPositive,
                "CMS: Number of keys must be positive",
            ),
            (MergeArgumentError::KeyCount, "CMS: wrong number of keys"),
            (
                MergeArgumentError::KeyOrWeightCount,
                "CMS: wrong number of keys/weights",
            ),
        ] {
            assert_eq!(error.message(), message);
        }
    }
}
