use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::command::{Client, Command};
use crate::protocol::common::float::parse_double;
use crate::protocol::raft_command::{RaftCommand, ReadRaftCommand};
use crate::protocol::tdigest::existing_digest;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::mocha::read_command::ReadCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::read_operation::ReadOperation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// What is wrong with the first fraction that cannot be used.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantileError {
    /// Not a number as Redis reads one, or NaN.
    Unparsable,
    /// Below 0 or above 1.
    OutOfRange,
}

impl QuantileError {
    fn message(self) -> &'static str {
        match self {
            Self::Unparsable => "ERR T-Digest: error parsing quantile",
            Self::OutOfRange => "ERR T-Digest: quantile should be in [0,1]",
        }
    }
}

/// One fraction. `TDigestSketch_Quantile` checks each argument for both
/// faults before it looks at the next, so the first bad argument decides the
/// reply.
fn parse_quantile(arg: &Value) -> Result<f64, QuantileError> {
    let quantile = arg
        .string_bytes_clone()
        .and_then(|bytes| parse_double(&bytes))
        .ok_or(QuantileError::Unparsable)?;
    if !(0.0..=1.0).contains(&quantile) {
        return Err(QuantileError::OutOfRange);
    }
    Ok(quantile)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TDigestQuantileParams {
    pub key: Bytes,
    /// The fractions in argument order.
    ///
    /// `Err` holds the reply for a fraction that cannot be used. RedisBloom
    /// looks at the key before it reads the fractions, so the error is
    /// decided while parsing but sent only once the key turns out to hold a
    /// digest.
    pub quantiles: Result<Vec<f64>, QuantileError>,
}

impl fmt::Display for TDigestQuantileParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TDIGEST.QUANTILE {} {:?}",
            String::from_utf8_lossy(&self.key),
            self.quantiles,
        )
    }
}

impl TDigestQuantileParams {
    /// TDIGEST.QUANTILE key quantile [quantile ...]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 3 {
            return Err(ProtocolError::WrongArgCount("tdigest.quantile"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let quantiles = items[2..].iter().map(parse_quantile).collect();

        Ok(Self { key, quantiles })
    }
}

impl ReadCommand for TDigestQuantileParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// The reply follows from replicated state alone, so it is the same on
    /// every replica and needs no clock.
    ///
    /// RedisBloom compresses the digest it reads here. This reads the
    /// centroids that compression would leave without storing them, so the
    /// digest stays what the log made it. The first query after a write pays
    /// for the compression, on this thread and under the read lock; the ones
    /// that follow, on any thread, only walk the centroids.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let digest = match existing_digest(value.as_ref()) {
            Ok(digest) => digest,
            Err(error) => return error.into(),
        };
        let quantiles = match &self.quantiles {
            Ok(quantiles) => quantiles,
            Err(error) => return ProtocolError::response(error.message()).into(),
        };
        let values = digest.read().quantiles(quantiles);

        // A bulk string for each value in RESP2, a double in RESP3.
        Value::Array(Some(values.into_iter().map(Value::Double).collect()))
    }
}

pub struct TDigestQuantileCommand;

impl ReadRaftCommand for TDigestQuantileCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::TDigestQuantile(
            TDigestQuantileParams::parse(items)?,
        ))
    }
}

#[async_trait]
impl Command for TDigestQuantileCommand {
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

        let operation = self.read_operation(items)?;

        server.app.read(operation, client.db_number).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.quantile' command";
    const UNPARSABLE: &str = "ERR T-Digest: error parsing quantile";
    const OUT_OF_RANGE: &str = "ERR T-Digest: quantile should be in [0,1]";

    fn parse(args: &[&str]) -> Result<TDigestQuantileParams, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestQuantileParams::parse(&items).map_err(|error| error.to_string())
    }

    /// The fractions of the request, or the reply it holds back until the key
    /// has been looked at.
    fn quantiles(values: &[&str]) -> Result<Vec<f64>, &'static str> {
        let args = [&["TDIGEST.QUANTILE", "t"][..], values].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "t");
        request.quantiles.map_err(QuantileError::message)
    }

    #[test]
    fn at_least_one_fraction_is_required() {
        for args in [&["TDIGEST.QUANTILE"][..], &["TDIGEST.QUANTILE", "t"]] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        assert_eq!(quantiles(&["0.5"]), Ok(vec![0.5]));
        let many = vec!["0.25"; 500];
        assert_eq!(quantiles(&many), Ok(vec![0.25; 500]));
    }

    #[test]
    fn fractions_keep_their_order_and_repeats() {
        assert_eq!(
            quantiles(&["0.99", "0", "1", "0.5", "0.5", "1e-3", "+.25", "0x0", "1.0"]),
            Ok(vec![0.99, 0.0, 1.0, 0.5, 0.5, 0.001, 0.25, 0.0, 1.0])
        );
        // Negative zero is not below zero.
        let zero = quantiles(&["-0"]).unwrap();
        assert!(zero[0] == 0.0 && zero[0].is_sign_negative());
    }

    #[test]
    fn a_fraction_redis_cannot_read_as_a_double_is_a_parse_error() {
        for value in [
            "", " 0.5", "0.5 ", "half", "0,5", "nan", "-nan", "1e400", "1e-400",
        ] {
            assert_eq!(quantiles(&[value]), Err(UNPARSABLE), "{value:?}");
            assert_eq!(
                quantiles(&["0.1", value, "0.2"]),
                Err(UNPARSABLE),
                "{value:?}"
            );
        }
    }

    #[test]
    fn a_fraction_outside_zero_to_one_is_refused() {
        for value in [
            "-0.5",
            "1.1",
            "-1e-300",
            "1.0000000000000002",
            "2",
            "inf",
            "-inf",
        ] {
            assert_eq!(quantiles(&[value]), Err(OUT_OF_RANGE), "{value:?}");
            assert_eq!(
                quantiles(&["0", "1", value]),
                Err(OUT_OF_RANGE),
                "{value:?}"
            );
        }
        // The largest double below 1 and the smallest above 0 are fine.
        assert_eq!(
            quantiles(&["0.9999999999999999", "5e-324"]),
            Ok(vec![0.9999999999999999, 5e-324])
        );
    }

    #[test]
    fn the_first_bad_fraction_decides_the_reply() {
        assert_eq!(quantiles(&["0.5", "1.5", "abc"]), Err(OUT_OF_RANGE));
        assert_eq!(quantiles(&["0.5", "abc", "1.5"]), Err(UNPARSABLE));
        assert_eq!(quantiles(&["nan", "-1"]), Err(UNPARSABLE));
        assert_eq!(quantiles(&["-1", "nan"]), Err(OUT_OF_RANGE));
    }
}
