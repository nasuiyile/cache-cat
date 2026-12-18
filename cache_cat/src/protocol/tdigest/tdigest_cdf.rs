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

/// The reply when a value is not a number as Redis reads one, or is NaN.
const UNPARSABLE: &str = "ERR T-Digest: error parsing cdf";

/// One value. Unlike a sample, it may be an infinity: every sample lies
/// above one and below the other.
fn parse_value(arg: &Value) -> Option<f64> {
    arg.string_bytes_clone()
        .and_then(|bytes| parse_double(&bytes))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TDigestCdfParams {
    pub key: Bytes,
    /// The values in argument order, or `None` when one of them cannot be
    /// read. RedisBloom looks at the key before it reads the values, so that
    /// is decided while parsing but answered only once the key turns out to
    /// hold a digest.
    pub values: Option<Vec<f64>>,
}

impl fmt::Display for TDigestCdfParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TDIGEST.CDF {} {:?}",
            String::from_utf8_lossy(&self.key),
            self.values,
        )
    }
}

impl TDigestCdfParams {
    /// TDIGEST.CDF key value [value ...]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 3 {
            return Err(ProtocolError::WrongArgCount("tdigest.cdf"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let values = items[2..].iter().map(parse_value).collect();

        Ok(Self { key, values })
    }
}

impl ReadCommand for TDigestCdfParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// The reply follows from replicated state alone, so it is the same on
    /// every replica and needs no clock.
    ///
    /// As for TDIGEST.QUANTILE, RedisBloom compresses the digest it reads
    /// here, and this reads the centroids that compression would leave
    /// without storing them. The two commands share those centroids: whichever
    /// comes first after a write builds them, on this thread and under the
    /// read lock. Each value is then looked up on its own, as in RedisBloom.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let digest = match existing_digest(value.as_ref()) {
            Ok(digest) => digest,
            Err(error) => return error.into(),
        };
        let Some(values) = &self.values else {
            return ProtocolError::response(UNPARSABLE).into();
        };
        let fractions = digest.read().cdf(values);

        // A bulk string for each fraction in RESP2, a double in RESP3.
        Value::Array(Some(fractions.into_iter().map(Value::Double).collect()))
    }
}

pub struct TDigestCdfCommand;

impl ReadRaftCommand for TDigestCdfCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::TDigestCdf(TDigestCdfParams::parse(items)?))
    }
}

#[async_trait]
impl Command for TDigestCdfCommand {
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

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.cdf' command";

    fn parse(args: &[&str]) -> Result<TDigestCdfParams, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestCdfParams::parse(&items).map_err(|error| error.to_string())
    }

    /// The values of the request, or `None` when it holds back the parse
    /// error until the key has been looked at.
    fn values(values: &[&str]) -> Option<Vec<f64>> {
        let args = [&["TDIGEST.CDF", "t"][..], values].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "t");
        request.values
    }

    #[test]
    fn at_least_one_value_is_required() {
        for args in [&["TDIGEST.CDF"][..], &["TDIGEST.CDF", "t"]] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        assert_eq!(values(&["0.5"]), Some(vec![0.5]));
        let many = vec!["-12.5"; 500];
        assert_eq!(values(&many), Some(vec![-12.5; 500]));
    }

    #[test]
    fn values_keep_their_order_and_repeats_and_may_be_infinite() {
        assert_eq!(
            values(&[
                "99",
                "-1.5",
                "99",
                "1e-3",
                "+.25",
                "0x10",
                "1e308",
                "inf",
                "-inf",
                "+Infinity"
            ]),
            Some(vec![
                99.0,
                -1.5,
                99.0,
                0.001,
                0.25,
                16.0,
                1e308,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::INFINITY
            ])
        );
        let zero = values(&["-0"]).unwrap();
        assert!(zero[0] == 0.0 && zero[0].is_sign_negative());
    }

    #[test]
    fn a_value_redis_cannot_read_as_a_double_fails_the_whole_request() {
        for value in [
            "", " 1", "1 ", "one", "1,5", "nan", "-nan", "1e400", "1e-400",
        ] {
            assert_eq!(values(&[value]), None, "{value:?}");
            assert_eq!(values(&["1", value, "2"]), None, "{value:?}");
        }
    }
}
